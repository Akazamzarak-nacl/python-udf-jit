"""Union-find grouping for MinHash-LSH deduplication on Daft.

A Daft-on-Ray pipeline that follows the ``runner/minhash_lsh.py`` layout groups
near-duplicate documents with ``propagate_min_labels``: label propagation that
submits several joins and aggregations to the Ray cluster in every round. The
grouped tables are small (``documents x bands`` rows of integers), so the
distributed execution overhead dominates: the same algorithm takes minutes on
Ray and about a second in one process.

This module replaces that function in memory with a Data-Juicer style union-find
(``DocumentMinhashDeduplicator.process`` and ``UnionFind`` in Data-Juicer): every
bucket that holds more than one document is merged into one set whose
representative is the smallest document id of the set. It yields the same
partition and the same representatives as label propagation, so the pipeline
keeps its result.

The replacement is opt-in. ``UDFJIT_MINHASH_UNION_FIND=1`` makes the environment
bootstrap install a post-import hook on ``runner.minhash_lsh`` (see
``python_udf_jit.bootstrap``); no file of the pipeline repository is modified.
Like every other execution change it follows ``UDFJIT_MODE``: it only takes
effect in ``auto`` mode. When the pipeline runs its own local propagation
(``VOLC_DEDUP_NATIVE_PROPAGATION=1``) it does not call ``propagate_min_labels``,
so this replacement has no effect.
"""
from __future__ import annotations

import os
import time
from types import ModuleType
from typing import Any

ENV_MINHASH_UNION_FIND = "UDFJIT_MINHASH_UNION_FIND"
MODE_VARIABLE = "UDFJIT_MODE"
TARGET_MODULE = "runner.minhash_lsh"
TARGET_FUNCTION = "propagate_min_labels"

# Column names of the bucket table and of the returned labels, as built by
# ``runner.minhash_lsh.minhash_lsh_dedup``.
BAND_COLUMN = "band_idx"
BUCKET_HASH_COLUMN = "band_hash"
REPRESENTATIVE_COLUMN = "component_rep"


def minhash_union_find_requested() -> bool:
    """``True`` when the switch is set and ``UDFJIT_MODE`` allows execution changes."""

    return (
        os.environ.get(ENV_MINHASH_UNION_FIND, "0") == "1"
        and os.environ.get(MODE_VARIABLE, "off") == "auto"
    )


def propagate_min_labels_union_find(
    buckets: Any,
    labels: Any,
    id_col: str,
    *,
    num_docs: int,
) -> tuple[Any, dict[str, Any]]:
    """Return ``(labels, stats)`` with the same contract as ``propagate_min_labels``.

    ``buckets`` holds one row per (document, band) with the columns ``id_col``,
    ``band_idx`` and ``band_hash``; ``labels`` holds the document ids. The result
    assigns every document the smallest id among all documents that share at
    least one bucket with it, directly or through other documents.
    """

    import daft
    import numpy as np

    started = time.perf_counter()
    document_ids = labels.select(id_col).to_arrow().column(id_col).to_numpy()
    unique_ids = np.unique(document_ids)
    table = buckets.to_arrow()
    missing = {id_col, BAND_COLUMN, BUCKET_HASH_COLUMN}.difference(table.column_names)
    if missing:
        raise RuntimeError(
            "minhash union-find: the bucket table lacks columns "
            f"{sorted(missing)}; the layout of {TARGET_MODULE} changed"
        )
    documents = np.searchsorted(unique_ids, table.column(id_col).to_numpy())
    bands = table.column(BAND_COLUMN).to_numpy()
    bucket_hashes = table.column(BUCKET_HASH_COLUMN).to_numpy()
    loaded = time.perf_counter()

    order = np.lexsort((bucket_hashes, bands))  # rows of one bucket become adjacent
    sorted_documents = documents[order]
    new_bucket = np.ones(order.shape[0], dtype=bool)
    if order.shape[0] > 1:
        same_band = bands[order][1:] == bands[order][:-1]
        same_hash = bucket_hashes[order][1:] == bucket_hashes[order][:-1]
        new_bucket[1:] = ~(same_band & same_hash)
    starts = np.flatnonzero(new_bucket)
    ends = np.append(starts[1:], order.shape[0])
    grouped = time.perf_counter()

    parent = list(range(int(unique_ids.shape[0])))

    def find(document: int) -> int:
        while parent[document] != document:
            parent[document] = parent[parent[document]]  # path halving
            document = parent[document]
        return document

    merged_buckets = 0
    for start, end in zip(starts.tolist(), ends.tolist()):
        if end - start <= 1:  # a bucket with a single document merges nothing
            continue
        merged_buckets += 1
        members = sorted_documents[start:end]
        smallest = int(members.min())
        for member in members.tolist():
            root_member = find(member)
            root_smallest = find(smallest)
            if root_member != root_smallest:
                lowest = min(root_member, root_smallest)
                parent[root_member] = lowest
                parent[root_smallest] = lowest
    merged = time.perf_counter()

    roots = [find(document) for document in range(len(parent))]
    changed = sum(1 for document, root in enumerate(roots) if root != document)
    result = daft.from_pydict(
        {
            id_col: unique_ids.tolist(),
            REPRESENTATIVE_COLUMN: unique_ids[np.asarray(roots)].tolist(),
        }
    )
    finished = time.perf_counter()
    return result, {
        "propagation_rounds": 1,
        "propagation_changed_per_round": [changed],
        "propagation_backend": "union_find",
        "union_find_documents": len(parent),
        "union_find_bucket_rows": int(order.shape[0]),
        "union_find_buckets_merged": merged_buckets,
        "union_find_load_s": round(loaded - started, 4),
        "union_find_group_s": round(grouped - loaded, 4),
        "union_find_merge_s": round(merged - grouped, 4),
        "union_find_output_s": round(finished - merged, 4),
        "union_find_total_s": round(finished - started, 4),
    }


def install_union_find_propagation(module: ModuleType) -> bool:
    """Replace ``propagate_min_labels`` on ``module``; ``False`` when it is absent."""

    if not callable(getattr(module, TARGET_FUNCTION, None)):
        return False
    setattr(module, TARGET_FUNCTION, propagate_min_labels_union_find)
    return True
