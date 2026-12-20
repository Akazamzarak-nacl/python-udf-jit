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
effect in ``auto`` mode.

The pipeline can also run the propagation in a local subprocess
(``VOLC_DEDUP_NATIVE_PROPAGATION=1``, ``runner/native_propagation.py``): it then
writes the bucket and label tables to files, starts a child process with
``UDFJIT_MODE=off`` and runs the same label propagation there on the native runner.
The bootstrap replaces ``propagate_in_native_subprocess`` as well, so the union-find
runs directly in the pipeline's own process in that configuration too, and no child
process is started. Either way the pipeline receives the same labels.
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
NATIVE_MODULE = "runner.native_propagation"
NATIVE_FUNCTION = "propagate_in_native_subprocess"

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


def _bucket_order(bands: Any, bucket_hashes: Any) -> Any:
    """Row indices ordered by (band, bucket hash), one sort per band.

    Equals ``np.lexsort((bucket_hashes, bands))`` up to the order inside a bucket,
    which the union-find does not depend on. Sorting the 8 bands of a 80-million-row
    table one by one took about a third of the time of the lexicographic sort.
    """

    import numpy as np

    order = np.empty(bands.shape[0], dtype=np.int64)
    position = 0
    for band in np.unique(bands):
        rows = np.flatnonzero(bands == band)
        within = rows[np.argsort(bucket_hashes[rows], kind="stable")]
        order[position:position + within.shape[0]] = within
        position += within.shape[0]
    return order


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

    order = _bucket_order(bands, bucket_hashes)  # rows of one bucket become adjacent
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


def propagate_in_native_union_find(
    buckets: Any,
    labels: Any,
    id_col: str,
    *,
    num_docs: int,
) -> tuple[Any, dict[str, Any]]:
    """``(labels, stats)`` with the contract of ``propagate_in_native_subprocess``.

    The pipeline calls that function with materialised bucket and label tables when
    ``VOLC_DEDUP_NATIVE_PROPAGATION=1``. The union-find needs neither the files nor
    the child process and returns the same labels from the pipeline's own process.
    """

    started = time.perf_counter()
    result, stats = propagate_min_labels_union_find(buckets, labels, id_col, num_docs=num_docs)
    return result, {**stats, "union_find_call_s": round(time.perf_counter() - started, 4)}


def install_union_find_native_propagation(module: ModuleType) -> bool:
    """Replace ``propagate_in_native_subprocess`` on ``module``; ``False`` when absent."""

    if not callable(getattr(module, NATIVE_FUNCTION, None)):
        return False
    setattr(module, NATIVE_FUNCTION, propagate_in_native_union_find)
    return True


def install_union_find_propagation(module: ModuleType) -> bool:
    """Replace ``propagate_min_labels`` on ``module``; ``False`` when it is absent."""

    if not callable(getattr(module, TARGET_FUNCTION, None)):
        return False
    setattr(module, TARGET_FUNCTION, propagate_min_labels_union_find)
    return True
