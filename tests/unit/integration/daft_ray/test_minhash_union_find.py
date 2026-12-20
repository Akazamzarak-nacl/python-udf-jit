"""Union-find grouping for MinHash-LSH deduplication and its bootstrap hook.

The grouping tests build small bucket tables with the local Daft runner (no
Ray) and are skipped when Daft or NumPy is not importable. The installation and
bootstrap tests need neither.
"""
from __future__ import annotations

import importlib
import os
import random
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

try:
    import daft
except Exception:  # pragma: no cover - environment without Daft
    daft = None

from python_udf_jit.bootstrap import (
    _POST_IMPORT_HOOKS,
    bootstrap_from_environment,
    install_minhash_union_find_hook,
    install_minhash_union_find_native_hook,
)
from python_udf_jit.integration.daft_ray.minhash_union_find import (
    ENV_MINHASH_UNION_FIND,
    NATIVE_FUNCTION,
    NATIVE_MODULE,
    TARGET_FUNCTION,
    TARGET_MODULE,
    _bucket_order,
    install_union_find_native_propagation,
    install_union_find_propagation,
    minhash_union_find_requested,
    propagate_in_native_union_find,
    propagate_min_labels_union_find,
)


def reference_representatives(rows):
    """Plain label propagation over ``(document, band, bucket)`` rows.

    Every document ends with the smallest id that is reachable from it through
    shared buckets.
    """
    buckets: dict[tuple[int, int], set[int]] = {}
    for document, band, bucket in rows:
        buckets.setdefault((band, bucket), set()).add(document)
    representative = {document: document for document, _, _ in rows}
    changed = True
    while changed:
        changed = False
        for members in buckets.values():
            smallest = min(representative[member] for member in members)
            for member in members:
                if representative[member] > smallest:
                    representative[member] = smallest
                    changed = True
    return representative


def group_with_union_find(rows, id_col="doc_id"):
    documents = [row[0] for row in rows]
    buckets = daft.from_pydict(
        {
            id_col: documents,
            "band_idx": [row[1] for row in rows],
            "band_hash": [row[2] for row in rows],
        }
    )
    ids = sorted(set(documents))
    labels = daft.from_pydict({id_col: ids, "component_rep": ids})
    result, stats = propagate_min_labels_union_find(
        buckets, labels, id_col, num_docs=len(ids)
    )
    table = result.to_pydict()
    return dict(zip(table[id_col], table["component_rep"])), stats


@unittest.skipIf(daft is None, "Daft is not importable")
class UnionFindPropagationTest(unittest.TestCase):
    def test_documents_linked_through_buckets_share_the_smallest_id(self):
        rows = [
            (5, 0, 100), (9, 0, 100),  # 5 and 9 share a bucket
            (9, 1, 200), (3, 1, 200),  # 9 and 3 share a bucket, so 5 joins 3
            (50, 0, 300), (50, 1, 301),  # alone in every bucket
            (20, 2, 400),
        ]

        representative, stats = group_with_union_find(rows)

        self.assertEqual(
            {3: 3, 5: 3, 9: 3, 20: 20, 50: 50}, representative
        )
        self.assertEqual(2, stats["union_find_buckets_merged"])
        self.assertEqual([2], stats["propagation_changed_per_round"])
        self.assertEqual(5, stats["union_find_documents"])
        self.assertEqual(7, stats["union_find_bucket_rows"])

    def test_buckets_with_a_single_document_merge_nothing(self):
        rows = [(document, band, document * 10 + band) for document in range(6) for band in range(3)]

        representative, stats = group_with_union_find(rows)

        self.assertEqual({document: document for document in range(6)}, representative)
        self.assertEqual(0, stats["union_find_buckets_merged"])
        self.assertEqual([0], stats["propagation_changed_per_round"])

    def test_ids_need_not_be_contiguous_or_sorted(self):
        rows = [(900, 0, 1), (50, 0, 1), (7, 1, 2), (50, 1, 2)]

        representative, _ = group_with_union_find(rows, id_col="source_doc_id")

        self.assertEqual({7: 7, 50: 7, 900: 7}, representative)

    def test_matches_reference_label_propagation_on_random_buckets(self):
        rng = random.Random(20260312)
        rows = []
        for document in range(400):
            for band in range(8):
                bucket = (document + rng.choice((0, 0, 0, 1, -1))) * 8 + band
                if rng.random() < 0.02:
                    bucket = rng.randrange(1_000_000)
                rows.append((document, band, bucket))
        expected = reference_representatives(rows)
        self.assertGreater(len(set(expected.values())), 10)  # many components

        representative, stats = group_with_union_find(rows)

        self.assertEqual(expected, representative)
        self.assertEqual(sum(1 for d, r in expected.items() if r != d), stats["propagation_changed_per_round"][0])

    def test_bucket_table_with_missing_columns_is_rejected(self):
        buckets = daft.from_pydict({"doc_id": [1, 2], "band_idx": [0, 0]})
        labels = daft.from_pydict({"doc_id": [1, 2], "component_rep": [1, 2]})

        with self.assertRaisesRegex(RuntimeError, "band_hash"):
            propagate_min_labels_union_find(buckets, labels, "doc_id", num_docs=2)

    def test_bucket_order_groups_the_same_rows_as_the_lexicographic_sort(self):
        import numpy as np

        rng = np.random.default_rng(20260312)
        bands = rng.integers(0, 8, size=50_000)
        hashes = rng.integers(0, 500, size=50_000, dtype=np.int64)

        order = _bucket_order(bands, hashes)

        keys = list(zip(bands[order].tolist(), hashes[order].tolist()))
        self.assertEqual(sorted(keys), keys)
        self.assertEqual(sorted(map(tuple, np.stack([bands[order], hashes[order]], axis=1).tolist())), keys)
        self.assertEqual(sorted(order.tolist()), list(range(50_000)))

    def test_native_subprocess_entry_returns_the_same_labels_in_process(self):
        rows = [(5, 0, 100), (9, 0, 100), (9, 1, 200), (3, 1, 200), (50, 0, 300)]
        buckets = daft.from_pydict(
            {"doc_id": [r[0] for r in rows], "band_idx": [r[1] for r in rows], "band_hash": [r[2] for r in rows]}
        )
        labels = daft.from_pydict({"doc_id": [3, 5, 9, 50], "component_rep": [3, 5, 9, 50]})

        result, stats = propagate_in_native_union_find(buckets, labels, "doc_id", num_docs=4)

        table = result.to_pydict()
        self.assertEqual(reference_representatives(rows), dict(zip(table["doc_id"], table["component_rep"])))
        self.assertEqual("union_find", stats["propagation_backend"])
        self.assertGreaterEqual(stats["union_find_call_s"], stats["union_find_total_s"])


class InstallUnionFindTest(unittest.TestCase):
    def test_install_replaces_only_the_target_function(self):
        original = lambda *args, **kwargs: "original"  # noqa: E731
        module = SimpleNamespace(**{TARGET_FUNCTION: original}, other="kept")

        self.assertTrue(install_union_find_propagation(module))

        self.assertIs(propagate_min_labels_union_find, getattr(module, TARGET_FUNCTION))
        self.assertEqual("kept", module.other)

    def test_module_without_the_target_function_is_left_untouched(self):
        module = SimpleNamespace(other="kept")

        self.assertFalse(install_union_find_propagation(module))
        self.assertEqual(["other"], list(vars(module)))

    def test_install_replaces_the_native_subprocess_entry_as_well(self):
        original = lambda *args, **kwargs: "original"  # noqa: E731
        module = SimpleNamespace(**{NATIVE_FUNCTION: original}, other="kept")

        self.assertTrue(install_union_find_native_propagation(module))

        self.assertIs(propagate_in_native_union_find, getattr(module, NATIVE_FUNCTION))
        self.assertEqual("kept", module.other)
        self.assertFalse(install_union_find_native_propagation(SimpleNamespace(other="kept")))


class BootstrapUnionFindHookTest(unittest.TestCase):
    def tearDown(self):
        for module_name in (TARGET_MODULE, NATIVE_MODULE):
            hook = _POST_IMPORT_HOOKS.get(module_name)
            if hook is not None:
                hook.uninstall()

    def test_native_entry_gets_its_own_hook_under_the_same_switch(self):
        self.assertIsNone(install_minhash_union_find_native_hook())
        with mock.patch.dict(
            "os.environ", {ENV_MINHASH_UNION_FIND: "1", "UDFJIT_MODE": "auto"}, clear=False
        ):
            hook = install_minhash_union_find_native_hook()

        self.assertEqual(NATIVE_MODULE, hook.module_name)
        self.assertIn(NATIVE_MODULE, _POST_IMPORT_HOOKS)
        self.assertNotIn("runner.native_propagation", sys.modules)

    def test_nothing_is_installed_without_the_flag(self):
        with mock.patch.dict("os.environ", {"UDFJIT_MODE": "off"}, clear=False):
            os.environ.pop(ENV_MINHASH_UNION_FIND, None)

            self.assertFalse(minhash_union_find_requested())
            self.assertIsNone(install_minhash_union_find_hook())
            self.assertIsNone(bootstrap_from_environment())

        with mock.patch.dict("os.environ", {"UDFJIT_MODE": "auto"}, clear=False):
            os.environ.pop(ENV_MINHASH_UNION_FIND, None)
            self.assertIsNone(install_minhash_union_find_hook())

        self.assertNotIn(TARGET_MODULE, _POST_IMPORT_HOOKS)

    def test_flag_is_ignored_outside_auto_mode(self):
        for mode in ("off", "observe"):
            with mock.patch.dict(
                "os.environ",
                {ENV_MINHASH_UNION_FIND: "1", "UDFJIT_MODE": mode},
                clear=False,
            ):
                self.assertFalse(minhash_union_find_requested())
                self.assertIsNone(install_minhash_union_find_hook())

        self.assertNotIn(TARGET_MODULE, _POST_IMPORT_HOOKS)

    def test_flag_installs_the_hook_in_auto_mode_and_stays_lightweight(self):
        environment = {ENV_MINHASH_UNION_FIND: "1", "UDFJIT_MODE": "auto"}
        with mock.patch.dict("os.environ", environment, clear=False):
            self.assertTrue(minhash_union_find_requested())
            modules_before = set(sys.modules)

            hook = install_minhash_union_find_hook()

        self.assertIsNotNone(hook)
        self.assertEqual(TARGET_MODULE, hook.module_name)
        new_modules = set(sys.modules) - modules_before
        allowed = {"python_udf_jit.integration.daft_ray.minhash_union_find"}
        self.assertTrue(new_modules <= allowed, new_modules - allowed)
        self.assertFalse({"daft", "numpy", "ray"} & new_modules)

    def test_hook_swaps_the_function_once_the_pipeline_module_is_imported(self):
        if "runner" in sys.modules:  # pragma: no cover - a real ``runner`` package
            self.skipTest("a module named runner is already imported")
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "runner").mkdir()
            Path(directory, "runner", "__init__.py").write_text("", encoding="utf-8")
            Path(directory, "runner", "minhash_lsh.py").write_text(
                "def propagate_min_labels(buckets, labels, id_col, *, num_docs):\n"
                "    return 'pipeline implementation', {}\n",
                encoding="utf-8",
            )
            sys.path.insert(0, directory)
            try:
                with mock.patch.dict(
                    "os.environ",
                    {ENV_MINHASH_UNION_FIND: "1", "UDFJIT_MODE": "auto"},
                    clear=False,
                ):
                    hook = install_minhash_union_find_hook()
                    module = importlib.import_module(TARGET_MODULE)
            finally:
                sys.path.remove(directory)
                sys.modules.pop(TARGET_MODULE, None)
                sys.modules.pop("runner", None)

            self.assertIsNotNone(hook)
            self.assertIs(propagate_min_labels_union_find, module.propagate_min_labels)
            self.assertIsNone(_POST_IMPORT_HOOKS.get(TARGET_MODULE))  # fired once
