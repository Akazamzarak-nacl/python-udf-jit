"""The parallel Lance sink: slicing, fragment equivalence, and its bootstrap hook.

The write tests need ``pyarrow`` and ``lance`` and are skipped when either is not
importable. The switch, slicing and bootstrap tests need neither.
"""
from __future__ import annotations

import importlib
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

try:
    import lance
    import pyarrow as pa
except Exception:  # pragma: no cover - environment without Lance
    lance = None
    pa = None

from python_udf_jit.bootstrap import (
    _POST_IMPORT_HOOKS,
    bootstrap_from_environment,
    install_parallel_lance_sink_hook,
)
from python_udf_jit.integration.daft_ray import lance_parallel_sink as sink

ENVIRONMENT = {"UDFJIT_MODE": "auto", sink.ENV_LANCE_SINK_WORKERS: "4"}


def clean_environment(**extra: str) -> dict[str, str]:
    environment = {key: value for key, value in os.environ.items() if not key.startswith("UDFJIT_")}
    environment.update(extra)
    return environment


class SwitchTests(unittest.TestCase):
    def test_switch_needs_auto_mode_and_two_workers(self) -> None:
        for environment, expected in (
            ({}, 0),
            ({"UDFJIT_MODE": "off", sink.ENV_LANCE_SINK_WORKERS: "8"}, 0),
            ({"UDFJIT_MODE": "auto", sink.ENV_LANCE_SINK_WORKERS: "1"}, 0),
            ({"UDFJIT_MODE": "auto", sink.ENV_LANCE_SINK_WORKERS: "many"}, 0),
            ({"UDFJIT_MODE": "auto", sink.ENV_LANCE_SINK_WORKERS: "16"}, 16),
        ):
            with self.subTest(environment=environment), mock.patch.dict(os.environ, environment, clear=True):
                self.assertEqual(sink.lance_sink_workers(), expected)

    def test_slices_keep_the_minimum_row_count_and_cover_every_row(self) -> None:
        self.assertEqual(sink.slice_bounds(4_095, 16, 4096), [(0, 4_095)])
        bounds = sink.slice_bounds(9_991_378, 16, 4096)
        self.assertEqual(len(bounds), 16)
        self.assertEqual(sum(length for _, length in bounds), 9_991_378)
        self.assertEqual(sink.slice_bounds(50_000, 4, 4096), [(0, 12_500), (12_500, 12_500), (25_000, 12_500), (37_500, 12_500)])
        self.assertEqual(sink.slice_bounds(10_000, 4, 4096), [(0, 5000), (5000, 5000)])
        bounds = sink.slice_bounds(56_161, 16, 4096)
        self.assertEqual(len(bounds), 13)
        self.assertEqual(sum(length for _, length in bounds), 56_161)
        self.assertEqual([offset for offset, _ in bounds], [sum(length for _, length in bounds[:i]) for i in range(len(bounds))])

    def test_small_table_goes_to_the_original(self) -> None:
        calls = []
        original = lambda data, uri, **kwargs: calls.append((data, uri, kwargs)) or ["fragment"]
        table = SimpleNamespace(num_rows=10)
        with mock.patch.object(sink, "_get_pool") as get_pool:
            result = sink.parallel_write_fragments(original, table, 8, 4096, dataset_uri="u", mode="append")
        self.assertEqual(result, ["fragment"])
        get_pool.assert_not_called()
        self.assertEqual(calls, [(table, "u", {"mode": "append"})])


@unittest.skipIf(lance is None or pa is None, "lance or pyarrow is not importable")
class WriteTests(unittest.TestCase):
    def setUp(self) -> None:
        import lance.fragment

        sink.uninstall_parallel_lance_sink(lance.fragment)
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    @staticmethod
    def table(rows: int) -> "pa.Table":
        return pa.table(
            {
                "_text_chunk_mapper_12_out": pa.array([f"doc {i} " + "x" * (i % 97) for i in range(rows)], pa.large_string()),
                "source_doc_id": pa.array(range(rows), pa.int64()),
            }
        )

    def write(self, name: str, table: "pa.Table", parallel: bool) -> tuple["lance.LanceDataset", int]:
        uri = os.path.join(self.directory.name, name)
        lance.LanceDataset.commit(uri, lance.LanceOperation.Overwrite(table.schema, []))
        original = lance.fragment.write_fragments
        if parallel:
            fragments = sink.parallel_write_fragments(original, table, 4, 1024, dataset_uri=uri, mode="append")
        else:
            fragments = original(table, uri, mode="append")
        dataset = lance.LanceDataset.commit(uri, lance.LanceOperation.Append(fragments), read_version=1)
        return dataset, len(fragments)

    def test_parallel_write_keeps_rows_and_order(self) -> None:
        table = self.table(20_000)
        serial, serial_fragments = self.write("serial.lance", table, parallel=False)
        parallel, parallel_fragments = self.write("parallel.lance", table, parallel=True)
        self.assertEqual(serial_fragments, 1)
        self.assertEqual(parallel_fragments, 4)
        self.assertEqual(parallel.count_rows(), serial.count_rows())
        self.assertEqual(parallel.schema, serial.schema)
        self.assertEqual(parallel.data_storage_version, serial.data_storage_version)
        self.assertEqual(parallel.to_table(), serial.to_table())
        self.assertEqual(parallel.to_table(), table)

    def test_tables_below_the_minimum_stay_whole(self) -> None:
        table = self.table(2_000)
        _, fragments = self.write("small.lance", table, parallel=True)
        self.assertEqual(fragments, 1)

    def test_hook_passes_through_until_a_table_is_big_enough(self) -> None:
        module = SimpleNamespace(write_fragments=lambda data, uri, *args, **kwargs: ["original"])
        self.addCleanup(sink.uninstall_parallel_lance_sink, module)
        self.assertTrue(sink.install_parallel_lance_sink(module))
        self.assertTrue(sink.install_parallel_lance_sink(module))
        self.assertTrue(getattr(module.write_fragments, sink._HOOK_FLAG, False))
        self.assertEqual(module.write_fragments(self.table(8_000), "uri", mode="append"), ["original"])
        with mock.patch.dict(os.environ, ENVIRONMENT, clear=True):
            self.assertEqual(module.write_fragments(self.table(8_000), "uri", mode="append"), ["original"])
            self.assertEqual(module.write_fragments("not a table", "uri", mode="append"), ["original"])
            self.assertEqual(
                module.write_fragments(self.table(8_000), "uri", mode="append", progress=lambda *args: None),
                ["original"],
            )
            self.assertEqual(module.write_fragments(self.table(8_000), "uri", "positional", mode="append"), ["original"])
            with mock.patch.object(sink, "_get_pool", return_value=None):
                # A table that splits is shipped to a writer pool, which is missing here.
                with self.assertRaises(AttributeError):
                    module.write_fragments(self.table(9_000), "uri", mode="append")
        self.assertTrue(sink.uninstall_parallel_lance_sink(module))
        self.assertEqual(module.write_fragments(self.table(8_000), "uri", mode="append"), ["original"])


def restore_lance_fragment(testcase: unittest.TestCase) -> None:
    """Undo whatever a bootstrap test installs on the real ``lance.fragment`` module."""

    if lance is None:
        return
    fragment = importlib.import_module("lance.fragment")
    testcase.addCleanup(sink.uninstall_parallel_lance_sink, fragment)


class BootstrapTests(unittest.TestCase):
    def test_hook_follows_the_switch(self) -> None:
        restore_lance_fragment(self)
        with mock.patch.dict(_POST_IMPORT_HOOKS, {}, clear=True):
            for environment in (clean_environment(), clean_environment(**ENVIRONMENT)):
                with self.subTest(workers=environment.get(sink.ENV_LANCE_SINK_WORKERS)), mock.patch.dict(os.environ, environment, clear=True):
                    hook = install_parallel_lance_sink_hook()
                    self.assertEqual(
                        None if hook is None else hook.module_name,
                        environment.get(sink.ENV_LANCE_SINK_WORKERS) and sink.TARGET_MODULE,
                    )
                    if hook is not None:
                        hook.uninstall()

    def test_bootstrap_registers_the_hook_next_to_the_others(self) -> None:
        restore_lance_fragment(self)
        with mock.patch.dict(_POST_IMPORT_HOOKS, {}, clear=True), mock.patch.dict(os.environ, clean_environment(**ENVIRONMENT), clear=True):
            bootstrap_from_environment()
            self.addCleanup(lambda: [hook.uninstall() for hook in list(_POST_IMPORT_HOOKS.values())])
            if sink.TARGET_MODULE in _POST_IMPORT_HOOKS:
                # Not imported yet in this process: the pending hook patches it on import.
                _POST_IMPORT_HOOKS[sink.TARGET_MODULE].uninstall()
            else:
                import lance.fragment

                self.assertTrue(getattr(lance.fragment.write_fragments, sink._HOOK_FLAG, False))


if __name__ == "__main__":
    unittest.main()
