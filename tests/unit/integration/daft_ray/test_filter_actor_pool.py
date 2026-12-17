"""Row-level filters in a process actor pool, and their bootstrap hook.

The execution test uses the local Daft runner (no Ray) and is skipped when Daft is
not importable. The switch, installation and bootstrap tests need neither.
"""
from __future__ import annotations

import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

try:
    import daft
except Exception:  # pragma: no cover - environment without Daft
    daft = None

from python_udf_jit.bootstrap import (
    _POST_IMPORT_HOOKS,
    bootstrap_from_environment,
    install_filter_actor_pool_hook,
)
from python_udf_jit.integration.daft_ray.columnar import (
    reset_columnar_counters_for_testing,
    snapshot_columnar_counters,
)
from python_udf_jit.integration.daft_ray.filter_actor_pool import (
    DEFAULT_POOL_SIZE,
    ENV_FILTER_ACTOR_POOL,
    ENV_FILTER_ACTOR_POOL_SIZE,
    TARGET_FUNCTION,
    TARGET_MODULE,
    filter_actor_pool_requested,
    filter_actor_pool_size,
    install_filter_actor_pool,
    make_batch_filter_udf,
    natively_lowerable_filter,
)


def has_letter_a(text: str) -> bool:
    return text is not None and "a" in text


def length_ok(text: str, *, min_len: int = 5, max_len: int = 100000) -> bool:
    n = len(text)
    return min_len <= n <= max_len


def pipeline_length_filter(text: str) -> bool:
    """The shape ``make_text_length_filter`` builds: a closure around a helper."""
    return length_ok(text, min_len=5, max_len=100000)


def pipeline_ratio_filter(text: str) -> bool:
    return sum(character.isalnum() for character in text) >= 3


@unittest.skipIf(daft is None, "Daft is not importable")
class BatchFilterUdfTest(unittest.TestCase):
    def test_keeps_the_same_rows_as_the_row_level_function(self):
        rows = ["alpha", "Beta", None, "gamma a", "", "no letter"]
        frame = daft.from_pydict({"text": rows, "id": list(range(len(rows)))})

        @daft.func(return_dtype=daft.DataType.bool())
        def row_filter(text: str) -> bool:
            return has_letter_a(text)

        row_level = frame.where(row_filter(daft.col("text"))).to_pydict()["id"]
        pooled = frame.where(
            make_batch_filter_udf(has_letter_a, pool_size=2)(daft.col("text"))
        ).to_pydict()["id"]

        # "alpha", "Beta" and "gamma a" contain an "a"; the null, the empty text and
        # "no letter" are dropped
        self.assertEqual([0, 1, 3], row_level)
        self.assertEqual(row_level, pooled)

    def test_records_one_diagnostic_counter_per_built_filter(self):
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.dict(
                "os.environ",
                {"UDFJIT_COLUMNAR_DIAGNOSTIC_DIR": directory},
                clear=False,
            ):
                reset_columnar_counters_for_testing()
                make_batch_filter_udf(has_letter_a, pool_size=2)
                make_batch_filter_udf(has_letter_a, pool_size=2)

                self.assertEqual(
                    2, snapshot_columnar_counters()["filter_actor_pool_udfs"]
                )


class FilterActorPoolSwitchTest(unittest.TestCase):
    def tearDown(self):
        hook = _POST_IMPORT_HOOKS.get(TARGET_MODULE)
        if hook is not None:
            hook.uninstall()

    def test_requires_the_switch_and_auto_mode(self):
        cases = (
            ("auto", "1", True),
            ("off", "1", False),
            ("observe", "1", False),
            ("auto", "0", False),
        )
        for mode, switch, expected in cases:
            with mock.patch.dict(
                "os.environ",
                {ENV_FILTER_ACTOR_POOL: switch, "UDFJIT_MODE": mode},
                clear=False,
            ):
                self.assertEqual(expected, filter_actor_pool_requested(), (mode, switch))

    def test_pool_size_defaults_to_five_and_ignores_invalid_values(self):
        with mock.patch.dict("os.environ", {}, clear=False):
            for raw, expected in (("", DEFAULT_POOL_SIZE), ("3", 3), ("0", DEFAULT_POOL_SIZE), ("many", DEFAULT_POOL_SIZE)):
                os.environ[ENV_FILTER_ACTOR_POOL_SIZE] = raw
                self.assertEqual(expected, filter_actor_pool_size(), raw)

    def test_install_replaces_only_the_filter_factory(self):
        module = SimpleNamespace(
            **{TARGET_FUNCTION: lambda fn, use_process=False: "row-level"},
            other="kept",
        )

        self.assertTrue(install_filter_actor_pool(module))

        self.assertTrue(callable(getattr(module, TARGET_FUNCTION)))
        self.assertEqual("kept", module.other)

    def test_module_without_the_filter_factory_is_left_untouched(self):
        module = SimpleNamespace(other="kept")

        self.assertFalse(install_filter_actor_pool(module))
        self.assertEqual(["other"], list(vars(module)))

    def test_natively_lowerable_filters_keep_the_pipeline_factory(self):
        environment = {ENV_FILTER_ACTOR_POOL: "1", "UDFJIT_COLUMNAR": "native-expr"}
        with mock.patch.dict("os.environ", environment, clear=False):
            self.assertTrue(natively_lowerable_filter(pipeline_length_filter))
            self.assertFalse(natively_lowerable_filter(pipeline_ratio_filter))

            module = SimpleNamespace(
                **{TARGET_FUNCTION: lambda fn, use_process=False: "row-level"}
            )
            self.assertTrue(install_filter_actor_pool(module))

            factory = getattr(module, TARGET_FUNCTION)
            self.assertEqual("row-level", factory(pipeline_length_filter))

    def test_no_filter_is_left_row_level_without_native_expressions(self):
        with mock.patch.dict("os.environ", {}, clear=False):
            os.environ.pop("UDFJIT_COLUMNAR", None)

            self.assertFalse(natively_lowerable_filter(pipeline_length_filter))

    def test_bootstrap_registers_the_hook_only_in_auto_mode(self):
        for mode, expected in (("auto", True), ("observe", False)):
            with mock.patch.dict(
                "os.environ",
                {ENV_FILTER_ACTOR_POOL: "1", "UDFJIT_MODE": mode},
                clear=False,
            ):
                hook = install_filter_actor_pool_hook()

            self.assertEqual(expected, hook is not None, mode)
            self.assertEqual(expected, TARGET_MODULE in _POST_IMPORT_HOOKS, mode)
            if hook is not None:
                hook.uninstall()

        with mock.patch.dict(
            "os.environ",
            {ENV_FILTER_ACTOR_POOL: "1", "UDFJIT_MODE": "off"},
            clear=False,
        ):
            self.assertIsNone(bootstrap_from_environment())
        self.assertNotIn(TARGET_MODULE, _POST_IMPORT_HOOKS)


if __name__ == "__main__":
    unittest.main()
