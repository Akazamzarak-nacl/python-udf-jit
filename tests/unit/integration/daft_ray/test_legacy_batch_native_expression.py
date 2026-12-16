"""Real-Daft tests: legacy ``@daft.udf`` batch passthroughs are lowered to native expressions.

Daft 0.7.2's ``@daft.udf`` builds its expression in ``UDF.__call__`` instead of
``Func.__call__``. These tests use the local runner only (no Ray) and are skipped
when Daft is not importable.
"""
from __future__ import annotations

import contextlib
import functools
import io
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

try:
    import daft
    from daft import col
    from daft.dataframe.dataframe import DataFrame
    from daft.udf.udf_v2 import Func
except Exception:  # pragma: no cover - environment without Daft
    daft = None
    col = None
    DataFrame = None
    Func = None

from python_udf_jit.integration.daft_ray.columnar import (
    reset_columnar_counters_for_testing,
    snapshot_columnar_counters,
)
from python_udf_jit.integration.daft_ray.control import (
    HookStatus,
    _legacy_udf_class,
    install_default_daft_hooks,
    uninstall_daft_control_hooks,
)
from python_udf_jit.integration.daft_ray.typed_loop_worker import (
    resolve_typed_loop_callable,
)


ROOT = Path(__file__).resolve().parents[4]
MANIFEST = ROOT / "config" / "scalar-piercing-manifest.json"
_WS_RE = re.compile(r"\s+")
_HTML_RE = re.compile(r"<[^>]+>")
WORDY_CALLS = {"n": 0}


def whitespace_text(value: str) -> str:
    return _WS_RE.sub(" ", value).strip()


def html_text(value: str) -> str:
    return _HTML_RE.sub(" ", value)


_OFFICIAL_STYLE_MEMBERS = frozenset({"\t", " ", "\u00a0", "\u200b", "\u3000"})


@functools.lru_cache(maxsize=1)
def _official_style_members() -> frozenset[str]:
    return frozenset(_OFFICIAL_STYLE_MEMBERS)


def official_whitespace_text(value: str) -> str:
    """The shape of Data-Juicer's whitespace_normalization_mapper (a join_translate plan)."""
    text = value.strip()
    spaces = _official_style_members()
    return "".join(char if char not in spaces else " " for char in text)


def wordy(value: str) -> bool:
    WORDY_CALLS["n"] += 1
    return len(value.split()) >= 1


def batch_passthrough(fn, **options):
    @daft.udf(return_dtype=daft.DataType.string(), **options)
    def udf(s):
        vals = s.to_pylist() if hasattr(s, "to_pylist") else list(s)
        if not vals:
            return []
        return [fn(v) if v is not None else None for v in vals]

    return udf


def batch_with_extra_step(fn):
    @daft.udf(return_dtype=daft.DataType.string())
    def udf(s):
        vals = s.to_pylist() if hasattr(s, "to_pylist") else list(s)
        if not vals:
            return []
        return [fn(v).lower() if v is not None else None for v in vals]

    return udf


@daft.func(return_dtype=daft.DataType.string())
def row_whitespace(s: str) -> str:
    return whitespace_text(s)


@daft.func(return_dtype=daft.DataType.bool())
def row_wordy(s: str) -> bool:
    return wordy(s)


@unittest.skipUnless(daft is not None, "Daft is not importable")
class LegacyBatchNativeExpressionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.diag_dir = tempfile.mkdtemp(prefix="udfjit-legacy-batch-")
        cls.env = mock.patch.dict(
            os.environ,
            {
                "UDFJIT_MODE": "auto",
                "UDFJIT_COLUMNAR": "native-expr",
                "UDFJIT_MANIFEST_PATH": str(MANIFEST),
                "UDFJIT_COLUMNAR_DIAGNOSTIC_DIR": cls.diag_dir,
                "UDFJIT_DIAGNOSTICS": "off",
            },
            clear=False,
        )
        cls.env.start()
        cls.result = install_default_daft_hooks(daft)
        if cls.result.status not in {HookStatus.INSTALLED, HookStatus.ALREADY_INSTALLED}:
            raise unittest.SkipTest(f"hooks not installed: {cls.result.reason}")

    @classmethod
    def tearDownClass(cls):
        uninstall_daft_control_hooks(Func, DataFrame)
        cls.env.stop()

    def setUp(self):
        reset_columnar_counters_for_testing()
        WORDY_CALLS["n"] = 0

    def counters(self):
        return snapshot_columnar_counters()

    def explain(self, plan):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            plan.explain(True)
        return buffer.getvalue()

    def test_batch_passthrough_is_resolved_as_elementwise(self):
        resolved = resolve_typed_loop_callable(
            batch_passthrough(whitespace_text).inner
        )
        self.assertTrue(resolved.batch_elementwise)
        self.assertIs(resolved.function, whitespace_text)

    def test_batch_passthrough_is_replaced_by_a_native_expression(self):
        rows = ["  a  b ", "c\t\td\n", "  e  "]
        df = daft.from_pydict({"text": rows})
        plan = df.with_column("norm", batch_passthrough(whitespace_text)(col("text")))
        text = self.explain(plan)
        self.assertIn("regexp_replace(", text)
        self.assertIn("lstrip(", text)
        self.assertNotIn("UDF", text)
        self.assertEqual(
            plan.to_pydict()["norm"],
            [whitespace_text(row) for row in rows],
        )
        self.assertEqual(self.counters()["native_expression_whitespace_plans"], 1)
        self.assertEqual(self.counters()["native_expression_regex_plans"], 0)

    def test_batch_passthrough_replaces_a_regex_plan(self):
        rows = ["a<br>b", "plain", "<i>x</i>"]
        plan = daft.from_pydict({"text": rows}).with_column(
            "norm", batch_passthrough(html_text)(col("text"))
        )
        self.assertNotIn("UDF", self.explain(plan))
        self.assertEqual(plan.to_pydict()["norm"], ["a b", "plain", " x "])
        self.assertEqual(self.counters()["native_expression_regex_plans"], 1)

    def test_batch_passthrough_lowers_an_enabled_join_translate_plan(self):
        rows = ["  a\u00a0b\u200b ", "c\t\td", None]
        with mock.patch.dict(
            "os.environ", {"UDFJIT_JOIN_TRANSLATE_LOWERING": "1"}, clear=False
        ):
            plan = daft.from_pydict({"text": rows}).with_column(
                "norm", batch_passthrough(official_whitespace_text)(col("text"))
            )

        # The class environment records diagnostics, so the plan counter for
        # this kind must exist; otherwise the lowering would be dropped.
        self.assertNotIn("UDF", self.explain(plan))
        self.assertEqual(
            plan.to_pydict()["norm"],
            [official_whitespace_text(row) if row is not None else None for row in rows],
        )
        self.assertEqual(
            self.counters()["native_expression_join_translate_plans"], 1
        )

    def test_join_translate_plan_stays_off_without_its_switch(self):
        plan = daft.from_pydict({"text": ["  a b "]}).with_column(
            "norm", batch_passthrough(official_whitespace_text)(col("text"))
        )
        self.assertIn("UDF", self.explain(plan))
        self.assertEqual(
            self.counters()["native_expression_join_translate_plans"], 0
        )

    def test_batch_passthrough_keeps_none_values(self):
        plan = daft.from_pydict({"text": ["  a  b ", None, "  e  "]}).with_column(
            "norm", batch_passthrough(whitespace_text)(col("text"))
        )
        self.assertEqual(plan.to_pydict()["norm"], ["a b", None, "e"])

    def test_batch_udf_with_extra_logic_is_left_untouched(self):
        plan = daft.from_pydict({"text": ["  A  b "]}).with_column(
            "norm", batch_with_extra_step(whitespace_text)(col("text"))
        )
        self.assertIn("UDF", self.explain(plan))
        self.assertEqual(plan.to_pydict()["norm"], ["a b"])
        self.assertEqual(self.counters()["native_expression_whitespace_plans"], 0)

    def test_row_level_lowering_still_adds_the_null_guard(self):
        plan = daft.from_pydict({"text": ["  a  b "]}).with_column(
            "norm", row_whitespace(col("text"))
        )
        text = self.explain(plan)
        self.assertIn("regexp_replace(", text)
        self.assertIn("python_udf_jit.integration.daft_ray.control.whitespace_text", text)
        self.assertEqual(plan.to_pydict()["norm"], ["a b"])

    def test_materialized_dataframe_does_not_rebuild_its_lineage(self):
        rows = ["  a  b ", "c\t\td\n", "  e  "]
        plan = (
            daft.from_pydict({"text": rows})
            .with_column("norm", row_whitespace(col("text")))
            .with_column("keep", row_wordy(col("text")))
        )
        plan.collect()
        self.assertEqual(WORDY_CALLS["n"], len(rows))
        plan.select(col("norm"), col("keep")).union_all(
            plan.select(col("norm"), col("keep"))
        ).collect()
        self.assertEqual(self.counters()["native_expression_fallback_rebuilds"], 0)
        self.assertEqual(WORDY_CALLS["n"], len(rows))

    def test_uninstall_restores_the_legacy_entry_point(self):
        legacy_class = _legacy_udf_class(daft)
        self.assertIsNotNone(legacy_class)
        hooked = legacy_class.__call__
        self.assertTrue(getattr(hooked, "__python_udf_jit_u2_hook__", False))
        uninstall_daft_control_hooks(Func, DataFrame)
        self.assertFalse(
            getattr(legacy_class.__call__, "__python_udf_jit_u2_hook__", False)
        )
        result = install_default_daft_hooks(daft)
        self.assertEqual(result.status, HookStatus.INSTALLED)


if __name__ == "__main__":
    unittest.main()
