"""Real-Daft tests: the alphanumeric-ratio predicate and the email regex are lowered
to native expressions when their switches are on, and the results equal Python.

Local runner only (no Ray). Skipped when Daft is not importable.
"""
from __future__ import annotations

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
    install_default_daft_hooks,
    uninstall_daft_control_hooks,
)

ROOT = Path(__file__).resolve().parents[4]
MANIFEST = ROOT / "config" / "scalar-piercing-manifest.json"

ROWS = [
    "abc 123",
    "aaaa!",
    "",
    None,
    "a" * 5 + "!" * 5,
    "中文 abc",
    "ab!",
    "²³①Ⓐx",
    "\u2153\u2154",
    "a.b+c@d-e.co.uk",
]
EMAIL_RE = re.compile(r"[\w.+-]+@[\w.-]+\.\w+")


def alphanumeric_ok(text: str, *, min_ratio: float) -> bool:
    """The shape of the pipeline's alphanumeric-ratio predicate."""
    if not text:
        return False
    alphanumeric = sum(1 for character in text if character.isalnum())
    return (alphanumeric / len(text)) >= min_ratio


def expected_flags(min_ratio: float) -> list[bool]:
    return [
        False if not text else (sum(c.isalnum() for c in text) / len(text)) >= min_ratio
        for text in ROWS
    ]


def alphanumeric_filter(*, min_ratio: float):
    @daft.func(return_dtype=daft.DataType.bool(), use_process=True)
    def row_filter(text: str) -> bool:
        return alphanumeric_ok(text, min_ratio=min_ratio)

    return row_filter


def remove_email_text(text: str) -> str:
    """The shape of the pipeline's email mapper."""
    return EMAIL_RE.sub("", text)


def email_mapper():
    @daft.func(return_dtype=daft.DataType.string())
    def row_mapper(text: str) -> str:
        return remove_email_text(text)

    return row_mapper


@unittest.skipUnless(daft is not None, "Daft is not importable")
class AlphanumericRatioLoweringTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.diag_dir = tempfile.mkdtemp(prefix="udfjit-alnum-")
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

    def explain(self, plan):
        import contextlib
        import io

        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            plan.explain(True)
        return buffer.getvalue()

    def test_ratio_filter_is_lowered_and_matches_python(self):
        frame = daft.from_pydict({"text": ROWS, "id": list(range(len(ROWS)))})

        with mock.patch.dict(
            os.environ, {"UDFJIT_ALPHANUMERIC_RATIO_LOWERING": "1"}, clear=False
        ):
            for min_ratio in (0.2, 0.5, 1.0):
                kept = frame.where(alphanumeric_filter(min_ratio=min_ratio)(col("text"))).to_pydict()["id"]
                self.assertEqual(
                    [i for i, flag in enumerate(expected_flags(min_ratio)) if flag],
                    kept,
                    min_ratio,
                )
            plan = frame.with_column("flag", alphanumeric_filter(min_ratio=0.2)(col("text")))
        text = self.explain(plan)
        self.assertIn("regexp_count", text)
        self.assertIn("fill_null", text)
        self.assertEqual(4, snapshot_columnar_counters()["native_expression_alphanumeric_ratio_plans"])
        self.assertEqual(0, snapshot_columnar_counters()["native_expression_fallback_rebuilds"])

    def test_flag_column_is_false_for_empty_and_null_text(self):
        frame = daft.from_pydict({"text": ROWS})

        with mock.patch.dict(
            os.environ, {"UDFJIT_ALPHANUMERIC_RATIO_LOWERING": "1"}, clear=False
        ):
            flags = frame.with_column("flag", alphanumeric_filter(min_ratio=0.0)(col("text"))).to_pydict()["flag"]

        self.assertEqual(expected_flags(0.0), flags)
        self.assertIs(False, flags[2])  # empty text
        self.assertIs(False, flags[3])  # null text

    def test_ratio_filter_stays_a_udf_when_its_switch_is_off(self):
        frame = daft.from_pydict({"text": ROWS})

        with mock.patch.dict(os.environ, {"UDFJIT_ALPHANUMERIC_RATIO_LOWERING": "0"}, clear=False):
            plan = frame.with_column("flag", alphanumeric_filter(min_ratio=0.2)(col("text")))
        self.assertEqual(0, snapshot_columnar_counters()["native_expression_alphanumeric_ratio_plans"])
        self.assertIn("udf", self.explain(plan).lower())
        self.assertEqual(expected_flags(0.2), plan.to_pydict()["flag"])


@unittest.skipUnless(daft is not None, "Daft is not importable")
class EmailRegexLoweringTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.diag_dir = tempfile.mkdtemp(prefix="udfjit-email-")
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

    def test_email_removal_is_lowered_and_matches_python(self):
        rows = [
            "mail a.b+c@d-e.co.uk end",
            "x@y.z",
            "中文@测试.中国",
            "a@b",
            "_@a.b",
            "²@x.y",
            "nothing here",
            "a..b@c.de",
            "",
        ]
        frame = daft.from_pydict({"text": rows})

        with mock.patch.dict(os.environ, {"UDFJIT_EMAIL_LOWERING": "1"}, clear=False):
            plan = frame.with_column("out", email_mapper()(col("text")))

        result = plan.to_pydict()["out"]
        self.assertEqual([EMAIL_RE.sub("", text) for text in rows], result)
        self.assertEqual(1, snapshot_columnar_counters()["native_expression_regex_plans"])

    def test_null_text_keeps_the_python_error(self):
        frame = daft.from_pydict({"text": ["a@b.co", None]})

        with mock.patch.dict(os.environ, {"UDFJIT_EMAIL_LOWERING": "1"}, clear=False):
            with self.assertRaisesRegex(Exception, "NoneType"):
                frame.with_column("out", email_mapper()(col("text"))).collect()

    def test_email_removal_stays_a_udf_when_its_switch_is_off(self):
        frame = daft.from_pydict({"text": ["a@b.co"]})

        with mock.patch.dict(os.environ, {"UDFJIT_EMAIL_LOWERING": "0"}, clear=False):
            plan = frame.with_column("out", email_mapper()(col("text")))

        self.assertEqual(0, snapshot_columnar_counters()["native_expression_regex_plans"])
        self.assertEqual([""], plan.to_pydict()["out"])


if __name__ == "__main__":
    unittest.main()
