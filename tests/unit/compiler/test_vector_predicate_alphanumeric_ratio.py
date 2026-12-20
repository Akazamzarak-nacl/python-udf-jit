"""Unit tests for capturing the exact alphanumeric-ratio predicate shape.

No Daft is required: these tests exercise the AST capture only.
"""
from __future__ import annotations

import unittest

from python_udf_jit.compiler.typed_frontend import TypedCaptureError
from python_udf_jit.compiler.vector_predicate import (
    VectorPredicateCaptureError,
    capture_alphanumeric_ratio_predicate,
)
from python_udf_jit.integration.daft_ray.typed_loop_worker import (
    resolve_typed_loop_callable,
)


def alphanumeric_ok(text: str, *, min_ratio: float) -> bool:
    if not text:
        return False
    alphanumeric = sum(1 for character in text if character.isalnum())
    return (alphanumeric / len(text)) >= min_ratio


def make_filter(*, min_ratio: float):
    def _filter(text: str) -> bool:
        return alphanumeric_ok(text, min_ratio=min_ratio)

    return _filter


def isalpha_variant(text: str, *, min_ratio: float) -> bool:
    if not text:
        return False
    alphabetic = sum(1 for character in text if character.isalpha())
    return (alphabetic / len(text)) >= min_ratio


def strict_variant(text: str, *, min_ratio: float) -> bool:
    if not text:
        return False
    alphanumeric = sum(1 for character in text if character.isalnum())
    return (alphanumeric / len(text)) > min_ratio


def other_denominator(text: str, *, min_ratio: float, other: str = "") -> bool:
    if not text:
        return False
    alphanumeric = sum(1 for character in text if character.isalnum())
    return (alphanumeric / len(other)) >= min_ratio


def extra_condition(text: str, *, min_ratio: float) -> bool:
    if not text:
        return False
    alphanumeric = sum(1 for character in text if character.isalnum() and character in text)
    return (alphanumeric / len(text)) >= min_ratio


def no_empty_guard(text: str, *, min_ratio: float) -> bool:
    alphanumeric = sum(1 for character in text if character.isalnum())
    return (alphanumeric / len(text)) >= min_ratio


def capture(function, **bound):
    """Capture as the control layer does: the resolved scalar function and its bound arguments."""
    resolved = resolve_typed_loop_callable(function)
    return capture_alphanumeric_ratio_predicate(
        resolved.function,
        bound_arguments=dict(resolved.bound_arguments, **bound),
    )


class AlphanumericRatioCaptureTest(unittest.TestCase):
    def test_exact_shape_is_captured_through_the_pipeline_closure(self):
        plan = capture(make_filter(min_ratio=0.2))

        self.assertEqual("alphanumeric_ratio", plan.kind)
        self.assertEqual("bool", plan.output_type)
        self.assertEqual(0.2, plan.min_ratio)
        self.assertEqual(r"[\p{L}\p{N}]", plan.arrow_pattern)
        self.assertTrue(plan.matches())

    def test_integer_ratio_is_accepted_as_a_float(self):
        plan = capture(alphanumeric_ok, min_ratio=1)

        self.assertEqual(1.0, plan.min_ratio)
        self.assertIsInstance(plan.min_ratio, float)

    def test_shadowed_builtins_invalidate_the_proof(self):
        function = make_filter(min_ratio=0.2)
        # The captured function is ``alphanumeric_ok`` in this module; its globals
        # are this module's globals, which do not bind ``sum`` or ``len``.
        plan = capture(function)
        self.assertTrue(plan.matches())
        globals()["sum"] = lambda value: 1
        try:
            self.assertFalse(plan.matches())
        finally:
            del globals()["sum"]

    def test_modified_shapes_are_rejected(self):
        cases = {
            "isalpha": isalpha_variant,
            "strict": strict_variant,
            "other_denominator": other_denominator,
            "extra_condition": extra_condition,
        }
        for label, function in cases.items():
            with self.subTest(shape=label):
                with self.assertRaises(VectorPredicateCaptureError):
                    capture(function, min_ratio=0.2)

    def test_empty_guard_must_return_false_for_falsy_input(self):
        with self.assertRaisesRegex(
            VectorPredicateCaptureError, "alphanumeric_ratio_shape_unsupported"
        ):
            capture(no_empty_guard, min_ratio=0.2)

    def test_functions_without_source_are_rejected(self):
        namespace: dict[str, object] = {"__builtins__": __builtins__}
        exec(
            "def shaped(text, *, min_ratio):\n"
            "    if not text:\n"
            "        return False\n"
            "    alphanumeric = sum(1 for character in text if character.isalnum())\n"
            "    return (alphanumeric / len(text)) >= min_ratio\n",
            namespace,
        )
        with self.assertRaises((VectorPredicateCaptureError, TypedCaptureError)):
            capture(namespace["shaped"], min_ratio=0.2)

    def test_ratio_must_be_a_number(self):
        with self.assertRaisesRegex(
            VectorPredicateCaptureError,
            "alphanumeric_ratio_bound_argument_unsupported",
        ):
            capture(alphanumeric_ok, min_ratio="0.2")
        with self.assertRaises(VectorPredicateCaptureError):
            capture(alphanumeric_ok, min_ratio=True)


if __name__ == "__main__":
    unittest.main()
