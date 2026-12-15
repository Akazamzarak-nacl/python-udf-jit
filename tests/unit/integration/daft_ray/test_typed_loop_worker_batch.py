"""Unit tests for recognizing exact per-element batch passthrough wrappers.

These wrappers are what Daft 0.7.2 pipelines build around scalar functions
when a mapper runs as a legacy ``@daft.udf`` (for example with actor-pool
concurrency). No Daft import is required.
"""
from __future__ import annotations

import re
import unittest

from python_udf_jit.integration.daft_ray.typed_loop_worker import (
    TypedCaptureError,
    _unwrap_batch_elementwise,
    resolve_typed_loop_callable,
)


_WS_RE = re.compile(r"\s+")


def whitespace_text(value: str) -> str:
    return _WS_RE.sub(" ", value).strip()


def batch_passthrough(fn):
    def udf(s):
        vals = s.to_pylist() if hasattr(s, "to_pylist") else list(s)
        if not vals:
            return []
        return [fn(v) if v is not None else None for v in vals]

    return udf


def batch_with_extra_step(fn):
    def udf(s):
        vals = s.to_pylist() if hasattr(s, "to_pylist") else list(s)
        if not vals:
            return []
        return [fn(v).lower() if v is not None else None for v in vals]

    return udf


def batch_skipping_none(fn):
    def udf(s):
        vals = s.to_pylist() if hasattr(s, "to_pylist") else list(s)
        if not vals:
            return []
        return [fn(v) for v in vals if v is not None]

    return udf


def batch_reordering(fn):
    def udf(s):
        vals = s.to_pylist() if hasattr(s, "to_pylist") else list(s)
        if not vals:
            return []
        return [fn(v) if v is not None else None for v in reversed(vals)]

    return udf


def batch_non_callable_global(fn):
    class Callable:
        def __call__(self, value):
            return fn(value)

    callee = Callable()

    def udf(s):
        vals = s.to_pylist() if hasattr(s, "to_pylist") else list(s)
        if not vals:
            return []
        return [callee(v) if v is not None else None for v in vals]

    return udf


class BatchElementwiseUnwrapTest(unittest.TestCase):
    def test_exact_passthrough_resolves_to_the_scalar_function(self):
        resolved = resolve_typed_loop_callable(
            batch_passthrough(whitespace_text)
        )
        self.assertTrue(resolved.batch_elementwise)
        self.assertIs(resolved.function, whitespace_text)
        self.assertEqual(resolved.wrapper_depth, 1)
        self.assertEqual(dict(resolved.bound_arguments), {})

    def test_passthrough_through_a_thin_row_wrapper(self):
        def row_wrapper(value):
            return whitespace_text(value)

        resolved = resolve_typed_loop_callable(
            batch_passthrough(row_wrapper)
        )
        self.assertTrue(resolved.batch_elementwise)
        self.assertIs(resolved.function, whitespace_text)
        self.assertEqual(resolved.wrapper_depth, 2)

    def test_extra_transformation_is_not_a_passthrough(self):
        self.assertIsNone(_unwrap_batch_elementwise(batch_with_extra_step(whitespace_text)))
        resolved = resolve_typed_loop_callable(
            batch_with_extra_step(whitespace_text)
        )
        self.assertFalse(resolved.batch_elementwise)

    def test_dropping_none_rows_is_not_a_passthrough(self):
        self.assertIsNone(_unwrap_batch_elementwise(batch_skipping_none(whitespace_text)))

    def test_reordering_is_not_a_passthrough(self):
        self.assertIsNone(_unwrap_batch_elementwise(batch_reordering(whitespace_text)))

    def test_non_function_callee_is_not_a_passthrough(self):
        self.assertIsNone(
            _unwrap_batch_elementwise(batch_non_callable_global(whitespace_text))
        )

    def test_scalar_function_itself_is_not_marked_as_batch(self):
        resolved = resolve_typed_loop_callable(whitespace_text)
        self.assertFalse(resolved.batch_elementwise)

    def test_nested_batch_wrappers_are_rejected(self):
        with self.assertRaises(TypedCaptureError):
            resolve_typed_loop_callable(
                batch_passthrough(batch_passthrough(whitespace_text))
            )

    def test_wrapper_guard_matches_the_resolved_wrapper(self):
        resolved = resolve_typed_loop_callable(
            batch_passthrough(whitespace_text)
        )
        self.assertTrue(resolved.wrapper_guard.matches())

    def test_resolutions_of_distinct_wrappers_have_distinct_guards(self):
        first = resolve_typed_loop_callable(batch_passthrough(whitespace_text))
        second = resolve_typed_loop_callable(batch_passthrough(whitespace_text))
        self.assertEqual(first.wrapper_guard.matches(), True)
        self.assertEqual(second.wrapper_guard.matches(), True)
        self.assertIsNot(first.wrapper_guard, second.wrapper_guard)


if __name__ == "__main__":
    unittest.main()
