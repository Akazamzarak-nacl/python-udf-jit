"""Run the Python filters of a Daft-on-Ray pipeline in a process actor pool.

Daft 0.7.2 starts a fresh Python process (``daft.execution.udf_worker``) for every task
of a UDF created with ``use_process=True``; a plain row-level ``@daft.func`` runs inside
the worker process that executes the task. The FineWeb text pipeline builds its two
model-backed filters, language identification (fastText) and perplexity (KenLM), with
``use_process=True``, so every partition runs in a new process that imports the libraries
and loads the models again. On the FineWeb text pipeline that was the largest part of
the cleaning and filtering segment. ``runner.pipeline_builder`` builds every filter with
``_make_filter_udf``, a row-level function around the filter callable.

With ``UDFJIT_FILTER_ACTOR_POOL=1`` the environment bootstrap replaces that factory in
memory: a filter becomes a batch ``@daft.udf`` with ``use_process=True`` and a pool of
``UDFJIT_FILTER_ACTOR_POOL_SIZE`` actors (default 5) that stay alive for the stage, so
each actor loads its models once. Every row is passed to the filter exactly as before,
so ``where`` keeps the same rows. No file of the pipeline repository is modified.

A filter that the capture layer can lower to a native expression (with
``UDFJIT_COLUMNAR`` set), such as the text length filter, is left in its row-level form
so that lowering still happens; only the remaining filters join an actor pool.

The actors of the filter pools add to the actors of the mapper pools. Daft fails with
``UDF actors failed to start within 120 seconds`` when the total exceeds the cluster's
CPU budget, so lower ``UDFJIT_FILTER_ACTOR_POOL_SIZE`` when many mapper pools remain.
With every native-expression replacement enabled, the FineWeb text pipeline keeps two
mapper pools (10 actors) and fits four filter pools of 5 (30 actors in total) on 42 CPUs.

The switch follows ``UDFJIT_MODE`` and only takes effect in ``auto`` mode. The pipeline
keeps filters row-level because its authors saw ``where(actor_udf)`` hang when the
filter is the first actor stage of a plan in Daft 0.7.2 (see the docstring of
``_make_filter_udf``). This replacement was only verified with mapper actor pools
preceding the filters, as the FineWeb text pipeline has.
"""
from __future__ import annotations

import os
from types import ModuleType
from typing import Any

ENV_FILTER_ACTOR_POOL = "UDFJIT_FILTER_ACTOR_POOL"
ENV_FILTER_ACTOR_POOL_SIZE = "UDFJIT_FILTER_ACTOR_POOL_SIZE"
ENV_FILTER_ACTOR_POOL_CPUS = "UDFJIT_FILTER_ACTOR_POOL_CPUS"
MODE_VARIABLE = "UDFJIT_MODE"
TARGET_MODULE = "runner.pipeline_builder"
TARGET_FUNCTION = "_make_filter_udf"
DEFAULT_POOL_SIZE = 5


def filter_actor_pool_requested() -> bool:
    """``True`` when the switch is set and ``UDFJIT_MODE`` allows execution changes."""

    return (
        os.environ.get(ENV_FILTER_ACTOR_POOL, "0") == "1"
        and os.environ.get(MODE_VARIABLE, "off") == "auto"
    )


def filter_actor_pool_size() -> int:
    raw = os.environ.get(ENV_FILTER_ACTOR_POOL_SIZE, "").strip()
    if raw.isdigit() and int(raw) > 0:
        return int(raw)
    return DEFAULT_POOL_SIZE


def filter_actor_pool_cpus() -> float | None:
    """CPU reservation per actor, or ``None`` for Daft's default (one CPU per actor).

    The actors of the filter pools and of the mapper pools must fit into the
    cluster's CPU budget. A pool of 168 actors that should share 63 CPUs uses
    ``0.375``; the actors then stay 168-way parallel while occupying 63 CPUs.
    """

    raw = os.environ.get(ENV_FILTER_ACTOR_POOL_CPUS, "").strip()
    try:
        value = float(raw)
    except ValueError:
        return None
    return value if value > 0 else None


def make_batch_filter_udf(
    fn,
    *,
    pool_size: int = DEFAULT_POOL_SIZE,
    pool_cpus: float | None = None,
) -> Any:
    """Wrap a per-row predicate ``fn(text) -> bool`` as a batch UDF with an actor pool.

    Every element is passed to ``fn`` unchanged and in order, nulls included: the
    row-level function Daft builds for ``@daft.func`` also calls ``fn`` for a null
    input, so both forms return or raise the same way for every row.
    """

    import daft

    options: dict[str, Any] = {
        "return_dtype": daft.DataType.bool(),
        "use_process": True,
        "concurrency": pool_size,
    }
    if pool_cpus is not None:
        options["num_cpus"] = pool_cpus

    @daft.udf(**options)
    def udf(series):
        values = series.to_pylist() if hasattr(series, "to_pylist") else list(series)
        if not values:
            return []
        return [fn(value) for value in values]

    if os.environ.get("UDFJIT_COLUMNAR_DIAGNOSTIC_DIR", "").strip():
        from python_udf_jit.integration.daft_ray.columnar import (
            record_filter_actor_pool_udf,
        )

        record_filter_actor_pool_udf()
    return udf


def natively_lowerable_filter(fn) -> bool:
    """``True`` when the capture layer can replace this filter with a native expression.

    Mirrors the ``bool`` branch of the capture layer's row-level lowering. Such a
    filter keeps the row-level form the pipeline builds, so the capture layer lowers
    it to a native expression, instead of joining an actor pool.
    """

    if os.environ.get("UDFJIT_COLUMNAR", "0") not in {"1", "native-expr"}:
        return False
    try:
        from python_udf_jit.integration.daft_ray.control import (
            _capture_bool_predicate,
            _fineweb_experimental_plan_enabled,
        )
        from python_udf_jit.integration.daft_ray.typed_loop_worker import (
            resolve_typed_loop_callable,
        )

        resolved = resolve_typed_loop_callable(fn)
        plan = _capture_bool_predicate(
            resolved.function, resolved.bound_arguments
        )
        return _fineweb_experimental_plan_enabled(plan)
    except Exception:
        return False


def install_filter_actor_pool(module: ModuleType) -> bool:
    """Replace ``_make_filter_udf`` on ``module``; ``False`` when it is absent."""

    original = getattr(module, TARGET_FUNCTION, None)
    if not callable(original):
        return False

    def make_filter_udf(fn, use_process: bool = False):
        if natively_lowerable_filter(fn):
            return original(fn, use_process)
        return make_batch_filter_udf(
            fn,
            pool_size=filter_actor_pool_size(),
            pool_cpus=filter_actor_pool_cpus(),
        )

    setattr(module, TARGET_FUNCTION, make_filter_udf)
    return True
