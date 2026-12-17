"""Run the row-level Python filters of a Daft-on-Ray pipeline in a process actor pool.

Daft 0.7.2 starts a fresh Python process for every task of a row-level ``@daft.func``.
A stage of 42 partitions therefore re-imports the libraries and reloads their models
(fastText, KenLM, ...) in dozens of processes; on the FineWeb text pipeline that was the
largest part of the cleaning and filtering segment. ``runner.pipeline_builder`` builds
every filter with ``_make_filter_udf``, a row-level function around the filter callable.

With ``UDFJIT_FILTER_ACTOR_POOL=1`` the environment bootstrap replaces that factory in
memory: a filter becomes a batch ``@daft.udf`` with ``use_process=True`` and a pool of
``UDFJIT_FILTER_ACTOR_POOL_SIZE`` actors (default 5) that stay alive for the stage, so
each actor loads its models once. Every row is passed to the filter exactly as before,
so ``where`` keeps the same rows. No file of the pipeline repository is modified.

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


def make_batch_filter_udf(fn, *, pool_size: int = DEFAULT_POOL_SIZE) -> Any:
    """Wrap a per-row predicate ``fn(text) -> bool`` as a batch UDF with an actor pool.

    Every element is passed to ``fn`` unchanged and in order, nulls included: the
    row-level function Daft builds for ``@daft.func`` also calls ``fn`` for a null
    input, so both forms return or raise the same way for every row.
    """

    import daft

    @daft.udf(
        return_dtype=daft.DataType.bool(),
        use_process=True,
        concurrency=pool_size,
    )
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


def install_filter_actor_pool(module: ModuleType) -> bool:
    """Replace ``_make_filter_udf`` on ``module``; ``False`` when it is absent."""

    if not callable(getattr(module, TARGET_FUNCTION, None)):
        return False
    setattr(
        module,
        TARGET_FUNCTION,
        lambda fn, use_process=False: make_batch_filter_udf(
            fn, pool_size=filter_actor_pool_size()
        ),
    )
    return True
