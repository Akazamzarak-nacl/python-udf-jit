"""Hand each task of a Daft actor pool to the actor with the fewest tasks in flight.

Daft 0.7.2 runs a UDF with ``use_process=True`` on a pool of ``concurrency`` Ray actors.
For every input partition its executor starts one task and picks the actor for that task
at random from the pool, without regard to how many tasks the actor already holds. With
as many partitions as actors the draws fall unevenly: on the FineWeb text pipeline each
filter pool has 168 actors for 168 partitions, and the process sampling of DON-104 showed
actors with four or five partitions working in sequence next to actors that never
received one. The stage then takes as long as its most loaded actor.

Daft starts the actors of a pool in one process and hands the tasks out in another: the
process that builds the plan calls ``start_udf_actors`` and passes the handles to the
process that runs the plan, which calls ``UDFActorHandle.eval_input`` for every task.

With ``UDFJIT_ACTOR_POOL_DISPATCH=least-loaded`` the environment bootstrap wraps both
functions of ``daft.execution.ray_actor_pool_udf`` in memory, in every process of the
job. The wrapped ``start_udf_actors`` gives the handles of one pool to a named registry
actor that reserves no CPU, and every handle carries the registry's name. A task then
goes to the registry, which hands out the handle with the fewest tasks in flight; ties
go to the handle with the fewest tasks so far, then to the lowest rank. The pool
therefore spreads its first tasks over as many actors as it has before it queues a
second one anywhere, whichever process asks.

The actor that runs a task only changes which process computes it. The task, its input
and its result are the same, so partitions keep their number, order and content. A
handle without a registry name, or a registry that cannot be reached, keeps the
behaviour Daft gives the handle.

When ``UDFJIT_COLUMNAR_DIAGNOSTIC_DIR`` is set, every process writes its routing
counters to ``actor-dispatch-<pid>.json`` in that directory: pools registered, tasks
routed, tasks left on the handle Daft chose, and the tasks this process gave to each
actor so far.
"""
from __future__ import annotations

import asyncio
import json
import os
import threading
import uuid
from types import ModuleType
from typing import Any

ENV_ACTOR_DISPATCH = "UDFJIT_ACTOR_POOL_DISPATCH"
MODE_VARIABLE = "UDFJIT_MODE"
TARGET_MODULE = "daft.execution.ray_actor_pool_udf"
LEAST_LOADED = "least-loaded"
REGISTRY_PREFIX = "udfjit-actor-pool-"
_HOOK_FLAG = "_udfjit_least_loaded_dispatch"
_ORIGINAL_START = "_udfjit_original_start"
_ORIGINAL_EVAL = "_udfjit_original_eval"
_POOL_ATTRIBUTE = "_udfjit_pool"

_lock = threading.Lock()
_registries: dict[str, _Registry] = {}
_stats = {
    "pools": 0,
    "actors": 0,
    "routed": 0,
    "kept": 0,
    "release_failed": 0,
    "record_failed": 0,
    "registry_unavailable": 0,
}
_totals: list[int] = []


def actor_dispatch_requested() -> bool:
    """``True`` when the switch selects ``least-loaded`` and ``UDFJIT_MODE`` allows it."""

    value = os.environ.get(ENV_ACTOR_DISPATCH, "").strip().lower()
    return value in {LEAST_LOADED, "1"} and os.environ.get(MODE_VARIABLE, "off") == "auto"


class PoolRegistry:
    """The handles of one pool, with the number of tasks each has in flight and so far."""

    def __init__(self, handles: list[Any]) -> None:
        self.handles = list(handles)
        self._inflight = [0] * len(self.handles)
        self._total = [0] * len(self.handles)

    async def acquire(self) -> tuple[int, Any]:
        """The rank and handle of the actor with the fewest tasks in flight."""

        ranks = range(len(self.handles))
        rank = min(ranks, key=lambda item: (self._inflight[item], self._total[item], item))
        self._inflight[rank] += 1
        self._total[rank] += 1
        return rank, self.handles[rank]

    async def release(self, rank: int) -> None:
        self._inflight[rank] -= 1

    async def totals(self) -> list[int]:
        return list(self._total)


class _Registry:
    """How this process reaches one registry: callables that return awaitables."""

    def __init__(self, acquire: Any, release: Any, keep_alive: Any) -> None:
        self.acquire = acquire
        self.release = release
        self.keep_alive = keep_alive


def _count(name: str) -> None:
    with _lock:
        _stats[name] += 1


def reset_for_testing() -> None:
    """Forget every registry and counter."""

    with _lock:
        _registries.clear()
        del _totals[:]
        for key in _stats:
            _stats[key] = 0


def snapshot() -> dict[str, Any]:
    """The counters of this process and the tasks it gave to each actor so far."""

    with _lock:
        return dict(_stats, pool_totals=[list(_totals)], pid=os.getpid())


def _record() -> None:
    directory = os.environ.get("UDFJIT_COLUMNAR_DIAGNOSTIC_DIR", "").strip()
    if not directory:
        return
    try:
        os.makedirs(directory, exist_ok=True)
        body = snapshot()
        with open(os.path.join(directory, f"actor-dispatch-{os.getpid()}.json"), "w") as handle:
            json.dump(body, handle)
    except OSError:
        # Diagnostics never interfere with the pipeline; the failure shows up in the counters.
        _count("record_failed")


def _start_registry(handles: list[Any]) -> tuple[_Registry, str] | None:
    """Give ``handles`` to a registry of their own; the registry and its name.

    Inside a Ray job the registry is a named actor that every process of the job can
    reach. Without Ray it lives in this process, which keeps the hook testable.
    """

    name = REGISTRY_PREFIX + uuid.uuid4().hex
    try:
        import ray

        connected = ray.is_initialized()
    except Exception:
        connected = False
    if not connected:
        registry = PoolRegistry(handles)
        return _Registry(registry.acquire, registry.release, registry), name
    try:
        handle = ray.remote(num_cpus=0)(PoolRegistry).options(name=name).remote(handles)
    except Exception:
        _count("registry_unavailable")
        return None
    return _Registry(
        lambda: handle.acquire.remote(),
        lambda rank: handle.release.remote(rank),
        handle,
    ), name


async def _registry(name: str | None) -> _Registry | None:
    """The registry called ``name``, looked up once per process."""

    if not name:
        return None
    with _lock:
        cached = _registries.get(name)
    if cached is not None:
        return cached
    try:
        import ray

        if not ray.is_initialized():
            return None
        # The lookup runs off the event loop: the asking process is an asynchronous Ray actor.
        handle = await asyncio.get_running_loop().run_in_executor(None, ray.get_actor, name)
    except Exception:
        _count("registry_unavailable")
        return None
    found = _Registry(
        lambda: handle.acquire.remote(),
        lambda rank: handle.release.remote(rank),
        handle,
    )
    with _lock:
        return _registries.setdefault(name, found)


def install_least_loaded_dispatch(module: ModuleType) -> bool:
    """Wrap ``start_udf_actors`` and ``UDFActorHandle.eval_input`` on ``module``.

    ``False`` when the module does not carry both names in the expected form; ``True``
    when the hook is installed or already was.
    """

    handle_class = getattr(module, "UDFActorHandle", None)
    start = getattr(module, "start_udf_actors", None)
    if type(handle_class) is not type or not callable(start):
        return False
    if getattr(module, _HOOK_FLAG, False):
        return True
    original_eval = handle_class.eval_input
    original_start = start

    async def eval_input(self: Any, input: Any) -> Any:
        registry = await _registry(getattr(self, _POOL_ATTRIBUTE, None))
        rank = target = None
        if registry is not None:
            try:
                rank, target = await registry.acquire()
            except Exception:
                # The registry is gone: the handle Daft chose runs the task after all.
                _count("registry_unavailable")
                rank = target = None
        if target is None:
            target = self
        with _lock:
            _stats["routed" if rank is not None else "kept"] += 1
            if rank is not None:
                while len(_totals) <= rank:
                    _totals.append(0)
                _totals[rank] += 1
        try:
            return await original_eval(target, input)
        finally:
            if rank is not None:
                try:
                    await registry.release(rank)
                except Exception:
                    # The task is done; only the registry's in-flight count stays too high.
                    _count("release_failed")
            _record()

    async def start_udf_actors(*args: Any, **kwargs: Any) -> Any:
        handles = await original_start(*args, **kwargs)
        if isinstance(handles, list) and handles and all(
            isinstance(handle, handle_class) for handle in handles
        ):
            started = _start_registry(handles)
            if started is not None:
                registry, name = started
                with _lock:
                    _registries[name] = registry
                    _stats["pools"] += 1
                    _stats["actors"] += len(handles)
                # Only the registry's name travels with a handle, so a handle that Daft
                # passes to another process stays picklable.
                for handle in handles:
                    setattr(handle, _POOL_ATTRIBUTE, name)
            _record()
        return handles

    setattr(start_udf_actors, _ORIGINAL_START, original_start)
    setattr(eval_input, _ORIGINAL_EVAL, original_eval)
    module.start_udf_actors = start_udf_actors
    handle_class.eval_input = eval_input
    setattr(module, _HOOK_FLAG, True)
    return True


def uninstall_least_loaded_dispatch(module: ModuleType) -> bool:
    """Put the original ``start_udf_actors`` and ``eval_input`` back; ``False`` if absent."""

    if not getattr(module, _HOOK_FLAG, False):
        return False
    module.start_udf_actors = getattr(module.start_udf_actors, _ORIGINAL_START)
    handle_class = module.UDFActorHandle
    handle_class.eval_input = getattr(handle_class.eval_input, _ORIGINAL_EVAL)
    delattr(module, _HOOK_FLAG)
    reset_for_testing()
    return True
