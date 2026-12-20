"""Write the Lance fragments of a Daft sink with several single-threaded processes.

Daft 0.7.2 has no Rust Lance writer. ``DataFrame.write_lance`` attaches a Python data sink
(``daft.io.lance.lance_data_sink.LanceDataSink``) that, for every micropartition it receives,
calls ``lance.fragment.write_fragments`` once and later commits all fragments in a single
Lance version. A write sink processes its micropartitions one after another
(``WriteSink::max_concurrency`` is 1), and Lance encodes on one thread per process when
``LANCE_CPU_THREADS=1``. On the FineWeb text pipeline the last stage therefore writes its
169 partitions through one process at about 60 MiB/s for about 270 seconds while the other
CPUs of the job idle.

With ``UDFJIT_LANCE_SINK_WORKERS=N`` (``N`` of 2 or more) the environment bootstrap
replaces ``lance.fragment.write_fragments`` in every process of the job. A call that
receives a ``pyarrow.Table`` is split into up to ``N`` row slices; each slice travels to a
worker process through shared memory (Arrow IPC stream, one copy) and is written there by
the original ``write_fragments`` with the same arguments. The slice results are
concatenated in row order, so the caller receives the fragment list of the whole table
exactly where the unmodified call would have returned it, and Daft commits the version
unchanged. Each worker keeps ``LANCE_CPU_THREADS=1`` and inherits the CPU affinity of the
job, so the write gains parallelism from processes, as the rest of the pipeline does.

Every micropartition becomes up to ``N`` fragments instead of one, so the dataset holds
more, smaller files. Rows, their order, the schema and the Lance version are the same.
Calls that carry a progress callback, ask for a transaction, pass anything other than a
table, or that are too small to split, go to the original function.
"""
from __future__ import annotations

import json
import os
import threading
import time
from collections.abc import Callable
from types import ModuleType
from typing import Any

ENV_LANCE_SINK_WORKERS = "UDFJIT_LANCE_SINK_WORKERS"
ENV_LANCE_SINK_MIN_ROWS = "UDFJIT_LANCE_SINK_MIN_ROWS"
MODE_VARIABLE = "UDFJIT_MODE"
TARGET_MODULE = "lance.fragment"
TARGET_FUNCTION = "write_fragments"
DEFAULT_MIN_ROWS_PER_SLICE = 4096
_KEYS_THAT_STAY_SERIAL = ("progress", "return_transaction")
_HOOK_FLAG = "_udfjit_parallel_sink"
_ORIGINAL_ATTRIBUTE = "_udfjit_original"

_pool: dict[str, Any] | None = None
_pool_lock = threading.Lock()
_stats_lock = threading.Lock()
_stats = {"calls": 0, "parallel_calls": 0, "slices": 0, "rows": 0, "ship_s": 0.0, "wait_s": 0.0}


def lance_sink_workers() -> int:
    """Number of writer processes requested; ``0`` when the switch is off or invalid."""

    if os.environ.get(MODE_VARIABLE, "off") != "auto":
        return 0
    raw = os.environ.get(ENV_LANCE_SINK_WORKERS, "").strip()
    return int(raw) if raw.isdigit() and int(raw) >= 2 else 0


def min_rows_per_slice() -> int:
    raw = os.environ.get(ENV_LANCE_SINK_MIN_ROWS, "").strip()
    return int(raw) if raw.isdigit() and int(raw) > 0 else DEFAULT_MIN_ROWS_PER_SLICE


def slice_bounds(rows: int, workers: int, min_rows: int) -> list[tuple[int, int]]:
    """``(offset, length)`` of at most ``workers`` slices that each keep ``min_rows`` rows."""

    count = max(1, min(workers, rows // min_rows))
    base, extra = divmod(rows, count)
    bounds = []
    offset = 0
    for index in range(count):
        length = base + (1 if index < extra else 0)
        bounds.append((offset, length))
        offset += length
    return bounds


def _ship(table: Any) -> dict[str, Any]:
    """Serialise ``table`` as an Arrow IPC stream into shared memory.

    Falls back to an in-memory buffer when the system has no room in shared memory.
    The returned mapping carries the private key ``_shm`` for the caller to release.
    """

    import pyarrow as pa
    from multiprocessing.shared_memory import SharedMemory

    try:
        shm = SharedMemory(create=True, size=table.nbytes + (1 << 20))
    except OSError:
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            for batch in table.to_batches():
                writer.write_batch(batch)
        return {"bytes": sink.getvalue()}
    view = shm.buf
    target = pa.py_buffer(view)
    output = pa.FixedSizeBufferWriter(target)
    try:
        with pa.ipc.new_stream(output, table.schema) as writer:
            for batch in table.to_batches():
                writer.write_batch(batch)
            # The stream writer appends its 8-byte end marker when the block ends.
            used = output.tell() + 8
    except BaseException:
        _release(shm)
        raise
    finally:
        # Nothing may keep the memoryview exported once the table is on its way.
        writer = None
        output = None
        target = None
        view = None
    return {"name": shm.name, "nbytes": used, "_shm": shm}


def _release(shm: Any) -> None:
    """Unlink and unmap a segment created by this process; tolerate a late exporter."""

    try:
        shm.unlink()
    except FileNotFoundError:
        pass
    _unmap(shm)


def _unmap(shm: Any) -> None:
    """Unmap a segment this process only borrowed; a mapping still exported stays until exit."""

    try:
        shm.close()
    except BufferError:
        pass


def _write_table(table: Any, spec: dict[str, Any]) -> list[Any]:
    """Write ``table`` with the unhooked ``lance.fragment.write_fragments`` of this process."""

    import lance

    write = lance.fragment.write_fragments
    return getattr(write, _ORIGINAL_ATTRIBUTE, write)(table, spec["dataset_uri"], **spec["kwargs"])


def _writer_process(spec: dict[str, Any]) -> list[Any]:
    """Write one slice in a worker process and return its fragments."""

    import pyarrow as pa

    payload = spec["payload"]
    if "name" not in payload:
        return _write_table(pa.ipc.open_stream(payload["bytes"]).read_all(), spec)
    from multiprocessing.shared_memory import SharedMemory

    shm = SharedMemory(name=payload["name"])
    table = None
    source = None
    try:
        source = pa.BufferReader(pa.py_buffer(shm.buf[: payload["nbytes"]]))
        table = pa.ipc.open_stream(source).read_all()
        return _write_table(table, spec)
    finally:
        # The table and the reader must go before the mapping does.
        table = None
        source = None
        _unmap(shm)


def _get_pool(workers: int):
    global _pool
    with _pool_lock:
        if _pool is None or _pool["workers"] < workers:
            if _pool is not None:
                _pool["executor"].shutdown(wait=False)
            from concurrent.futures import ProcessPoolExecutor
            from multiprocessing import get_context

            _pool = {
                "executor": ProcessPoolExecutor(
                    max_workers=workers, mp_context=get_context("forkserver")
                ),
                "workers": workers,
            }
        return _pool["executor"]


def _record_stats() -> None:
    """Write the counters of this process to the diagnostics directory, when there is one."""

    directory = os.environ.get("UDFJIT_COLUMNAR_DIAGNOSTIC_DIR", "").strip()
    if not directory:
        return
    try:
        os.makedirs(directory, exist_ok=True)
        with _stats_lock:
            body = dict(_stats, workers=lance_sink_workers(), pid=os.getpid())
        with open(os.path.join(directory, f"lance-sink-{os.getpid()}.json"), "w") as handle:
            json.dump(body, handle)
    except Exception:
        pass


def parallel_write_fragments(
    write: Callable[..., Any],
    data: Any,
    workers: int,
    min_rows: int = DEFAULT_MIN_ROWS_PER_SLICE,
    dataset_uri: Any = None,
    **kwargs: Any,
) -> Any:
    """Write the table ``data`` with up to ``workers`` processes through ``write``.

    ``write`` is the original ``lance.fragment.write_fragments``; it receives each slice
    with ``dataset_uri`` and ``kwargs`` exactly as the caller passed them. Returns the
    fragments of all slices in row order.
    """

    import pyarrow as pa

    if not isinstance(data, pa.Table) or any(key in kwargs for key in _KEYS_THAT_STAY_SERIAL):
        return write(data, dataset_uri, **kwargs)
    bounds = slice_bounds(data.num_rows, workers, min_rows)
    if len(bounds) <= 1:
        return write(data, dataset_uri, **kwargs)
    executor = _get_pool(workers)
    started = time.perf_counter()
    shipments = []
    futures = []
    try:
        for offset, length in bounds:
            payload = _ship(data.slice(offset, length))
            shipments.append(payload)
            spec = {
                "payload": {key: value for key, value in payload.items() if key != "_shm"},
                "dataset_uri": dataset_uri,
                "kwargs": kwargs,
            }
            futures.append(executor.submit(_writer_process, spec))
        shipped = time.perf_counter()
        fragments = []
        for future in futures:
            fragments.extend(future.result())
    finally:
        for payload in shipments:
            shm = payload.get("_shm")
            if shm is not None:
                _release(shm)
    finished = time.perf_counter()
    with _stats_lock:
        _stats["parallel_calls"] += 1
        _stats["slices"] += len(bounds)
        _stats["rows"] += data.num_rows
        _stats["ship_s"] += shipped - started
        _stats["wait_s"] += finished - shipped
    # Written after every call: the task processes of a pipeline may be ended without atexit.
    _record_stats()
    return fragments


def _dispatch_write_fragments(original: Callable[..., Any]) -> Callable[..., Any]:
    """Build the replacement of ``write_fragments`` around the unhooked ``original``."""

    def write_fragments(data: Any, dataset_uri: Any = None, *args: Any, **kwargs: Any) -> Any:
        with _stats_lock:
            _stats["calls"] += 1
        workers = lance_sink_workers()
        if workers and dataset_uri is not None and not args:
            return parallel_write_fragments(
                original, data, workers, min_rows_per_slice(), dataset_uri=dataset_uri, **kwargs
            )
        return original(data, dataset_uri, *args, **kwargs)

    setattr(write_fragments, _HOOK_FLAG, True)
    setattr(write_fragments, _ORIGINAL_ATTRIBUTE, original)
    return write_fragments


def install_parallel_lance_sink(module: ModuleType) -> bool:
    """Replace ``write_fragments`` on ``module`` (``lance.fragment``); ``False`` when absent."""

    original = getattr(module, TARGET_FUNCTION, None)
    if not callable(original):
        return False
    if getattr(original, _HOOK_FLAG, False):
        return True
    setattr(module, TARGET_FUNCTION, _dispatch_write_fragments(original))
    return True


def uninstall_parallel_lance_sink(module: ModuleType) -> bool:
    """Put the original ``write_fragments`` back; ``False`` when the hook is absent."""

    current = getattr(module, TARGET_FUNCTION, None)
    if not getattr(current, _HOOK_FLAG, False):
        return False
    setattr(module, TARGET_FUNCTION, getattr(current, _ORIGINAL_ATTRIBUTE))
    return True
