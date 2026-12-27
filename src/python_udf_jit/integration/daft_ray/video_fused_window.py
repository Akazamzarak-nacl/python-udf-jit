"""Fuse the decode and tensor-assembly UDFs of the ADS video dataloader into one actor pool.

The ADS video dataloader (``runner.ad_video_gop_dataloader``) runs its timed window as two
``daft.cls`` UDFs in sequence. The decode UDF (one row per batch for the engine route, one row
per batch and stream for the PyAV routes) returns the packed pixels of every target frame as an
Arrow binary column; Daft then shuffles those rows with ``list_agg`` into one row per batch and
hands them to ``TensorAssembler``, which resizes each frame, fills the batch tensor and returns
it as one binary blob. Each UDF has its own pool of ``max_concurrency`` Ray actors, and the
pipeline creates both pools anew for every query window, so a window pays two process startups
one after the other: the second pool cannot start before the first stage has produced rows. In
the acceptance baseline of BM-AD-05 the decode stage ends at second 25 while the last assembly
actor finishes starting at second 70.8, although the assembly work of the whole window is a few
seconds of CPU time per 168 actors. The pixels also travel through the Ray object store twice.

With ``UDFJIT_VIDEO_FUSE_DECODE_TENSOR=1`` the environment bootstrap replaces
``_run_window`` of the pipeline module in memory. The replaced window builds the same join and
read plan with the pipeline's own functions, groups each batch with all of its stream groups
into one row, and runs one ``daft.cls`` UDF on it. Inside that UDF the pipeline's own decode
``Func`` and ``TensorAssembler`` ``Func`` run back to back through Daft's eager batch binding,
so the per-frame pixels never leave the process: the decode method reads the same ranges and
decodes the same GOPs as before, and the assembly method receives exactly the list of decode
outputs it would have received after ``list_agg``. The actor pool is the decode UDF's pool, built
with the pipeline's own ``daft.cls`` options, so the window pays one process startup instead of
two. The returned table has the columns the pipeline's window runner produces, so the driver
keeps computing hashes, statistics and the read plan the same way.

The driver side of the original window calls ``combine_chunks`` on the returned tensor column,
which copies every tensor of the window once more (28.8 GB for the 592-batch window measured on
the reference machine). The replaced window reads the Arrow chunks one by one and takes the
read-only views where they are; the rows keep their order and the views keep their values. With
``UDFJIT_VIDEO_COLLECT_VIEWS=1`` the same chunk-wise collection can be had for the original
two-pool plan as well, for pipelines that want only that part.

Both switches follow ``UDFJIT_MODE`` and only take effect in ``auto`` mode. A window that the
fusion does not cover keeps the pipeline's own ``_run_window`` without any change: a runner other
than Ray, a window without ``worker_tensor_size``, a route other than ``b2`` and ``e``, a pipeline
module whose functions no longer match the recorded fingerprints, a Daft whose eager binding seam
has changed, or any exception raised while building or running the replaced window. The reason is
counted. No file of the pipeline repository is modified.

When ``UDFJIT_COLUMNAR_DIAGNOSTIC_DIR`` is set, the driver writes its window counters and every
fused actor writes its call counters to ``video-fused-<pid>.json`` in that directory. With the
pipeline's own ``VOLC_ADS_UDF_TRACE=1`` the fused UDF also appends its call end to the pipeline's
UDF trace under the stage name ``udfjit_fused``, so the window record of the pipeline shows the
fused stage next to the stages it replaces.

``UDFJIT_VIDEO_FUSED_POOL`` selects how the fused UDF runs: ``actors`` (the default) keeps an
actor pool built with the pipeline's own ``daft.cls`` options; ``tasks`` runs the UDF inside the
Ray tasks that process the partitions, without an actor pool, with ``udf_concurrency``
partitions.

``UDFJIT_VIDEO_PLAN`` selects where the B2 plan groups the stream rows per batch. ``pipeline``
(the default) repartitions the stream groups with the pipeline's partition count and then groups
them per batch, as the pipeline's own two-stage plan does. ``group-first`` groups them per batch
right after the joins and repartitions the batch rows once, which removes one shuffle between the
joins and the fused UDF, and it gives every batch of the window its own partition, because Daft
hands the actor pool one call per micro-partition at a time. Both plans aggregate the same rows
with the same expressions, so every batch reaches the fused UDF with the same stream groups; only
the order of the groups inside a batch may differ, which the decode and the assembly do not
depend on. ``UDFJIT_VIDEO_FUSED_PARTITIONS`` overrides the number of partitions.

``UDFJIT_VIDEO_WORKER_STARTUP=lance-namespace`` trims the Lance namespace REST client, which
``import lance`` loads although the dataloader opens its tables by path only, out of the import
in the fused actor processes; the driver keeps the full import.

``UDFJIT_VIDEO_RESIZE`` replaces the resizer of the pipeline's ``TensorAssembler`` inside the fused
actor processes. ``swscale-views`` keeps the pipeline's swscale call and only drops a redundant
copy, so its pixels are byte-identical. ``opencv-linear`` and ``opencv-area`` call OpenCV's resize
instead: much faster on aarch64 (NEON), but the pixels differ slightly from swscale's, so the
pipeline's sha256 comparison against its independent oracle fails by design and these two modes
cannot be used for acceptance measurements. Without the switch the pipeline's ``SharedResizer``
stays in place.
"""
from __future__ import annotations

import importlib.abc
import importlib.util
import json
import os
import sys
import threading
import time
from collections import defaultdict
from types import ModuleType
from typing import Any

ENV_VIDEO_FUSE = "UDFJIT_VIDEO_FUSE_DECODE_TENSOR"
ENV_VIDEO_COLLECT_VIEWS = "UDFJIT_VIDEO_COLLECT_VIEWS"
ENV_VIDEO_FUSED_POOL = "UDFJIT_VIDEO_FUSED_POOL"
ENV_VIDEO_PLAN = "UDFJIT_VIDEO_PLAN"
ENV_VIDEO_FUSED_PARTITIONS = "UDFJIT_VIDEO_FUSED_PARTITIONS"
ENV_VIDEO_WORKER_STARTUP = "UDFJIT_VIDEO_WORKER_STARTUP"
ENV_VIDEO_RESIZE = "UDFJIT_VIDEO_RESIZE"
MODE_VARIABLE = "UDFJIT_MODE"
TARGET_MODULE = "runner.ad_video_gop_dataloader"
WINDOW_FUNCTION = "_run_window"
POOL_ACTORS = "actors"
POOL_TASKS = "tasks"
PLAN_PIPELINE = "pipeline"
PLAN_GROUP_FIRST = "group-first"
TRIM_LANCE_NAMESPACE = "lance-namespace"
STARTUP_TRIMS = {TRIM_LANCE_NAMESPACE}
RESIZE_SWSCALE_VIEWS = "swscale-views"
RESIZE_OPENCV_LINEAR = "opencv-linear"
RESIZE_OPENCV_AREA = "opencv-area"
RESIZE_MODES = {RESIZE_SWSCALE_VIEWS, RESIZE_OPENCV_LINEAR, RESIZE_OPENCV_AREA}
# The generated REST client that ``import lance`` loads through ``lance_namespace`` although the
# dataloader only opens datasets by path; it is about 0.47 s of every worker's first call.
LANCE_REST_CLIENT = "lance_namespace_urllib3_client"
TRACE_STAGE = "udfjit_fused"
DIAGNOSTIC_PREFIX = "video-fused-"
# The columns each decode UDF reads, in the order its batch method takes them.
DECODER_INPUTS = {"b2": ("group_stream", "targets", "ranges", "gops"), "e": ("targets",)}
# Pipeline functions whose structure the replaced window relies on: the plans it rebuilds, the
# factories whose batch methods it calls eagerly and the driver extraction it repeats.
DEPENDS_ON = (
    "_b2_query",
    "_e_query",
    "_make_b2",
    "_make_e",
    "_make_tensor_stage",
    "_run_worker_tensor_window",
    "_cls_kwargs",
    "_binary_views",
    "_struct_columns",
)
_HOOK_FLAG = "_udfjit_video_fused_window"
_ORIGINAL_RUN_WINDOW = "_udfjit_original_run_window"
DAFT_VERSION = "0.7.2"

# Fingerprints of the pipeline functions at commit ``04fd61e`` of ``volc_operator_sim``
# (branch ``master``), rendered with the canonical AST form of
# ``compatibility.callable_fingerprint`` (see ``fingerprint_report``).
PIPELINE_FINGERPRINTS: dict[str, str] = {
    "_b2_query": "0c156e548c62bb399fac07d8615b197e3e64da2f73757f6dc759ff4301861a69",
    "_e_query": "0a57e1cac4a290455bf176943b055cc9797a13ec839280676b9065d98896214a",
    "_make_b2": "a5b0433542025bca9fb2231394a7c550e621ab1e5645783b7051ee051b3f4d79",
    "_make_e": "df507aafe733ad26a102f0b97190c266f60bd53a52e1aebe0a963306a772298b",
    "_make_tensor_stage": "6dc0e2f5d927e950a70bda65a493f37a02722e3cab8ffc7bd874892defaf5a02",
    "_run_worker_tensor_window": "14f63d8f898894f2d2c6db829e11937cf7292ef210dc2d9ca043b159896c4c25",
    "_cls_kwargs": "6dc7a63bf449602eb416468da789721f9ca4d1d4faa3ec163f67c655d7b135b7",
    "_binary_views": "ceb5524d1b431278e25f09060b28f5bd9a31598fcbb37db3a27c5eac6f0e68b8",
    "_struct_columns": "c1140203fa62534c1f8a1226314703ce2a602cf032144732f7da46f66da76dfb",
}
# Daft 0.7.2: the eager binding seam of ``daft.udf.udf_v2`` that the fused UDF calls through.
DAFT_SEAM: dict[str, str] = {
    "version": DAFT_VERSION,
    "func_call": "f280760d440f1c5139ca7201b4bb505ec61aa831684f71279539f9c0c1b4f71e",
    "cls_get_instance": "00db0cedcb43c7ef46b5d25d5e28a433779a473e2b0e73adb71f6199eacc372b",
    "cls_bind_method": "c8cc1913c8bcd5bed584dbb385811005469374120d1dd45823272262e60c73ec",
}

_lock = threading.Lock()
_stats: dict[str, Any] = {
    "windows_fused": 0,
    "windows_views_only": 0,
    "windows_original": 0,
    "batches_fused": 0,
    "fused_calls": 0,
    "fused_batches": 0,
    "fallbacks": 0,
    "fused_query_s": 0.0,
    "collect_s": 0.0,
    "fused_decode_s": 0.0,
    "fused_assemble_s": 0.0,
    "plan_build_s": 0.0,
    "plan_pipeline_windows": 0,
    "plan_group_first_windows": 0,
    "plan_value_unknown": 0,
    "fused_partitions": 0,
    "fused_partitions_override": 0,
    "fused_partitions_invalid": 0,
    "startup_trim_installed": 0,
    "startup_trim_too_late": 0,
    "startup_trim_failed": 0,
    "startup_trim_unknown": 0,
    "startup_import_lance_failed": 0,
    "startup_import_lance_s": 0.0,
    "resize_value_unknown": 0,
    "resize_replaced": 0,
    "resize_fallback": 0,
}
_fallback_reasons: dict[str, int] = {}
_pipeline_reason: str | None = None
_pipeline_checked = False
_startup_done = False
_resize_done = False


def _enabled(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def fuse_requested() -> bool:
    """``True`` when the fusion switch is set and ``UDFJIT_MODE`` allows execution changes."""

    return _enabled(ENV_VIDEO_FUSE) and os.environ.get(MODE_VARIABLE, "off") == "auto"


def collect_views_requested() -> bool:
    """``True`` when the chunk-wise collection switch is set and ``UDFJIT_MODE`` allows it."""

    return _enabled(ENV_VIDEO_COLLECT_VIEWS) and os.environ.get(MODE_VARIABLE, "off") == "auto"


def fused_pool() -> str:
    """``actors`` (the default) or ``tasks``; anything else selects the default."""

    value = os.environ.get(ENV_VIDEO_FUSED_POOL, "").strip().lower()
    return value if value in {POOL_ACTORS, POOL_TASKS} else POOL_ACTORS


def video_plan() -> str:
    """``pipeline`` (the default) or ``group-first``; any other value counts and selects the default.

    ``pipeline`` repartitions the stream groups with the pipeline's partition count and then
    groups them per batch, which is the order of ``_b2_query`` followed by the batch grouping of
    ``_run_worker_tensor_window``: two shuffles after the joins. ``group-first`` groups the stream
    groups per batch right after the joins and repartitions the batch rows once, so the window
    pays one shuffle instead of two before the fused UDF.
    """

    value = os.environ.get(ENV_VIDEO_PLAN, "").strip().lower()
    if value in {PLAN_PIPELINE, PLAN_GROUP_FIRST}:
        return value
    if value:
        _count("plan_value_unknown")
    return PLAN_PIPELINE


def fused_partitions(cfg: Any, batches: int = 0, plan: str = PLAN_PIPELINE) -> int:
    """The number of partitions the fused UDF reads.

    ``UDFJIT_VIDEO_FUSED_PARTITIONS`` overrides everything. Otherwise the ``pipeline`` plan keeps
    the pipeline's partition count, and the ``group-first`` plan gives every batch its own
    partition (``batches`` is the number of batches of the window): Daft hands the actor pool one
    call per micro-partition at a time, so partitions of a single batch keep all actors of the
    pool busy where partitions of several batches leave most of them waiting.
    """

    raw = os.environ.get(ENV_VIDEO_FUSED_PARTITIONS, "").strip()
    if raw:
        try:
            value = int(raw)
        except ValueError:
            value = 0
        if value >= 1:
            _count("fused_partitions_override")
            return value
        _count("fused_partitions_invalid")
    if plan == PLAN_GROUP_FIRST and str(getattr(cfg, "runner", "")) == "ray" and batches >= 1:
        return int(batches)
    return int(getattr(cfg, "partitions", 1) or 1)


def worker_startup_trims() -> set[str]:
    """The worker startup trims asked for in ``auto`` mode; unknown names are counted and ignored."""

    if os.environ.get(MODE_VARIABLE, "off") != "auto":
        return set()
    names = {name.strip().lower() for name in os.environ.get(ENV_VIDEO_WORKER_STARTUP, "").split(",") if name.strip()}
    if names - STARTUP_TRIMS:
        _count("startup_trim_unknown")
    return names & STARTUP_TRIMS


# ------------------------------------------------------------------ worker startup


class _NotLoaded:
    """What a trimmed module hands out for any name: a class that refuses to be used."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError(f"{type(self).__name__} is not loaded in this process: "
                           f"{ENV_VIDEO_WORKER_STARTUP}={TRIM_LANCE_NAMESPACE} left its module out of import lance")


class _TrimmedModule(ModuleType):
    """Stands in for a module the worker startup trim left out; names resolve to ``_NotLoaded`` classes."""

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__"):
            raise AttributeError(name)
        holder = type(f"{self.__name__}.{name}", (_NotLoaded,), {})
        setattr(self, name, holder)
        return holder


class _TrimmedLoader(importlib.abc.Loader):
    def create_module(self, spec: Any) -> ModuleType:
        return _TrimmedModule(spec.name)

    def exec_module(self, module: ModuleType) -> None:
        pass


class _TrimFinder(importlib.abc.MetaPathFinder):
    """Answers one package and its submodules from the meta path, before any file is executed."""

    def __init__(self, package: str) -> None:
        self.package = package

    def find_spec(self, fullname: str, path: Any = None, target: Any = None) -> Any:
        if fullname != self.package and not fullname.startswith(self.package + "."):
            return None
        return importlib.util.spec_from_loader(fullname, _TrimmedLoader(), is_package=True)


def install_trim(package: str = LANCE_REST_CLIENT) -> bool:
    """Install the trim for ``package`` in this process; ``False`` when it is already imported."""

    if package in sys.modules or any(isinstance(finder, _TrimFinder) and finder.package == package for finder in sys.meta_path):
        return False
    sys.meta_path.insert(0, _TrimFinder(package))
    return True


def _worker_startup() -> None:
    """Once per fused actor process: trim the Lance REST client out of ``import lance`` and time the import.

    ``import lance`` happens in ``B2Decoder.__init__`` (through ``_BlobReader``) when Daft binds the
    decode method to this process. Doing it here, before that binding and with the trim in place,
    keeps the import inside the window but takes the unused client out of it; the import time is
    counted either way.
    """

    global _startup_done
    if _startup_done:
        return
    _startup_done = True
    trims = worker_startup_trims()
    if TRIM_LANCE_NAMESPACE in trims:
        try:
            if install_trim(LANCE_REST_CLIENT):
                _count("startup_trim_installed")
            else:
                _count("startup_trim_too_late")
        except Exception:
            _count("startup_trim_failed")
    t0 = time.perf_counter()
    try:
        import lance  # noqa: F401  (the decoder opens its blob table through it)
    except ImportError:
        # The decoder raises the same error where it imports the module; nothing is hidden here.
        _count("startup_import_lance_failed")
        return
    _add_time("startup_import_lance_s", time.perf_counter() - t0)


# ------------------------------------------------------------------ resize


def resize_mode() -> str:
    """The resize mode asked for; ``""`` is the pipeline's own resizer, unknown values count as such."""

    value = os.environ.get(ENV_VIDEO_RESIZE, "").strip().lower()
    if value in RESIZE_MODES:
        return value
    if value:
        _count("resize_value_unknown")
    return ""


class _SwscaleViews:
    """The pipeline's own swscale call, returning a read-only view of the output plane.

    Same ``VideoReformatter.reformat`` arguments as ``SharedResizer`` (``runner.ad_video_common``),
    so the pixels are byte-identical; only the extra ``numpy`` copy the pipeline makes before the
    result is written into the batch tensor is left out.
    """

    def __init__(self, pixel_format: str) -> None:
        self.pixel_format = pixel_format
        self._reformatter = None

    def __call__(self, arr: Any, width: int, height: int) -> Any:
        import av
        import numpy as np
        from runner.ad_video_common import RESIZE_INTERPOLATION, pixel_spec, resize_pixels

        spec = pixel_spec(self.pixel_format)
        a = np.ascontiguousarray(arr, dtype=spec["dtype"])
        if (a.shape[1], a.shape[0]) == (width, height):
            return a.copy()
        frame = av.VideoFrame.from_ndarray(a, format=self.pixel_format)
        if self._reformatter is None:
            self._reformatter = av.video.reformatter.VideoReformatter()
        out = self._reformatter.reformat(frame, width=width, height=height, format=self.pixel_format,
                                         interpolation=RESIZE_INTERPOLATION, threads=1)
        plane = out.planes[0]
        itemsize = np.dtype(spec["dtype"]).itemsize
        count = height * width * spec["bytes_per_pixel"]
        if len(plane) != count:   # padded rows: the plane is not the packed frame
            return resize_pixels(a, width, height, self.pixel_format)
        return np.frombuffer(plane, dtype=spec["dtype"], count=count // itemsize).reshape(height, width, *spec["pixel_shape"])


class _OpenCVResize:
    """OpenCV's resize (NEON on aarch64) in place of swscale; the pixels differ slightly."""

    INTERPOLATIONS = {RESIZE_OPENCV_LINEAR: "INTER_LINEAR", RESIZE_OPENCV_AREA: "INTER_AREA"}

    def __init__(self, pixel_format: str, mode: str) -> None:
        import cv2

        self.cv2, self.pixel_format = cv2, pixel_format
        self.interpolation = getattr(cv2, self.INTERPOLATIONS[mode])

    def __call__(self, arr: Any, width: int, height: int) -> Any:
        import numpy as np
        from runner.ad_video_common import pixel_spec, resize_pixels

        spec = pixel_spec(self.pixel_format)
        dtype = np.dtype(spec["dtype"])
        source = np.asarray(arr)
        a = np.ascontiguousarray(source, dtype=dtype)
        if (a.shape[1], a.shape[0]) == (width, height):
            return a.copy()
        if source.ndim != 3 or source.shape[2] > 4 or source.dtype != dtype:
            return resize_pixels(a, width, height, self.pixel_format)   # a layout OpenCV does not take
        return self.cv2.resize(a, (int(width), int(height)), interpolation=self.interpolation) \
            .reshape(height, width, *spec["pixel_shape"])


def build_resizer(mode: str, pixel_format: Any) -> Any:
    """The resizer object for ``mode``; raises when the mode needs something the process lacks."""

    if mode == RESIZE_SWSCALE_VIEWS:
        return _SwscaleViews(pixel_format)
    return _OpenCVResize(pixel_format, mode)


def _apply_resize(assemble: Any) -> None:
    """Once per fused actor process: swap the resizer of the bound ``TensorAssembler`` instance.

    ``assemble_resized`` (``runner.ad_video_gop_dataloader``) calls ``self.resizer`` of the
    pipeline's ``TensorAssembler`` for every target frame, so replacing that attribute in the
    actor changes the resize and nothing else. Without ``UDFJIT_VIDEO_RESIZE`` the pipeline's
    ``SharedResizer`` stays in place.
    """

    global _resize_done
    if _resize_done:
        return
    _resize_done = True
    mode = resize_mode()
    if not mode:
        return
    try:
        instance = assemble._daft_get_instance()
        resizer = build_resizer(mode, getattr(instance, "pixel_format", "rgb24"))
        instance.resizer = resizer
        _count("resize_replaced")
    except Exception:
        _count("resize_fallback")


def video_window_requested() -> bool:
    """``True`` when either switch asks for the hook."""

    return fuse_requested() or collect_views_requested()


def _count(name: str, amount: int = 1) -> None:
    with _lock:
        _stats[name] = _stats.get(name, 0) + amount


def _add_time(name: str, seconds: float) -> None:
    with _lock:
        _stats[name] = _stats.get(name, 0.0) + seconds


def _fallback(reason: str) -> None:
    with _lock:
        _stats["fallbacks"] += 1
        _fallback_reasons[reason] = _fallback_reasons.get(reason, 0) + 1


def snapshot() -> dict[str, Any]:
    """The window counters of this process."""

    with _lock:
        return {**_stats, "fallback_reasons": dict(_fallback_reasons), "pid": os.getpid()}


def reset_for_testing() -> None:
    """Forget the counters, the cached pipeline check and the per-process startup mark."""

    global _pipeline_reason, _pipeline_checked, _startup_done, _resize_done
    with _lock:
        for key, value in _stats.items():
            _stats[key] = 0.0 if key.endswith("_s") else 0
        _fallback_reasons.clear()
        _pipeline_reason, _pipeline_checked, _startup_done, _resize_done = None, False, False, False


def _record() -> None:
    directory = os.environ.get("UDFJIT_COLUMNAR_DIAGNOSTIC_DIR", "").strip()
    if not directory:
        return
    try:
        os.makedirs(directory, exist_ok=True)
        with open(os.path.join(directory, f"{DIAGNOSTIC_PREFIX}{os.getpid()}.json"), "w") as handle:
            json.dump(snapshot(), handle)
    except OSError:
        # Diagnostics never interfere with the pipeline; the failure shows up in the counters.
        pass


# ------------------------------------------------------------------ guards


def pipeline_fingerprints(module: ModuleType) -> dict[str, str | None]:
    """The canonical AST fingerprint of every pipeline function the replaced window relies on."""

    from python_udf_jit.integration.daft_ray.compatibility import callable_fingerprint

    out: dict[str, str | None] = {}
    for name in DEPENDS_ON:
        target = getattr(module, name, None)
        try:
            out[name] = callable_fingerprint(target) if callable(target) else None
        except Exception:
            out[name] = None
    return out


def pipeline_source_matches(module: ModuleType, expected: dict[str, str]) -> str | None:
    """``None`` when every dependency matches ``expected``; else the first mismatching name."""

    actual = pipeline_fingerprints(module)
    for name in DEPENDS_ON:
        if actual.get(name) is None or actual.get(name) != expected.get(name):
            return name
    return None


def daft_fingerprints(daft_module: Any) -> dict[str, str | None]:
    """The version and the fingerprints of the Daft functions the eager binding goes through."""

    from python_udf_jit.integration.daft_ray.compatibility import callable_fingerprint

    out: dict[str, str | None] = {"version": str(getattr(daft_module, "__version__", ""))}
    try:
        from daft.udf.udf_v2 import ClsBase, Func
    except Exception:
        return out
    for name, target in (
        ("func_call", Func.__call__),
        ("cls_get_instance", ClsBase._daft_get_instance),
        ("cls_bind_method", ClsBase._daft_bind_method),
    ):
        try:
            out[name] = callable_fingerprint(target)
        except Exception:
            out[name] = None
    return out


def daft_seam_matches(daft_module: Any, expected: dict[str, str]) -> str | None:
    """``None`` when Daft carries the eager binding seam the fusion uses; else the reason.

    The fused UDF calls the pipeline's batch methods through ``Func.__call__`` without
    Expression arguments, which binds the method to the local instance of the class
    (``ClsBase._daft_get_instance`` and ``ClsBase._daft_bind_method`` in Daft 0.7.2).
    """

    actual = daft_fingerprints(daft_module)
    if actual.get("version") != expected.get("version"):
        return "daft_version_mismatch"
    for name in ("func_call", "cls_get_instance", "cls_bind_method"):
        if actual.get(name) is None or actual.get(name) != expected.get(name):
            return f"daft_{name}_mismatch"
    return None


def fingerprint_report(module: ModuleType, daft_module: Any) -> dict[str, dict[str, str | None]]:
    """The fingerprints of a pipeline module and Daft, for recording a new verified pair."""

    return {"pipeline": pipeline_fingerprints(module), "daft": daft_fingerprints(daft_module)}


def _pipeline_check(module: ModuleType, expected: dict[str, str]) -> str | None:
    """The fingerprint verdict for the pipeline module, computed once per process."""

    global _pipeline_reason, _pipeline_checked
    with _lock:
        if _pipeline_checked:
            return _pipeline_reason
    reason = pipeline_source_matches(module, expected)
    with _lock:
        _pipeline_reason, _pipeline_checked = reason, True
    return reason


def _seam_reason() -> str | None:
    """The Daft seam verdict; a Daft that cannot be imported is a reason to keep the original."""

    try:
        import daft
    except Exception as error:
        return f"daft_import_failed_{type(error).__name__}"
    return daft_seam_matches(daft, DAFT_SEAM)


# ------------------------------------------------------------------ fused UDF


class _Column:
    """What a Daft batch method reads from an input: ``to_pylist``."""

    __slots__ = ("values",)

    def __init__(self, values: list[Any]) -> None:
        self.values = values

    def to_pylist(self) -> list[Any]:
        return list(self.values)


def batch_method(wrapper: Any) -> Any:
    """The ``Func`` behind ``wrapper.__call__``; ``None`` when it is not a batch method."""

    try:
        func = wrapper.__getattr__("__call__")
    except Exception:
        return None
    if not getattr(func, "is_batch", False) or getattr(func, "is_async", False) or getattr(func, "is_generator", False):
        return None
    if not callable(getattr(func, "_method", None)) or getattr(func, "return_dtype", None) is None:
        return None
    return func


def make_fused_udf(module: ModuleType, cfg: Any, decode: Any, assemble: Any, *, role: str, pool: str = POOL_ACTORS):
    """One ``daft.cls`` UDF that runs ``decode`` then ``assemble`` in the same process.

    ``decode`` and ``assemble`` are the ``daft.cls`` instances the pipeline builds for the
    route (``_make_b2``/``_make_e`` and ``_make_tensor_stage``). The fused UDF receives one
    row per batch whose ``plans`` column lists the decode rows of that batch; it calls the
    decode batch method on consecutive slices of at most the decode ``batch_size`` rows and
    hands the decode outputs of the whole batch to the assembly batch method, as ``list_agg``
    would have. Every call is the pipeline's own code.
    """

    import daft

    fields = DECODER_INPUTS[role]
    decode_func, assemble_func = batch_method(decode), batch_method(assemble)
    if decode_func is None or assemble_func is None:
        raise TypeError("decode or assemble is not a Daft batch method")
    per_batch = int(getattr(decode_func, "batch_size", None) or 0) or len(fields)
    options: dict[str, Any] = {"use_process": False} if pool == POOL_TASKS else dict(module._cls_kwargs(cfg))

    @daft.cls(**options)
    class FusedDecodeTensor:
        @daft.method.batch(return_dtype=assemble_func.return_dtype, batch_size=assemble_func.batch_size)
        def __call__(self, plans):
            _worker_startup()
            _apply_resize(assemble)
            decode_call, assemble_call = batch_method(decode), batch_method(assemble)
            if decode_call is None or assemble_call is None:
                raise TypeError("decode or assemble is not a Daft batch method")
            result = []
            decode_s = assemble_s = 0.0
            for batch in plans.to_pylist():
                decoded = []
                for start in range(0, len(batch), per_batch):
                    part = batch[start:start + per_batch]
                    columns = [_Column([row[name] for row in part]) for name in fields]
                    t0 = time.perf_counter()
                    decoded.extend(decode_call(*columns))
                    decode_s += time.perf_counter() - t0
                t0 = time.perf_counter()
                result.extend(assemble_call(_Column([decoded])))
                assemble_s += time.perf_counter() - t0
            _count("fused_calls")
            _count("fused_batches", len(result))
            _add_time("fused_decode_s", decode_s)
            _add_time("fused_assemble_s", assemble_s)
            try:
                from runner.ad_video_common import udf_trace

                udf_trace(TRACE_STAGE, "call_end", len(result))
            except Exception:
                pass
            _record()
            return result

    return FusedDecodeTensor()


# ------------------------------------------------------------------ plans


def _b2_groups(module: ModuleType, frames_uri: Any, requests: list) -> Any:
    """The stream groups of the B2 route: the pipeline's join, read plan and three grouped joins.

    The same DataFrame as the first half of ``_b2_query``: one row per (batch, stream) with its
    targets, read ranges and GOPs.
    """

    import daft.functions as F
    from daft import col

    joined = module._stage("ad_video_frame_lookup_join", module._resolved_df)(frames_uri, requests)
    gops, ranges = module._stage("ad_video_gop_deduplicate", module._gop_plan)(joined)
    target_groups = joined.with_column("group_stream", F.coalesce(col("resolved_stream_id"), col("target_stream_id"))) \
        .groupby("batch_id", "group_stream").agg(module._target_struct().list_agg().alias("targets"))
    range_groups = ranges.groupby("batch_id", col("stream_id").alias("group_stream")).agg(
        F.to_struct(col("run_id"), col("read_start"), col("read_end"), col("n_gops")).list_agg().alias("ranges"))
    gop_groups = gops.groupby("batch_id", col("stream_id").alias("group_stream")).agg(
        F.to_struct(col("gop_id"), col("gop_start_offset"), col("gop_end_offset")).list_agg().alias("gops"))
    return target_groups.join(range_groups, on=["batch_id", "group_stream"], how="left") \
        .join(gop_groups, on=["batch_id", "group_stream"], how="left")


def _b2_batch_rows(module: ModuleType, groups: Any, cfg: Any, partitions: int, plan: str) -> Any:
    """The stream groups of a window as one row per batch, in ``partitions`` partitions.

    Both plans aggregate the same rows with the same expressions, so every batch carries the
    same stream groups; they differ only in where the single repartition happens. ``pipeline``
    repartitions the stream groups first and groups them per batch in the shuffle of that
    grouping; ``group-first`` groups them per batch right away and repartitions the batch rows
    once. The order of the stream groups inside a batch is the order of the grouping in either
    plan; the decode UDF reads the ranges of a group in offset order and the assembly sorts the
    targets by slot, so the window result does not depend on it.
    """

    import daft.functions as F
    from daft import col

    def per_batch(rows: Any) -> Any:
        return rows.groupby("batch_id").agg(
            F.to_struct(*(col(name) for name in DECODER_INPUTS["b2"])).list_agg().alias("udfjit_plans"),
            col("group_stream").list_agg().alias("group_streams"),
            col("ranges").list_agg().alias("ranges_l"))

    repartition = str(getattr(cfg, "runner", "")) == "ray" and partitions > 1
    if plan == PLAN_PIPELINE:
        _count("plan_pipeline_windows")
        if repartition:
            groups = groups.into_partitions(partitions)
        return per_batch(groups)
    _count("plan_group_first_windows")
    batches = per_batch(groups)
    if repartition:
        batches = batches.into_partitions(partitions)
    return batches


def fused_b2_batches(module: ModuleType, frames_uri: Any, requests: list, cfg: Any, partitions: int | None = None):
    """The B2 join and read plan of the pipeline (``_b2_query``), grouped to one row per batch.

    Every group of a batch carries its stream, targets, ranges and GOPs in one struct, so the
    fused UDF can decode the groups of the batch one after the other in the same process.
    ``partitions`` is the number of partitions the fused UDF reads; the default is
    ``fused_partitions(cfg, batches, plan)``.
    """

    plan = video_plan()
    batches = len({row.get("batch_id") for row in requests if isinstance(row, dict)})
    count = fused_partitions(cfg, batches, plan) if partitions is None else max(1, int(partitions))
    _count("fused_partitions", count)
    t0 = time.perf_counter()
    batches = _b2_batch_rows(module, _b2_groups(module, frames_uri, requests), cfg, count, plan)
    _add_time("plan_build_s", time.perf_counter() - t0)
    return batches


def fused_e_batches(module: ModuleType, frames_uri: Any, requests: list, cfg: Any, media: Any):
    """The engine route's join (``_e_query``): one row per batch, as the pipeline groups it."""

    if media is None:
        raise module.MediaEnginePreflightError("路径 E 需先通过 media_engine_preflight")
    groups = module._stage("ad_video_frame_lookup_join", module._resolved_df)(frames_uri, requests) \
        .groupby("batch_id").agg(module._target_struct().list_agg().alias("targets"))
    if cfg.runner == "ray" and cfg.partitions > 1:
        groups = groups.into_partitions(cfg.partitions)
    return groups


def _partitions_for_tasks(cfg: Any) -> int:
    return max(int(cfg.partitions), int(cfg.udf_concurrency))


def fused_table(module: ModuleType, path: str, frames_uri: Any, blob_uri: Any, requests: list, cfg: Any,
                media: Any, pool: str) -> Any:
    """Run the fused window and return its Arrow table (the ``t`` struct plus the batch key)."""

    from daft import col

    assemble = module._stage("ad_video_worker_tensor_assemble", module._make_tensor_stage)(cfg)
    if path == "b2":
        decode = module._stage("ad_video_pyav_b2_decode", module._make_b2)(cfg, blob_uri)
        # The batch rows are repartitioned once inside the plan builder; the tasks pool reads
        # ``udf_concurrency`` partitions instead of the pipeline's partition count.
        batches = fused_b2_batches(module, frames_uri, requests, cfg,
                                   _partitions_for_tasks(cfg) if pool == POOL_TASKS else None)
        fused = make_fused_udf(module, cfg, decode, assemble, role="b2", pool=pool)
        return batches.select(col("batch_id").alias("tensor_batch_id"), col("group_streams"), col("ranges_l"),
                              fused(col("udfjit_plans")).alias("t")).to_arrow()
    if path == "e":
        decode = module._stage("ad_video_media_engine_decode", module._make_e)(cfg, media)
        batches = fused_e_batches(module, frames_uri, requests, cfg, media)
        if pool == POOL_TASKS:
            batches = batches.into_partitions(_partitions_for_tasks(cfg))
        fused = make_fused_udf(module, cfg, decode, assemble, role="e", pool=pool)
        return batches.select(col("batch_id").alias("tensor_batch_id"), fused(col("targets")).alias("t")).to_arrow()
    raise ValueError(f"route {path!r} has no fused plan")


# ------------------------------------------------------------------ driver collection


def collect_window(module: ModuleType, tbl: Any, cfg: Any, path: str) -> tuple[dict, list, dict, Any]:
    """Read the window table chunk by chunk into tensors, metadata, statistics and read plan.

    The same extraction as the pipeline's ``_run_worker_tensor_window`` after ``to_arrow``,
    without ``combine_chunks``: every view points into the Arrow chunk that holds it, and the
    rows keep their order.
    """

    import numpy as np
    import pyarrow as pa

    spec = module.pixel_spec(cfg.pixel_format)
    px = spec["pixel_shape"]
    views: list[Any] = []
    shapes: list[Any] = []
    layouts: list[Any] = []
    valids: list[Any] = []
    metas: list[Any] = []
    stats_json: list[Any] = []
    tensor_pids: set[int] = set()
    for chunk in tbl.column("t").chunks:
        cols = module._struct_columns(chunk)
        views.extend(module._binary_views(cols["tensor"]))
        shapes.extend(cols["tensor_shape"].to_pylist())
        layouts.extend(cols["layout"].to_pylist())
        valids.extend(cols["valid"].to_pylist())
        metas.extend(cols["meta"].to_pylist())
        stats_json.extend(cols["decode_stats"].to_pylist())
        tensor_pids.update(x for x in cols["tensor_worker_pid"].to_pylist() if x is not None)
    tensors: dict[str, dict[str, Any]] = {}
    meta: list[dict[str, Any]] = []
    stats: dict[str, Any] = defaultdict(int)
    pids: set[int] = set()
    envs: set[str] = set()
    for i, bid in enumerate(tbl.column("tensor_batch_id").to_pylist()):
        arr = np.frombuffer(views[i], dtype=spec["dtype"]).reshape(shapes[i])    # CPU 张量：Arrow 缓冲区上的只读视图
        h, w = shapes[i][-2 - len(px)], shapes[i][-1 - len(px)]
        m = metas[i]
        hist = sorted({int(x["history_index"]) for x in m})
        tensors[bid] = {"tensor": arr, "valid": np.asarray(valids[i], dtype=bool).reshape(arr.shape[:-2 - len(px)]),
                        "flat": arr.reshape(-1, h, w, *px), "layout": layouts[i],
                        "cameras": module.camera_order(x["camera_id"] for x in m), "history": hist}
        meta.extend(m)
        st = json.loads(stats_json[i])
        pids.update(st.pop("worker_pids", []))
        envs.update(st.pop("decoder_threads_env", []))
        for k, v in st.items():
            stats[k] += int(v)
    stats = dict(stats)
    stats["worker_pids"] = sorted(pids)
    stats["tensor_worker_pids"] = sorted(tensor_pids)
    if envs:
        stats["decoder_threads_env"] = sorted(envs)
    plan = None
    if path == "b2":
        bids = tbl.column("tensor_batch_id").to_pylist()
        gs, rl = tbl.column("group_streams").to_pylist(), tbl.column("ranges_l").to_pylist()
        plan = pa.table({"batch_id": [b for b, g_ in zip(bids, gs) for _ in g_],
                         "group_stream": [s for g_ in gs for s in g_], "ranges": [r for r_ in rl for r in r_]})
        stats["groups"] = plan.num_rows
    return tensors, meta, stats, plan


def worker_tensor_window_views(module: ModuleType, path: str, df: Any, nested: bool, cfg: Any) -> dict[str, Any]:
    """The pipeline's two-pool worker-tensor window with the chunk-wise collection.

    The plan is the one ``_run_worker_tensor_window`` builds: the decode output grouped per
    batch with ``list_agg``, repartitioned, then assembled by the pipeline's ``TensorAssembler``.
    """

    from daft import col

    key = col("out")["items"].get(0)["batch_id"] if nested else col("out")["item"]["batch_id"]
    aggs = [col("out").list_agg().alias("outs")]
    if path == "b2":
        aggs += [col("group_stream").list_agg().alias("group_streams"), col("ranges").list_agg().alias("ranges_l")]
    g = df.with_column("tensor_batch_id", key).groupby("tensor_batch_id").agg(*aggs)
    if cfg.runner == "ray" and cfg.partitions > 1:
        g = g.into_partitions(cfg.partitions)
    keep = [col("tensor_batch_id")] + ([col("group_streams"), col("ranges_l")] if path == "b2" else [])
    t0 = time.perf_counter()
    tbl = g.select(*keep, module._stage("ad_video_worker_tensor_assemble", module._make_tensor_stage)(cfg)(col("outs")).alias("t")).to_arrow()
    t1 = time.perf_counter()
    tensors, meta, stats, plan = collect_window(module, tbl, cfg, path)
    t2 = time.perf_counter()
    return {"tensors": tensors, "meta": meta, "stats": stats, "_arrow": plan, "worker_tensor": True,
            "phase_s": {"daft_query_incl_worker_postprocess_s": t1 - t0, "driver_arrow_view_s": t2 - t1}}


# ------------------------------------------------------------------ dispatch


def run_window_dispatch(module: ModuleType, path: str, frames_uri: Any, blob_uri: Any, requests: list, cfg: Any,
                        media: Any, original: Any, expected: dict[str, str]) -> dict[str, Any]:
    """Run one window: fused, chunk-wise collected, or the pipeline's own window."""

    fuse, views = fuse_requested(), collect_views_requested()
    if not fuse and not views:
        _count("windows_original")
        return original(path, frames_uri, blob_uri, requests, cfg, media)
    reason = _pipeline_check(module, expected)
    if reason is None and str(getattr(cfg, "runner", "")) != "ray":
        reason = "runner_not_ray"
    if reason is None and getattr(cfg, "worker_tensor_size", None) is None:
        reason = "no_worker_tensor_size"
    if reason is None and path not in DECODER_INPUTS:
        reason = f"route_{path}_unsupported"
    if reason is None and fuse:
        reason = _seam_reason()
    if reason is not None:
        _fallback(reason)
        _count("windows_original")
        _record()
        return original(path, frames_uri, blob_uri, requests, cfg, media)
    try:
        if fuse:
            t0 = time.perf_counter()
            tbl = fused_table(module, path, frames_uri, blob_uri, requests, cfg, media, fused_pool())
            t1 = time.perf_counter()
            tensors, meta, stats, plan = collect_window(module, tbl, cfg, path)
            t2 = time.perf_counter()
            _count("windows_fused")
            _count("batches_fused", len(tensors))
            _add_time("fused_query_s", t1 - t0)
            _add_time("collect_s", t2 - t1)
            _record()
            return {"tensors": tensors, "meta": meta, "stats": stats, "_arrow": plan, "worker_tensor": True,
                    "phase_s": {"daft_query_incl_worker_postprocess_s": t1 - t0, "driver_arrow_view_s": t2 - t1}}
        query, nested = module._TENSOR_QUERIES[path]
        df = query(frames_uri, blob_uri, requests, cfg, media) if path == "e" else query(frames_uri, blob_uri, requests, cfg)
        win = worker_tensor_window_views(module, path, df, nested, cfg)
        _count("windows_views_only")
        _add_time("collect_s", win["phase_s"]["driver_arrow_view_s"])
        _record()
        return win
    except Exception as error:
        _fallback(f"exception_{type(error).__name__}")
    _count("windows_original")
    _record()
    return original(path, frames_uri, blob_uri, requests, cfg, media)


def install_video_window(module: ModuleType, expected: dict[str, str] | None = None) -> bool:
    """Replace ``_run_window`` on ``module``; ``False`` when the pipeline module lacks it.

    ``expected`` overrides the recorded pipeline fingerprints (tests); the default is the
    fingerprint set of the pipeline commit the fusion was verified against.
    """

    original = getattr(module, WINDOW_FUNCTION, None)
    if not callable(original):
        return False
    if getattr(module, _HOOK_FLAG, False):
        return True
    fingerprints = dict(expected) if expected is not None else PIPELINE_FINGERPRINTS

    def run_window(path, frames_uri, blob_uri, requests, cfg, media=None):
        return run_window_dispatch(module, path, frames_uri, blob_uri, requests, cfg, media, original, fingerprints)

    setattr(run_window, _ORIGINAL_RUN_WINDOW, original)
    setattr(module, _HOOK_FLAG, True)
    module._run_window = run_window
    return True


def uninstall_video_window(module: ModuleType) -> bool:
    """Put the pipeline's own ``_run_window`` back; ``False`` when the hook is absent."""

    if not getattr(module, _HOOK_FLAG, False):
        return False
    module._run_window = getattr(module._run_window, _ORIGINAL_RUN_WINDOW)
    delattr(module, _HOOK_FLAG)
    reset_for_testing()
    return True
