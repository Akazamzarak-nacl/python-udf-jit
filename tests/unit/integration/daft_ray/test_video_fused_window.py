"""Fused decode-and-tensor window for the ADS video dataloader, and its bootstrap hook.

The tests use a stand-in for ``runner.ad_video_gop_dataloader`` and a stand-in for the
``daft.cls`` decorators, and need neither Daft, Ray nor the pipeline repository. The
chunk-wise collection test needs pyarrow and numpy and is skipped without them.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest import mock

try:
    import numpy as np
    import pyarrow as pa
except Exception:  # pragma: no cover - environment without pyarrow or numpy
    np = None
    pa = None

from python_udf_jit.bootstrap import (
    _POST_IMPORT_HOOKS,
    bootstrap_from_environment,
    install_video_window_hook,
)
from python_udf_jit.integration.daft_ray import video_fused_window as video
from python_udf_jit.integration.daft_ray.video_fused_window import (
    DEPENDS_ON,
    ENV_VIDEO_COLLECT_VIEWS,
    ENV_VIDEO_FUSE,
    ENV_VIDEO_FUSED_PARTITIONS,
    ENV_VIDEO_FUSED_POOL,
    ENV_VIDEO_PLAN,
    ENV_VIDEO_RESIZE,
    ENV_VIDEO_WORKER_STARTUP,
    LANCE_REST_CLIENT,
    MODE_VARIABLE,
    TRIM_LANCE_NAMESPACE,
    PLAN_GROUP_FIRST,
    PLAN_PIPELINE,
    POOL_TASKS,
    RESIZE_OPENCV_AREA,
    RESIZE_OPENCV_LINEAR,
    RESIZE_SWSCALE_VIEWS,
    TARGET_MODULE,
    _Column,
    _b2_batch_rows,
    _NotLoaded,
    _OpenCVResize,
    _SwscaleViews,
    _TrimFinder,
    _TrimmedModule,
    _apply_resize,
    _worker_startup,
    batch_method,
    build_resizer,
    collect_window,
    fused_partitions,
    fused_pool,
    make_fused_udf,
    install_video_window,
    install_trim,
    resize_mode,
    uninstall_video_window,
    video_plan,
    worker_startup_trims,
)


def _env(**values: str) -> mock._patch_dict:
    environment = {name: value for name, value in values.items()}
    return mock.patch.dict(os.environ, environment, clear=False)


class _Switches(unittest.TestCase):
    def setUp(self) -> None:
        video.reset_for_testing()

    def tearDown(self) -> None:
        video.reset_for_testing()

    def test_switches_are_off_by_default(self) -> None:
        with _env(**{MODE_VARIABLE: "auto"}), mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(ENV_VIDEO_FUSE, None)
            os.environ.pop(ENV_VIDEO_COLLECT_VIEWS, None)
            self.assertFalse(video.fuse_requested())
            self.assertFalse(video.collect_views_requested())
            self.assertFalse(video.video_window_requested())

    def test_switches_only_take_effect_in_auto_mode(self) -> None:
        for mode in ("off", "observe", "", "AUTO"):
            with _env(**{MODE_VARIABLE: mode, ENV_VIDEO_FUSE: "1", ENV_VIDEO_COLLECT_VIEWS: "true"}):
                self.assertFalse(video.fuse_requested(), mode)
                self.assertFalse(video.collect_views_requested(), mode)
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_FUSE: "1", ENV_VIDEO_COLLECT_VIEWS: "true"}):
            self.assertTrue(video.fuse_requested())
            self.assertTrue(video.collect_views_requested())
            self.assertTrue(video.video_window_requested())

    def test_pool_setting(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(ENV_VIDEO_FUSED_POOL, None)
            self.assertEqual(fused_pool(), "actors")
        with _env(**{ENV_VIDEO_FUSED_POOL: "tasks"}):
            self.assertEqual(fused_pool(), POOL_TASKS)
        with _env(**{ENV_VIDEO_FUSED_POOL: "anything"}):
            self.assertEqual(fused_pool(), "actors")

    def test_plan_setting(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(ENV_VIDEO_PLAN, None)
            self.assertEqual(video_plan(), PLAN_PIPELINE)
        with _env(**{ENV_VIDEO_PLAN: "Group-First"}):
            self.assertEqual(video_plan(), PLAN_GROUP_FIRST)
            self.assertEqual(video.snapshot()["plan_value_unknown"], 0)
        with _env(**{ENV_VIDEO_PLAN: "sideways"}):
            self.assertEqual(video_plan(), PLAN_PIPELINE)
        self.assertEqual(video.snapshot()["plan_value_unknown"], 1)

    def test_fused_partitions_follow_the_pipeline_unless_overridden(self) -> None:
        cfg = SimpleNamespace(partitions=32)
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(ENV_VIDEO_FUSED_PARTITIONS, None)
            self.assertEqual(fused_partitions(cfg), 32)
            self.assertEqual(fused_partitions(SimpleNamespace(partitions=None)), 1)
        with _env(**{ENV_VIDEO_FUSED_PARTITIONS: "296"}):
            self.assertEqual(fused_partitions(cfg), 296)
        with _env(**{ENV_VIDEO_FUSED_PARTITIONS: "0"}):
            self.assertEqual(fused_partitions(cfg), 32)
        with _env(**{ENV_VIDEO_FUSED_PARTITIONS: "many"}):
            self.assertEqual(fused_partitions(cfg), 32)
        counts = video.snapshot()
        self.assertEqual((counts["fused_partitions_override"], counts["fused_partitions_invalid"]), (1, 2))

    def test_group_first_gives_every_batch_a_partition_by_default(self) -> None:
        cfg = SimpleNamespace(runner="ray", partitions=32)
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(ENV_VIDEO_FUSED_PARTITIONS, None)
            self.assertEqual(fused_partitions(cfg, 296, PLAN_PIPELINE), 32)
            self.assertEqual(fused_partitions(cfg, 296, PLAN_GROUP_FIRST), 296)
            self.assertEqual(fused_partitions(cfg, 0, PLAN_GROUP_FIRST), 32)
            self.assertEqual(fused_partitions(SimpleNamespace(runner="native", partitions=32), 296, PLAN_GROUP_FIRST), 32)
        with _env(**{ENV_VIDEO_FUSED_PARTITIONS: "64"}):
            self.assertEqual(fused_partitions(cfg, 296, PLAN_GROUP_FIRST), 64)

    def test_bootstrap_registers_hook_only_when_asked(self) -> None:
        with _env(**{MODE_VARIABLE: "auto"}), mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(ENV_VIDEO_FUSE, None)
            os.environ.pop(ENV_VIDEO_COLLECT_VIEWS, None)
            hook = install_video_window_hook()
            self.assertIsNone(hook)
            self.assertNotIn(TARGET_MODULE, _POST_IMPORT_HOOKS)
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_FUSE: "1"}):
            hook = install_video_window_hook()
            try:
                self.assertIsNotNone(hook)
                self.assertEqual(hook.module_name, TARGET_MODULE)
            finally:
                if hook is not None:
                    hook.uninstall()
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_COLLECT_VIEWS: "1"}):
            hook = bootstrap_from_environment()
            try:
                self.assertIn(TARGET_MODULE, _POST_IMPORT_HOOKS)
            finally:
                for pending in list(_POST_IMPORT_HOOKS.values()):
                    pending.uninstall()
                if hook is not None:
                    hook.uninstall()


# ---------------------------------------------------------------------------- fakes


class _FakeFunc:
    """What ``batch_method`` reads from a Daft ``Func``, with a recording call."""

    def __init__(self, name: str, body, batch_size: int) -> None:
        self.name, self.body, self.batch_size = name, body, batch_size
        self.is_batch, self.is_async, self.is_generator = True, False, False
        self.return_dtype = SimpleNamespace(name=f"{name}_dtype")
        self._method = body
        self.calls: list[list[list]] = []

    def __call__(self, *columns):
        self.calls.append([column.to_pylist() for column in columns])
        return self.body(*columns)


class _FakeWrapper:
    """A stand-in for the ``daft.cls`` instance the pipeline builds."""

    def __init__(self, func: _FakeFunc) -> None:
        self._func = func

    def __getattr__(self, name: str):
        if name == "__call__":
            return self._func
        raise AttributeError(name)


def _decode_body(stream_id, targets, ranges, gops):
    out = []
    for sid, tl in zip(stream_id.to_pylist(), targets.to_pylist()):
        out.append({"items": [{"slot": t["slot"]} for t in tl], "read_calls": 1, "worker_pid": 7})
    return out


def _assemble_body(outs):
    decoded = outs.to_pylist()[0]
    return [{"tensor": b"x" * len(decoded), "slots": [i["slot"] for o in decoded for i in o["items"]],
             "decode_stats": json.dumps({"read_calls": sum(o["read_calls"] for o in decoded)})}]


def _fake_daft(record: dict):
    """A ``daft`` module whose ``cls`` and ``method.batch`` only record their options."""

    class _Method:
        @staticmethod
        def batch(*, return_dtype=None, batch_size=None):
            def mark(method):
                method._daft_return_dtype, method._daft_batch_size = return_dtype, batch_size
                return method
            return mark

    module = ModuleType("daft")
    module.__version__ = "0.7.2"
    module.method = _Method

    def cls(**options):
        record["options"] = dict(options)

        def decorate(klass):
            record["class"] = klass
            return klass
        return decorate

    module.cls = cls
    return module


def _fake_b2_query(*args, **kwargs):
    return "b2_query"


def _fake_e_query(*args, **kwargs):
    return "e_query"


def _fake_make_b2(*args, **kwargs):
    return "make_b2"


def _fake_make_e(*args, **kwargs):
    return "make_e"


def _fake_make_tensor_stage(*args, **kwargs):
    return "make_tensor_stage"


def _fake_run_worker_tensor_window(*args, **kwargs):
    return "run_worker_tensor_window"


def _fake_cls_kwargs(cfg):
    return {"max_concurrency": cfg.udf_concurrency, "use_process": None}


def _fake_binary_views(arr):
    return list(arr)


def _fake_struct_columns(arr):
    return dict(zip([f.name for f in arr.type], arr.flatten()))


_FAKE_DEPENDENCIES = {
    "_b2_query": _fake_b2_query,
    "_e_query": _fake_e_query,
    "_make_b2": _fake_make_b2,
    "_make_e": _fake_make_e,
    "_make_tensor_stage": _fake_make_tensor_stage,
    "_run_worker_tensor_window": _fake_run_worker_tensor_window,
    "_cls_kwargs": _fake_cls_kwargs,
    "_binary_views": _fake_binary_views,
    "_struct_columns": _fake_struct_columns,
}


def _pipeline_module() -> ModuleType:
    """A stand-in for ``runner.ad_video_gop_dataloader`` with the functions the hook reads."""

    module = ModuleType("runner.ad_video_gop_dataloader")
    for name, function in _FAKE_DEPENDENCIES.items():
        setattr(module, name, function)
    module.pixel_spec = lambda fmt: {"dtype": "uint8", "pixel_shape": (3,)}
    module.camera_order = lambda present: sorted(set(present))
    module._TENSOR_QUERIES = {"b2": (lambda *a, **k: "df", True), "e": (lambda *a, **k: "df", True)}
    module._stage = lambda name, default: default
    module._resolved_df = lambda *a, **k: None
    module._gop_plan = lambda *a, **k: None
    module._target_struct = lambda *a, **k: None
    module.MediaEnginePreflightError = type("MediaEnginePreflightError", (RuntimeError,), {})
    return module


class _Recorder:
    def __init__(self) -> None:
        self.calls: list[tuple] = []

    def __call__(self, *args) -> str:
        self.calls.append(args)
        return "original"


def _fingerprints(module: ModuleType) -> dict[str, str]:
    return {name: value for name, value in video.pipeline_fingerprints(module).items()}


def _fake_daft_seam() -> dict[str, ModuleType]:
    """``sys.modules`` entries for a ``daft`` with the three functions of the eager binding seam."""

    class Func:
        def __call__(self, *args, **kwargs) -> str:
            return "eager"

    class ClsBase:
        def _daft_get_instance(self):
            return self

        def _daft_bind_method(self, method):
            return method

    udf = ModuleType("daft.udf")
    udf_v2 = ModuleType("daft.udf.udf_v2")
    udf_v2.Func, udf_v2.ClsBase = Func, ClsBase
    udf.udf_v2 = udf_v2
    module = ModuleType("daft")
    module.__version__ = video.DAFT_VERSION
    module.udf = udf
    return {"daft": module, "daft.udf": udf, "daft.udf.udf_v2": udf_v2}


def _seam_patch() -> mock._patch_dict:
    return mock.patch.dict("sys.modules", _fake_daft_seam())


class _Dispatch(unittest.TestCase):
    def setUp(self) -> None:
        video.reset_for_testing()
        self.module = _pipeline_module()
        self.expected = _fingerprints(self.module)
        self.original = _Recorder()
        self.cfg = SimpleNamespace(runner="ray", partitions=2, udf_concurrency=2, worker_tensor_size="1280x704",
                                   udf_batch_size=4, pixel_format="rgb24")
        patcher = _seam_patch()
        patcher.start()
        self.addCleanup(patcher.stop)
        self.seam = video.daft_fingerprints(sys.modules["daft"])

    def tearDown(self) -> None:
        video.reset_for_testing()

    def test_original_window_when_nothing_is_requested(self) -> None:
        with _env(**{MODE_VARIABLE: "auto"}):
            result = video.run_window_dispatch(self.module, "b2", "frames", "blob", [], self.cfg, None, self.original,
                                               self.expected)
        self.assertEqual(result, "original")
        self.assertEqual(video.snapshot()["windows_original"], 1)
        self.assertEqual(video.snapshot()["fallbacks"], 0)

    def test_fused_window_runs_and_is_counted(self) -> None:
        table = object()
        window = {"tensors": {"b1": {}, "b2": {}}, "meta": [], "stats": {}, "_arrow": None}
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_FUSE: "1"}), \
                mock.patch.object(video, "DAFT_SEAM", self.seam), \
                mock.patch.object(video, "fused_table", return_value=table) as fused, \
                mock.patch.object(video, "collect_window", return_value=(window["tensors"], [], {}, None)) as collect:
            result = video.run_window_dispatch(self.module, "b2", "frames", "blob", [], self.cfg, None, self.original,
                                               self.expected)
        self.assertEqual(result["tensors"], window["tensors"])
        self.assertTrue(result["worker_tensor"])
        self.assertEqual(set(result["phase_s"]), {"daft_query_incl_worker_postprocess_s", "driver_arrow_view_s"})
        fused.assert_called_once()
        self.assertEqual(fused.call_args.args[1], "b2")
        self.assertEqual(fused.call_args.args[-1], "actors")
        collect.assert_called_once_with(self.module, table, self.cfg, "b2")
        self.assertEqual(self.original.calls, [])
        counts = video.snapshot()
        self.assertEqual((counts["windows_fused"], counts["batches_fused"], counts["fallbacks"]), (1, 2, 0))

    def test_tasks_pool_is_passed_through(self) -> None:
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_FUSE: "1", ENV_VIDEO_FUSED_POOL: "tasks"}), \
                mock.patch.object(video, "DAFT_SEAM", self.seam), \
                mock.patch.object(video, "fused_table", return_value=object()) as fused, \
                mock.patch.object(video, "collect_window", return_value=({}, [], {}, None)):
            video.run_window_dispatch(self.module, "e", "frames", "blob", [], self.cfg, {"uri": "m"}, self.original,
                                      self.expected)
        self.assertEqual(fused.call_args.args[1], "e")
        self.assertEqual(fused.call_args.args[-1], "tasks")

    def test_falls_back_for_reasons(self) -> None:
        cases = {
            "runner_not_ray": ("b2", SimpleNamespace(**{**vars(self.cfg), "runner": "native"}), self.expected),
            "no_worker_tensor_size": ("b2", SimpleNamespace(**{**vars(self.cfg), "worker_tensor_size": None}), self.expected),
            "route_b1_unsupported": ("b1", self.cfg, self.expected),
            "_make_b2": ("b2", self.cfg, {**self.expected, "_make_b2": "changed"}),
        }
        for reason, (path, cfg, expected) in cases.items():
            video.reset_for_testing()
            with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_FUSE: "1"}):
                result = video.run_window_dispatch(self.module, path, "frames", "blob", [], cfg, None, self.original,
                                                   expected)
            self.assertEqual(result, "original", reason)
            self.assertEqual(video.snapshot()["fallback_reasons"], {reason: 1})

    def test_falls_back_when_daft_seam_changed(self) -> None:
        for broken, reason in (({"version": "0.8.0", **{k: v for k, v in self.seam.items() if k != "version"}},
                                "daft_version_mismatch"),
                               ({**self.seam, "func_call": "other"}, "daft_func_call_mismatch")):
            video.reset_for_testing()
            with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_FUSE: "1"}), mock.patch.object(video, "DAFT_SEAM", broken):
                result = video.run_window_dispatch(self.module, "b2", "frames", "blob", [], self.cfg, None, self.original,
                                                   self.expected)
            self.assertEqual(result, "original")
            self.assertEqual(video.snapshot()["fallback_reasons"], {reason: 1})

    def test_exception_inside_fused_window_falls_back(self) -> None:
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_FUSE: "1"}), \
                mock.patch.object(video, "DAFT_SEAM", self.seam), \
                mock.patch.object(video, "fused_table", side_effect=RuntimeError("boom")):
            result = video.run_window_dispatch(self.module, "b2", "frames", "blob", [], self.cfg, None, self.original,
                                               self.expected)
        self.assertEqual(result, "original")
        self.assertEqual(video.snapshot()["fallback_reasons"], {"exception_RuntimeError": 1})
        self.assertEqual(len(self.original.calls), 1)

    def test_views_only_keeps_the_two_pool_plan(self) -> None:
        window = {"worker_tensor": True, "phase_s": {"driver_arrow_view_s": 0.5}}
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_COLLECT_VIEWS: "1"}), \
                mock.patch.object(video, "worker_tensor_window_views", return_value=window) as views:
            result = video.run_window_dispatch(self.module, "b2", "frames", "blob", [], self.cfg, None, self.original,
                                               self.expected)
        self.assertIs(result, window)
        self.assertEqual(views.call_args.args[1:4], ("b2", "df", True))
        self.assertEqual(video.snapshot()["windows_views_only"], 1)
        self.assertEqual(self.original.calls, [])


class _Rows:
    """A DataFrame stand-in that records the order of its repartition and its grouping."""

    def __init__(self, log: list, name: str = "groups") -> None:
        self.log, self.name = log, name

    def into_partitions(self, count: int) -> "_Rows":
        self.log.append(f"{self.name}.into_partitions({count})")
        return _Rows(self.log, "parts")

    def groupby(self, *keys: str) -> "_Rows":
        self.log.append(f"{self.name}.groupby({','.join(keys)})")
        return self

    def agg(self, *expressions) -> _Rows:
        self.log.append(f"{self.name}.agg({','.join(e.name for e in expressions)})")
        return _Rows(self.log, "batches")


class _Expression:
    def __init__(self, name: str) -> None:
        self.name = name

    def list_agg(self) -> "_Expression":
        return _Expression(f"{self.name}.list_agg()")

    def alias(self, name: str) -> "_Expression":
        return _Expression(f"{self.name} as {name}")


class _Plan(unittest.TestCase):
    """The two B2 plans build the same batch rows and differ only in where they repartition."""

    def setUp(self) -> None:
        video.reset_for_testing()
        functions = ModuleType("daft.functions")
        functions.to_struct = lambda *names: _Expression(f"to_struct({','.join(n.name for n in names)})")
        module = ModuleType("daft")
        module.col = lambda name: _Expression(f"col({name})")
        module.functions = functions
        patcher = mock.patch.dict("sys.modules", {"daft": module, "daft.functions": functions})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.cfg = SimpleNamespace(runner="ray", partitions=32)

    def tearDown(self) -> None:
        video.reset_for_testing()

    def test_pipeline_plan_repartitions_the_groups_before_the_batch_grouping(self) -> None:
        log: list[str] = []
        with _env(**{ENV_VIDEO_PLAN: PLAN_PIPELINE}):
            rows = _b2_batch_rows(None, _Rows(log), self.cfg, 32, video_plan())
        self.assertEqual(rows.name, "batches")
        self.assertEqual(log[:3], ["groups.into_partitions(32)", "parts.groupby(batch_id)", "parts.agg(to_struct(col(group_stream),col(targets),col(ranges),col(gops)).list_agg() as udfjit_plans,col(group_stream).list_agg() as group_streams,col(ranges).list_agg() as ranges_l)"])
        self.assertEqual(video.snapshot()["plan_pipeline_windows"], 1)
        self.assertEqual(video.snapshot()["plan_group_first_windows"], 0)

    def test_group_first_plan_groups_per_batch_before_the_single_repartition(self) -> None:
        log: list[str] = []
        with _env(**{ENV_VIDEO_PLAN: PLAN_GROUP_FIRST}):
            rows = _b2_batch_rows(None, _Rows(log), self.cfg, 32, video_plan())
        self.assertEqual([entry.split(".agg(")[0] for entry in log], ["groups.groupby(batch_id)", "groups", "batches.into_partitions(32)"])
        self.assertEqual(len(log), 3)
        self.assertEqual(video.snapshot()["plan_group_first_windows"], 1)

    def test_the_aggregation_is_the_same_in_both_plans(self) -> None:
        aggregations = []
        for plan in (PLAN_PIPELINE, PLAN_GROUP_FIRST):
            log: list[str] = []
            _b2_batch_rows(None, _Rows(log), self.cfg, 32, plan)
            aggregations.append([entry for entry in log if ".agg(" in entry][0].split(".agg(")[1])
        self.assertEqual(aggregations[0], aggregations[1])

    def test_a_single_partition_skips_the_repartition(self) -> None:
        for plan in (PLAN_PIPELINE, PLAN_GROUP_FIRST):
            log: list[str] = []
            _b2_batch_rows(None, _Rows(log), SimpleNamespace(runner="ray", partitions=1), 1, plan)
            self.assertFalse(any("into_partitions" in entry for entry in log), plan)
            log = []
            _b2_batch_rows(None, _Rows(log), SimpleNamespace(runner="native", partitions=32), 32, plan)
            self.assertFalse(any("into_partitions" in entry for entry in log), plan)

    def test_fused_b2_batches_counts_the_batches_of_the_window(self) -> None:
        log: list[str] = []
        requests = [{"batch_id": "a"}, {"batch_id": "b"}, {"batch_id": "a"}]
        with _env(**{ENV_VIDEO_PLAN: PLAN_GROUP_FIRST}), mock.patch.object(video, "_b2_groups", return_value=_Rows(log)):
            video.fused_b2_batches(None, "frames", requests, self.cfg)
        self.assertIn("batches.into_partitions(2)", log)
        self.assertEqual(video.snapshot()["fused_partitions"], 2)
        log = []
        with _env(**{ENV_VIDEO_PLAN: PLAN_GROUP_FIRST}), mock.patch.object(video, "_b2_groups", return_value=_Rows(log)):
            video.fused_b2_batches(None, "frames", requests, self.cfg, 16)   # the tasks pool passes its own count
        self.assertIn("batches.into_partitions(16)", log)


class _Install(unittest.TestCase):
    def setUp(self) -> None:
        video.reset_for_testing()
        self.module = _pipeline_module()
        self.original = _Recorder()
        self.module._run_window = self.original
        patcher = _seam_patch()
        patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self) -> None:
        video.reset_for_testing()

    def test_install_replaces_and_uninstall_restores(self) -> None:
        self.assertTrue(install_video_window(self.module, _fingerprints(self.module)))
        hooked = self.module._run_window
        self.assertIsNot(hooked, self.original)
        self.assertTrue(getattr(self.module, video._HOOK_FLAG))
        self.assertTrue(install_video_window(self.module), "a second install is a no-op")
        self.assertIs(self.module._run_window, hooked)
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_FUSE: "1"}), \
                mock.patch.object(video, "DAFT_SEAM", video.daft_fingerprints(sys.modules["daft"])), \
                mock.patch.object(video, "fused_table", side_effect=ValueError("x")):
            hooked("b2", "frames", "blob", [], SimpleNamespace(runner="ray", worker_tensor_size="1x1"), None)
        self.assertEqual(len(self.original.calls), 1, "the replaced window reaches the pipeline's own window")
        self.assertTrue(uninstall_video_window(self.module))
        self.assertIs(self.module._run_window, self.original)
        self.assertFalse(getattr(self.module, video._HOOK_FLAG, False))
        self.assertFalse(uninstall_video_window(self.module))

    def test_install_needs_the_pipeline_window(self) -> None:
        self.assertFalse(install_video_window(ModuleType("empty")))


class _FusedUDF(unittest.TestCase):
    def setUp(self) -> None:
        video.reset_for_testing()
        self.record: dict = {}
        self.decode = _FakeWrapper(_FakeFunc("decode", _decode_body, batch_size=4))
        self.assemble = _FakeWrapper(_FakeFunc("assemble", _assemble_body, batch_size=4))
        self.cfg = SimpleNamespace(udf_concurrency=8, udf_use_process=False)
        self.module = _pipeline_module()

    def tearDown(self) -> None:
        video.reset_for_testing()

    def _make(self, pool: str = "actors"):
        with mock.patch.dict("sys.modules", {"daft": _fake_daft(self.record)}):
            return make_fused_udf(self.module, self.cfg, self.decode, self.assemble, role="b2", pool=pool)

    def test_batch_method_reads_a_daft_batch_func(self) -> None:
        self.assertIs(batch_method(self.decode), self.decode._func)
        self.assertIsNone(batch_method(SimpleNamespace()))
        row = _FakeWrapper(_FakeFunc("row", _decode_body, 1))
        row._func.is_batch = False
        self.assertIsNone(batch_method(row))

    def test_actor_pool_uses_the_pipeline_cls_options(self) -> None:
        self._make()
        self.assertEqual(self.record["options"], {"max_concurrency": 8, "use_process": None})

    def test_tasks_pool_runs_without_an_actor_pool(self) -> None:
        self._make(pool="tasks")
        self.assertEqual(self.record["options"], {"use_process": False})

    def test_fused_call_runs_decode_then_assemble_per_batch(self) -> None:
        fused = self._make()
        plans = [
            [{"group_stream": "s", "targets": [{"slot": 0}], "ranges": [], "gops": []}] * 6,
            [{"group_stream": "t", "targets": [{"slot": 1}], "ranges": [], "gops": []}],
        ]
        result = fused(_Column(plans))
        # decode runs on slices of at most its batch size (4), in the field order of its method
        self.assertEqual([len(call[0]) for call in self.decode._func.calls], [4, 2, 1])
        self.assertEqual(self.decode._func.calls[0][0], ["s", "s", "s", "s"])
        self.assertEqual(self.decode._func.calls[2][1], [[{"slot": 1}]])
        # assemble receives every decode output of one batch, as list_agg would have handed them over
        self.assertEqual(len(self.assemble._func.calls), 2)
        self.assertEqual([len(o["items"]) for o in self.assemble._func.calls[0][0][0]], [1] * 6)
        self.assertEqual([row["slots"] for row in result], [[0] * 6, [1]])
        counts = video.snapshot()
        self.assertEqual((counts["fused_calls"], counts["fused_batches"]), (1, 2))

    def test_rejects_a_non_batch_method(self) -> None:
        row = _FakeWrapper(_FakeFunc("row", _decode_body, 1))
        row._func.is_batch = False
        with mock.patch.dict("sys.modules", {"daft": _fake_daft(self.record)}):
            with self.assertRaises(TypeError):
                make_fused_udf(self.module, self.cfg, row, self.assemble, role="b2")

    def test_column_exposes_to_pylist_only(self) -> None:
        column = _Column([1, 2])
        self.assertEqual(column.to_pylist(), [1, 2])
        self.assertIsNot(column.to_pylist(), column.values)


class _Guards(unittest.TestCase):
    def test_pipeline_fingerprints_report_a_missing_or_changed_function(self) -> None:
        module = _pipeline_module()
        expected = _fingerprints(module)
        self.assertIsNone(video.pipeline_source_matches(module, expected))
        delattr(module, "_binary_views")
        self.assertEqual(video.pipeline_source_matches(module, expected), "_binary_views")
        module._cls_kwargs = lambda cfg: {"other": True}
        self.assertEqual(video.pipeline_source_matches(module, expected), "_cls_kwargs")

    def test_daft_seam_is_checked_by_version_and_fingerprints(self) -> None:
        with _seam_patch():
            seam = video.daft_fingerprints(sys.modules["daft"])
            self.assertIsNone(video.daft_seam_matches(sys.modules["daft"], seam))
            other = _fake_daft_seam()
            other["daft"].__version__ = "0.8.0"
            self.assertEqual(video.daft_seam_matches(other["daft"], seam), "daft_version_mismatch")

            class Func:
                def __call__(self, *args, **kwargs) -> str:
                    return "eager, differently"
            changed = _fake_daft_seam()
            changed["daft.udf.udf_v2"].Func = Func
            with mock.patch.dict("sys.modules", changed):
                self.assertEqual(video.daft_seam_matches(sys.modules["daft"], seam), "daft_func_call_mismatch")

    def test_recorded_fingerprints_cover_every_dependency(self) -> None:
        self.assertEqual(tuple(video.PIPELINE_FINGERPRINTS), DEPENDS_ON)
        self.assertTrue(all(video.PIPELINE_FINGERPRINTS.values()))
        self.assertEqual(video.DAFT_SEAM["version"], video.DAFT_VERSION)
        self.assertTrue(all(video.DAFT_SEAM.values()))


class _Diagnostics(unittest.TestCase):
    def setUp(self) -> None:
        video.reset_for_testing()

    def tearDown(self) -> None:
        video.reset_for_testing()

    def test_snapshot_and_diagnostic_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory, _env(UDFJIT_COLUMNAR_DIAGNOSTIC_DIR=directory):
            video._count("windows_fused")
            video._add_time("collect_s", 0.25)
            video._fallback("runner_not_ray")
            video._record()
            path = Path(directory) / f"{video.DIAGNOSTIC_PREFIX}{os.getpid()}.json"
            body = json.loads(path.read_text())
        self.assertEqual(body["windows_fused"], 1)
        self.assertEqual(body["collect_s"], 0.25)
        self.assertEqual(body["fallback_reasons"], {"runner_not_ray": 1})
        self.assertEqual(body["pid"], os.getpid())

    def test_record_without_a_directory_writes_nothing(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("UDFJIT_COLUMNAR_DIAGNOSTIC_DIR", None)
            video._record()
        self.assertEqual(video.snapshot()["windows_fused"], 0)


@unittest.skipUnless(np is not None and pa is not None, "pyarrow and numpy are required")
class _CollectWindow(unittest.TestCase):
    """The chunk-wise collection equals the pipeline's ``combine_chunks`` extraction."""

    @staticmethod
    def _binary_views(arr):
        if len(arr) == 0:
            return []
        _, offsets_buf, data_buf = arr.buffers()[:3]
        off_t = np.int64 if pa.types.is_large_binary(arr.type) else np.int32
        offsets = np.frombuffer(offsets_buf, dtype=off_t)[arr.offset:arr.offset + len(arr) + 1]
        data = memoryview(data_buf) if data_buf is not None else memoryview(b"")
        valid = arr.is_valid().to_pylist()
        return [data[int(offsets[i]):int(offsets[i + 1])] if valid[i] else None for i in range(len(arr))]

    def _module(self) -> ModuleType:
        module = ModuleType("runner.ad_video_gop_dataloader")
        module.pixel_spec = lambda fmt: {"dtype": "uint8", "pixel_shape": (3,)}
        module.camera_order = lambda present: sorted(set(present))
        module._struct_columns = lambda arr: dict(zip([f.name for f in arr.type], arr.flatten()))
        module._binary_views = self._binary_views
        return module

    def _table(self, batches: int) -> pa.Table:
        meta_t = pa.struct([pa.field("history_index", pa.int64()), pa.field("camera_id", pa.string())])
        t_type = pa.struct([
            pa.field("tensor", pa.binary()), pa.field("tensor_shape", pa.list_(pa.int64())),
            pa.field("dtype", pa.string()), pa.field("layout", pa.string()), pa.field("valid", pa.list_(pa.bool_())),
            pa.field("meta", pa.list_(meta_t)), pa.field("decode_stats", pa.string()),
            pa.field("tensor_worker_pid", pa.int64()),
        ])
        rows = []
        for b in range(batches):
            pixels = bytes([b + 1] * (2 * 2 * 3))
            rows.append({"tensor": pixels, "tensor_shape": [1, 1, 2, 2, 3], "dtype": "uint8", "layout": "history,camera,H,W,C",
                         "valid": [True], "meta": [{"history_index": 0, "camera_id": "CAM_FRONT"}],
                         "decode_stats": json.dumps({"read_calls": b + 1, "worker_pids": [100 + b]}),
                         "tensor_worker_pid": 200 + b})
        arrays = [pa.array([rows[0]], type=t_type), pa.array(rows[1:], type=t_type)]
        return pa.table({
            "tensor_batch_id": pa.array([f"b{i}" for i in range(batches)]),
            "group_streams": pa.array([["s1", "s2"] for _ in range(batches)]),
            "ranges_l": pa.array([[{"read_start": 0, "read_end": 1}] for _ in range(2)] for _ in range(batches)),
            "t": pa.chunked_array(arrays, type=t_type),
        })

    def test_chunked_collection_matches_combined_extraction(self) -> None:
        module, cfg = self._module(), SimpleNamespace(pixel_format="rgb24")
        tbl = self._table(3)
        tensors, meta, stats, plan = collect_window(module, tbl, cfg, "b2")
        cols = module._struct_columns(tbl.column("t").combine_chunks())
        combined_views = module._binary_views(cols["tensor"])
        self.assertEqual(sorted(tensors), ["b0", "b1", "b2"])
        for i, bid in enumerate(tbl.column("tensor_batch_id").to_pylist()):
            arr = tensors[bid]["tensor"]
            self.assertEqual(arr.shape, (1, 1, 2, 2, 3))
            self.assertEqual(bytes(memoryview(arr).cast("B")), bytes(combined_views[i]))
            self.assertEqual(tensors[bid]["flat"].shape, (1, 2, 2, 3))
            self.assertTrue(tensors[bid]["valid"].all())
            self.assertEqual(tensors[bid]["history"], [0])
        self.assertEqual([m["camera_id"] for m in meta], ["CAM_FRONT"] * 3)
        self.assertEqual((stats["read_calls"], stats["worker_pids"], stats["tensor_worker_pids"], stats["groups"]), (6, [100, 101, 102], [200, 201, 202], 6))
        self.assertEqual(plan.num_rows, 6)
        self.assertEqual(plan.column("group_stream").to_pylist(), ["s1", "s2"] * 3)

    def test_views_point_into_their_own_chunk(self) -> None:
        module, cfg = self._module(), SimpleNamespace(pixel_format="rgb24")
        tbl = self._table(3)
        tensors, *_ = collect_window(module, tbl, cfg, "e")
        first, rest = tbl.column("t").chunks
        for bid, chunk, value in (("b0", first, 1), ("b1", rest, 2)):
            flat = tensors[bid]["flat"]
            self.assertEqual(bytes(memoryview(flat).cast("B")), bytes([value] * 12))
            buffer = module._struct_columns(chunk)["tensor"].buffers()[2]
            address = flat.__array_interface__["data"][0]
            self.assertTrue(buffer.address <= address and address + 12 <= buffer.address + buffer.size, bid)

    def test_empty_and_single_chunk_tables(self) -> None:
        module, cfg = self._module(), SimpleNamespace(pixel_format="rgb24")
        tensors, meta, stats, plan = collect_window(module, self._table(1), cfg, "b2")
        self.assertEqual(sorted(tensors), ["b0"])
        self.assertEqual(stats["worker_pids"], [100])
        self.assertEqual(plan.num_rows, 2)


class _WorkerStartup(unittest.TestCase):
    """The worker startup trim keeps one package out of ``import`` and fails loudly if it is used."""

    def setUp(self) -> None:
        video.reset_for_testing()
        self.root = tempfile.TemporaryDirectory()
        self.addCleanup(self.root.cleanup)
        self.package = "udfjit_fake_rest_client"
        base = Path(self.root.name)
        (base / self.package).mkdir()
        (base / self.package / "__init__.py").write_text("raise AssertionError('the real package executed')\n", encoding="utf-8")
        (base / self.package / "models.py").write_text("raise AssertionError('the real models executed')\n", encoding="utf-8")
        path = mock.patch.object(sys, "path", [self.root.name, *sys.path])
        path.start()
        self.addCleanup(path.stop)
        self.addCleanup(self._forget)
        self.addCleanup(lambda: [sys.meta_path.remove(f) for f in list(sys.meta_path) if isinstance(f, _TrimFinder)])

    def tearDown(self) -> None:
        video.reset_for_testing()

    def _forget(self) -> None:
        for name in [n for n in sys.modules if n == self.package or n.startswith(self.package + ".")]:
            del sys.modules[name]

    def test_switch_lists_the_trims_in_auto_mode_only(self) -> None:
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_WORKER_STARTUP: "Lance-Namespace, other"}):
            self.assertEqual(worker_startup_trims(), {TRIM_LANCE_NAMESPACE})
            self.assertEqual(video.snapshot()["startup_trim_unknown"], 1)
        with _env(**{MODE_VARIABLE: "off", ENV_VIDEO_WORKER_STARTUP: "lance-namespace"}):
            self.assertEqual(worker_startup_trims(), set())
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(ENV_VIDEO_WORKER_STARTUP, None)
            self.assertEqual(worker_startup_trims(), set())

    def test_trimmed_package_and_submodules_never_execute_and_refuse_use(self) -> None:
        self.assertTrue(install_trim(self.package))
        self.assertFalse(install_trim(self.package))
        module = __import__(self.package)
        self.assertIsInstance(module, _TrimmedModule)
        from udfjit_fake_rest_client.models import CreateTableRequest  # noqa: F401  (trimmed stand-in)
        import udfjit_fake_rest_client.api.client as client

        self.assertTrue(issubclass(CreateTableRequest, _NotLoaded))
        self.assertIsInstance(client, _TrimmedModule)
        with self.assertRaises(RuntimeError):
            CreateTableRequest()
        self.assertIs(__import__(self.package).models.CreateTableRequest, CreateTableRequest)
        self.assertTrue(all(name.startswith("__") for name in ("__name__", "__spec__")))
        with self.assertRaises(AttributeError):
            getattr(module, "__not_there__")

    def test_startup_runs_once_per_process_and_counts_the_trim(self) -> None:
        lance_available = importlib.util.find_spec("lance") is not None
        already_imported = LANCE_REST_CLIENT in sys.modules   # an earlier test may have imported lance
        with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_WORKER_STARTUP: TRIM_LANCE_NAMESPACE}):
            _worker_startup()
            _worker_startup()
        counts = video.snapshot()
        self.assertEqual((counts["startup_trim_installed"], counts["startup_trim_too_late"], counts["startup_trim_failed"]),
                         (0, 1, 0) if already_imported else (1, 0, 0))
        self.assertEqual(counts["startup_import_lance_failed"], 0 if lance_available else 1)
        self.assertEqual(counts["startup_import_lance_s"] > 0, lance_available)

    def test_startup_without_the_switch_leaves_imports_alone(self) -> None:
        with _env(**{MODE_VARIABLE: "auto"}):
            _worker_startup()
        counts = video.snapshot()
        self.assertEqual((counts["startup_trim_installed"], counts["startup_trim_too_late"]), (0, 0))
        self.assertFalse(any(isinstance(finder, _TrimFinder) and finder.package == LANCE_REST_CLIENT for finder in sys.meta_path))

    def test_trim_is_too_late_once_the_package_is_imported(self) -> None:
        fake = ModuleType(LANCE_REST_CLIENT)
        with mock.patch.dict(sys.modules, {LANCE_REST_CLIENT: fake}):
            self.assertFalse(install_trim(LANCE_REST_CLIENT))
            with _env(**{MODE_VARIABLE: "auto", ENV_VIDEO_WORKER_STARTUP: TRIM_LANCE_NAMESPACE}):
                _worker_startup()
        self.assertEqual(video.snapshot()["startup_trim_too_late"], 1)


@unittest.skipUnless(np is not None, "numpy is required")
class _Resize(unittest.TestCase):
    """The resize modes swap only the resizer attribute of the bound assembler."""

    def setUp(self) -> None:
        video.reset_for_testing()
        common = ModuleType("runner.ad_video_common")
        common.RESIZE_INTERPOLATION = "BILINEAR"
        common.pixel_spec = lambda fmt: {"dtype": "uint8", "pixel_shape": (3,), "bytes_per_pixel": 3}
        common.resize_pixels = lambda a, w, h, fmt="rgb24": np.full((h, w, 3), 7, dtype=np.uint8)
        cv2 = ModuleType("cv2")
        cv2.INTER_LINEAR, cv2.INTER_AREA = 1, 2
        cv2.resize = mock.Mock(side_effect=lambda a, dsize, interpolation: np.full((dsize[1], dsize[0], 3), interpolation, dtype=np.uint8))
        patcher = mock.patch.dict("sys.modules", {"runner.ad_video_common": common, "cv2": cv2})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.cv2 = cv2
        self.common = common

    def tearDown(self) -> None:
        video.reset_for_testing()

    def _assembler(self) -> SimpleNamespace:
        instance = SimpleNamespace(pixel_format="rgb24", resizer="pipeline")
        return SimpleNamespace(_daft_get_instance=lambda: instance, instance=instance)

    def test_setting(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(ENV_VIDEO_RESIZE, None)
            self.assertEqual(resize_mode(), "")
        with _env(**{ENV_VIDEO_RESIZE: "OpenCV-Linear"}):
            self.assertEqual(resize_mode(), RESIZE_OPENCV_LINEAR)
        with _env(**{ENV_VIDEO_RESIZE: "nearest"}):
            self.assertEqual(resize_mode(), "")
        self.assertEqual(video.snapshot()["resize_value_unknown"], 1)

    def test_opencv_modes_pass_the_interpolation_and_reshape(self) -> None:
        src = np.zeros((900, 1600, 3), dtype=np.uint8)
        for mode in (RESIZE_OPENCV_LINEAR, RESIZE_OPENCV_AREA):
            out = build_resizer(mode, "rgb24")(src, 1280, 704)
            self.assertEqual(out.shape, (704, 1280, 3))
            self.assertEqual(int(out[0, 0, 0]), self.cv2.INTER_LINEAR if mode == RESIZE_OPENCV_LINEAR else self.cv2.INTER_AREA)
        same = build_resizer(RESIZE_OPENCV_LINEAR, "rgb24")(src, 1600, 900)
        self.assertEqual(same.shape, (900, 1600, 3))
        self.assertEqual(self.cv2.resize.call_count, 2)
        odd = build_resizer(RESIZE_OPENCV_LINEAR, "rgb24")(np.zeros((4, 4, 3), dtype=np.float32), 2, 2)   # unsupported dtype
        self.assertEqual(int(odd[0, 0, 0]), 7)   # the pipeline's own function

    def test_swscale_views_reuses_the_pipeline_call_and_views_the_plane(self) -> None:
        calls = []
        frame = SimpleNamespace()
        plane = bytes(range(256)) * 2 + bytes(3840 * 704 - 512)
        out = SimpleNamespace(planes=[plane])
        reformatter = SimpleNamespace(reformat=lambda f, **kw: (calls.append(kw), out)[1])
        av = ModuleType("av")
        av.video = ModuleType("av.video")
        av.video.reformatter = ModuleType("av.video.reformatter")
        av.video.reformatter.VideoReformatter = lambda: reformatter
        av.VideoFrame = SimpleNamespace(from_ndarray=lambda a, format: frame)
        src = np.zeros((900, 1600, 3), dtype=np.uint8)
        with mock.patch.dict("sys.modules", {"av": av, "av.video": av.video, "av.video.reformatter": av.video.reformatter}):
            view = build_resizer(RESIZE_SWSCALE_VIEWS, "rgb24")(src, 1280, 704)
            padded = build_resizer(RESIZE_SWSCALE_VIEWS, "rgb24")(src, 640, 352)
        self.assertEqual(calls[0], {"width": 1280, "height": 704, "format": "rgb24", "interpolation": "BILINEAR", "threads": 1})
        self.assertEqual(view.shape, (704, 1280, 3))
        self.assertFalse(view.flags.writeable)
        self.assertEqual(view[0, 0, 1], 1)   # the plane's bytes, without a copy
        self.assertEqual(int(padded[0, 0, 0]), 7)   # a plane of another size takes the pipeline's function

    def test_apply_resize_swaps_the_resizer_once_per_process(self) -> None:
        assemble = self._assembler()
        with _env(**{ENV_VIDEO_RESIZE: RESIZE_OPENCV_LINEAR}):
            _apply_resize(assemble)
            _apply_resize(assemble)
        self.assertIsInstance(assemble.instance.resizer, _OpenCVResize)
        self.assertEqual(assemble.instance.resizer.pixel_format, "rgb24")
        self.assertEqual((video.snapshot()["resize_replaced"], video.snapshot()["resize_fallback"]), (1, 0))

    def test_apply_resize_without_the_switch_keeps_the_pipeline_resizer(self) -> None:
        assemble = self._assembler()
        _apply_resize(assemble)
        self.assertEqual(assemble.instance.resizer, "pipeline")
        self.assertEqual((video.snapshot()["resize_replaced"], video.snapshot()["resize_fallback"]), (0, 0))

    def test_apply_resize_counts_a_missing_seam(self) -> None:
        with _env(**{ENV_VIDEO_RESIZE: RESIZE_OPENCV_LINEAR}):
            _apply_resize(SimpleNamespace())
        self.assertEqual(video.snapshot()["resize_fallback"], 1)


if __name__ == "__main__":
    unittest.main()
