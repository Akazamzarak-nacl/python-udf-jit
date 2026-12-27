from __future__ import annotations

import importlib.abc
import importlib.machinery
import os
import sys
import threading
from collections.abc import Callable
from types import ModuleType
from typing import Any


_POST_IMPORT_LOCK = threading.RLock()
_POST_IMPORT_HOOKS: dict[str, "PostImportHook"] = {}


class _CallbackLoader(importlib.abc.Loader):
    def __init__(self, loader: importlib.abc.Loader, hook: "PostImportHook"):
        self._loader = loader
        self._hook = hook

    def create_module(self, spec):
        creator = getattr(self._loader, "create_module", None)
        return creator(spec) if creator is not None else None

    def exec_module(self, module: ModuleType) -> None:
        self._loader.exec_module(module)
        self._hook.complete(module)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._loader, name)


class PostImportHook(importlib.abc.MetaPathFinder):
    def __init__(self, module_name: str, callback: Callable[[ModuleType], Any]):
        self.module_name = module_name
        self._callback = callback
        self._active = True

    def find_spec(self, fullname, path=None, target=None):
        if not self._active or fullname != self.module_name:
            return None
        spec = importlib.machinery.PathFinder.find_spec(fullname, path, target)
        if spec is None or spec.loader is None:
            return None
        spec.loader = _CallbackLoader(spec.loader, self)
        return spec

    def complete(self, module: ModuleType) -> None:
        try:
            self._callback(module)
        except Exception:
            if os.environ.get("UDFJIT_DIAGNOSTICS", "off") != "off":
                raise
            # Bootstrap is fail-open by contract. The adapter emits details once it
            # is importable; a bootstrap failure must not fail `import daft`.
            self.uninstall()
        else:
            self.uninstall()

    def uninstall(self) -> None:
        with _POST_IMPORT_LOCK:
            if self in sys.meta_path:
                sys.meta_path.remove(self)
            if _POST_IMPORT_HOOKS.get(self.module_name) is self:
                _POST_IMPORT_HOOKS.pop(self.module_name, None)
            self._active = False


def install_post_import_hook(
    module_name: str, callback: Callable[[ModuleType], Any]
) -> PostImportHook:
    """Install one exact-name callback without importing the target eagerly."""

    with _POST_IMPORT_LOCK:
        existing = _POST_IMPORT_HOOKS.get(module_name)
        if existing is not None:
            return existing
        hook = PostImportHook(module_name, callback)
        module = sys.modules.get(module_name)
        if module is not None:
            hook._active = False
        else:
            _POST_IMPORT_HOOKS[module_name] = hook
            sys.meta_path.insert(0, hook)
            return hook
    hook.complete(module)
    return hook


def _install_daft_hooks(module: ModuleType) -> None:
    from python_udf_jit.integration.daft_ray.control import (
        install_default_daft_hooks,
    )

    result = install_default_daft_hooks(module)
    if (
        os.environ.get("UDFJIT_DIAGNOSTICS", "off") != "off"
        and result.status.value not in {"installed", "already_installed"}
    ):
        raise RuntimeError(
            f"diagnostic_bootstrap_failed:{result.reason}"
        )


def _install_minhash_union_find(module: ModuleType) -> None:
    from python_udf_jit.integration.daft_ray.minhash_union_find import (
        install_union_find_propagation,
    )

    install_union_find_propagation(module)


def _install_minhash_union_find_native(module: ModuleType) -> None:
    from python_udf_jit.integration.daft_ray.minhash_union_find import (
        install_union_find_native_propagation,
    )

    install_union_find_native_propagation(module)


def install_minhash_union_find_hook() -> PostImportHook | None:
    """Hook ``runner.minhash_lsh`` when ``UDFJIT_MINHASH_UNION_FIND=1``, else ``None``."""

    from python_udf_jit.integration.daft_ray.minhash_union_find import (
        TARGET_MODULE,
        minhash_union_find_requested,
    )

    if not minhash_union_find_requested():
        return None
    return install_post_import_hook(TARGET_MODULE, _install_minhash_union_find)


def install_minhash_union_find_native_hook() -> PostImportHook | None:
    """Hook ``runner.native_propagation`` under the same switch, else ``None``."""

    from python_udf_jit.integration.daft_ray.minhash_union_find import (
        NATIVE_MODULE,
        minhash_union_find_requested,
    )

    if not minhash_union_find_requested():
        return None
    return install_post_import_hook(NATIVE_MODULE, _install_minhash_union_find_native)


def _install_filter_actor_pool(module: ModuleType) -> None:
    from python_udf_jit.integration.daft_ray.filter_actor_pool import (
        install_filter_actor_pool,
    )

    install_filter_actor_pool(module)


def install_filter_actor_pool_hook() -> PostImportHook | None:
    """Hook ``runner.pipeline_builder`` when ``UDFJIT_FILTER_ACTOR_POOL=1``, else ``None``."""

    from python_udf_jit.integration.daft_ray.filter_actor_pool import (
        TARGET_MODULE,
        filter_actor_pool_requested,
    )

    if not filter_actor_pool_requested():
        return None
    return install_post_import_hook(TARGET_MODULE, _install_filter_actor_pool)


def _install_parallel_lance_sink(module: ModuleType) -> None:
    from python_udf_jit.integration.daft_ray.lance_parallel_sink import (
        install_parallel_lance_sink,
    )

    install_parallel_lance_sink(module)


def install_parallel_lance_sink_hook() -> PostImportHook | None:
    """Hook ``lance.fragment`` when ``UDFJIT_LANCE_SINK_WORKERS`` is 2 or more, else ``None``."""

    from python_udf_jit.integration.daft_ray.lance_parallel_sink import (
        TARGET_MODULE,
        lance_sink_workers,
    )

    if not lance_sink_workers():
        return None
    return install_post_import_hook(TARGET_MODULE, _install_parallel_lance_sink)


def _install_least_loaded_dispatch(module: ModuleType) -> None:
    from python_udf_jit.integration.daft_ray.actor_pool_dispatch import (
        install_least_loaded_dispatch,
    )

    install_least_loaded_dispatch(module)


def install_actor_pool_dispatch_hook() -> PostImportHook | None:
    """Hook ``daft.execution.ray_actor_pool_udf`` when ``UDFJIT_ACTOR_POOL_DISPATCH`` asks for it."""

    from python_udf_jit.integration.daft_ray.actor_pool_dispatch import (
        TARGET_MODULE,
        actor_dispatch_requested,
    )

    if not actor_dispatch_requested():
        return None
    return install_post_import_hook(TARGET_MODULE, _install_least_loaded_dispatch)


def _install_video_window(module: ModuleType) -> None:
    from python_udf_jit.integration.daft_ray.video_fused_window import (
        install_video_window,
    )

    install_video_window(module)


def install_video_window_hook() -> PostImportHook | None:
    """Hook ``runner.ad_video_gop_dataloader`` when a video window switch asks for it."""

    from python_udf_jit.integration.daft_ray.video_fused_window import (
        TARGET_MODULE,
        video_window_requested,
    )

    if not video_window_requested():
        return None
    return install_post_import_hook(TARGET_MODULE, _install_video_window)


def bootstrap_from_environment() -> PostImportHook | None:
    """Lightweight `.pth` entry: never import Daft/Ray in off mode or eagerly.

    Returns the Daft hook, which is ``None`` in ``off`` mode. The other hooks follow
    ``UDFJIT_MODE`` as well and only install in ``auto`` mode:
    ``UDFJIT_MINHASH_UNION_FIND=1`` hooks the MinHash grouping on both of its paths
    (``runner.minhash_lsh`` and the pipeline's ``runner.native_propagation``),
    ``UDFJIT_FILTER_ACTOR_POOL=1`` hooks the pipeline's filter factory,
    ``UDFJIT_LANCE_SINK_WORKERS=N`` (2 or more) hooks the Lance fragment writer,
    ``UDFJIT_ACTOR_POOL_DISPATCH=least-loaded`` hooks the task dispatch of Daft's
    actor pools, and ``UDFJIT_VIDEO_FUSE_DECODE_TENSOR=1`` or
    ``UDFJIT_VIDEO_COLLECT_VIEWS=1`` hooks the window runner of the ADS video dataloader.
    The entry only registers post-import hooks and imports neither
    Daft nor Lance.
    """

    daft_hook = None
    if os.environ.get("UDFJIT_MODE", "off") != "off":
        daft_hook = install_post_import_hook("daft", _install_daft_hooks)
    install_minhash_union_find_hook()
    install_minhash_union_find_native_hook()
    install_filter_actor_pool_hook()
    install_parallel_lance_sink_hook()
    install_actor_pool_dispatch_hook()
    install_video_window_hook()
    return daft_hook
