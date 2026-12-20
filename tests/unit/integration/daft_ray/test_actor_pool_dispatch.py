"""Least-loaded task dispatch for Daft actor pools, and its bootstrap hook.

The dispatch tests use a stand-in for ``daft.execution.ray_actor_pool_udf`` and need
neither Daft nor Ray. The execution test runs a real pool on Ray and is skipped when
either is not importable.
"""
from __future__ import annotations

import asyncio
import json
import os
import random
import tempfile
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest import mock

try:
    import daft
    import ray
except Exception:  # pragma: no cover - environment without Daft or Ray
    daft = None
    ray = None

from python_udf_jit.bootstrap import (
    _POST_IMPORT_HOOKS,
    bootstrap_from_environment,
    install_actor_pool_dispatch_hook,
)
from python_udf_jit.integration.daft_ray.actor_pool_dispatch import (
    ENV_ACTOR_DISPATCH,
    LEAST_LOADED,
    TARGET_MODULE,
    PoolRegistry,
    actor_dispatch_requested,
    install_least_loaded_dispatch,
    reset_for_testing,
    snapshot,
    uninstall_least_loaded_dispatch,
)


def _open_gate() -> asyncio.Event:
    gate = asyncio.Event()
    gate.set()
    return gate


class _Remote:
    def __init__(self, actor, value, gate):
        self.actor = actor
        self.value = value
        self.gate = gate

    def __await__(self):
        return self._wait().__await__()

    async def _wait(self):
        await self.gate.wait()
        self.actor.calls.append(self.value)
        return self.value


class _Actor:
    def __init__(self, rank, gate):
        self.rank = rank
        self.calls = []
        self.eval_input = SimpleNamespace(remote=lambda value: _Remote(self, value, gate))


def fake_pool_module():
    """The two names of ``daft.execution.ray_actor_pool_udf`` that the hook wraps."""

    module = ModuleType(TARGET_MODULE)
    gate = _open_gate()

    class UDFActorHandle:
        def __init__(self, actor):
            self.actor = actor

        async def eval_input(self, input):
            return await self.actor.eval_input.remote(input)

    async def start_udf_actors(num_actors=4):
        return [UDFActorHandle(_Actor(rank, gate)) for rank in range(num_actors)]

    module.UDFActorHandle = UDFActorHandle
    module.start_udf_actors = start_udf_actors
    return module


class LeastLoadedDispatchTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        reset_for_testing()
        self.module = fake_pool_module()
        self.original_start = self.module.start_udf_actors
        self.original_eval = self.module.UDFActorHandle.eval_input

    async def asyncTearDown(self):
        reset_for_testing()

    async def test_install_refuses_a_module_without_the_names(self):
        self.assertFalse(install_least_loaded_dispatch(ModuleType("empty")))
        self.assertFalse(install_least_loaded_dispatch(SimpleNamespace()))

    async def test_spreads_the_tasks_of_a_pool_evenly(self):
        self.assertTrue(install_least_loaded_dispatch(self.module))
        handles = await self.module.start_udf_actors(4)
        chosen = random.Random(3).choices(handles, k=12)
        results = [await asyncio.create_task(handle.eval_input(index)) for index, handle in enumerate(chosen)]
        self.assertEqual(results, list(range(12)))
        calls = [handle.actor.calls for handle in handles]
        self.assertEqual(sorted(sum(calls, [])), list(range(12)))
        self.assertEqual([len(actor_calls) for actor_calls in calls], [3, 3, 3, 3])
        # The four tasks that start together go to four different actors.
        self.assertEqual(len({calls.index(actor_calls) for actor_calls in calls if 0 in actor_calls or 1 in actor_calls or 2 in actor_calls or 3 in actor_calls}), 4)
        self.assertEqual(snapshot()["routed"], 12)
        self.assertEqual(snapshot()["kept"], 0)

    async def test_first_tasks_go_to_idle_actors_before_any_actor_queues(self):
        gate = _open_gate()
        handles = [self.module.UDFActorHandle(_Actor(rank, gate)) for rank in range(3)]
        registry = PoolRegistry(handles)
        ranks = [await registry.acquire() for _ in range(3)]
        self.assertEqual([rank for rank, _ in ranks], [0, 1, 2])
        self.assertEqual([handle for _, handle in ranks], handles)
        # Every actor now holds one task in flight, so the first one queues a second task.
        self.assertEqual(await registry.acquire(), (0, handles[0]))
        await registry.release(0)
        await registry.release(1)
        # Actors 0 and 1 are idle again; 0 has more tasks so far, so 1 goes next.
        self.assertEqual(await registry.acquire(), (1, handles[1]))
        self.assertEqual(await registry.totals(), [2, 2, 1])

    async def test_a_registered_pool_avoids_an_actor_whose_task_is_in_flight(self):
        install_least_loaded_dispatch(self.module)
        handles = await self.module.start_udf_actors(3)
        gate = handles[0].actor.eval_input.remote(0).gate
        gate.clear()
        pending = [asyncio.create_task(handles[1].eval_input(index)) for index in range(3)]
        await asyncio.sleep(0)
        self.assertEqual([handle.actor.calls for handle in handles], [[], [], []])
        gate.set()
        await asyncio.gather(*pending)
        self.assertEqual([len(handle.actor.calls) for handle in handles], [1, 1, 1])

    async def test_a_handle_outside_any_pool_keeps_its_own_actor(self):
        install_least_loaded_dispatch(self.module)
        await self.module.start_udf_actors(3)
        lonely = self.module.UDFActorHandle(_Actor(9, _open_gate()))
        self.assertEqual(await lonely.eval_input("x"), "x")
        self.assertEqual(lonely.actor.calls, ["x"])
        self.assertEqual(snapshot()["kept"], 1)

    async def test_counters_are_written_to_the_diagnostics_directory(self):
        with tempfile.TemporaryDirectory() as directory, mock.patch.dict(
            os.environ, {"UDFJIT_COLUMNAR_DIAGNOSTIC_DIR": directory}
        ):
            install_least_loaded_dispatch(self.module)
            handles = await self.module.start_udf_actors(2)
            await handles[0].eval_input("a")
            await handles[0].eval_input("b")
            body = json.loads((Path(directory) / f"actor-dispatch-{os.getpid()}.json").read_text())
        self.assertEqual((body["pools"], body["routed"], body["kept"]), (1, 2, 0))
        self.assertEqual(body["pool_totals"], [[1, 1]])

    async def test_install_is_idempotent_and_uninstall_restores_the_originals(self):
        self.assertTrue(install_least_loaded_dispatch(self.module))
        hooked_start = self.module.start_udf_actors
        self.assertTrue(install_least_loaded_dispatch(self.module))
        self.assertIs(self.module.start_udf_actors, hooked_start)
        self.assertTrue(uninstall_least_loaded_dispatch(self.module))
        self.assertIs(self.module.start_udf_actors, self.original_start)
        self.assertIs(self.module.UDFActorHandle.eval_input, self.original_eval)
        self.assertFalse(uninstall_least_loaded_dispatch(self.module))

    async def test_the_wrapped_start_passes_its_arguments_through(self):
        seen = {}

        async def start_udf_actors(projection, num_actors, *, num_cpus_per_actor):
            seen.update(projection=projection, num_actors=num_actors, cpus=num_cpus_per_actor)
            return [self.module.UDFActorHandle(_Actor(rank, _open_gate())) for rank in range(num_actors)]

        self.module.start_udf_actors = start_udf_actors
        install_least_loaded_dispatch(self.module)
        handles = await self.module.start_udf_actors("proj", 2, num_cpus_per_actor=0.5)
        self.assertEqual(seen, {"projection": "proj", "num_actors": 2, "cpus": 0.5})
        self.assertEqual(len(handles), 2)
        # Only an identifier and an object reference travel with a handle, so Daft can still pickle it.
        self.assertEqual(handles[0]._udfjit_pool, handles[1]._udfjit_pool)
        self.assertEqual([name for name in vars(handles[0])], ["actor", "_udfjit_pool"])


class DispatchSwitchTest(unittest.TestCase):
    def setUp(self):
        self._saved = {name: os.environ.get(name) for name in (ENV_ACTOR_DISPATCH, "UDFJIT_MODE")}
        _POST_IMPORT_HOOKS.clear()

    def tearDown(self):
        for name, value in self._saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        _POST_IMPORT_HOOKS.clear()

    def test_the_switch_follows_the_mode(self):
        os.environ["UDFJIT_MODE"] = "auto"
        os.environ[ENV_ACTOR_DISPATCH] = LEAST_LOADED
        self.assertTrue(actor_dispatch_requested())
        os.environ[ENV_ACTOR_DISPATCH] = "1"
        self.assertTrue(actor_dispatch_requested())
        os.environ[ENV_ACTOR_DISPATCH] = "off"
        self.assertFalse(actor_dispatch_requested())
        os.environ[ENV_ACTOR_DISPATCH] = LEAST_LOADED
        os.environ["UDFJIT_MODE"] = "off"
        self.assertFalse(actor_dispatch_requested())

    def test_bootstrap_registers_the_hook_for_the_pool_module(self):
        os.environ["UDFJIT_MODE"] = "auto"
        os.environ[ENV_ACTOR_DISPATCH] = LEAST_LOADED
        with mock.patch("sys.meta_path", list(__import__("sys").meta_path)):
            bootstrap_from_environment()
            self.assertIn(TARGET_MODULE, _POST_IMPORT_HOOKS)
        os.environ[ENV_ACTOR_DISPATCH] = "off"
        with mock.patch("sys.meta_path", list(__import__("sys").meta_path)):
            self.assertIsNone(install_actor_pool_dispatch_hook())


REAL_POOL_SCRIPT = """
import json, os, sys
from pathlib import Path
import daft, ray
directory = sys.argv[1]
ray.init(num_cpus=4, include_dashboard=False, logging_level="ERROR")
daft.set_runner_ray()

@daft.udf(return_dtype=daft.DataType.int64(), use_process=True, concurrency=4, num_cpus=0.5)
def add_one(values):
    return [value + 1 for value in values.to_pylist()]

frame = daft.from_pydict({"value": list(range(16))}).into_partitions(16)
result = frame.with_column("next", add_one(daft.col("value"))).collect()
assert result.to_pydict()["next"] == list(range(1, 17))
records = [json.loads(path.read_text()) for path in Path(directory).glob("actor-dispatch-*.json")]
print(json.dumps(records))
"""


@unittest.skipUnless(daft is not None and ray is not None, "Daft or Ray is not importable")
class RealActorPoolTest(unittest.TestCase):
    def test_every_actor_of_a_pool_gets_the_same_number_of_partitions(self):
        """The hook reaches the processes that schedule the pool through the environment.

        The pipeline runs in a fresh interpreter: other tests of the suite patch Daft's
        runner in this process, and those patches do not belong in a real execution.
        """

        import subprocess
        import sys

        import python_udf_jit

        with tempfile.TemporaryDirectory() as directory:
            # A fresh interpreter in a Ray worker starts with the same entry point the
            # deployment uses: the environment bootstrap.
            Path(directory, "bootstrap").mkdir()
            Path(directory, "bootstrap", "sitecustomize.py").write_text(
                "import python_udf_jit.bootstrap as bootstrap\nbootstrap.bootstrap_from_environment()\n"
            )
            environment = dict(
                os.environ,
                UDFJIT_MODE="auto",
                **{ENV_ACTOR_DISPATCH: LEAST_LOADED, "UDFJIT_COLUMNAR_DIAGNOSTIC_DIR": directory},
                PYTHONPATH=os.pathsep.join(
                    [str(Path(directory, "bootstrap")), str(Path(python_udf_jit.__file__).parent.parent)]
                    + sys.path
                ),
            )
            completed = subprocess.run(
                [sys.executable, "-c", REAL_POOL_SCRIPT, directory],
                env=environment,
                capture_output=True,
                text=True,
                timeout=600,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr[-3000:])
            records = json.loads(completed.stdout.strip().splitlines()[-1])
        routed = sum(record["routed"] for record in records)
        kept = sum(record["kept"] for record in records)
        self.assertEqual((routed, kept), (16, 0), records)
        per_actor = [0] * 4
        for record in records:
            for pool in record["pool_totals"]:
                for rank, count in enumerate(pool):
                    per_actor[rank] += count
        self.assertEqual(per_actor, [4, 4, 4, 4], records)


