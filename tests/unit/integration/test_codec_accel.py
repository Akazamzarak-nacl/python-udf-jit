from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile
from dataclasses import replace
from pathlib import Path
from unittest import mock

from python_udf_jit.bootstrap import bootstrap_from_environment
from python_udf_jit.integration import codec_accel as ca
from tests.unit.integration.codec_accel_fixtures import synthetic_elf


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _synthetic_fixture(root: Path):
    driver = root / "scripts" / "data" / "build_nusc_h265_rosbag.py"
    driver.parent.mkdir(parents=True)
    driver.write_text("print('builder')\n", encoding="utf-8")

    ffmpeg = root / "env" / "bin" / "ffmpeg"
    ffmpeg.parent.mkdir(parents=True)
    ffmpeg.write_bytes(b"ffmpeg-original")
    original_lib = root / "env" / "lib" / "libx265.so.199"
    original_lib.parent.mkdir(parents=True)
    original_lib.write_bytes(b"x265-original")

    native = root / "native"
    native.mkdir()
    wrapper = native / "ffmpeg"
    wrapper.write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
    wrapper.chmod(0o755)
    native_lib = native / "libx265.so.199"
    native_lib.write_bytes(synthetic_elf())

    manifest = ca.CodecAccelManifest(
        schema_version=1,
        artifact_kind="codec-acceleration-manifest",
        platform="linux",
        machine="aarch64",
        cpu_features=("asimd", "i8mm"),
        driver_script_suffix="build_nusc_h265_rosbag.py",
        driver_script_sha256=_sha256(driver),
        original_ffmpeg_sha256=_sha256(ffmpeg),
        original_libx265_filename="libx265.so.199",
        original_libx265_sha256=_sha256(original_lib),
        wrapper_filename="ffmpeg",
        wrapper_sha256=_sha256(wrapper),
        native_libx265_filename="libx265.so.199",
        native_libx265_sha256=_sha256(native_lib),
    )
    paths = {
        "driver": driver,
        "ffmpeg": ffmpeg,
        "original_lib": original_lib,
        "native": native,
        "wrapper": wrapper,
        "native_lib": native_lib,
    }
    return manifest, paths


def _active_environment(native: Path) -> dict[str, str]:
    return {
        ca.ENABLE_ENV: "1",
        ca.NATIVE_DIR_ENV: str(native),
        "PATH": "/usr/bin",
    }


class ManifestTests(unittest.TestCase):
    def test_packaged_manifest_locks_expected_fingerprints(self) -> None:
        manifest = ca.load_manifest()
        self.assertEqual(manifest.schema_version, 1)
        self.assertEqual(manifest.artifact_kind, "codec-acceleration-manifest")
        self.assertEqual(manifest.platform, "linux")
        self.assertEqual(manifest.machine, "aarch64")
        self.assertEqual(
            set(manifest.cpu_features),
            {"asimd", "asimddp", "asimdhp", "atomics", "i8mm"},
        )
        self.assertEqual(
            manifest.driver_script_suffix,
            "build_nusc_h265_rosbag.py",
        )
        self.assertEqual(
            manifest.driver_script_sha256,
            "739967e124c240d2313fc3783e33c6cec8c8236019ac0102b8fb27c840138954",
        )
        self.assertEqual(
            manifest.original_ffmpeg_sha256,
            "ea0ae686ce0a22e935b0e84c894a977a041d69878db47fe199abff726a1d8833",
        )
        self.assertEqual(
            manifest.original_libx265_sha256,
            "9aaa8722262eb766d0244b559434a6719b69092594e54005aee890095ebdbf4c",
        )
        self.assertEqual(
            manifest.native_libx265_sha256,
            "864ab4a6d8fa7aa3b149e7c6e949ecbe14ef55c12afca7619c63e0156e3d32cc",
        )
        wrapper = (
            ca._RESOURCES_DIR / "codec_arm64" / manifest.wrapper_filename
        ).read_bytes()
        self.assertNotIn(b"\r", wrapper)
        self.assertEqual(hashlib.sha256(wrapper).hexdigest(), manifest.wrapper_sha256)

    def test_manifest_rejects_invalid_documents(self) -> None:
        original = json.loads(ca._manifest_path().read_text(encoding="utf-8"))
        mutations = [
            lambda document: document.update(schema_version=True),
            lambda document: document.update(artifact_kind="other"),
            lambda document: document["target"].update(cpu_features=[]),
            lambda document: document["target"].update(cpu_features=["asimd", 1]),
            lambda document: document["driver_script"].update(sha256="abc"),
            lambda document: document["native"]["libx265"].update(filename="x265.so.199"),
            lambda document: document.update(unexpected=True),
        ]
        for mutate in mutations:
            document = json.loads(json.dumps(original))
            mutate(document)
            with self.assertRaisesRegex(ca.CodecAccelError, "manifest_invalid"):
                ca._parse_manifest(document)

        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "manifest.json"
            with self.assertRaisesRegex(ca.CodecAccelError, "manifest_unreadable"):
                ca.load_manifest(path)
            path.write_text("{", encoding="utf-8")
            with self.assertRaisesRegex(ca.CodecAccelError, "manifest_unreadable"):
                ca.load_manifest(path)


class WrapperTests(unittest.TestCase):
    @unittest.skipUnless(
        os.name == "posix" and shutil.which("bash"),
        "requires POSIX Bash",
    )
    def test_wrapper_only_swaps_the_pinned_command(self) -> None:
        script = ca._packaged_wrapper_path()
        args = (
            "-hide_banner -loglevel error -y -f image2pipe -c:v mjpeg "
            "-framerate 12 -i - -c:v libx265 -preset medium -x265-params "
            "keyint=5:min-keyint=5:scenecut=0:open-gop=0:bframes=0:"
            "repeat-headers=1:info=0:pools=none:frame-threads=1:log-level=error "
            "-pix_fmt yuv420p -f hevc"
        ).split()
        args.append("camera output.hevc")
        commands = [
            (args, True),
            (["-version"], False),
            (args[:-1] + ["out.mp4"], False),
            ([value if value != "medium" else "fast" for value in args], False),
        ]
        for command, allowed in commands:
            code = (
                'function exec() { echo "${LD_PRELOAD:-none}"; exit 0; }; '
                'source "$0"'
            )
            result = subprocess.check_output(
                ["bash", "-c", code, str(script), *command],
                env={"_AD_ORIGINAL_FFMPEG": "dummy"},
                text=True,
            )
            expected = (
                str(script.parent / "libx265.so.199") if allowed else "none"
            )
            self.assertEqual(result.strip(), expected)

    @unittest.skipUnless(
        os.name == "posix" and shutil.which("bash"),
        "requires POSIX Bash",
    )
    def test_wrapper_traces_only_the_swapped_command(self) -> None:
        script = ca._packaged_wrapper_path()
        command = (
            "-hide_banner -loglevel error -y -f image2pipe -c:v mjpeg "
            "-framerate 12 -i - -c:v libx265 -preset medium -x265-params "
            "keyint=5:min-keyint=5:scenecut=0:open-gop=0:bframes=0:"
            "repeat-headers=1:info=0:pools=none:frame-threads=1:log-level=error "
            "-pix_fmt yuv420p -f hevc camera output.hevc"
        ).split()
        command[-1] = "camera output.hevc"
        command = command[:-2] + command[-1:]
        # `exec` is intercepted so the original encoder is never launched; the
        # wrapper must emit its trace marker before handing off.
        code = 'function exec() { :; }; source "$0"'
        # The trace is emitted before `exec` is intercepted; run it with the
        # original command dispatch and inspect the interceptor output only.
        result = subprocess.run(
            ["bash", "-c", code, str(script), *command],
            env={"_AD_ORIGINAL_FFMPEG": "dummy", "AD_DAFT_TRACE": "1"},
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertIn("[udf-jit-codec]", result.stderr)


class ActivationTests(unittest.TestCase):
    def _assert_reason(self, manifest, paths, env, argv, reason, **kwargs):
        options = {
            "platform_name": "linux",
            "machine": "aarch64",
            "cpu_features": (frozenset(manifest.cpu_features),),
            "ffmpeg_lookup": lambda _: str(paths["ffmpeg"]),
        }
        options.update(kwargs)
        result = ca._activate(env, argv, manifest, **options)
        self.assertFalse(result.active)
        self.assertEqual(result.reason, reason)
        return result

    def test_activates_with_matching_fingerprints_and_mutates_environment(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            manifest, paths = _synthetic_fixture(Path(temporary))
            env = _active_environment(paths["native"])
            result = ca._activate(
                env,
                [str(paths["driver"])],
                manifest,
                platform_name="linux",
                machine="aarch64",
                cpu_features=(frozenset(manifest.cpu_features),),
                ffmpeg_lookup=lambda _: str(paths["ffmpeg"]),
            )
            self.assertTrue(result.active)
            self.assertEqual(result.reason, "activated")
            self.assertEqual(result.native_dir, paths["native"].resolve())
            self.assertEqual(result.original_ffmpeg, paths["ffmpeg"].resolve())
            self.assertEqual(
                env[ca.ORIGINAL_FFMPEG_ENV],
                str(paths["ffmpeg"].resolve()),
            )
            self.assertEqual(
                env["PATH"],
                str(paths["native"].resolve()) + os.pathsep + "/usr/bin",
            )

    def test_rejects_disabled_and_configured_and_wrong_argv(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            manifest, paths = _synthetic_fixture(Path(temporary))
            driver = str(paths["driver"])
            env = _active_environment(paths["native"])
            self._assert_reason(
                manifest,
                paths,
                {ca.ENABLE_ENV: "0"},
                [driver],
                "disabled",
            )
            configured = _active_environment(paths["native"])
            configured[ca.PRELOAD_ENV] = "/tmp/other.so"
            self._assert_reason(
                manifest,
                paths,
                configured,
                [driver],
                "already_configured",
            )
            original = _active_environment(paths["native"])
            original[ca.ORIGINAL_FFMPEG_ENV] = "/usr/bin/ffmpeg"
            self._assert_reason(
                manifest,
                paths,
                original,
                [driver],
                "already_configured",
            )
            configured_child = _active_environment(paths["native"])
            configured_child[ca.ORIGINAL_FFMPEG_ENV] = "/usr/bin/ffmpeg"
            self._assert_reason(
                manifest,
                paths,
                configured_child,
                ["python"],
                "not_target_driver",
            )
            self._assert_reason(
                manifest,
                paths,
                _active_environment(paths["native"]),
                ["python"],
                "not_target_driver",
            )

    def test_rejects_platform_driver_cpu_and_ffmpeg_mismatches(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            manifest, paths = _synthetic_fixture(Path(temporary))
            driver = str(paths["driver"])
            env = _active_environment(paths["native"])
            self._assert_reason(
                manifest,
                paths,
                env,
                [driver],
                "unsupported_platform",
                platform_name="darwin",
            )
            self._assert_reason(
                manifest,
                paths,
                env,
                [driver],
                "unsupported_platform",
                machine="x86_64",
            )
            missing_driver = Path(temporary) / "build_nusc_h265_rosbag.py"
            self._assert_reason(
                manifest,
                paths,
                env,
                [str(missing_driver)],
                "driver_unreadable",
            )
            paths["driver"].write_text("changed\n", encoding="utf-8")
            self._assert_reason(
                manifest,
                paths,
                env,
                [driver],
                "driver_fingerprint_mismatch",
            )

            manifest, paths = _synthetic_fixture(Path(temporary) / "second")
            driver = str(paths["driver"])
            env = _active_environment(paths["native"])
            self._assert_reason(
                manifest,
                paths,
                env,
                [driver],
                "cpu_features_missing",
                cpu_features=(frozenset({"asimd"}),),
            )
            self._assert_reason(
                manifest,
                paths,
                env,
                [driver],
                "cpu_features_missing",
                cpu_features=(),
            )
            self._assert_reason(
                manifest,
                paths,
                env,
                [driver],
                "ffmpeg_unavailable",
                ffmpeg_lookup=lambda _: "ffmpeg",
            )
            self._assert_reason(
                manifest,
                paths,
                env,
                [driver],
                "ffmpeg_unavailable",
                ffmpeg_lookup=lambda _: None,
            )
            paths["ffmpeg"].write_bytes(b"ffmpeg-changed")
            self._assert_reason(
                manifest,
                paths,
                env,
                [driver],
                "ffmpeg_fingerprint_mismatch",
            )

            manifest, paths = _synthetic_fixture(Path(temporary) / "third")
            env = _active_environment(paths["native"])
            paths["original_lib"].write_bytes(b"x265-changed")
            self._assert_reason(
                manifest,
                paths,
                env,
                [str(paths["driver"])],
                "original_x265_fingerprint_mismatch",
            )

    def test_rejects_missing_or_mismatched_native_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            manifest, paths = _synthetic_fixture(root / "a")
            driver = [str(paths["driver"])]
            env = _active_environment(root / "missing-native")
            self._assert_reason(
                manifest,
                paths,
                env,
                driver,
                "native_dir_invalid",
            )

            manifest, paths = _synthetic_fixture(root / "b")
            paths["native_lib"].unlink()
            self._assert_reason(
                manifest,
                paths,
                _active_environment(paths["native"]),
                [str(paths["driver"])],
                "native_artifact_missing",
            )

            manifest, paths = _synthetic_fixture(root / "c")
            paths["wrapper"].chmod(0o644)
            self._assert_reason(
                manifest,
                paths,
                _active_environment(paths["native"]),
                [str(paths["driver"])],
                "native_artifact_missing",
            )

            manifest, paths = _synthetic_fixture(root / "d")
            paths["native_lib"].write_bytes(b"x265-wrong")
            self._assert_reason(
                manifest,
                paths,
                _active_environment(paths["native"]),
                [str(paths["driver"])],
                "native_artifact_fingerprint_mismatch",
            )

    def test_activation_rejects_wrong_native_soname_and_abi(self) -> None:
        cases = (
            (synthetic_elf(soname="libx265.so.216"), "native_soname_mismatch"),
            (
                synthetic_elf(
                    symbols=("x265_api_get_216", "x265_encoder_open_199")
                ),
                "native_abi_mismatch",
            ),
            (
                synthetic_elf(
                    symbols=("x265_api_get_199", "x265_encoder_open_216")
                ),
                "native_abi_mismatch",
            ),
            (synthetic_elf(machine=62), "native_arch_mismatch"),
            (synthetic_elf(object_type=2), "native_elf_invalid"),
            (b"not-an-elf", "native_elf_invalid"),
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for index, (payload, reason) in enumerate(cases):
                with self.subTest(index=index, reason=reason):
                    manifest, paths = _synthetic_fixture(root / f"case{index}")
                    paths["native_lib"].write_bytes(payload)
                    manifest = replace(
                        manifest,
                        native_libx265_sha256=hashlib.sha256(payload).hexdigest(),
                    )
                    self._assert_reason(
                        manifest,
                        paths,
                        _active_environment(paths["native"]),
                        [str(paths["driver"])],
                        reason,
                    )

    def test_activate_from_environment_is_fail_open(self) -> None:
        with mock.patch.object(ca, "load_manifest", side_effect=AssertionError):
            result = ca.activate_from_environment(
                {ca.ENABLE_ENV: "0"},
                ["python"],
            )
        self.assertEqual(result.reason, "disabled")

        with tempfile.TemporaryDirectory() as temporary:
            with mock.patch.object(
                ca,
                "_manifest_path",
                return_value=Path(temporary) / "missing.json",
            ):
                result = ca.activate_from_environment(
                    {ca.ENABLE_ENV: "1"},
                    ["python"],
                )
            self.assertFalse(result.active)
            self.assertEqual(result.reason, "manifest_invalid")


class InstallTests(unittest.TestCase):
    def _manifest_with_packaged_wrapper(self, native_library: bytes):
        wrapper = ca._packaged_wrapper_path().read_bytes()
        return ca.CodecAccelManifest(
            schema_version=1,
            artifact_kind="codec-acceleration-manifest",
            platform="linux",
            machine="aarch64",
            cpu_features=("asimd",),
            driver_script_suffix="build_nusc_h265_rosbag.py",
            driver_script_sha256="0" * 64,
            original_ffmpeg_sha256="1" * 64,
            original_libx265_filename="libx265.so.199",
            original_libx265_sha256="2" * 64,
            wrapper_filename="ffmpeg",
            wrapper_sha256=hashlib.sha256(wrapper).hexdigest(),
            native_libx265_filename="libx265.so.199",
            native_libx265_sha256=hashlib.sha256(native_library).hexdigest(),
        )

    def test_installs_from_wheel_and_directory_idempotently(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            library = synthetic_elf()
            manifest = self._manifest_with_packaged_wrapper(library)
            wheel = root / "runtime.whl"
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr("_ad_arm64/libx265.so.199", library)
            target = root / "installed"
            for _ in range(2):
                resolved = ca.install_native_artifacts(
                    wheel,
                    target,
                    manifest=manifest,
                )
                self.assertEqual(resolved, target.resolve())
                self.assertEqual(
                    (resolved / "libx265.so.199").read_bytes(),
                    library,
                )
                self.assertEqual(
                    (resolved / "ffmpeg").read_bytes(),
                    ca._packaged_wrapper_path().read_bytes(),
                )
                if os.name == "posix":
                    self.assertTrue(os.access(resolved / "ffmpeg", os.X_OK))

            source_dir = root / "source"
            (source_dir / "_ad_arm64").mkdir(parents=True)
            (source_dir / "_ad_arm64" / "libx265.so.199").write_bytes(library)
            target_dir = root / "installed-dir"
            ca.install_native_artifacts(
                source_dir,
                target_dir,
                manifest=manifest,
            )
            self.assertEqual(
                (target_dir / "libx265.so.199").read_bytes(),
                library,
            )

    def test_rejects_unverified_or_missing_sources(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            manifest = self._manifest_with_packaged_wrapper(synthetic_elf())
            wrong_wheel = root / "wrong.whl"
            with zipfile.ZipFile(wrong_wheel, "w") as archive:
                archive.writestr("_ad_arm64/libx265.so.199", b"wrong")
            with self.assertRaisesRegex(
                ca.CodecAccelError,
                "native_libx265_fingerprint_mismatch",
            ):
                ca.install_native_artifacts(
                    wrong_wheel,
                    root / "target",
                    manifest=manifest,
                )
            with self.assertRaisesRegex(
                ca.CodecAccelError,
                "native_source_missing",
            ):
                ca.install_native_artifacts(
                    root / "missing",
                    root / "target2",
                    manifest=manifest,
                )

            empty_wheel = root / "empty.whl"
            with zipfile.ZipFile(empty_wheel, "w") as archive:
                archive.writestr("other.txt", b"x")
            with self.assertRaisesRegex(
                ca.CodecAccelError,
                "native_source_missing",
            ):
                ca.install_native_artifacts(
                    empty_wheel,
                    root / "target3",
                    manifest=manifest,
                )

    def test_cli_reports_missing_native_dir(self) -> None:
        output = io.StringIO()
        with tempfile.TemporaryDirectory() as temporary, contextlib.redirect_stdout(output):
            code = ca.main(
                ["verify", "--native-dir", str(Path(temporary) / "absent")]
            )
        self.assertEqual(code, 2)
        document = json.loads(output.getvalue())
        self.assertEqual(document["status"], "fail")
        self.assertEqual(document["reason_code"], "native_dir_invalid")

    def test_install_and_verify_reject_bad_native_library_self_check(self) -> None:
        cases = (
            (synthetic_elf(soname="libx265.so.216"), "native_soname_mismatch"),
            (
                synthetic_elf(
                    symbols=("x265_api_get_216", "x265_encoder_open_199")
                ),
                "native_abi_mismatch",
            ),
            (b"not-an-elf", "native_elf_invalid"),
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for index, (payload, reason) in enumerate(cases):
                with self.subTest(index=index, reason=reason):
                    case_root = root / f"case{index}"
                    case_root.mkdir()
                    manifest = self._manifest_with_packaged_wrapper(payload)
                    source = case_root / "libx265.so.199"
                    source.write_bytes(payload)

                    with self.assertRaises(ca.CodecAccelError) as raised:
                        ca.install_native_artifacts(
                            source,
                            case_root / "target",
                            manifest=manifest,
                        )
                    self.assertEqual(raised.exception.reason_code, reason)

                    native_dir = case_root / "verify"
                    native_dir.mkdir()
                    (native_dir / "libx265.so.199").write_bytes(payload)
                    (native_dir / "ffmpeg").write_bytes(
                        ca._packaged_wrapper_path().read_bytes()
                    )
                    os.chmod(native_dir / "ffmpeg", 0o755)
                    with self.assertRaises(ca.CodecAccelError) as raised:
                        ca.verify_native_artifacts(native_dir, manifest=manifest)
                    self.assertEqual(raised.exception.reason_code, reason)

                    output = io.StringIO()
                    with contextlib.redirect_stdout(output), mock.patch.object(
                        ca, "load_manifest", return_value=manifest
                    ):
                        code = ca.main(
                            [
                                "install",
                                "--source",
                                str(source),
                                "--native-dir",
                                str(case_root / "cli"),
                            ]
                        )
                    self.assertEqual(code, 2)
                    self.assertEqual(
                        json.loads(output.getvalue())["reason_code"],
                        reason,
                    )

                    output = io.StringIO()
                    with contextlib.redirect_stdout(output), mock.patch.object(
                        ca, "load_manifest", return_value=manifest
                    ):
                        code = ca.main(
                            ["verify", "--native-dir", str(native_dir)]
                        )
                    self.assertEqual(code, 2)
                    self.assertEqual(
                        json.loads(output.getvalue())["reason_code"],
                        reason,
                    )


class BootstrapIntegrationTests(unittest.TestCase):
    def test_codec_accel_runs_when_udfjit_mode_is_off(self) -> None:
        env = {"UDFJIT_CODEC_ACCEL": "1", "UDFJIT_MODE": "off"}
        with mock.patch.dict(os.environ, env, clear=True), mock.patch.object(
            ca,
            "activate_from_environment",
        ) as activate:
            self.assertIsNone(bootstrap_from_environment())
        activate.assert_called_once_with()

    def test_codec_accel_is_not_called_when_switch_is_off_or_invalid(self) -> None:
        for env in (
            {"UDFJIT_MODE": "off"},
            {"UDFJIT_OTHER": "1", "UDFJIT_MODE": "off"},
            {"UDFJIT_CODEC_ACCEL": "off", "UDFJIT_MODE": "off"},
        ):
            with mock.patch.dict(os.environ, env, clear=True), mock.patch.object(
                ca,
                "activate_from_environment",
            ) as activate:
                self.assertIsNone(bootstrap_from_environment())
            activate.assert_not_called()


if __name__ == "__main__":
    unittest.main()
