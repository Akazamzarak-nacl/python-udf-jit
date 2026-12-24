"""AArch64 video codec acceleration hooked into the UDF-JIT startup path.

The activation is a startup bootstrap side effect controlled by
``UDFJIT_CODEC_ACCEL``, independent from ``UDFJIT_MODE``. For a verified
``build_nusc_h265_rosbag.py`` process it points ``_AD_ORIGINAL_FFMPEG`` and
``PATH`` at the packaged ``ffmpeg`` wrapper, which loads the verified AArch64
x265 library for the pinned RGB24 encoder command only.

The native replacement ``libx265.so.199`` is a deployment-layer trusted
artifact: the pure-Python wheel carries only the wrapper script and this
module's locked manifest. Deploy it with ``python -m
python_udf_jit.integration.codec_accel install --source <wheel-or-dir>``.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import sys
import tempfile
import zipfile
from collections.abc import Mapping, MutableMapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from python_udf_jit.integration.codec_accel_elf import check_native_library

ENABLE_ENV = "UDFJIT_CODEC_ACCEL"
NATIVE_DIR_ENV = "UDFJIT_CODEC_NATIVE_DIR"
TRACE_ENV = "AD_DAFT_TRACE"
ORIGINAL_FFMPEG_ENV = "_AD_ORIGINAL_FFMPEG"
PRELOAD_ENV = "LD_PRELOAD"

_MANIFEST_FILENAME = "codec-acceleration-manifest.json"
_NATIVE_DIRNAME = "codec_arm64"
_RESOURCES_DIR = Path(__file__).resolve().parent.parent / "resources"
_TRUTHY_VALUES = frozenset({"1", "true", "yes", "on"})
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_NATIVE_LIBRARY_FILENAME = re.compile(r"^libx265\.so\.\d+$")


class CodecAccelError(RuntimeError):
    """A manifest, native artifact, or installation contract violation."""

    def __init__(self, reason_code: str) -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code


@dataclass(frozen=True)
class CodecAccelManifest:
    schema_version: int
    artifact_kind: str
    platform: str
    machine: str
    cpu_features: tuple[str, ...]
    driver_script_suffix: str
    driver_script_sha256: str
    original_ffmpeg_sha256: str
    original_libx265_filename: str
    original_libx265_sha256: str
    wrapper_filename: str
    wrapper_sha256: str
    native_libx265_filename: str
    native_libx265_sha256: str


@dataclass(frozen=True)
class ActivationResult:
    active: bool
    reason: str
    native_dir: Path | None = None
    original_ffmpeg: Path | None = None


def _manifest_path() -> Path:
    return _RESOURCES_DIR / _MANIFEST_FILENAME


def _packaged_wrapper_path() -> Path:
    return _RESOURCES_DIR / _NATIVE_DIRNAME / "ffmpeg"


def _invalid_manifest() -> CodecAccelError:
    return CodecAccelError("manifest_invalid")


def _mapping(document: object, keys: set[str]) -> dict[str, object]:
    if not isinstance(document, dict) or set(document) != keys:
        raise _invalid_manifest()
    return document


def _string(value: object, *, allow_empty: bool = False) -> str:
    if (
        not isinstance(value, str)
        or (not value and not allow_empty)
        or any(ord(character) < 0x21 or ord(character) > 0x7E for character in value)
    ):
        raise _invalid_manifest()
    return value


def _sha256_value(value: object) -> str:
    text = _string(value)
    if _SHA256.fullmatch(text) is None:
        raise _invalid_manifest()
    return text


def _parse_manifest(document: object) -> CodecAccelManifest:
    root = _mapping(
        document,
        {"schema_version", "artifact_kind", "target", "driver_script", "original", "native"},
    )
    if (
        type(root["schema_version"]) is not int
        or root["schema_version"] != 1
        or root["artifact_kind"] != "codec-acceleration-manifest"
    ):
        raise _invalid_manifest()

    target = _mapping(root["target"], {"platform", "machine", "cpu_features"})
    raw_features = target["cpu_features"]
    if not isinstance(raw_features, list) or not raw_features:
        raise _invalid_manifest()
    cpu_features = tuple(_string(item) for item in raw_features)
    if len(set(cpu_features)) != len(cpu_features):
        raise _invalid_manifest()

    driver = _mapping(root["driver_script"], {"suffix", "sha256"})
    original = _mapping(root["original"], {"ffmpeg_sha256", "libx265"})
    original_lib = _mapping(original["libx265"], {"filename", "sha256"})
    native = _mapping(root["native"], {"wrapper", "libx265"})
    wrapper = _mapping(native["wrapper"], {"filename", "sha256"})
    native_lib = _mapping(native["libx265"], {"filename", "sha256"})
    native_libx265_filename = _string(native_lib["filename"])
    if _NATIVE_LIBRARY_FILENAME.fullmatch(native_libx265_filename) is None:
        raise _invalid_manifest()

    return CodecAccelManifest(
        schema_version=1,
        artifact_kind="codec-acceleration-manifest",
        platform=_string(target["platform"]),
        machine=_string(target["machine"]),
        cpu_features=cpu_features,
        driver_script_suffix=_string(driver["suffix"]),
        driver_script_sha256=_sha256_value(driver["sha256"]),
        original_ffmpeg_sha256=_sha256_value(original["ffmpeg_sha256"]),
        original_libx265_filename=_string(original_lib["filename"]),
        original_libx265_sha256=_sha256_value(original_lib["sha256"]),
        wrapper_filename=_string(wrapper["filename"]),
        wrapper_sha256=_sha256_value(wrapper["sha256"]),
        native_libx265_filename=native_libx265_filename,
        native_libx265_sha256=_sha256_value(native_lib["sha256"]),
    )


def load_manifest(path: str | os.PathLike[str] | None = None) -> CodecAccelManifest:
    manifest_path = _manifest_path() if path is None else Path(path)
    try:
        document = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CodecAccelError("manifest_unreadable") from error
    return _parse_manifest(document)


def codec_accel_requested(environment: Mapping[str, str]) -> bool:
    return environment.get(ENABLE_ENV, "").strip().lower() in _TRUTHY_VALUES


def _trace_enabled(environment: Mapping[str, str]) -> bool:
    return environment.get(TRACE_ENV, "") == "1"


def _trace_result(environment: Mapping[str, str], result: ActivationResult) -> None:
    if not _trace_enabled(environment):
        return
    if result.active:
        print(
            "[udf-jit-codec] enabled "
            f"native_dir={result.native_dir} original_ffmpeg={result.original_ffmpeg}",
            file=sys.stderr,
        )
    elif result.reason not in {
        "disabled",
        "not_target_driver",
        "already_configured",
    }:
        print(f"[udf-jit-codec] skipped reason={result.reason}", file=sys.stderr)


def _sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _sha256_file(path: Path) -> str | None:
    try:
        return _sha256_bytes(path.read_bytes())
    except OSError:
        return None


def _read_cpu_features() -> tuple[frozenset[str], ...]:
    lines = Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines()
    features = [
        frozenset(line.split(":", 1)[1].split())
        for line in lines
        if line.startswith("Features") and ":" in line
    ]
    return tuple(features)


def resolve_native_dir(environment: Mapping[str, str]) -> Path:
    override = environment.get(NATIVE_DIR_ENV)
    if override:
        return Path(override)
    return _RESOURCES_DIR / _NATIVE_DIRNAME


def _native_artifact_issue(folder: Path, manifest: CodecAccelManifest) -> str | None:
    if not folder.is_dir() or any(character.isspace() or character == ":" for character in str(folder)):
        return "native_dir_invalid"
    wrapper = folder / manifest.wrapper_filename
    library = folder / manifest.native_libx265_filename
    if (
        not wrapper.is_file()
        or not library.is_file()
        or not os.access(wrapper, os.X_OK)
    ):
        return "native_artifact_missing"
    try:
        library_payload = library.read_bytes()
    except OSError:
        return "native_artifact_fingerprint_mismatch"
    if _sha256_bytes(library_payload) != manifest.native_libx265_sha256:
        return "native_artifact_fingerprint_mismatch"
    if _sha256_file(wrapper) != manifest.wrapper_sha256:
        return "native_artifact_fingerprint_mismatch"
    self_check = check_native_library(
        library_payload,
        manifest.native_libx265_filename,
    )
    if self_check.issue is not None:
        return self_check.issue
    return None


def _activate(
    environment: MutableMapping[str, str],
    argv: Sequence[str],
    manifest: CodecAccelManifest,
    *,
    platform_name: str | None = None,
    machine: str | None = None,
    cpu_features: Sequence[frozenset[str] | set[str]] | None = None,
    ffmpeg_lookup=None,
) -> ActivationResult:
    if not codec_accel_requested(environment):
        return ActivationResult(False, "disabled")
    driver = argv[0] if argv else ""
    if not driver or not driver.endswith(manifest.driver_script_suffix):
        return ActivationResult(False, "not_target_driver")
    if environment.get(PRELOAD_ENV) or environment.get(ORIGINAL_FFMPEG_ENV):
        return ActivationResult(False, "already_configured")

    current_platform = sys.platform if platform_name is None else platform_name
    current_machine = platform.machine() if machine is None else machine
    if current_platform != manifest.platform or current_machine != manifest.machine:
        return ActivationResult(False, "unsupported_platform")

    driver_digest = _sha256_file(Path(driver))
    if driver_digest is None:
        return ActivationResult(False, "driver_unreadable")
    if driver_digest != manifest.driver_script_sha256:
        return ActivationResult(False, "driver_fingerprint_mismatch")

    if cpu_features is None:
        try:
            observed_features = _read_cpu_features()
        except OSError:
            return ActivationResult(False, "cpu_features_unavailable")
    else:
        observed_features = tuple(frozenset(values) for values in cpu_features)
    required_features = frozenset(manifest.cpu_features)
    if not observed_features or not all(
        required_features <= observed for observed in observed_features
    ):
        return ActivationResult(False, "cpu_features_missing")

    lookup = shutil.which if ffmpeg_lookup is None else ffmpeg_lookup
    ffmpeg_command = lookup("ffmpeg")
    if not ffmpeg_command or not os.path.isabs(ffmpeg_command):
        return ActivationResult(False, "ffmpeg_unavailable")
    try:
        ffmpeg_path = Path(ffmpeg_command).resolve(strict=True)
    except OSError:
        return ActivationResult(False, "ffmpeg_unavailable")
    if not ffmpeg_path.is_file():
        return ActivationResult(False, "ffmpeg_unavailable")
    if _sha256_file(ffmpeg_path) != manifest.original_ffmpeg_sha256:
        return ActivationResult(False, "ffmpeg_fingerprint_mismatch")

    original_x265 = (
        ffmpeg_path.parents[1]
        / "lib"
        / manifest.original_libx265_filename
    )
    if not original_x265.is_file():
        return ActivationResult(False, "original_x265_unavailable")
    if _sha256_file(original_x265) != manifest.original_libx265_sha256:
        return ActivationResult(False, "original_x265_fingerprint_mismatch")

    try:
        native_dir = resolve_native_dir(environment).resolve(strict=True)
    except OSError:
        return ActivationResult(False, "native_dir_invalid")
    issue = _native_artifact_issue(native_dir, manifest)
    if issue is not None:
        return ActivationResult(False, issue)

    environment[ORIGINAL_FFMPEG_ENV] = str(ffmpeg_path)
    environment["PATH"] = str(native_dir) + os.pathsep + environment.get("PATH", "")
    return ActivationResult(True, "activated", native_dir, ffmpeg_path)


def activate_from_environment(
    environment: MutableMapping[str, str] | None = None,
    argv: Sequence[str] | None = None,
) -> ActivationResult:
    """Fail-open startup hook: never break interpreter start on activation error."""

    env = os.environ if environment is None else environment
    arguments = sys.argv if argv is None else argv
    if not codec_accel_requested(env):
        return ActivationResult(False, "disabled")
    try:
        manifest = load_manifest()
    except Exception:
        result = ActivationResult(False, "manifest_invalid")
        _trace_result(env, result)
        return result
    try:
        result = _activate(env, arguments, manifest)
    except Exception:
        result = ActivationResult(False, "internal_error")
    _trace_result(env, result)
    return result


def _read_native_library_bytes(
    source: Path,
    manifest: CodecAccelManifest,
) -> bytes:
    if source.is_dir():
        candidates = (
            source / manifest.native_libx265_filename,
            source / "_ad_arm64" / manifest.native_libx265_filename,
        )
        for candidate in candidates:
            if candidate.is_file():
                try:
                    return candidate.read_bytes()
                except OSError as error:
                    raise CodecAccelError("native_source_unreadable") from error
        raise CodecAccelError("native_source_missing")
    if source.is_file() and source.suffix.lower() == ".whl":
        try:
            with zipfile.ZipFile(source) as archive:
                names = [
                    name
                    for name in archive.namelist()
                    if name == manifest.native_libx265_filename
                    or name.endswith("/" + manifest.native_libx265_filename)
                ]
                names.sort(
                    key=lambda name: (
                        0 if "/_ad_arm64/" in "/" + name else 1,
                        len(name),
                    )
                )
                if not names:
                    raise CodecAccelError("native_source_missing")
                return archive.read(names[0])
        except (OSError, zipfile.BadZipFile) as error:
            raise CodecAccelError("native_source_unreadable") from error
    if source.is_file():
        try:
            return source.read_bytes()
        except OSError as error:
            raise CodecAccelError("native_source_unreadable") from error
    raise CodecAccelError("native_source_missing")


def _write_artifact(destination: Path, payload: bytes, mode: int) -> None:
    if destination.is_symlink():
        raise CodecAccelError("native_target_symlink")
    temp_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=destination.parent,
            prefix="." + destination.name + ".",
            suffix=".tmp",
            delete=False,
        ) as stream:
            temp_name = stream.name
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temp_name, mode)
        os.replace(temp_name, destination)
    except OSError as error:
        raise CodecAccelError("native_target_write_failed") from error
    finally:
        if temp_name is not None:
            try:
                os.unlink(temp_name)
            except OSError:
                pass


def install_native_artifacts(
    source: str | os.PathLike[str],
    target: str | os.PathLike[str] | None = None,
    *,
    manifest: CodecAccelManifest | None = None,
) -> Path:
    """Install the verified x265 library and wrapper for deployment."""

    active_manifest = load_manifest() if manifest is None else manifest
    library = _read_native_library_bytes(Path(source), active_manifest)
    if _sha256_bytes(library) != active_manifest.native_libx265_sha256:
        raise CodecAccelError("native_libx265_fingerprint_mismatch")
    self_check = check_native_library(
        library,
        active_manifest.native_libx265_filename,
    )
    if self_check.issue is not None:
        raise CodecAccelError(self_check.issue)

    wrapper_path = _packaged_wrapper_path()
    try:
        wrapper = wrapper_path.read_bytes()
    except OSError as error:
        raise CodecAccelError("packaged_wrapper_unavailable") from error
    if _sha256_bytes(wrapper) != active_manifest.wrapper_sha256:
        raise CodecAccelError("packaged_wrapper_fingerprint_mismatch")

    target_path = (
        _RESOURCES_DIR / _NATIVE_DIRNAME if target is None else Path(target)
    )
    if target_path.is_symlink():
        raise CodecAccelError("native_target_symlink")
    try:
        target_path.mkdir(parents=True, exist_ok=True)
        resolved = target_path.resolve(strict=True)
    except OSError as error:
        raise CodecAccelError("native_target_unavailable") from error
    if not resolved.is_dir():
        raise CodecAccelError("native_target_unavailable")

    _write_artifact(
        resolved / active_manifest.wrapper_filename,
        wrapper,
        0o755,
    )
    _write_artifact(
        resolved / active_manifest.native_libx265_filename,
        library,
        0o644,
    )
    return resolved


def verify_native_artifacts(
    native_dir: str | os.PathLike[str] | None = None,
    *,
    environment: Mapping[str, str] | None = None,
    manifest: CodecAccelManifest | None = None,
) -> dict[str, object]:
    active_manifest = load_manifest() if manifest is None else manifest
    env = os.environ if environment is None else environment
    target = (
        resolve_native_dir(env)
        if native_dir is None
        else Path(native_dir)
    )
    try:
        resolved = target.resolve(strict=True)
    except OSError as error:
        raise CodecAccelError("native_dir_invalid") from error
    issue = _native_artifact_issue(resolved, active_manifest)
    if issue is not None:
        raise CodecAccelError(issue)
    return {
        "schema_version": 1,
        "status": "pass",
        "native_dir": str(resolved),
        "wrapper_sha256": active_manifest.wrapper_sha256,
        "native_libx265_sha256": active_manifest.native_libx265_sha256,
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m python_udf_jit.integration.codec_accel",
        description="Manage verified AArch64 x265 codec acceleration artifacts.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    install = commands.add_parser(
        "install",
        help="Install verified native artifacts from a wheel or directory.",
    )
    install.add_argument("--source", required=True, type=Path)
    install.add_argument("--native-dir", type=Path, default=None)
    verify = commands.add_parser(
        "verify",
        help="Validate the manifest and installed native artifacts.",
    )
    verify.add_argument("--native-dir", type=Path, default=None)

    from python_udf_jit.integration import codec_accel_build

    build = commands.add_parser(
        "build",
        help="Build the patched AArch64 x265 library from Debian source archives.",
    )
    build.add_argument("--source-dir", type=Path, default=None)
    build.add_argument(
        "--download-base-url",
        default=codec_accel_build.DEFAULT_DOWNLOAD_BASE_URL,
    )
    build.add_argument("--build-dir", type=Path, default=None)
    build.add_argument("--output", type=Path, default=None)
    build.add_argument("--jobs", type=int, default=codec_accel_build.DEFAULT_JOBS)

    compare = commands.add_parser(
        "compare",
        help="Compare HEVC and bag outputs from two build directories.",
    )
    compare.add_argument("baseline", type=Path)
    compare.add_argument("candidate", type=Path)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    if arguments.command == "compare":
        from python_udf_jit.integration import codec_accel_compare

        try:
            report = codec_accel_compare.compare_directories(
                arguments.baseline,
                arguments.candidate,
            )
        except (OSError, ValueError) as error:
            print(f"codec_accel compare: {error}", file=sys.stderr)
            return 2
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["identical"] else 1
    try:
        if arguments.command == "build":
            from python_udf_jit.integration import codec_accel_build

            document = codec_accel_build.build_native_library(
                source_dir=arguments.source_dir,
                download_base_url=arguments.download_base_url,
                build_dir=arguments.build_dir,
                output=arguments.output,
                jobs=arguments.jobs,
            )
            print(json.dumps(document, sort_keys=True, separators=(",", ":")))
            return 0
        if arguments.command == "install":
            resolved = install_native_artifacts(
                arguments.source,
                arguments.native_dir,
            )
            document = verify_native_artifacts(resolved)
        else:
            document = verify_native_artifacts(arguments.native_dir)
    except CodecAccelError as error:
        document = {
            "schema_version": 1,
            "status": "fail",
            "reason_code": error.reason_code,
        }
    except OSError:
        document = {
            "schema_version": 1,
            "status": "fail",
            "reason_code": "local_io_failure",
        }
    except Exception:
        document = {
            "schema_version": 1,
            "status": "fail",
            "reason_code": "internal_failure",
        }
    print(json.dumps(document, sort_keys=True, separators=(",", ":")))
    return 0 if document.get("status") == "pass" else 2


if __name__ == "__main__":
    raise SystemExit(main())
