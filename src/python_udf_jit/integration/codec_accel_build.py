"""Build the AArch64 x265 3.5-ABI codec acceleration library.

This module reimplements, inside python-udf-jit, the procedure documented by
``j1204150587-svg/ad-video-udf-runtime`` at commit e3e7c1e (build_native.sh and
README.md). That repository carries no explicit license, so no file was copied:
the steps below were rewritten from the documented recipe and the Debian x265
source trees. The result is x265 3.5 with 4.3's AArch64 NEON/DotProd/I8MM
kernels while keeping 3.5's 8x8/16x16/32x32 forward DCT and 8x8 inverse DCT,
so encoded output stays byte-identical.
"""
from __future__ import annotations

import hashlib
import os
import platform
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Sequence

from python_udf_jit.integration.codec_accel_elf import (
    check_native_library,
    required_symbols,
)

NATIVE_LIB_FILENAME = "libx265.so.199"
SOURCE_ARCHIVES: tuple[tuple[str, str], ...] = (
    (
        "x265_3.5.orig.tar.gz",
        "e70a3335cacacbba0b3a20ec6fecd6783932288ebc8163ad74bcc9606477cae8",
    ),
    (
        "x265_4.3.orig.tar.gz",
        "9cfc4c23d697c849d5bee6d2b2d1ee61221883b2736b76ec99e82df3b14068de",
    ),
)
DEFAULT_DOWNLOAD_BASE_URL = "https://deb.debian.org/debian/pool/main/x/x265"
DEFAULT_JOBS = 20
DOWNLOAD_ATTEMPTS = 3


def _codec_error(reason_code: str):
    # Imported lazily so codec_accel can import this module from its CLI
    # without creating a circular import at module load time.
    from python_udf_jit.integration.codec_accel import CodecAccelError

    return CodecAccelError(reason_code)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def archive_url(base_url: str, filename: str) -> str:
    return base_url.rstrip("/") + "/" + urllib.parse.quote(filename)


def _download_archive(url: str, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    partial = destination.with_name(destination.name + ".part")
    last_error: Exception | None = None
    for attempt in range(DOWNLOAD_ATTEMPTS):
        try:
            with urllib.request.urlopen(url, timeout=120) as response:
                with partial.open("wb") as stream:
                    shutil.copyfileobj(response, stream)
            os.replace(partial, destination)
            return
        except (OSError, urllib.error.URLError) as error:
            last_error = error
            try:
                partial.unlink()
            except OSError:
                pass
            if attempt + 1 < DOWNLOAD_ATTEMPTS:
                time.sleep(1)
    raise _codec_error("x265_source_download_failed") from last_error


def resolve_sources(
    source_dir: Path | None,
    work_dir: Path,
    download_base_url: str = DEFAULT_DOWNLOAD_BASE_URL,
    *,
    archives: Sequence[tuple[str, str]] = SOURCE_ARCHIVES,
) -> dict[str, Path]:
    """Locate or download both source tarballs and verify their SHA-256."""

    if source_dir is not None and not source_dir.is_dir():
        raise _codec_error("x265_source_directory_invalid")
    resolved: dict[str, Path] = {}
    for filename, expected_digest in archives:
        if source_dir is not None:
            path = source_dir / filename
            if not path.is_file():
                raise _codec_error("x265_source_missing")
        else:
            path = work_dir / "downloads" / filename
            cached = False
            if path.is_file():
                try:
                    cached = _sha256_file(path) == expected_digest
                except OSError:
                    cached = False
            if not cached:
                _download_archive(
                    archive_url(download_base_url, filename),
                    path,
                )
        try:
            actual_digest = _sha256_file(path)
        except OSError as error:
            raise _codec_error("x265_source_unreadable") from error
        if actual_digest != expected_digest:
            if source_dir is None:
                try:
                    path.unlink()
                except OSError:
                    pass
            raise _codec_error("x265_source_fingerprint_mismatch")
        resolved[filename] = path
    return resolved


def _extract_tarball(archive: Path, destination: Path) -> None:
    destination.mkdir(parents=True, exist_ok=True)
    root = destination.resolve()
    try:
        with tarfile.open(archive, "r:gz") as bundle:
            for member in bundle:
                name = member.name
                if not name or name.startswith("/") or "\\" in name:
                    raise _codec_error("x265_source_invalid")
                parts = Path(name).parts
                if any(part in ("", ".", "..") for part in parts):
                    raise _codec_error("x265_source_invalid")
                if len(parts) <= 1:
                    continue
                target = (root / Path(*parts[1:])).resolve()
                if root not in target.parents and target != root:
                    raise _codec_error("x265_source_invalid")
                if member.isdir():
                    target.mkdir(parents=True, exist_ok=True)
                elif member.isfile():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    source = bundle.extractfile(member)
                    if source is None:
                        raise _codec_error("x265_source_invalid")
                    with target.open("wb") as stream:
                        shutil.copyfileobj(source, stream)
                    os.chmod(target, member.mode & 0o777)
                else:
                    raise _codec_error("x265_source_invalid")
    except (OSError, tarfile.TarError) as error:
        raise _codec_error("x265_source_invalid") from error


def _replace_once(path: Path, before: str, after: str) -> None:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as error:
        raise _codec_error("x265_source_patch_failed") from error
    if text.count(before) != 1:
        raise _codec_error("x265_source_patch_failed")
    path.write_text(text.replace(before, after), encoding="utf-8")


def _apply_patches(build_dir: Path) -> None:
    old_source = build_dir / "old" / "source"
    new_source = build_dir / "new" / "source"
    arm = Path("common") / "aarch64"
    try:
        shutil.copytree(new_source / arm, old_source / arm, dirs_exist_ok=True)
    except OSError as error:
        raise _codec_error("x265_source_patch_failed") from error

    def patch(relative: str | Path, before: str, after: str) -> None:
        _replace_once(old_source / relative, before, after)

    patch("CMakeLists.txt", "-std=gnu++98", "-std=gnu++14")

    try:
        new_common = (new_source / "common" / "common.h").read_text(
            encoding="utf-8"
        )
        helper = new_common[
            new_common.index("static inline int8_t x265_signOf") :
            new_common.index("typedef int16_t  coeff_t")
        ]
    except (OSError, ValueError) as error:
        raise _codec_error("x265_source_patch_failed") from error
    patch(
        "common/common.h",
        "typedef int16_t  coeff_t",
        helper + "typedef int16_t  coeff_t",
    )

    patch(
        arm / "dct-prim.cpp",
        "BSF64(id_first, cmp_4bit)",
        "id_first = __builtin_ctzll(cmp_4bit)",
    )
    patch(
        arm / "dct-prim.cpp",
        "BSR64(id_last, cmp_4bit)",
        "id_last = __builtin_clzll(cmp_4bit) ^ 63",
    )
    # Keep the 3.5 reference transforms: 4.3's butterflies subtract in 16 bits
    # before widening on some sizes, which changes the bitstream.
    for registration in (
        "p.cu[BLOCK_8x8].dct   = dct8_neon;",
        "p.cu[BLOCK_16x16].dct = dct16_neon;",
        "p.cu[BLOCK_32x32].dct = dct32_neon;",
        "p.cu[BLOCK_8x8].idct   = idct8_neon;",
    ):
        patch(
            arm / "dct-prim.cpp",
            registration,
            "// Keep x265 3.5: " + registration,
        )
    patch(arm / "pixel-prim.cpp", "BSF(id, w0)", "id = __builtin_ctz(w0)")
    patch(
        "common/CMakeLists.txt",
        "set(C_SRCS asm-primitives.cpp pixel.h ipfilter8.h)",
        "set(C_SRCS asm-primitives.cpp pixel-prim.cpp filter-prim.cpp "
        "dct-prim.cpp loopfilter-prim.cpp intrapred-prim.cpp arm64-utils.cpp "
        "sao-prim.cpp filter-neon-dotprod.cpp pixel-prim-neon-dotprod.cpp "
        "filter-neon-i8mm.cpp)",
    )
    patch(
        "common/CMakeLists.txt",
        "set(A_SRCS asm.S mc-a.S sad-a.S pixel-util.S ipfilter8.S)",
        "set(A_SRCS asm.S mc-a.S mc-a-common.S sad-a.S pixel-util.S "
        "pixel-util-common.S p2s.S p2s-common.S blockcopy8.S ssd-a.S "
        "ssd-a-common.S intrapred.S sad-neon-dotprod.S ssd-neon-dotprod.S)",
    )
    patch(
        "CMakeLists.txt",
        "ARGS ${ARM_ARGS} -c ${ASM_SRC}",
        "ARGS ${ARM_ARGS} -DPIC -DHIGH_BIT_DEPTH=0 -DBIT_DEPTH=8 "
        "-DX265_NS=x265 -march=armv8.2-a+dotprod+i8mm -c ${ASM_SRC}",
    )
    for size in ("4x4", "8x4"):
        patch(
            "common/pixel.cpp",
            f"    pixelcmp_t satd_{size} = x265_pixel_satd_{size}_neon;",
            "    // Dispatched by setupPixelPrimitives_neon.",
        )
    patch("common/primitives.h", "aarch64/pixel-util.h", "aarch64/fun-decls.h")
    patch(
        "common/primitives.h",
        "setupInstrinsicPrimitives",
        "setupIntrinsicPrimitives",
    )
    patch(
        "common/primitives.cpp",
        "#if X265_ARCH_X86\n        setupInstrinsicPrimitives",
        "#if X265_ARCH_ARM64\n        setupIntrinsicPrimitives",
    )
    patch(
        "common/cpu.cpp",
        "#elif X265_ARCH_ARM64\n    flags |= X265_CPU_NEON;",
        "#elif X265_ARCH_ARM64\n    flags |= X265_CPU_NEON | "
        "X265_CPU_NEON_DOTPROD | X265_CPU_NEON_I8MM;",
    )
    patch(
        "x265.h",
        "/* ARM */",
        "/* ARM */\n#define X265_CPU_NEON_DOTPROD (1 << 5)\n"
        "#define X265_CPU_NEON_I8MM (1 << 6)",
    )


def _run_build_command(
    arguments: Sequence[str],
    build_dir: Path,
    log_path: Path,
) -> None:
    with log_path.open("a", encoding="utf-8") as log:
        log.write("$ " + " ".join(shlex.quote(argument) for argument in arguments) + "\n")
        log.flush()
        completed = subprocess.run(
            list(arguments),
            cwd=build_dir,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=False,
        )
    if completed.returncode != 0:
        raise _codec_error("x265_build_failed")


def _require_build_platform() -> None:
    if sys.platform != "linux" or platform.machine() != "aarch64":
        raise _codec_error("unsupported_platform")


def _copy_artifact(source: Path, output: Path) -> Path:
    destination = output
    if destination.is_dir():
        destination = destination / source.name
    try:
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary = destination.with_name(destination.name + ".tmp")
        shutil.copyfile(source, temporary)
        os.replace(temporary, destination)
    except OSError as error:
        raise _codec_error("x265_output_write_failed") from error
    return destination


def build_native_library(
    *,
    source_dir: Path | None = None,
    download_base_url: str = DEFAULT_DOWNLOAD_BASE_URL,
    build_dir: Path | None = None,
    output: Path | None = None,
    jobs: int = DEFAULT_JOBS,
) -> dict[str, object]:
    if not isinstance(jobs, int) or jobs < 1:
        raise _codec_error("invalid_jobs")
    _require_build_platform()

    if build_dir is None:
        try:
            work_dir = Path(
                tempfile.mkdtemp(prefix="udf-jit-x265-", dir=os.getcwd())
            )
        except OSError:
            work_dir = Path(tempfile.mkdtemp(prefix="udf-jit-x265-"))
    else:
        work_dir = build_dir
        try:
            work_dir.mkdir(parents=True, exist_ok=True)
        except OSError as error:
            raise _codec_error("x265_build_dir_invalid") from error
    work_dir = work_dir.resolve()

    sources = resolve_sources(source_dir, work_dir, download_base_url)
    old_dir = work_dir / "old"
    new_dir = work_dir / "new"
    lib_dir = work_dir / "lib"
    for stale in (old_dir, new_dir, lib_dir):
        if stale.exists():
            shutil.rmtree(stale)
    old_dir.mkdir(parents=True)
    new_dir.mkdir(parents=True)
    _extract_tarball(sources[SOURCE_ARCHIVES[0][0]], old_dir)
    _extract_tarball(sources[SOURCE_ARCHIVES[1][0]], new_dir)
    _apply_patches(work_dir)

    if shutil.which("cmake") is None:
        raise _codec_error("x265_toolchain_missing")
    log_path = work_dir / "cmake.log"
    log_path.write_text("", encoding="utf-8")
    _run_build_command(
        [
            "cmake",
            "-S",
            "old/source",
            "-B",
            "lib",
            "-DCMAKE_BUILD_TYPE=Release",
            "-DENABLE_CLI=OFF",
            "-DENABLE_ASSEMBLY=ON",
            "-DENABLE_SHARED=ON",
            "-DCMAKE_CXX_FLAGS=-march=armv8.2-a+dotprod+i8mm "
            "-DHAVE_NEON_DOTPROD=1 -DHAVE_NEON_I8MM=1 -include cstdint",
            "-DCMAKE_SHARED_LINKER_FLAGS=-Wl,-z,defs",
        ],
        work_dir,
        log_path,
    )
    _run_build_command(
        ["cmake", "--build", "lib", "-j", str(jobs), "--target", "x265-shared"],
        work_dir,
        log_path,
    )

    built = lib_dir / NATIVE_LIB_FILENAME
    if not built.is_file():
        raise _codec_error("x265_build_artifact_missing")
    try:
        payload = built.read_bytes()
    except OSError as error:
        raise _codec_error("x265_build_artifact_missing") from error
    digest = hashlib.sha256(payload).hexdigest()
    check = check_native_library(payload, NATIVE_LIB_FILENAME)
    if check.issue is not None:
        raise _codec_error(check.issue)
    artifact = built if output is None else _copy_artifact(built, output)
    symbols = required_symbols(NATIVE_LIB_FILENAME)
    return {
        "schema_version": 1,
        "status": "pass",
        "artifact": str(artifact),
        "native_libx265_filename": NATIVE_LIB_FILENAME,
        "native_libx265_sha256": digest,
        "soname": check.info.soname if check.info is not None else None,
        "exported_symbols": list(symbols) if symbols is not None else [],
        "sources": {
            filename: expected_digest
            for filename, expected_digest in SOURCE_ARCHIVES
        },
        "build_dir": str(work_dir),
        "build_log": str(log_path),
    }
