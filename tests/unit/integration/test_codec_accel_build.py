from __future__ import annotations

import contextlib
import hashlib
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from python_udf_jit.integration import codec_accel as ca
from python_udf_jit.integration import codec_accel_build as cb


def _tiny_archive_specs():
    first = b"tiny x265 3.5 archive"
    second = b"tiny x265 4.3 archive"
    specs = (
        ("x265_3.5.orig.tar.gz", hashlib.sha256(first).hexdigest()),
        ("x265_4.3.orig.tar.gz", hashlib.sha256(second).hexdigest()),
    )
    return specs, first, second


class BuildArgumentTests(unittest.TestCase):
    def test_build_parser_defaults_and_overrides(self) -> None:
        parser = ca._parser()
        defaults = parser.parse_args(["build"])
        self.assertEqual(defaults.command, "build")
        self.assertIsNone(defaults.source_dir)
        self.assertEqual(defaults.download_base_url, cb.DEFAULT_DOWNLOAD_BASE_URL)
        self.assertIsNone(defaults.build_dir)
        self.assertIsNone(defaults.output)
        self.assertEqual(defaults.jobs, cb.DEFAULT_JOBS)

        custom = parser.parse_args(
            [
                "build",
                "--source-dir",
                "sources",
                "--download-base-url",
                "https://mirror.example/debian/pool/main/x/x265",
                "--build-dir",
                "work",
                "--output",
                "out",
                "--jobs",
                "4",
            ]
        )
        self.assertEqual(custom.source_dir, Path("sources"))
        self.assertEqual(
            custom.download_base_url,
            "https://mirror.example/debian/pool/main/x/x265",
        )
        self.assertEqual(custom.build_dir, Path("work"))
        self.assertEqual(custom.output, Path("out"))
        self.assertEqual(custom.jobs, 4)

    def test_build_rejects_invalid_jobs_and_platform(self) -> None:
        with self.assertRaises(ca.CodecAccelError) as raised:
            cb.build_native_library(jobs=0)
        self.assertEqual(raised.exception.reason_code, "invalid_jobs")

        with mock.patch.object(cb.sys, "platform", "darwin"), mock.patch.object(
            cb.platform, "machine", return_value="aarch64"
        ):
            with self.assertRaises(ca.CodecAccelError) as raised:
                cb._require_build_platform()
        self.assertEqual(raised.exception.reason_code, "unsupported_platform")

    def test_archive_url_normalizes_slashes(self) -> None:
        self.assertEqual(
            cb.archive_url("https://mirror.example/x265/", "x265_3.5.orig.tar.gz"),
            "https://mirror.example/x265/x265_3.5.orig.tar.gz",
        )
        self.assertEqual(
            cb.archive_url("https://mirror.example/x265", "x265_4.3.orig.tar.gz"),
            "https://mirror.example/x265/x265_4.3.orig.tar.gz",
        )


class SourceResolutionTests(unittest.TestCase):
    def test_local_directory_happy_path_and_hash_rejection(self) -> None:
        specs, first, second = _tiny_archive_specs()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "sources"
            source.mkdir()
            (source / "x265_3.5.orig.tar.gz").write_bytes(first)
            (source / "x265_4.3.orig.tar.gz").write_bytes(second)
            resolved = cb.resolve_sources(source, root / "work", archives=specs)
            self.assertEqual(
                set(resolved),
                {"x265_3.5.orig.tar.gz", "x265_4.3.orig.tar.gz"},
            )
            self.assertEqual(
                resolved["x265_3.5.orig.tar.gz"],
                source / "x265_3.5.orig.tar.gz",
            )

            (source / "x265_4.3.orig.tar.gz").write_bytes(b"tampered")
            with self.assertRaises(ca.CodecAccelError) as raised:
                cb.resolve_sources(source, root / "work", archives=specs)
            self.assertEqual(
                raised.exception.reason_code,
                "x265_source_fingerprint_mismatch",
            )

            (source / "x265_4.3.orig.tar.gz").unlink()
            with self.assertRaises(ca.CodecAccelError) as raised:
                cb.resolve_sources(source, root / "work", archives=specs)
            self.assertEqual(raised.exception.reason_code, "x265_source_missing")

            with self.assertRaises(ca.CodecAccelError) as raised:
                cb.resolve_sources(source / "absent", root / "work", archives=specs)
            self.assertEqual(
                raised.exception.reason_code,
                "x265_source_directory_invalid",
            )

    def test_downloads_when_source_dir_is_omitted_and_reuses_cache(self) -> None:
        specs, first, second = _tiny_archive_specs()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            server = root / "mirror"
            server.mkdir()
            (server / "x265_3.5.orig.tar.gz").write_bytes(first)
            (server / "x265_4.3.orig.tar.gz").write_bytes(second)
            work = root / "work"
            resolved = cb.resolve_sources(
                None,
                work,
                server.as_uri(),
                archives=specs,
            )
            downloads = work / "downloads"
            self.assertEqual(
                resolved["x265_3.5.orig.tar.gz"],
                downloads / "x265_3.5.orig.tar.gz",
            )
            self.assertEqual(
                (downloads / "x265_3.5.orig.tar.gz").read_bytes(),
                first,
            )
            self.assertEqual(
                (downloads / "x265_4.3.orig.tar.gz").read_bytes(),
                second,
            )
            # Cached files are reused without contacting the server again.
            (server / "x265_3.5.orig.tar.gz").unlink()
            cached = cb.resolve_sources(None, work, server.as_uri(), archives=specs)
            self.assertEqual(
                cached["x265_3.5.orig.tar.gz"].read_bytes(),
                first,
            )

    def test_download_rejects_wrong_hash_and_download_failure(self) -> None:
        specs, first, second = _tiny_archive_specs()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            server = root / "mirror"
            server.mkdir()
            (server / "x265_3.5.orig.tar.gz").write_bytes(first)
            (server / "x265_4.3.orig.tar.gz").write_bytes(b"wrong contents")
            work = root / "work"
            with self.assertRaises(ca.CodecAccelError) as raised:
                cb.resolve_sources(None, work, server.as_uri(), archives=specs)
            self.assertEqual(
                raised.exception.reason_code,
                "x265_source_fingerprint_mismatch",
            )
            self.assertFalse((work / "downloads" / "x265_4.3.orig.tar.gz").exists())

            (server / "x265_3.5.orig.tar.gz").unlink()
            with mock.patch.object(cb, "DOWNLOAD_ATTEMPTS", 1):
                with self.assertRaises(ca.CodecAccelError) as raised:
                    cb.resolve_sources(
                        None,
                        root / "work2",
                        server.as_uri(),
                        archives=specs,
                    )
            self.assertEqual(
                raised.exception.reason_code,
                "x265_source_download_failed",
            )

    def test_build_cli_reports_source_hash_mismatch_before_compiling(self) -> None:
        specs, first, _second = _tiny_archive_specs()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "sources"
            source.mkdir()
            (source / "x265_3.5.orig.tar.gz").write_bytes(first)
            (source / "x265_4.3.orig.tar.gz").write_bytes(b"tampered")
            output = io.StringIO()
            with mock.patch.object(
                cb, "SOURCE_ARCHIVES", specs
            ), mock.patch.object(
                cb, "_require_build_platform", return_value=None
            ), contextlib.redirect_stdout(output):
                code = ca.main(
                    [
                        "build",
                        "--source-dir",
                        str(source),
                        "--build-dir",
                        str(root / "build"),
                    ]
                )
            self.assertEqual(code, 2)
            document = json.loads(output.getvalue())
            self.assertEqual(document["status"], "fail")
            self.assertEqual(
                document["reason_code"],
                "x265_source_fingerprint_mismatch",
            )


class ExtractionTests(unittest.TestCase):
    def _archive(self, entries) -> bytes:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "archive.tar.gz"
            with tarfile.open(path, "w:gz") as bundle:
                for name, payload in entries:
                    info = tarfile.TarInfo(name)
                    if payload is None:
                        info.type = tarfile.DIRTYPE
                        info.mode = 0o755
                        bundle.addfile(info)
                    else:
                        info.size = len(payload)
                        info.mode = 0o644
                        bundle.addfile(info, io.BytesIO(payload))
            return path.read_bytes()

    def test_extracts_stripping_top_level_directory(self) -> None:
        archive = self._archive(
            [("x265_3.5/", None), ("x265_3.5/source/foo.txt", b"payload")]
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "archive.tar.gz"
            path.write_bytes(archive)
            destination = root / "unpacked"
            cb._extract_tarball(path, destination)
            self.assertEqual(
                (destination / "source" / "foo.txt").read_bytes(),
                b"payload",
            )

    def test_rejects_path_traversal(self) -> None:
        archive = self._archive([("../escape.txt", b"nope")])
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "archive.tar.gz"
            path.write_bytes(archive)
            with self.assertRaises(ca.CodecAccelError) as raised:
                cb._extract_tarball(path, root / "unpacked")
            self.assertEqual(raised.exception.reason_code, "x265_source_invalid")


if __name__ == "__main__":
    unittest.main()
