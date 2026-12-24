from __future__ import annotations

import contextlib
import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from python_udf_jit.integration import codec_accel as ca


def _make_build(root: Path, tier: str = "s0", scenes: int = 1) -> Path:
    build = root / "workflow" / "build"
    for index in range(scenes):
        scene = f"scene-{index:04d}"
        folder = build / tier
        (folder / "bags").mkdir(parents=True, exist_ok=True)
        (folder / "bags" / f"{scene}.bag").write_bytes(scene.encode())
        streams = folder / "streams" / scene
        streams.mkdir(parents=True)
        for camera in range(6):
            (streams / f"CAM_{camera}.hevc").write_bytes(
                f"{scene} {camera}".encode()
            )
    return build


class CompareCommandTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)
        self.baseline = self.root / "baseline run"
        self.candidate = self.root / "candidate run"

    def _cli(self, baseline: Path, candidate: Path, status: int):
        output = io.StringIO()
        errors = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            code = ca.main(["compare", str(baseline), str(candidate)])
        self.assertEqual(code, status, errors.getvalue() or output.getvalue())
        if status == 2:
            return errors.getvalue()
        return json.loads(output.getvalue())

    def test_matching_task_output_and_explicit_build_directory(self) -> None:
        _make_build(self.baseline)
        build = _make_build(self.candidate)
        (self.baseline / "ignored.hevc").write_bytes(b"outside the build")
        (build / "bag_manifest.json").write_text("{}", encoding="utf-8")
        report = self._cli(self.baseline, build, 0)
        self.assertTrue(report["identical"])
        self.assertEqual(report["counts"]["baseline"], {"hevc": 6, "bag": 1})

    def test_duplicate_camera_names_and_large_file_changes(self) -> None:
        baseline_build = _make_build(self.baseline, "s10", 10)
        candidate_build = _make_build(self.candidate, "s10", 10)
        stream = "s10/streams/scene-0000/CAM_0.hevc"
        bag = "s10/bags/scene-0000.bag"
        prefix = b"x" * (1024 * 1024)
        (baseline_build / stream).write_bytes(prefix + b"a")
        (candidate_build / stream).write_bytes(prefix + b"b")
        (candidate_build / bag).write_bytes(b"changed bag")
        report = self._cli(self.baseline, self.candidate, 1)
        self.assertFalse(report["identical"])
        self.assertEqual(
            report["counts"]["candidate"],
            {"hevc": 60, "bag": 10},
        )
        self.assertEqual(report["counts"]["changed"], {"hevc": 1, "bag": 1})
        self.assertEqual(set(report["changed"]), {stream, bag})
        self.assertEqual(
            report["changed"][stream]["candidate_sha256"],
            hashlib.sha256(prefix + b"b").hexdigest(),
        )

    def test_missing_and_extra_files_even_when_counts_match(self) -> None:
        _make_build(self.baseline)
        candidate_build = _make_build(self.candidate)
        old = "s0/bags/scene-0000.bag"
        new = "s0/bags/scene-0001.bag"
        (candidate_build / old).rename(candidate_build / new)
        report = self._cli(self.baseline, self.candidate, 1)
        self.assertEqual(report["missing_in_candidate"], [old])
        self.assertEqual(report["extra_in_candidate"], [new])

    def test_empty_and_incomplete_builds(self) -> None:
        self.baseline.mkdir()
        self.candidate.mkdir()
        self.assertEqual(len(self._cli(self.baseline, self.candidate, 1)["errors"]), 4)
        for root in (self.baseline, self.candidate):
            (root / "camera.hevc").write_bytes(b"camera")
        self.assertIn(
            "baseline contains no .bag files",
            self._cli(self.baseline, self.candidate, 1)["errors"],
        )
        for root in (self.baseline, self.candidate):
            (root / "scene.bag").write_bytes(b"")
        self.assertIn(
            "candidate contains an empty file: scene.bag",
            self._cli(self.baseline, self.candidate, 1)["errors"],
        )

    def test_bad_arguments_return_two(self) -> None:
        build = _make_build(self.baseline)
        self.assertIn(
            "Directory not found",
            self._cli(self.baseline, self.candidate, 2),
        )
        self.assertIn("same build", self._cli(self.baseline, build, 2))

    def test_multiple_builds_and_only_bag_files(self) -> None:
        for root in (self.baseline, self.candidate):
            (root / "build").mkdir(parents=True)
            (root / "workflow" / "build").mkdir(parents=True)
        self.assertIn(
            "Multiple builds under",
            self._cli(self.baseline, self.candidate, 2),
        )

        single_baseline = self.root / "single baseline"
        single_candidate = self.root / "single candidate"
        for root in (single_baseline, single_candidate):
            (root / "build").mkdir(parents=True)
            (root / "build" / "scene.bag").write_bytes(b"bag")
        self.assertIn(
            "candidate contains no .hevc files",
            self._cli(single_baseline, single_candidate, 1)["errors"],
        )


if __name__ == "__main__":
    unittest.main()
