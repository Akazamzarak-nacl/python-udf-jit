"""Compare encoded outputs from two codec acceleration runs.

Reimplemented inside python-udf-jit with the same behaviour documented by
``j1204150587-svg/ad-video-udf-runtime`` commit e3e7c1e compare_build.py (the
reference repository carries no explicit license, so this implementation was
written independently). Every ``.hevc`` and ``.bag`` file is matched by
relative path and compared by SHA-256. Exit status is 0 when the outputs are
identical, 1 for differences or missing/extra files, and 2 for argument or
filesystem errors.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

EXTENSIONS = (".hevc", ".bag")
EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


def _build_root(directory: Path) -> Path:
    if not directory.is_dir():
        raise ValueError(f"Directory not found: {directory}")
    candidates = [
        candidate
        for candidate in (directory / "workflow" / "build", directory / "build")
        if candidate.is_dir()
    ]
    if len(candidates) > 1:
        raise ValueError(
            f"Multiple builds under {directory}. Pass a specific build directory."
        )
    return candidates[0] if candidates else directory


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _inventory(root: Path) -> dict[str, str]:
    def fail(error: OSError) -> None:
        raise error

    files: dict[str, str] = {}
    for directory, _, names in os.walk(root, onerror=fail):
        for name in names:
            if not name.lower().endswith(EXTENSIONS):
                continue
            path = Path(directory) / name
            if not path.is_file():
                raise ValueError(f"Expected a regular file: {path}")
            files[path.relative_to(root).as_posix()] = _sha256(path)
    return files


def _counts_by_type(files) -> dict[str, int]:
    return {
        suffix[1:]: sum(name.lower().endswith(suffix) for name in files)
        for suffix in EXTENSIONS
    }


def compare_directories(baseline: Path, candidate: Path) -> dict[str, object]:
    roots = _build_root(baseline), _build_root(candidate)
    if roots[0].samefile(roots[1]):
        raise ValueError("Baseline and candidate refer to the same build directory.")
    before, after = _inventory(roots[0]), _inventory(roots[1])
    errors: list[str] = []
    counts: dict[str, dict[str, int]] = {}
    for label, files in (("baseline", before), ("candidate", after)):
        counts[label] = _counts_by_type(files)
        for extension, count in counts[label].items():
            if not count:
                errors.append(f"{label} contains no .{extension} files")
        for name in sorted(files):
            if files[name] == EMPTY_SHA256:
                errors.append(f"{label} contains an empty file: {name}")

    missing = sorted(before.keys() - after.keys())
    extra = sorted(after.keys() - before.keys())
    changed = {
        name: {
            "baseline_sha256": before[name],
            "candidate_sha256": after[name],
        }
        for name in sorted(before.keys() & after.keys())
        if before[name] != after[name]
    }
    counts["changed"] = _counts_by_type(changed)
    counts["missing_in_candidate"] = _counts_by_type(missing)
    counts["extra_in_candidate"] = _counts_by_type(extra)
    return {
        "identical": not (errors or missing or extra or changed),
        "counts": counts,
        "missing_in_candidate": missing,
        "extra_in_candidate": extra,
        "changed": changed,
        "errors": errors,
    }
