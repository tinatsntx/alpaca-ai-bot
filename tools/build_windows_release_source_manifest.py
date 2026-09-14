#!/usr/bin/env python3
"""Build the exact Windows Stage-0 release-source manifest after R61.

The manifest directly binds the protected Python import closure, the fixed
scheduled wrappers/bootstrap, every public research JSON dependency, and the
fixed r24 artifact, the additive r50 through r57 artifacts, and startup-only
R61 over immutable R57. R58 through R60 are an unrelated line and are not part
of this release. This output never includes itself; its exact SHA-256 is an
out-of-band Stage-0 trust input.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys


OUTPUT_PATH = "ops/autonomy/windows-release-source-manifest.json"
R24_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260824_r24.json"
)
R50_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r50.json"
)
R51_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r51.json"
)
R52_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json"
)
R53_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r53.json"
)
R54_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r54.json"
)
R55_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r55.json"
)
R56_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260909_r56.json"
)
R57_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260910_r57.json"
)
R61_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260914_r61.json"
)
BOOTSTRAP_PATH = "ops/autonomy/Invoke-TrustedAutonomyBootstrap.ps1"
WRAPPER_PATHS = (
    "ops/autonomy/Invoke-AutonomyPhase.ps1",
    "ops/autonomy/run_premarket.ps1",
    "ops/autonomy/run_session.ps1",
    "ops/autonomy/run_session_end.ps1",
    "ops/autonomy/run_nightly_autonomy.ps1",
    "ops/autonomy/run_weekly_autonomy.ps1",
    "ops/autonomy/run_watchdog.ps1",
    "ops/autonomy/run_dynamic_cohort_capture.ps1",
)
MAX_FILE_BYTES = 64 * 1024 * 1024


class ReleaseManifestBuildError(RuntimeError):
    """Raised when the fixed public release closure cannot be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _read_public(root: Path, relative: str) -> bytes:
    relative_path = PurePosixPath(relative)
    if (
        not relative
        or relative_path.is_absolute()
        or relative_path.as_posix() != relative
        or any(part in {"", ".", ".."} for part in relative_path.parts)
        or re.fullmatch(r"[A-Za-z0-9_.\-/]+", relative) is None
    ):
        raise ReleaseManifestBuildError(f"{relative} path is invalid")
    candidate = root.joinpath(*relative_path.parts)
    try:
        resolved_root = root.resolve(strict=True)
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(resolved_root)
        if resolved != candidate or candidate.is_symlink() or not candidate.is_file():
            raise ReleaseManifestBuildError(f"{relative} is unavailable or unsafe")
        before = candidate.stat()
        raw = candidate.read_bytes()
        after = candidate.stat()
    except (OSError, ValueError) as exc:
        raise ReleaseManifestBuildError(f"{relative} is unavailable or unsafe") from exc
    if (
        not 0 <= len(raw) <= MAX_FILE_BYTES
        or before.st_size != len(raw)
        or after.st_size != len(raw)
        or before.st_mtime_ns != after.st_mtime_ns
    ):
        raise ReleaseManifestBuildError(f"{relative} changed or has invalid size")
    return raw


def _discover(root: Path) -> tuple[tuple[str, str], ...]:
    rows: dict[str, tuple[str, str]] = {}

    def add(relative: str, role: str) -> None:
        folded = relative.casefold()
        if relative == OUTPUT_PATH or folded in rows:
            raise ReleaseManifestBuildError("release source closure is ambiguous")
        _read_public(root, relative)
        rows[folded] = (relative, role)

    add(BOOTSTRAP_PATH, "bootstrap")
    for relative in WRAPPER_PATHS:
        add(relative, "wrapper")
    application_root = root / "alpaca_bot"
    research_root = root / "artifacts" / "research"
    for directory, pattern, role in (
        (application_root, "*.py", "application"),
        (research_root, "*.json", "research_binding"),
    ):
        if directory.is_symlink() or not directory.is_dir():
            raise ReleaseManifestBuildError("release source root is unavailable")
        for candidate in sorted(directory.rglob(pattern)):
            add(candidate.relative_to(root).as_posix(), role)
    add(R24_PATH, "research_binding")
    add(R50_PATH, "research_binding")
    add(R51_PATH, "research_binding")
    add(R52_PATH, "research_binding")
    add(R53_PATH, "research_binding")
    add(R54_PATH, "research_binding")
    add(R55_PATH, "research_binding")
    add(R56_PATH, "research_binding")
    add(R57_PATH, "research_binding")
    add(R61_PATH, "research_binding")
    return tuple(sorted(rows.values(), key=lambda item: item[0]))


def _aggregate(rows: list[dict[str, object]]) -> str:
    lines = sorted(
        "\0".join(
            (
                str(row["relative_path"]),
                str(row["role"]),
                str(row["size"]),
                str(row["sha256"]),
            )
        )
        for row in rows
    )
    return _sha256("\n".join(lines).encode("utf-8"))


def build_manifest(root: Path) -> dict[str, object]:
    rows: list[dict[str, object]] = []
    discovered = _discover(root)
    if len({relative.casefold() for relative, _ in discovered}) != len(discovered):
        raise ReleaseManifestBuildError("release source closure is ambiguous")
    for relative, role in discovered:
        raw = _read_public(root, relative)
        rows.append(
            {
                "relative_path": relative,
                "role": role,
                "size": len(raw),
                "sha256": _sha256(raw),
            }
        )
    if (
        len([row for row in rows if row["role"] == "bootstrap"]) != 1
        or {row["relative_path"] for row in rows if row["role"] == "wrapper"}
        != set(WRAPPER_PATHS)
        or len([row for row in rows if row["role"] == "application"]) < 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R24_PATH
            ]
        )
        != 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R56_PATH
            ]
        )
        != 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R57_PATH
            ]
        )
        != 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R61_PATH
            ]
        )
        != 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R50_PATH
            ]
        )
        != 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R51_PATH
            ]
        )
        != 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R52_PATH
            ]
        )
        != 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R53_PATH
            ]
        )
        != 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R54_PATH
            ]
        )
        != 1
        or len(
            [
                row
                for row in rows
                if row["role"] == "research_binding"
                and row["relative_path"] == R55_PATH
            ]
        )
        != 1
    ):
        raise ReleaseManifestBuildError("release source closure is incomplete")
    return {
        "schema_version": 1,
        "manifest_type": "AAB4_WINDOWS_RELEASE_SOURCE_V1",
        "file_count": len(rows),
        "aggregate_sha256": _aggregate(rows),
        "files": rows,
    }


def write_manifest(root: Path, document: dict[str, object]) -> Path:
    target = root / OUTPUT_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(
        json.dumps(
            document,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
        + b"\n"
    )
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    args = parser.parse_args(argv)
    try:
        root = args.root.resolve(strict=True)
        document = build_manifest(root)
        target = write_manifest(root, document)
        print(f"release manifest written: {target}")
        print(f"aggregate_sha256: {document['aggregate_sha256']}")
        print(f"byte_sha256: {_sha256(target.read_bytes())}")
        print(f"file_count: {document['file_count']}")
    except (OSError, ReleaseManifestBuildError) as exc:
        print(f"RELEASE_MANIFEST_BUILD_ERROR {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
