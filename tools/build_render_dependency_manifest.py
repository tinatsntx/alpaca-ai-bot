#!/usr/bin/env python3
"""Build a canonical hash inventory for the installed Render dependency image."""

from __future__ import annotations

import argparse
import hashlib
import json
import site
import stat
import sys
from pathlib import Path, PurePosixPath


class RenderDependencyManifestError(RuntimeError):
    """The dependency image cannot be represented safely."""


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("ascii")


def _regular_file(path: Path) -> bytes:
    metadata = path.lstat()
    if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISREG(metadata.st_mode):
        raise RenderDependencyManifestError("dependency image contains an unsafe file")
    return path.read_bytes()


def build_manifest() -> dict[str, object]:
    roots = [Path(value) for value in site.getsitepackages()]
    if len(roots) != 1:
        raise RenderDependencyManifestError("dependency site-packages root differs")
    root = roots[0].resolve(strict=True)
    rows: list[dict[str, object]] = []
    # Compare the exact portable manifest spelling, not pathlib's component
    # ordering.  For example, ``package-1.0.dist-info/METADATA`` sorts before
    # ``package/module.py`` as strings, while Path ordering compares the
    # ``package`` directory component first.  The verifier intentionally
    # checks this canonical string order before hashing any dependencies.
    for path in sorted(root.rglob("*"), key=lambda candidate: candidate.relative_to(root).as_posix()):
        metadata = path.lstat()
        if stat.S_ISLNK(metadata.st_mode):
            raise RenderDependencyManifestError("dependency image contains a link")
        if not stat.S_ISREG(metadata.st_mode):
            continue
        relative = path.relative_to(root).as_posix()
        parsed = PurePosixPath(relative)
        if any(part in {"", ".", "..", "__pycache__"} for part in parsed.parts):
            raise RenderDependencyManifestError("dependency image path differs")
        raw = _regular_file(path)
        rows.append(
            {
                "path": relative,
                "length_bytes": len(raw),
                "sha256": hashlib.sha256(raw).hexdigest(),
            }
        )
    if not rows:
        raise RenderDependencyManifestError("dependency image is empty")
    interpreter = Path(sys.executable).resolve(strict=True)
    interpreter_raw = _regular_file(interpreter)
    material: dict[str, object] = {
        "schema_version": 1,
        "manifest_type": "AAB4_RENDER_DEPENDENCY_IMAGE_V1",
        "python_version": ".".join(str(value) for value in sys.version_info[:3]),
        "interpreter_path": str(interpreter),
        "interpreter_length_bytes": len(interpreter_raw),
        "interpreter_sha256": hashlib.sha256(interpreter_raw).hexdigest(),
        "site_packages_root": str(root),
        "file_count": len(rows),
        "files": rows,
    }
    return {
        **material,
        "content_sha256": hashlib.sha256(_canonical(material)).hexdigest(),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    try:
        document = build_manifest()
        arguments.output.write_bytes(_canonical(document) + b"\n")
    except (OSError, RenderDependencyManifestError) as exc:
        print(f"RENDER_DEPENDENCY_MANIFEST_ERROR {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
