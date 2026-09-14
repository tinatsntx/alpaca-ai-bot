#!/usr/bin/env python3
"""Seal the startup-only market recovery closure over immutable R57.

R61 authenticates only the owner-authorized September 14 startup correction.
It inherits R57's paper-only authority and verification contracts verbatim and
does not depend on, reseal, or rewrite any intervening learning-line artifact.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from tools import build_runtime_source_successor_r57 as predecessor_builder


closure_builder = predecessor_builder.closure_builder
r37_builder = predecessor_builder.r37_builder
R57_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260910_r57.json"
)
R57_LENGTH = 107_491
R57_BYTE_SHA256 = "845cebf9dbb3661a24bfab0394a668c8ce267e0c9f46096945571e8480ae08a5"
R57_CONTENT_SHA256 = "0ee6f5086caa3497cff0f7d93c734904f194ea78c3edaa90270c4ace94bf4a1f"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260914_r61.json"
)
_RELEASE_MANIFEST_PATH = "ops/autonomy/windows-release-source-manifest.json"
EXACT_R61_BOUND_FILES: tuple[tuple[str, str], ...] = (
    ("test_connection.py", "TEST"),
    ("docs/codex/MARKET_RECOVERY_20260914.md", "DOCUMENTATION"),
    (
        "docs/codex/reports/MARKET_RECOVERY_20260914_REPORT.md",
        "DOCUMENTATION",
    ),
)
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline R61 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r57(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R57_PATH)
    if len(raw) != R57_LENGTH or _sha256(raw) != R57_BYTE_SHA256:
        raise SuccessorBuildError("r57 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r57 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r57 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R57_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R57_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r57 pinned predecessor content differs")
    return document


def discover_bound_files(root: Path) -> tuple[tuple[str, str], ...]:
    """Discover the complete current closure without allowing R61 self-inclusion."""

    try:
        observed = {
            relative.casefold(): (relative, role)
            for relative, role in closure_builder.discover_bound_files(
                root,
                excluded_bound_files=frozenset(
                    {OUTPUT_PATH, _RELEASE_MANIFEST_PATH}
                ),
            )
        }
        for relative, role in EXACT_R61_BOUND_FILES:
            closure_builder._read_public(root, relative)
            folded = relative.casefold()
            if folded in observed:
                raise SuccessorBuildError("r61 bound-file closure is ambiguous")
            observed[folded] = (relative, role)
        for relative, role in r37_builder.EXACT_R37_BOUND_FILES:
            closure_builder._read_public(root, relative)
            folded = relative.casefold()
            if folded in observed:
                raise SuccessorBuildError("r61 bound-file closure is ambiguous")
            observed[folded] = (relative, role)
        for relative_root, suffixes, role in r37_builder.R37_BOUND_ROOTS:
            directory = root / relative_root
            if directory.is_symlink() or not directory.is_dir():
                raise SuccessorBuildError(
                    f"{relative_root} closure root is unavailable or unsafe"
                )
            for candidate in sorted(directory.rglob("*")):
                if candidate.suffix not in suffixes:
                    continue
                relative = candidate.relative_to(root).as_posix()
                closure_builder._read_public(root, relative)
                folded = relative.casefold()
                if folded in observed:
                    raise SuccessorBuildError("r61 bound-file closure is ambiguous")
                observed[folded] = (relative, role)
        bound_files = tuple(sorted(observed.values(), key=lambda item: item[0]))
        r37_builder.validate_checkout_stable_eol_policy(root, bound_files)
        return bound_files
    except closure_builder.SuccessorBuildError as exc:
        raise SuccessorBuildError(str(exc).replace("r24", "r61")) from exc


def validate_bound_file_eol(relative: str, raw: bytes) -> None:
    """Reject bytes that Git would normalize under the declared LF contracts."""

    suffixes = {
        ".py",
        ".md",
        ".json",
        ".jsonl",
        ".toml",
        ".yml",
        ".yaml",
        ".ps1",
        ".in",
        ".txt",
    }
    exact = {
        ".gitattributes",
        ".dockerignore",
        "Dockerfile.render",
        "requirements-render.lock",
        "requirements-cloud-operator.lock",
    }
    if (Path(relative).suffix in suffixes or relative in exact) and b"\r\n" in raw:
        raise SuccessorBuildError(
            f"{relative} contains CRLF but requires LF checkout bytes"
        )


def build_successor(
    root: Path,
    *,
    approved_at_utc: str,
    reason: str,
) -> dict[str, object]:
    if _UTC_RE.fullmatch(approved_at_utc) is None or not approved_at_utc.startswith(
        "2026-09-14T"
    ):
        raise SuccessorBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(
        character in reason for character in "\x00\r\n"
    ):
        raise SuccessorBuildError("reason is invalid")
    r57 = _load_r57(root)
    rows: list[dict[str, object]] = []
    for relative, role in discover_bound_files(root):
        raw = closure_builder._read_public(root, relative)
        validate_bound_file_eol(relative, raw)
        rows.append(
            {
                "path": relative,
                "role": role,
                "length_bytes": len(raw),
                "sha256": _sha256(raw),
            }
        )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v61",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260914-r61",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_STARTUP_ONLY_RECOVERY_20260914",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R57_PATH,
            "manifest_byte_sha256": R57_BYTE_SHA256,
            "content_sha256": R57_CONTENT_SHA256,
        },
        "authority": r57["authority"],
        "phase12_contract": r57["phase12_contract"],
        "bound_files": rows,
        "private_material": r57["private_material"],
        "verification_scope": r57["verification_scope"],
    }
    material = {key: value for key, value in successor.items() if key != "integrity"}
    content_sha256 = _sha256(closure_builder._content_bytes(material))
    successor["integrity"] = {
        "algorithm": "sha256",
        "content_address": f"sha256:{content_sha256}",
        "content_sha256": content_sha256,
        "scope": "canonical_json_excluding_top_level_integrity",
    }
    return successor


def write_successor(root: Path, successor: dict[str, object]) -> Path:
    target = root / OUTPUT_PATH
    if target.exists():
        raise SuccessorBuildError("r61 output already exists")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(closure_builder._canonical(successor))
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--approved-at", required=True)
    parser.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    try:
        root = args.root.resolve(strict=True)
        successor = build_successor(
            root,
            approved_at_utc=args.approved_at,
            reason=args.reason,
        )
        target = write_successor(root, successor)
        print(f"successor written: {target}")
        print(f"content_sha256: {successor['integrity']['content_sha256']}")  # type: ignore[index]
        print(f"byte_sha256: {_sha256(target.read_bytes())}")
        print(f"length_bytes: {target.stat().st_size}")
    except (SuccessorBuildError, OSError) as exc:
        print(f"SUCCESSOR_BUILD_ERROR {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
