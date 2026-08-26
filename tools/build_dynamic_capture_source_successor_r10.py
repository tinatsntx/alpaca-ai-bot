#!/usr/bin/env python3
"""Build the additive r10 dynamic-capture service/dashboard/config successor.

The immutable r9 predecessor supplies the terminal service binding while r8
supplies the effective dashboard and project-configuration bindings. This
builder replaces exactly those three effective rows after the Phase 12 runtime
repair and carries every paper-only, shadow-only, and authority value forward
unchanged.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys


R9_PATH = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260824_r9-06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92.json"
)
R9_LENGTH = 3_655
R9_BYTE_SHA256 = "06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92"
R9_CONTENT_SHA256 = "bdc2ebb7607750b793f620f26666d5e0cfdf87018e0516dafd68298708c309f5"
BOUND_FILES: tuple[tuple[str, str, str], ...] = (
    (
        "alpaca_bot/autonomy_service.py",
        "source_binding_amendment.replacements",
        "03778af71c3d1c2a697504ee3835e752e775b0ac715493c4ddbdda3fa81c2575",
    ),
    (
        "alpaca_bot/dashboard.py",
        "source_binding_amendment.replacements_for_parent_source_bindings",
        "355c2d0005be6d2541eda857fd7f337b8222997d75322e2c1a138f8bc8ae7811",
    ),
    (
        "pyproject.toml",
        "source_binding_amendment.implementation_bindings",
        "2ed03188ac2e242109b33d6bea22478d4de0de449aa097252a5ae034314023cb",
    ),
)
OUTPUT_PREFIX = "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260825_r10-"
OUTPUT_DIRECTORY = "artifacts/research"
SCHEMA_VERSION = "basic-iex-cohort-cutoff-capture-source-amendment-v10"
MANIFEST_ID = (
    "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-20260825-r10"
)
SCOPE = "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
MAX_BOUND_FILE_BYTES = 4 * 1024 * 1024

_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)
_GIT_ID_RE = re.compile(r"^[0-9a-f]{40}$")


class SuccessorBuildError(RuntimeError):
    """The immutable predecessor or narrow r10 closure is invalid."""


def _content_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _file_bytes(value: object) -> bytes:
    return _content_bytes(value) + b"\n"


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _read_public(root: Path, relative: str, *, maximum_bytes: int) -> bytes:
    relative_path = PurePosixPath(relative)
    if (
        not relative
        or relative_path.is_absolute()
        or relative_path.as_posix() != relative
        or any(part in {"", ".", ".."} for part in relative_path.parts)
    ):
        raise SuccessorBuildError(f"{relative} path is invalid")
    candidate = root.joinpath(*relative_path.parts)
    try:
        resolved_root = root.resolve(strict=True)
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(resolved_root)
        before = candidate.stat()
        raw = candidate.read_bytes()
        after = candidate.stat()
    except (OSError, ValueError) as exc:
        raise SuccessorBuildError(f"{relative} is unavailable or unsafe") from exc
    if (
        resolved != candidate
        or candidate.is_symlink()
        or not candidate.is_file()
        or not 1 <= len(raw) <= maximum_bytes
        or before.st_size != len(raw)
        or after.st_size != len(raw)
        or before.st_mtime_ns != after.st_mtime_ns
    ):
        raise SuccessorBuildError(f"{relative} is unavailable or unsafe")
    return raw


def _load_r9(root: Path) -> dict[str, object]:
    raw = _read_public(root, R9_PATH, maximum_bytes=MAX_BOUND_FILE_BYTES)
    if len(raw) != R9_LENGTH or _sha256(raw) != R9_BYTE_SHA256:
        raise SuccessorBuildError("immutable r9 predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("immutable r9 predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("immutable r9 predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v9"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260824-r9"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R9_CONTENT_SHA256
        or _sha256(_content_bytes(material)) != R9_CONTENT_SHA256
    ):
        raise SuccessorBuildError("immutable r9 predecessor content differs")
    return document


def build_successor(
    root: Path,
    *,
    approved_at_utc: str,
    reason: str,
    baseline_commit: str,
    baseline_tree: str,
) -> dict[str, object]:
    if _UTC_RE.fullmatch(approved_at_utc) is None:
        raise SuccessorBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(
        character in reason for character in "\x00\r\n"
    ):
        raise SuccessorBuildError("reason is invalid")
    if (
        _GIT_ID_RE.fullmatch(baseline_commit) is None
        or _GIT_ID_RE.fullmatch(baseline_tree) is None
    ):
        raise SuccessorBuildError("baseline Git identity is invalid")
    r9 = _load_r9(root)
    replacements: list[dict[str, object]] = []
    for relative_path, binding_group, prior_sha256 in BOUND_FILES:
        raw = _read_public(root, relative_path, maximum_bytes=MAX_BOUND_FILE_BYTES)
        effective_sha256 = _sha256(raw)
        if effective_sha256 == prior_sha256:
            raise SuccessorBuildError(
                f"{relative_path} is unchanged from its immutable predecessor"
            )
        replacements.append(
            {
                "binding_group": binding_group,
                "path": relative_path,
                "prior_sha256": prior_sha256,
                "effective_length_bytes": len(raw),
                "effective_sha256": effective_sha256,
                "scope": SCOPE,
            }
        )
    successor: dict[str, object] = {}
    for key in (
        "authority",
        "percentage_risk_audit_mapping",
        "private_material",
        "known_limitations",
        "status",
    ):
        if key not in r9:
            raise SuccessorBuildError(f"immutable r9 predecessor is missing {key}")
        successor[key] = r9[key]
    successor.update(
        {
            "immutable_predecessor": {
                "path": R9_PATH,
                "manifest_byte_sha256": R9_BYTE_SHA256,
                "content_sha256": R9_CONTENT_SHA256,
            },
            "schema_version": SCHEMA_VERSION,
            "source_revision": {
                "baseline_commit": baseline_commit,
                "baseline_tree": baseline_tree,
                "branch": "main",
                "revision_identity": "BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET",
                "workflow": "HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE",
            },
            "manifest_id": MANIFEST_ID,
            "approved_at_utc": approved_at_utc,
            "approval_origin": "HUMAN_AUTHORIZED_PHASE_12_RUNTIME_RELIABILITY",
            "reason": reason,
            "replacements": replacements,
        }
    )
    content_sha256 = _sha256(_content_bytes(successor))
    predecessor_integrity = r9.get("integrity")
    canonicalization = (
        predecessor_integrity.get("canonicalization")
        if isinstance(predecessor_integrity, dict)
        else None
    )
    successor["integrity"] = {
        "algorithm": "sha256",
        "canonicalization": canonicalization,
        "scope": "canonical_json_excluding_top_level_integrity",
        "content_sha256": content_sha256,
        "content_address": f"sha256:{content_sha256}",
    }
    return successor


def write_successor(root: Path, successor: dict[str, object]) -> Path:
    raw = _file_bytes(successor)
    directory = root / OUTPUT_DIRECTORY
    target = directory / f"{OUTPUT_PREFIX}{_sha256(raw)}.json"
    if any(directory.glob(f"{OUTPUT_PREFIX}*.json")):
        raise SuccessorBuildError("r10 successor output already exists or is ambiguous")
    target.write_bytes(raw)
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--approved-at", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--baseline-commit", required=True)
    parser.add_argument("--baseline-tree", required=True)
    args = parser.parse_args(argv)
    try:
        root = args.root.resolve(strict=True)
        successor = build_successor(
            root,
            approved_at_utc=args.approved_at,
            reason=args.reason,
            baseline_commit=args.baseline_commit,
            baseline_tree=args.baseline_tree,
        )
        target = write_successor(root, successor)
        print(f"successor written: {target}")
        print(f"content_sha256: {successor['integrity']['content_sha256']}")  # type: ignore[index]
        print(f"byte_sha256: {_sha256(target.read_bytes())}")
        print(f"length_bytes: {target.stat().st_size}")
    except (OSError, SuccessorBuildError) as exc:
        print(f"SUCCESSOR_BUILD_ERROR {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
