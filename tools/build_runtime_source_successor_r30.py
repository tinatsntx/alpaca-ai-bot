#!/usr/bin/env python3
"""Seal the owner-authorized Render nightly capacity upgrade over r29.

The successor is a public, offline source-closure seal.  It records the exact
2 GiB, kernel-proved capacity contract required by the Render nightly research
lane while retaining the immutable r29 predecessor and the existing paper-only
authority boundary.  No private runtime state, credentials, account
identifiers, or broker order identifiers are read.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from tools import build_runtime_source_successor_r24 as closure_builder


R29_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r29.json"
)
R29_LENGTH = 76_031
R29_BYTE_SHA256 = "81b6e098977a7fd497a5ab2849556080a57397cf4ad663698bc328252a17832b"
R29_CONTENT_SHA256 = "4fc592256820b4e980f879fdcacd4636bb83fd85be08d060fb5cdcde839e3a2d"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r30.json"
)
RENDER_NIGHTLY_MINIMUM_MEMORY_BYTES = 2 * 1024 * 1024 * 1024
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r30 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r29(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R29_PATH)
    if len(raw) != R29_LENGTH or _sha256(raw) != R29_BYTE_SHA256:
        raise SuccessorBuildError("r29 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r29 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r29 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R29_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R29_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r29 pinned predecessor content differs")
    return document


def discover_bound_files(root: Path) -> tuple[tuple[str, str], ...]:
    """Discover the fixed public closure while excluding the generated output."""

    try:
        return closure_builder.discover_bound_files(
            root,
            excluded_bound_files=frozenset(
                {OUTPUT_PATH, "ops/autonomy/windows-release-source-manifest.json"}
            ),
        )
    except closure_builder.SuccessorBuildError as exc:
        raise SuccessorBuildError(str(exc).replace("r24", "r30")) from exc


def build_successor(
    root: Path,
    *,
    approved_at_utc: str,
    reason: str,
) -> dict[str, object]:
    if _UTC_RE.fullmatch(approved_at_utc) is None:
        raise SuccessorBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(
        character in reason for character in "\x00\r\n"
    ):
        raise SuccessorBuildError("reason is invalid")
    r29 = _load_r29(root)
    rows: list[dict[str, object]] = []
    for relative, role in discover_bound_files(root):
        raw = closure_builder._read_public(root, relative)
        rows.append(
            {
                "path": relative,
                "role": role,
                "length_bytes": len(raw),
                "sha256": _sha256(raw),
            }
        )
    predecessor_contract = r29.get("phase12_contract")
    if not isinstance(predecessor_contract, dict):
        raise SuccessorBuildError("r29 predecessor Phase 12 contract is invalid")
    phase12_contract = dict(predecessor_contract)
    phase12_contract.update(
        {
            "render_nightly_research_capacity_upgrade_authorized": True,
            "render_nightly_research_minimum_memory_bytes": (
                RENDER_NIGHTLY_MINIMUM_MEMORY_BYTES
            ),
            "render_nightly_research_requires_kernel_proved_memory_limit": True,
            "render_nightly_research_insufficient_memory_metadata_only": True,
            "render_nightly_research_execution_authority_added": False,
        }
    )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v30",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260831-r30",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_RENDER_NIGHTLY_RESEARCH_CAPACITY_UPGRADE",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R29_PATH,
            "manifest_byte_sha256": R29_BYTE_SHA256,
            "content_sha256": R29_CONTENT_SHA256,
        },
        "authority": r29["authority"],
        "phase12_contract": phase12_contract,
        "bound_files": rows,
        "private_material": r29["private_material"],
        "verification_scope": r29["verification_scope"],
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
