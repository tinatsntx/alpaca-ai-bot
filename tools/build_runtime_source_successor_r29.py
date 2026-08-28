#!/usr/bin/env python3
"""Seal the Render shutdown controller-database path repair over r28.

The successor is a public, offline source-closure seal.  It records the exact
durable controller-database layout used by the no-exposure recovery verifier
while retaining the immutable r28 predecessor and the existing paper-only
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


R28_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r28.json"
)
R28_LENGTH = 75_229
R28_BYTE_SHA256 = "b8500f0b0b5448a726e3d43f8448ec996171083911384d4014d4efa69b43b17b"
R28_CONTENT_SHA256 = "9ba70a038eaa32e775f3494ed5ea12380057b976c426de3cc2e732fe36437dcd"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r29.json"
)
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r29 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r28(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R28_PATH)
    if len(raw) != R28_LENGTH or _sha256(raw) != R28_BYTE_SHA256:
        raise SuccessorBuildError("r28 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r28 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r28 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R28_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R28_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r28 pinned predecessor content differs")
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
        raise SuccessorBuildError(str(exc).replace("r24", "r29")) from exc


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
    r28 = _load_r28(root)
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
    predecessor_contract = r28.get("phase12_contract")
    if not isinstance(predecessor_contract, dict):
        raise SuccessorBuildError("r28 predecessor Phase 12 contract is invalid")
    phase12_contract = dict(predecessor_contract)
    phase12_contract.update(
        {
            "render_shutdown_no_exposure_controller_database_path_corrected": True,
            "render_shutdown_no_exposure_controller_database_relative_path": (
                "autonomy/autonomy.sqlite3"
            ),
            "render_shutdown_no_exposure_execution_authority_added": False,
        }
    )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v29",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260828-r29",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": (
            "HUMAN_AUTHORIZED_RENDER_SHUTDOWN_CONTROLLER_DATABASE_PATH_REPAIR"
        ),
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R28_PATH,
            "manifest_byte_sha256": R28_BYTE_SHA256,
            "content_sha256": R28_CONTENT_SHA256,
        },
        "authority": r28["authority"],
        "phase12_contract": phase12_contract,
        "bound_files": rows,
        "private_material": r28["private_material"],
        "verification_scope": r28["verification_scope"],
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
