#!/usr/bin/env python3
"""Seal the owner-authorized Render nightly schedule change over r30."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from tools import build_runtime_source_successor_r24 as closure_builder


R30_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r30.json"
)
R30_LENGTH = 77_130
R30_BYTE_SHA256 = "2ab17cfaa677459981987ee28cb7ab2c3428daa2f99d35acf93ef031fa5ab6c5"
R30_CONTENT_SHA256 = "232876be87897fd2f86ffd637fb97f846bc0c62451a8b0796b9b18501def52c8"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r31.json"
)
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r31 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r30(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R30_PATH)
    if len(raw) != R30_LENGTH or _sha256(raw) != R30_BYTE_SHA256:
        raise SuccessorBuildError("r30 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r30 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r30 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R30_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R30_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r30 pinned predecessor content differs")
    return document


def discover_bound_files(root: Path) -> tuple[tuple[str, str], ...]:
    try:
        return closure_builder.discover_bound_files(
            root,
            excluded_bound_files=frozenset(
                {OUTPUT_PATH, "ops/autonomy/windows-release-source-manifest.json"}
            ),
        )
    except closure_builder.SuccessorBuildError as exc:
        raise SuccessorBuildError(str(exc).replace("r24", "r31")) from exc


def build_successor(
    root: Path, *, approved_at_utc: str, reason: str
) -> dict[str, object]:
    if _UTC_RE.fullmatch(approved_at_utc) is None:
        raise SuccessorBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(c in reason for c in "\x00\r\n"):
        raise SuccessorBuildError("reason is invalid")
    r30 = _load_r30(root)
    rows = []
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
    predecessor_contract = r30.get("phase12_contract")
    if not isinstance(predecessor_contract, dict):
        raise SuccessorBuildError("r30 predecessor Phase 12 contract is invalid")
    phase12_contract = dict(predecessor_contract)
    phase12_contract.update(
        {
            "render_nightly_schedule_changed": True,
            "render_nightly_schedule_local_time": "19:00:00",
            "render_nightly_schedule_timezone": "America/Chicago",
            "render_nightly_schedule_execution_authority_added": False,
        }
    )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v31",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260831-r31",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_RENDER_NIGHTLY_SCHEDULE_CHANGE",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R30_PATH,
            "manifest_byte_sha256": R30_BYTE_SHA256,
            "content_sha256": R30_CONTENT_SHA256,
        },
        "authority": r30["authority"],
        "phase12_contract": phase12_contract,
        "bound_files": rows,
        "private_material": r30["private_material"],
        "verification_scope": r30["verification_scope"],
    }
    material = {key: value for key, value in successor.items() if key != "integrity"}
    digest = _sha256(closure_builder._content_bytes(material))
    successor["integrity"] = {
        "algorithm": "sha256",
        "content_address": f"sha256:{digest}",
        "content_sha256": digest,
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
        successor = build_successor(
            args.root.resolve(strict=True),
            approved_at_utc=args.approved_at,
            reason=args.reason,
        )
        target = write_successor(args.root.resolve(strict=True), successor)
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
