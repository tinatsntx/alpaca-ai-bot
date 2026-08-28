#!/usr/bin/env python3
"""Seal the bounded Render shutdown no-exposure recovery over r27.

The successor is a public, offline source-closure seal.  It records the
watchdog-only recovery contract while retaining the immutable r27 predecessor
and the existing paper-only authority boundary.  No private runtime state,
credentials, account identifiers, or broker order identifiers are read.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from tools import build_runtime_source_successor_r24 as closure_builder


R27_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r27.json"
)
R27_LENGTH = 74_191
R27_BYTE_SHA256 = "55b44108f0e311df7c095cabba7cb67ac67673f9a0a35f88a81657194716d935"
R27_CONTENT_SHA256 = "a1dc3a59d6eb878e21e7225fe8ca5a0699ebdc47b7cf96652b0f78b1b5486a41"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r28.json"
)
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r28 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r27(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R27_PATH)
    if len(raw) != R27_LENGTH or _sha256(raw) != R27_BYTE_SHA256:
        raise SuccessorBuildError("r27 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r27 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r27 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R27_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R27_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r27 pinned predecessor content differs")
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
        raise SuccessorBuildError(str(exc).replace("r24", "r28")) from exc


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
    r27 = _load_r27(root)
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
    predecessor_contract = r27.get("phase12_contract")
    if not isinstance(predecessor_contract, dict):
        raise SuccessorBuildError("r27 predecessor Phase 12 contract is invalid")
    phase12_contract = dict(predecessor_contract)
    phase12_contract.update(
        {
            "render_shutdown_no_exposure_reconciliation_added": True,
            "render_shutdown_no_exposure_watchdog_only": True,
            "render_shutdown_no_exposure_requires_get_only_flat_truth": True,
            "render_shutdown_no_exposure_requires_exact_blocked_session_receipt": True,
            "render_shutdown_no_exposure_zero_order_mutation": True,
            "render_shutdown_no_exposure_separate_resolver": True,
            "render_shutdown_no_exposure_preserves_future_due_work": True,
            "render_shutdown_no_exposure_direct_rearm": False,
            "render_shutdown_no_exposure_execution_authority_added": False,
        }
    )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v28",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260828-r28",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_RENDER_SHUTDOWN_NO_EXPOSURE_REPAIR",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R27_PATH,
            "manifest_byte_sha256": R27_BYTE_SHA256,
            "content_sha256": R27_CONTENT_SHA256,
        },
        "authority": r27["authority"],
        "phase12_contract": phase12_contract,
        "bound_files": rows,
        "private_material": r27["private_material"],
        "verification_scope": r27["verification_scope"],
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
