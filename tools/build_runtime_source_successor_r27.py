#!/usr/bin/env python3
"""Seal the bounded Render engine-failure recovery repair over r26."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from tools import build_runtime_source_successor_r24 as closure_builder


R26_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r26.json"
)
R26_LENGTH = 73_272
R26_BYTE_SHA256 = "23ae02f7859ddf8adb9c88767f8193369938989170524c74414f8e35d052ba3f"
R26_CONTENT_SHA256 = "50c12f83c9e308e9744632b727d5dad56efa7214f9e196b89d19de44cbe847bf"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r27.json"
)
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r27 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r26(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R26_PATH)
    if len(raw) != R26_LENGTH or _sha256(raw) != R26_BYTE_SHA256:
        raise SuccessorBuildError("r26 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r26 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r26 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R26_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R26_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r26 pinned predecessor content differs")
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
        raise SuccessorBuildError(str(exc).replace("r24", "r27")) from exc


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
    r26 = _load_r26(root)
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
    phase12_contract = dict(r26["phase12_contract"])  # type: ignore[arg-type]
    phase12_contract.update(
        {
            "render_engine_failure_recovery_added": True,
            "render_engine_failure_recovery_source_reason": (
                "AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED"
            ),
            "render_engine_failure_recovery_requires_get_only_flat_truth": True,
            "render_engine_failure_recovery_direct_rearm": False,
            "render_engine_failure_recovery_broker_mutation_authority_added": False,
        }
    )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v27",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260828-r27",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_RENDER_ENGINE_FAILURE_RECOVERY_REPAIR",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R26_PATH,
            "manifest_byte_sha256": R26_BYTE_SHA256,
            "content_sha256": R26_CONTENT_SHA256,
        },
        "authority": r26["authority"],
        "phase12_contract": phase12_contract,
        "bound_files": rows,
        "private_material": r26["private_material"],
        "verification_scope": r26["verification_scope"],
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
