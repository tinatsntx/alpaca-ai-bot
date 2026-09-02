#!/usr/bin/env python3
"""Seal the bounded research/operator repair over immutable r35."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from tools import build_runtime_source_successor_r24 as closure_builder


R35_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r35.json"
)
R35_LENGTH = 80_986
R35_BYTE_SHA256 = "9998bb5f8f3c2e48955f603def4e4c3080bc25f840b7570a4368870a2baab214"
R35_CONTENT_SHA256 = "80ee3278b1b2b5bddae47547573dff4faf2d2b18037f6674088f30fed4d9b0e6"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r36.json"
)
EXACT_R36_BOUND_FILES: tuple[tuple[str, str], ...] = (
    ("requirements-cloud-operator.lock", "RELEASE_CONFIGURATION"),
)
R36_BOUND_ROOTS: tuple[tuple[str, frozenset[str], str], ...] = (
    ("ops/cloud_operator", frozenset({".py"}), "OPERATIONS"),
)
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    """The public, offline r36 closure could not be sealed."""


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_r35(root: Path) -> dict[str, object]:
    raw = closure_builder._read_public(root, R35_PATH)
    if len(raw) != R35_LENGTH or _sha256(raw) != R35_BYTE_SHA256:
        raise SuccessorBuildError("r35 pinned predecessor bytes differ")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SuccessorBuildError("r35 pinned predecessor is invalid JSON") from exc
    if not isinstance(document, dict):
        raise SuccessorBuildError("r35 pinned predecessor root is invalid")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if (
        not isinstance(integrity, dict)
        or integrity.get("content_sha256") != R35_CONTENT_SHA256
        or _sha256(closure_builder._content_bytes(material)) != R35_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r35 pinned predecessor content differs")
    return document


def discover_bound_files(root: Path) -> tuple[tuple[str, str], ...]:
    try:
        observed = {
            relative.casefold(): (relative, role)
            for relative, role in closure_builder.discover_bound_files(
                root,
                excluded_bound_files=frozenset(
                    {OUTPUT_PATH, "ops/autonomy/windows-release-source-manifest.json"}
                ),
            )
        }
        for relative, role in EXACT_R36_BOUND_FILES:
            closure_builder._read_public(root, relative)
            folded = relative.casefold()
            if folded in observed:
                raise SuccessorBuildError("r36 bound-file closure is ambiguous")
            observed[folded] = (relative, role)
        for relative_root, suffixes, role in R36_BOUND_ROOTS:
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
                    raise SuccessorBuildError("r36 bound-file closure is ambiguous")
                observed[folded] = (relative, role)
        return tuple(sorted(observed.values(), key=lambda item: item[0]))
    except closure_builder.SuccessorBuildError as exc:
        raise SuccessorBuildError(str(exc).replace("r24", "r36")) from exc


def build_successor(
    root: Path, *, approved_at_utc: str, reason: str
) -> dict[str, object]:
    if _UTC_RE.fullmatch(approved_at_utc) is None:
        raise SuccessorBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(c in reason for c in "\x00\r\n"):
        raise SuccessorBuildError("reason is invalid")
    r35 = _load_r35(root)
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
    predecessor_contract = r35.get("phase12_contract")
    if not isinstance(predecessor_contract, dict):
        raise SuccessorBuildError("r35 predecessor Phase 12 contract is invalid")
    phase12_contract = dict(predecessor_contract)
    phase12_contract.update(
        {
            "historical_reconstruction_backfill_added": True,
            "historical_reconstruction_backfill_get_only": True,
            "historical_reconstruction_backfill_bounded": True,
            "historical_reconstruction_classification": (
                "HISTORICAL_RECONSTRUCTION_ONLY"
            ),
            "cloud_ai_attribution_operator_added": True,
            "cloud_ai_operator_one_request_max": True,
            "cloud_ai_operator_credential_isolated": True,
            "cloud_ai_operator_model_authority": "NONE",
            "cloud_ai_operator_source_authority": "NONE",
            "cloud_ai_operator_order_authority": "NONE",
            "cloud_ai_operator_auto_apply": False,
            "nightly_scheduler_research_relay_truth_states_separated": True,
            "render_cloud_operator_cron_added": True,
            "render_cloud_operator_paper_credentials_present": False,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    successor: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v36",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260902-r36",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_RESEARCH_OPERATOR_TRUTH_REPAIR",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R35_PATH,
            "manifest_byte_sha256": R35_BYTE_SHA256,
            "content_sha256": R35_CONTENT_SHA256,
        },
        "authority": r35["authority"],
        "phase12_contract": phase12_contract,
        "bound_files": rows,
        "private_material": r35["private_material"],
        "verification_scope": r35["verification_scope"],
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
        root = args.root.resolve(strict=True)
        successor = build_successor(
            root, approved_at_utc=args.approved_at, reason=args.reason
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
