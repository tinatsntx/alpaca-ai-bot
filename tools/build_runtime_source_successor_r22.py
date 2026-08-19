#!/usr/bin/env python3
"""Build the additive runtime-v9 r22 learning-cohort source successor.

r22 binds the 3-of-4 research-capture cohort minimum onto the immutable r21
head. It does not rewrite r17. The builder is offline and deterministic: it
reads only the public allowlist, never credentials or runtime state, and never
imports broker-capable modules.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys


R21_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260814_r21.json"
)
R21_LENGTH = 15_291
R21_BYTE_SHA256 = "32127372ce2890ce1719b4270ca2d5f050fec124c8fd13a6060aa9996ea5e618"
R21_CONTENT_SHA256 = "328c9cbb4525379a7f96ea370d9523565ab072397024e125e4199e7931eaefce"
R17_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260812_r17.json"
)
R17_BYTE_SHA256 = "79617304d56c5beb5f8e9ce71d12126e2cb5f2030e94a8ce7d9d4a99567a8d5a"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260818_r22.json"
)
AUTONOMY_RUNTIME_PRIOR_LENGTH = 542_386
AUTONOMY_RUNTIME_PRIOR_SHA256 = (
    "340d63956fd1092c2b9e7df79cdffde690de746e9f1aa0ad561a734c7afd0022"
)
RESEARCH_PRIOR_LENGTH = 129_709
RESEARCH_PRIOR_SHA256 = (
    "8485e2487b7ad33d64caf943835bc2b2c90d354017521bc64213371dda973167"
)
TEST_AUTONOMY_RUNTIME_PRIOR_LENGTH = 247_257
TEST_AUTONOMY_RUNTIME_PRIOR_SHA256 = (
    "4b6b53606a2ce3cb3b8d42c8d3cab267a8b0967bdbb03934864018748c3fb98d"
)
PREFLIGHT_PRIOR_LENGTH = 27_824
PREFLIGHT_PRIOR_SHA256 = (
    "5bddb2fcf5e6e20fcca06d9c5196fcf8fde20758d72c0598b2c41217a612419f"
)
PREFLIGHT_TESTS_PRIOR_LENGTH = 20_328
PREFLIGHT_TESTS_PRIOR_SHA256 = (
    "057e0f82425fc31dc5f7fc83e73e2a94d2771a7f90d6b0e09de7d7ddb9accee9"
)
BASELINE_COMMIT = "41e44998de8cfb92bf81cdd92005e369f03aad54"
BASELINE_TREE = "e10a8d1a141cd8f98beee545a057ad63629417ca"
MAX_BOUND_FILE_BYTES = 2_000_000

_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)


class SuccessorBuildError(RuntimeError):
    pass


def _canonical(value: object) -> bytes:
    return (
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
        + b"\n"
    )


def _content_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _read_public(root: Path, relative: str) -> bytes:
    path = root / relative
    if path.is_symlink() or not path.is_file():
        raise SuccessorBuildError(f"{relative} is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_BOUND_FILE_BYTES:
        raise SuccessorBuildError(f"{relative} size is invalid")
    return raw


def _require_pinned(root: Path, relative: str, length: int, digest: str) -> bytes:
    raw = _read_public(root, relative)
    if len(raw) != length or _sha256(raw) != digest:
        raise SuccessorBuildError(f"{relative} pinned predecessor bytes differ")
    return raw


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
    r21_raw = _require_pinned(root, R21_PATH, R21_LENGTH, R21_BYTE_SHA256)
    r21 = json.loads(r21_raw.decode("utf-8"))
    if not isinstance(r21, dict):
        raise SuccessorBuildError("r21 is not a document")
    r21_integrity = r21.get("integrity")
    if (
        not isinstance(r21_integrity, dict)
        or r21_integrity.get("content_sha256") != R21_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r21 content pin differs")
    _require_pinned(root, R17_PATH, 6_485, R17_BYTE_SHA256)
    runtime_raw = _read_public(root, "alpaca_bot/autonomy_runtime.py")
    if len(runtime_raw) == AUTONOMY_RUNTIME_PRIOR_LENGTH and _sha256(
        runtime_raw
    ) == AUTONOMY_RUNTIME_PRIOR_SHA256:
        raise SuccessorBuildError("autonomy_runtime.py is unchanged")
    research_raw = _read_public(root, "alpaca_bot/automated_research.py")
    if len(research_raw) == RESEARCH_PRIOR_LENGTH and _sha256(
        research_raw
    ) == RESEARCH_PRIOR_SHA256:
        raise SuccessorBuildError("automated_research.py is unchanged")
    test_runtime_raw = _read_public(root, "tests/test_autonomy_runtime.py")
    if len(test_runtime_raw) == TEST_AUTONOMY_RUNTIME_PRIOR_LENGTH and _sha256(
        test_runtime_raw
    ) == TEST_AUTONOMY_RUNTIME_PRIOR_SHA256:
        raise SuccessorBuildError("test_autonomy_runtime.py is unchanged")
    preflight_raw = _read_public(root, "tools/repository_preflight.py")
    if len(preflight_raw) == PREFLIGHT_PRIOR_LENGTH and _sha256(
        preflight_raw
    ) == PREFLIGHT_PRIOR_SHA256:
        raise SuccessorBuildError("repository_preflight.py is unchanged")
    preflight_tests_raw = _read_public(root, "tests/test_repository_preflight.py")
    if len(preflight_tests_raw) == PREFLIGHT_TESTS_PRIOR_LENGTH and _sha256(
        preflight_tests_raw
    ) == PREFLIGHT_TESTS_PRIOR_SHA256:
        raise SuccessorBuildError("test_repository_preflight.py is unchanged")
    new_files = (
        (
            "tools/build_runtime_source_successor_r22.py",
            "RUNTIME_R22_SUCCESSOR_BUILDER",
        ),
        (
            "tests/test_build_runtime_source_successor_r22.py",
            "RUNTIME_R22_SUCCESSOR_BUILD_TESTS",
        ),
        (
            "tests/test_automated_research.py",
            "LEARNING_COHORT_MINIMUM_TESTS",
        ),
    )
    new_verification = []
    for relative, role in new_files:
        raw = _read_public(root, relative)
        new_verification.append(
            {
                "path": relative,
                "length_bytes": len(raw),
                "sha256": _sha256(raw),
                "verification_role": role,
                "evidence_scope": "NEW_OFFLINE_BUILDER_AND_FAIL_CLOSED_BEHAVIOR_ONLY",
            }
        )
    paper_dependency = r21.get("paper_execution_authority_dependency")
    dynamic_dependency = r21.get("dynamic_capture_r7_dependency")
    if not isinstance(paper_dependency, dict) or not isinstance(
        dynamic_dependency, dict
    ):
        raise SuccessorBuildError("r21 dependency rows are invalid")
    successor: dict[str, object] = {
        "approval_origin": "HUMAN_AUTHORIZED_LEARNING_COHORT_MINIMUM",
        "approval_timestamp_utc": approved_at_utc,
        "authority": r21["authority"],
        "companion_bindings": [
            {
                "path": "alpaca_bot/automated_research.py",
                "prior_length_bytes": RESEARCH_PRIOR_LENGTH,
                "prior_sha256": RESEARCH_PRIOR_SHA256,
                "effective_length_bytes": len(research_raw),
                "effective_sha256": _sha256(research_raw),
                "scope": "HUMAN_AUTHORIZED_R22_LEARNING_COHORT_COMPANION",
            }
        ],
        "dynamic_capture_r7_dependency": dynamic_dependency,
        "immutable_parents": r21["immutable_parents"],
        "immutable_predecessor": {
            "path": R21_PATH,
            "manifest_byte_sha256": R21_BYTE_SHA256,
            "content_sha256": R21_CONTENT_SHA256,
        },
        "learning_cohort_contract": {
            "broker_construction_changed": False,
            "execution_authority_expanded": False,
            "fixed_research_universe_unchanged": True,
            "live_money_authority_added": False,
            "max_total_imputed_bars_unchanged": True,
            "minimum_research_cohort_symbols": 3,
            "missing_symbols_recorded_in_capture_evidence": True,
            "order_submission_changed": False,
            "repair_scope": "RESEARCH_CAPTURE_COHORT_MINIMUM_ONLY",
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
        },
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260818-r22",
        "paper_execution_authority_dependency": paper_dependency,
        "private_material": r21["private_material"],
        "reason": reason,
        "replacements": [
            {
                "parent_manifest": "runtime_v9",
                "binding_group": "file_bindings",
                "path": "alpaca_bot/autonomy_runtime.py",
                "prior_length_bytes": AUTONOMY_RUNTIME_PRIOR_LENGTH,
                "prior_sha256": AUTONOMY_RUNTIME_PRIOR_SHA256,
                "effective_length_bytes": len(runtime_raw),
                "effective_sha256": _sha256(runtime_raw),
                "scope": (
                    "HUMAN_AUTHORIZED_R22_LEARNING_COHORT_RUNTIME_BINDING_PAPER_ONLY"
                ),
            }
        ],
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v22",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "verification_companion_bindings": [
            {
                "path": "tests/test_autonomy_runtime.py",
                "prior_length_bytes": TEST_AUTONOMY_RUNTIME_PRIOR_LENGTH,
                "prior_sha256": TEST_AUTONOMY_RUNTIME_PRIOR_SHA256,
                "effective_length_bytes": len(test_runtime_raw),
                "effective_sha256": _sha256(test_runtime_raw),
                "verification_role": "RUNTIME_BINDING_AND_SIDE_EFFECT_ORDER",
                "evidence_scope": "OFFLINE_MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY",
            },
            {
                "path": "tools/repository_preflight.py",
                "prior_length_bytes": PREFLIGHT_PRIOR_LENGTH,
                "prior_sha256": PREFLIGHT_PRIOR_SHA256,
                "effective_length_bytes": len(preflight_raw),
                "effective_sha256": _sha256(preflight_raw),
                "verification_role": "TRACKED_RELEASE_PREFLIGHT",
                "evidence_scope": "OFFLINE_MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY",
            },
            {
                "path": "tests/test_repository_preflight.py",
                "prior_length_bytes": PREFLIGHT_TESTS_PRIOR_LENGTH,
                "prior_sha256": PREFLIGHT_TESTS_PRIOR_SHA256,
                "effective_length_bytes": len(preflight_tests_raw),
                "effective_sha256": _sha256(preflight_tests_raw),
                "verification_role": "TRACKED_PREFLIGHT_TESTS",
                "evidence_scope": "OFFLINE_MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY",
            },
            *new_verification,
        ],
        "verification_scope": {
            "broker_clients_created": 0,
            "credential_reads": 0,
            "offline_network_free": True,
            "order_mutations": 0,
            "paper_execution_revalidated": False,
            "scope": "SOURCE_BINDING_AND_FULL_OFFLINE_RELEASE_BATTERY",
            "strategy_edge_claimed": False,
            "terminal_head_requires_reviewed_git_commit": True,
            "verification_companion_git_root": {
                "baseline_commit": BASELINE_COMMIT,
                "baseline_tree": BASELINE_TREE,
                "branch": "main",
            },
        },
    }
    material = {key: value for key, value in successor.items() if key != "integrity"}
    content_sha256 = _sha256(_content_bytes(material))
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
    target.write_bytes(_canonical(successor))
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--approved-at", required=True)
    parser.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    try:
        root = args.root.resolve()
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
