#!/usr/bin/env python3
"""Build the additive runtime-v9 r23 nightly-learning repair successor.

r23 seals the explicitly authorized fixture-cohort, meta-label accounting,
historical-implementation compatibility, manifest transport, and sanitized
worker-diagnostic repairs over immutable r22.  The builder is offline and
deterministic.  It reads only the public allowlist below; credentials,
provider payloads, and mutable runtime state are excluded.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys


R22_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260818_r22.json"
)
R22_LENGTH = 9_762
R22_BYTE_SHA256 = "3dca214ea0a9524c0f0ceab5d9b55637d7cfddd4f868b42e821937108df74743"
R22_CONTENT_SHA256 = "29efddb25c97ec93cf1482c3138ecc1d016eb02be29bfa32ab924a8ea6b2a5e1"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260819_r23.json"
)
BASELINE_COMMIT = "14b0f35958b47e711092f5b6141b87527ac34995"
BASELINE_TREE = "91ef2f16690a0e46ae5b8ec6a5995dcb585d57d2"
MAX_BOUND_FILE_BYTES = 2_000_000

AUTONOMY_RUNTIME_PRIOR = (
    564_357,
    "8c9928954cfcaffa0c40e13770206adcfef4dedea0bc72de93d0ccd8d1129857",
)

ORDINARY_SUCCESSORS = (
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/autonomy_runtime.py",
        *AUTONOMY_RUNTIME_PRIOR,
        "HUMAN_AUTHORIZED_R23_NIGHTLY_LEARNING_RUNTIME_BINDING_PAPER_ONLY",
    ),
    (
        "strategy_v1",
        "source_bindings",
        "alpaca_bot/cli.py",
        213_440,
        "b71a04ed5e210d32852537cf7254f71ba45425e56c0a20ce9fa357dfeaf9af26",
        "HUMAN_AUTHORIZED_R23_META_LABEL_ACCOUNTING_PAPER_ONLY",
    ),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_cli.py",
        54_022,
        "9d3c4d11896eb4584294de295ed1e6121d2aee12dd7faf295dd5529f23510f8f",
        "HUMAN_AUTHORIZED_R23_META_LABEL_ACCOUNTING_TESTS",
    ),
)

COMPANION_SUCCESSORS = (
    (
        "alpaca_bot/automated_research.py",
        130_615,
        "6016fc44ccf7315f1781ba7b4a4597676239cc9ceb9a1dfbcfd668549d54bf7b",
        "HUMAN_AUTHORIZED_R23_RESEARCH_PLANNER_COMPANION",
    ),
    (
        "alpaca_bot/evolution/real_data.py",
        53_153,
        "fcd617978940aa51b9ee754ce9b13e013cf8f15d18a9f76027937a70489b3c35",
        "HUMAN_AUTHORIZED_R23_EVOLUTION_COHORT_COMPANION",
    ),
    (
        "alpaca_bot/research_worker.py",
        18_305,
        "66401673befc1ca1f65d3072c51256645a9b05baf04772750298dc7101623499",
        "HUMAN_AUTHORIZED_R23_MANIFEST_WORKER_COMPANION",
    ),
)

FRAMEWORK_SUCCESSORS = (
    (
        "alpaca_bot/brain.py",
        32_135,
        "b01727e75a3957ea121b5f1938e30d7eb6b671e48dcfe3a1213714a76fd4c5c3",
        "HUMAN_AUTHORIZED_R23_FAILURE_LEDGER_FRAMEWORK_SUCCESSOR",
    ),
    (
        "alpaca_bot/evolution/scheduled.py",
        42_430,
        "469324e792d540858f2c50fdc2937ed000524d84669cb6ef2054a18f36e589d2",
        "HUMAN_AUTHORIZED_R23_EVOLUTION_COHORT_FRAMEWORK_SUCCESSOR",
    ),
)

DYNAMIC_SUCCESSORS: tuple[tuple[str, int, str, str], ...] = ()

DIRECT_SOURCE_PRIORS = (
    (
        "alpaca_bot/meta_dataset.py",
        26_039,
        "d4d3b245b469ce515ec1df2319f944b9da696c2bb0b67c50143a6f5872542447",
        "HUMAN_AUTHORIZED_R23_FIRST_SEALED_CAUSAL_META_DATASET_SOURCE",
    ),
    (
        "alpaca_bot/fixture_manifest.py",
        9_741,
        "8324306eced01cd1ccffb5973bf7e634f71d527d213ee37a1d30b9b74fc0b815",
        "HUMAN_AUTHORIZED_R23_FIRST_SEALED_FIXTURE_MANIFEST_SOURCE",
    ),
)

DOCUMENTATION_PRIORS = (
    (
        "docs/BRAIN_WIKI.md",
        3_445,
        "2a70d750b94f02f66f7a9750e29a344722e54a7615bdb02f806244b3f46cd961",
        "R23_DIA_IEX_SPARSITY_FAILURE_LEDGER_DOCUMENTATION",
    ),
)

VERIFICATION_SUCCESSORS = (
    (
        "tests/test_autonomy_runtime.py",
        255_072,
        "97233866be5f251d3fc65f11730ef34e4669a0e194300d773ef95a9dafb90668",
        "R23_RUNTIME_BINDING_AND_SANITIZED_DIAGNOSTICS",
    ),
    (
        "tests/test_automated_research.py",
        63_980,
        "0e1074473963293fa4419fa79014c7ec156803f7ba5a50056e239e5a7754ccfc",
        "R23_REALISTIC_SCALE_RESEARCH_PLANNER_TESTS",
    ),
    (
        "tools/repository_preflight.py",
        28_045,
        "3c6eca87f7ba75a2d2aef5fc8ea180388724878fd2a5b2229b08e5a8be844399",
        "TRACKED_RELEASE_PREFLIGHT",
    ),
    (
        "tests/test_repository_preflight.py",
        20_421,
        "67c2c7fad4db45f295736e939f21bb8c0bbfda78716647a7614e40e5ec723349",
        "TRACKED_PREFLIGHT_TESTS",
    ),
)

DIRECT_VERIFICATION_PRIORS = (
    (
        "tests/test_evolution_real_data.py",
        23_339,
        "0dcb00d55ff80ccda47133c648291289059f4fa0aabb782370f555219fce692c",
        "R23_THREE_OF_FOUR_AND_COMPATIBILITY_TESTS",
    ),
    (
        "tests/test_fixture_manifest.py",
        4_586,
        "79fb4898ae3d939dc42b04effbf80bbe5290a6b81e020165c5267e35ee5402f1",
        "R23_SIGNED_FIXTURE_ORDER_TESTS",
    ),
    (
        "tests/test_meta_dataset.py",
        21_710,
        "87b83f4ffe5ac1d9081b4151f8b870bb1981d14506451e6392812612255fea17",
        "R23_CAUSAL_LABEL_AND_QUARANTINE_TESTS",
    ),
    (
        "tests/test_research_worker.py",
        11_584,
        "f337eebeb9fe3e90d846e227f4a20973fc7c941c74a3c27143c019ad1e8a09c4",
        "R23_MANIFEST_WORKER_TESTS",
    ),
    (
        "tests/test_scheduled_evolution.py",
        23_148,
        "5acbdf386800b05eb4ae38cd2badffc449aa7644369ff909e9a52d1cc0cf29cf",
        "R23_SCHEDULED_EVOLUTION_COHORT_TESTS",
    ),
    (
        "tests/test_brain.py",
        8_276,
        "f8355aa06384a9429f6f888816abfa4fba7df171b2bb2260446a9b243d24a4c1",
        "R23_FAILURE_LEDGER_TESTS",
    ),
)

NEW_VERIFICATION_FILES = (
    (
        "tools/build_runtime_source_successor_r23.py",
        "RUNTIME_R23_SUCCESSOR_BUILDER",
    ),
    (
        "tests/test_build_runtime_source_successor_r23.py",
        "RUNTIME_R23_SUCCESSOR_BUILD_TESTS",
    ),
)

COMPATIBLE_IMPLEMENTATION_HASHES = (
    "904e320871b699d4168aa6795439b7df3d3848d0df9d06f0fe522cdd19adc379",
    "a834eadca8c56f5b487530a05097011f2db0460f0013b4dc5200f93aeed0f4fb",
)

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
    if b"\r\n" in raw:
        raise SuccessorBuildError(f"{relative} is not LF-only")
    return raw


def _require_pinned(root: Path, relative: str, length: int, digest: str) -> bytes:
    raw = _read_public(root, relative)
    if len(raw) != length or _sha256(raw) != digest:
        raise SuccessorBuildError(f"{relative} pinned predecessor bytes differ")
    return raw


def _changed_public(
    root: Path, relative: str, prior_length: int, prior_sha256: str
) -> bytes:
    raw = _read_public(root, relative)
    if len(raw) == prior_length and _sha256(raw) == prior_sha256:
        raise SuccessorBuildError(f"{relative} is unchanged")
    return raw


def _successor_row(
    root: Path,
    *,
    relative: str,
    prior_length: int,
    prior_sha256: str,
    scope: str,
) -> dict[str, object]:
    raw = _changed_public(root, relative, prior_length, prior_sha256)
    return {
        "path": relative,
        "prior_length_bytes": prior_length,
        "prior_sha256": prior_sha256,
        "effective_length_bytes": len(raw),
        "effective_sha256": _sha256(raw),
        "scope": scope,
    }


def _direct_row(
    root: Path,
    *,
    relative: str,
    prior_length: int,
    prior_sha256: str,
    scope: str,
) -> dict[str, object]:
    raw = _changed_public(root, relative, prior_length, prior_sha256)
    return {
        "path": relative,
        "length_bytes": len(raw),
        "sha256": _sha256(raw),
        "scope": scope,
    }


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

    r22_raw = _require_pinned(
        root, R22_PATH, R22_LENGTH, R22_BYTE_SHA256
    )
    r22 = json.loads(r22_raw.decode("utf-8"))
    if not isinstance(r22, dict):
        raise SuccessorBuildError("r22 is not a document")
    r22_integrity = r22.get("integrity")
    if (
        not isinstance(r22_integrity, dict)
        or r22_integrity.get("content_sha256") != R22_CONTENT_SHA256
        or _sha256(
            _content_bytes(
                {key: value for key, value in r22.items() if key != "integrity"}
            )
        )
        != R22_CONTENT_SHA256
    ):
        raise SuccessorBuildError("r22 content pin differs")

    replacements: list[dict[str, object]] = []
    for parent, group, relative, prior_length, prior_sha256, scope in (
        ORDINARY_SUCCESSORS
    ):
        row = _successor_row(
            root,
            relative=relative,
            prior_length=prior_length,
            prior_sha256=prior_sha256,
            scope=scope,
        )
        replacements.append(
            {"parent_manifest": parent, "binding_group": group, **row}
        )

    companion_rows = [
        _successor_row(
            root,
            relative=relative,
            prior_length=prior_length,
            prior_sha256=prior_sha256,
            scope=scope,
        )
        for relative, prior_length, prior_sha256, scope in COMPANION_SUCCESSORS
    ]
    framework_rows = [
        _successor_row(
            root,
            relative=relative,
            prior_length=prior_length,
            prior_sha256=prior_sha256,
            scope=scope,
        )
        for relative, prior_length, prior_sha256, scope in FRAMEWORK_SUCCESSORS
    ]
    dynamic_rows = [
        _successor_row(
            root,
            relative=relative,
            prior_length=prior_length,
            prior_sha256=prior_sha256,
            scope=scope,
        )
        for relative, prior_length, prior_sha256, scope in DYNAMIC_SUCCESSORS
    ]
    direct_sources = [
        _direct_row(
            root,
            relative=relative,
            prior_length=prior_length,
            prior_sha256=prior_sha256,
            scope=scope,
        )
        for relative, prior_length, prior_sha256, scope in DIRECT_SOURCE_PRIORS
    ]
    documentation = [
        _direct_row(
            root,
            relative=relative,
            prior_length=prior_length,
            prior_sha256=prior_sha256,
            scope=scope,
        )
        for relative, prior_length, prior_sha256, scope in DOCUMENTATION_PRIORS
    ]

    verification_rows: list[dict[str, object]] = []
    for relative, prior_length, prior_sha256, role in VERIFICATION_SUCCESSORS:
        row = _successor_row(
            root,
            relative=relative,
            prior_length=prior_length,
            prior_sha256=prior_sha256,
            scope="OFFLINE_MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY",
        )
        row["verification_role"] = role
        row["evidence_scope"] = row.pop("scope")
        verification_rows.append(row)
    for relative, prior_length, prior_sha256, role in DIRECT_VERIFICATION_PRIORS:
        row = _direct_row(
            root,
            relative=relative,
            prior_length=prior_length,
            prior_sha256=prior_sha256,
            scope="NEW_OFFLINE_FAIL_CLOSED_REGRESSION_EVIDENCE_ONLY",
        )
        row["verification_role"] = role
        row["evidence_scope"] = row.pop("scope")
        verification_rows.append(row)
    for relative, role in NEW_VERIFICATION_FILES:
        raw = _read_public(root, relative)
        verification_rows.append(
            {
                "path": relative,
                "length_bytes": len(raw),
                "sha256": _sha256(raw),
                "verification_role": role,
                "evidence_scope": "NEW_OFFLINE_FAIL_CLOSED_REGRESSION_EVIDENCE_ONLY",
            }
        )

    paper_dependency = r22.get("paper_execution_authority_dependency")
    dynamic_dependency = r22.get("dynamic_capture_r7_dependency")
    if not isinstance(paper_dependency, dict) or not isinstance(
        dynamic_dependency, dict
    ):
        raise SuccessorBuildError("r22 dependency rows are invalid")

    successor: dict[str, object] = {
        "approval_origin": "HUMAN_AUTHORIZED_NIGHTLY_LEARNING_REPAIR",
        "approval_timestamp_utc": approved_at_utc,
        "authority": r22["authority"],
        "companion_successor_bindings": companion_rows,
        "direct_source_bindings": direct_sources,
        "documentation_bindings": documentation,
        "dynamic_capture_r7_dependency": dynamic_dependency,
        "dynamic_capture_r7_successor_bindings": dynamic_rows,
        "immutable_parents": r22["immutable_parents"],
        "immutable_predecessor": {
            "path": R22_PATH,
            "manifest_byte_sha256": R22_BYTE_SHA256,
            "content_sha256": R22_CONTENT_SHA256,
        },
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260819-r23",
        "nightly_learning_repair_contract": {
            "all_invalid_input_rejected": True,
            "broker_construction_changed": False,
            "compatibility_family": {
                "allowed_implementation_sha256s": list(
                    COMPATIBLE_IMPLEMENTATION_HASHES
                ),
                "availability_contract_hashes_must_match": True,
                "capture_contract_hashes_must_match": True,
                "feature_contract_hashes_must_match": True,
                "future_implementation_hashes_fail_closed": True,
                "membership": "EXACT_ENUMERATED_ALLOWLIST_ONLY",
                "minimum_distinct_session_dates": 10,
                "rationale": (
                    "The two implementations differ only in market_data_adapter.py: "
                    "commit 5132cd6 added a current-minute bar clamp that is a provable "
                    "no-op for already-completed historical sessions."
                ),
            },
            "diagnostics": {
                "bounded_sanitized_stdout_stderr_excerpt": True,
                "credential_bearing_arguments_included": False,
                "environment_values_included": False,
                "exit_code_persisted": True,
                "provider_payloads_included": False,
                "secret_values_included": False,
            },
            "execution_authority_expanded": False,
            "fixed_research_universe_unchanged": True,
            "fixture_accounting": {
                "eligible_fixture_count": 63,
                "explicit_rejection_count": 6,
                "labeled_fixture_count": 28,
                "no_candidate_fixture_count": 29,
                "partition_sum_required": 63,
            },
            "fixture_manifest_signed_input_order_preserved": True,
            "genuinely_imputed_outcome_never_labeled": True,
            "historical_bar_origin_admission": {
                "accepted_origin": "verified_observed_and_imputed",
                "bounded_imputed_no_provider_bars_permitted": True,
                "imputed_only_bar_sets_rejected": True,
                "reconstructed_bars_never_relabelled_observed": True,
                "unknown_bar_origins_rejected": True,
                "verified_observed_provider_bars_required": True,
            },
            "live_money_authority_added": False,
            "max_total_imputed_bars_unchanged": True,
            "minimum_research_cohort_symbols": 3,
            "missing_symbols_recorded_in_capture_evidence": True,
            "non_labelable_fixture_quarantined_with_immutable_reason_codes": True,
            "order_submission_changed": False,
            "paper_fills_are_alpha_labels": False,
            "repair_scope": "NIGHTLY_REAL_FIXTURE_LEARNING_AND_DIAGNOSTICS",
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "temporal_immaturity_rejected": True,
            "time_exit_uses_later_source_bound_maturity_witness": True,
            "two_symbol_cohort_rejected": True,
        },
        "paper_execution_authority_dependency": paper_dependency,
        "phase8_stage2_framework_successor_bindings": framework_rows,
        "private_material": r22["private_material"],
        "reason": reason,
        "replacements": replacements,
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v23",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "verification_companion_bindings": verification_rows,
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
