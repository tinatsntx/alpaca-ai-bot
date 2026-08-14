#!/usr/bin/env python3
"""Build the additive runtime-v9 r21 source successor.

The builder joins three already reviewed roots without making any of them
runtime authority: immutable r20, paper-execution authority r1, and dynamic
capture r7 plus its external pin module.  It is offline, deterministic, and
reads only an exact public allowlist.  It never reads credentials or runtime
state and never imports broker-capable modules.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
from typing import Mapping, cast


BASELINE_COMMIT = "d232c63dc418313b60f4d15d0a805c220bd96d46"
BASELINE_TREE = "6f984eff31d73fd6b221dce6d962c562f237991e"
BASELINE_BRANCH = "main"
OUTPUT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260814_r21.json"
)
R20_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r20.json"
)
R20_LENGTH = 5_514
R20_BYTE_SHA256 = "4e99437a67d03bf576e0d397626f361903131cba6dac2a5dd4be33d064751800"
R20_CONTENT_SHA256 = "5fa44a4b4e8e6f1afa4b4b53e9edbc28592e3216bc776cd6c851c0bc94ebef23"
PAPER_R1_PATH = (
    "artifacts/baselines/paper_execution_authority_source_binding_20260814_r1.json"
)
PAPER_R1_LENGTH = 7_679
PAPER_R1_BYTE_SHA256 = (
    "f1940fb88e5cbb50dc4b91dfb04e62c3000b2a83668f47fae37ad84b4b388a79"
)
PAPER_R1_CONTENT_SHA256 = (
    "0eff75ff682cffa822c95583bdd6d3968689a64db7cc22ecc7a9d32f9ad73d3f"
)
DYNAMIC_R7_PATH = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260814_r7-2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3.json"
)
DYNAMIC_R7_BYTE_SHA256 = (
    "2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3"
)
DYNAMIC_R7_CONTENT_SHA256 = (
    "182b2348f0041f7e7e6c70fdd74ffaae0d12829b079d1375374c09b9524d4944"
)
DYNAMIC_R7_CANONICALIZATION = (
    "UTF-8 JSON sorted keys separators comma and colon ensure_ascii false "
    "allow_nan false"
)
DYNAMIC_R7_PINS_PATH = "alpaca_bot/dynamic_capture_r7_pins.py"
DYNAMIC_R7_PINS_LENGTH = 3_016
DYNAMIC_R7_PINS_SHA256 = (
    "b5a81e87e47cdc698afdf45e26c9b182a61a380c731a0cea3c0bd8b4867b61c7"
)
MAX_BOUND_FILE_BYTES = 2_000_000
MAX_MANIFEST_BYTES = 1_000_000

R21_REPLACEMENT_PRIORS = (
    (
        "strategy_v1",
        "source_bindings",
        "alpaca_bot/autonomous_session.py",
        201_732,
        "c853fec1b900457f95ff774da0ff27b6a6f6a77ebabac5b5477820f8a589a111",
        "SESSION_AUTHORITY_AND_TIMESTAMP_REPAIR",
    ),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_autonomous_session.py",
        93_442,
        "df9a2817b9c81f50176133590aef0e836e5156b743ccd97114a98d59884c89b0",
        "SESSION_AUTHORITY_VERIFICATION_COMPANION",
    ),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/autonomy_runtime.py",
        489_927,
        "e4db799fe3b5887575bec0bfc574990cdec60e28dca3c423f61a8a015bdbd27c",
        "RUNTIME_BINDING_AND_FAIL_CLOSED_COMPOSITION",
    ),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/production_session_engine.py",
        16_266,
        "4d3ded40c021e16278d416a312af000a985da5dba11cc9cd07ba850010aabc50",
        "CAUSAL_SESSION_TIMESTAMP_BOUNDARY",
    ),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/production_session_market_data.py",
        42_712,
        "998a559bf8f3a118775593da00c76f334b0227b14023893814868f42b9c3bd97",
        "CAUSAL_MARKET_DATA_BOUNDARY",
    ),
)
R21_STATUS_PRIOR = (
    "alpaca_bot/status_monitor.py",
    55_766,
    "9e08037ae891c458d97b9975accc6492e69b341d45a7c71c1f27b916a9aec4ec",
)
R21_TIMESTAMP_PRIOR = (
    "alpaca_bot/timestamp_diagnostics.py",
    3_697,
    "1f076d89370d47c53edad6861dccef3f18ed68fa00519798e40dbe0ea1580c89",
)
R21_VERIFICATION_COMPANIONS = (
    ("tests/test_autonomy_runtime.py", "RUNTIME_BINDING_AND_SIDE_EFFECT_ORDER"),
    ("tests/test_production_session_engine.py", "TIMESTAMP_ENGINE_BOUNDARY"),
    (
        "tests/test_production_session_market_data.py",
        "MARKET_DATA_TIMESTAMP_BOUNDARY",
    ),
    ("tests/test_status_monitor.py", "TRUTHFUL_STOPPED_STATUS"),
    ("tests/test_dynamic_watchlist_manifest.py", "DYNAMIC_R7_EXTERNAL_PINS"),
    ("tests/test_autonomy_service.py", "DYNAMIC_R7_SERVICE_VALIDATION"),
    ("tools/build_cohort_successor.py", "DYNAMIC_SUCCESSOR_BUILDER"),
    ("tests/test_build_cohort_successor.py", "DYNAMIC_SUCCESSOR_BUILD_TESTS"),
    ("tools/repository_preflight.py", "TRACKED_RELEASE_PREFLIGHT"),
    ("tests/test_repository_preflight.py", "TRACKED_PREFLIGHT_TESTS"),
    (
        "tools/build_paper_execution_authority.py",
        "PAPER_EXECUTION_AUTHORITY_BUILDER",
    ),
    (
        "tests/test_build_paper_execution_authority.py",
        "PAPER_EXECUTION_AUTHORITY_BUILD_TESTS",
    ),
    ("tools/build_runtime_source_successor.py", "RUNTIME_R21_SUCCESSOR_BUILDER"),
    (
        "tests/test_build_runtime_source_successor.py",
        "RUNTIME_R21_SUCCESSOR_BUILD_TESTS",
    ),
)
R21_NEW_VERIFICATION_COMPANION_PATHS = frozenset(
    {
        "tools/build_paper_execution_authority.py",
        "tests/test_build_paper_execution_authority.py",
        "tools/build_runtime_source_successor.py",
        "tests/test_build_runtime_source_successor.py",
    }
)
PAPER_R1_SOURCE_BINDINGS = (
    ("alpaca_bot/autonomy.py", "CONTROLLER_AND_DURABLE_DISPATCH_AUTHORITY"),
    ("alpaca_bot/autonomous_canary.py", "OWNER_SCOPED_PAPER_LIFECYCLE"),
    ("alpaca_bot/broker.py", "FIXED_PAPER_TRANSPORT_BOUNDARY"),
    ("alpaca_bot/execution.py", "DURABLE_INTENT_EXECUTOR"),
    ("alpaca_bot/storage.py", "DURABLE_LEDGER_AND_LEASE_AUTHORITY"),
)
PAPER_R1_SOURCE_PATHS = tuple(path for path, _role in PAPER_R1_SOURCE_BINDINGS)
PAPER_R1_VERIFICATION_COMPANIONS = (
    ("tests/test_alpaca_paper_execution_adapter.py", "PAPER_ADAPTER_MECHANICS"),
    ("tests/test_autonomous_canary.py", "OWNER_SCOPED_LIFECYCLE_AND_RECOVERY"),
    ("tests/test_autonomy.py", "CONTROLLER_AND_DISPATCH_FENCES"),
    ("tests/test_broker.py", "FIXED_PAPER_TRANSPORT"),
    ("tests/test_core_execution_reconciliation.py", "EXECUTION_RECONCILIATION"),
    ("tests/test_core_storage_safety.py", "DURABLE_STORAGE_SAFETY"),
    ("tests/test_static_guard.py", "STATIC_SUBMIT_CALLSITE_GUARD"),
)
DYNAMIC_R7_EXPECTED_REPLACEMENTS = (
    (
        "alpaca_bot/autonomy_service.py",
        "source_binding_amendment.replacements",
        "dfc2b326b3d7c9db2156a45fb53c58a5e3afa02e1c89368e13a2d74612ce413c",
        160_622,
        "a7f84864fb657c960ea011f7b0b8a4391f24dec3ab03025fe0e64ab9edddc6af",
    ),
    (
        "alpaca_bot/dashboard.py",
        "source_binding_amendment.replacements_for_parent_source_bindings",
        "9cdc88c4364085fc67b90736ea3163ecd816b3affc7b4474752d29d8e86f658e",
        103_052,
        "4100258ba4f6aa06137aef7e4fb91c555c90f6fd7afea64ff46f730e8ea4816f",
    ),
    (
        "alpaca_bot/static_guard.py",
        "source_binding_amendment.replacements_for_parent_source_bindings",
        "a2f84809833ca12348b27c7243444eb0d784f848c9e0227006c0592822138acb",
        21_721,
        "c6aa992ced6b0f2c8ef3b4a5dd537c54766c804bc82dca6b5bdda3b73fa6dbe5",
    ),
)

_GIT_OID_RE = re.compile(r"^[0-9a-f]{40}$")
_UTC_RE = re.compile(
    r"^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z$"
)
_PATH_RE = re.compile(r"^[A-Za-z0-9_.\-/]+$")
_PRIVATE_PARTS = frozenset(
    {
        ".env",
        "broker_exports",
        "captures",
        "credentials",
        "private",
        "provider_payloads",
        "raw_data",
        "runtime",
        "secrets",
        "state",
    }
)


class RuntimeSuccessorBuildError(RuntimeError):
    """The r21 successor could not be built from the exact reviewed DAG."""


def _content_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def canonical_file_bytes(value: object) -> bytes:
    return _content_bytes(value) + b"\n"


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _content_sha256(document: Mapping[str, object]) -> str:
    material = {key: value for key, value in document.items() if key != "integrity"}
    return _sha256(_content_bytes(material))


def _relative_path(relative: str) -> PurePosixPath:
    if (
        not isinstance(relative, str)
        or not 1 <= len(relative) <= 240
        or _PATH_RE.fullmatch(relative) is None
    ):
        raise RuntimeSuccessorBuildError("bound path is invalid")
    path = PurePosixPath(relative)
    if (
        path.is_absolute()
        or path.as_posix() != relative
        or any(part in {"", ".", ".."} for part in path.parts)
        or any(part.casefold() in _PRIVATE_PARTS for part in path.parts)
    ):
        raise RuntimeSuccessorBuildError(
            "bound path leaves the public repository scope"
        )
    return path


def _read_regular(root: Path, relative: str, *, maximum: int) -> bytes:
    candidate = root.joinpath(*_relative_path(relative).parts)
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(root)
        if resolved != candidate or candidate.is_symlink() or not candidate.is_file():
            raise RuntimeSuccessorBuildError("bound file is unavailable or unsafe")
        size = candidate.stat().st_size
        if isinstance(size, bool) or not 1 <= size <= maximum:
            raise RuntimeSuccessorBuildError("bound file size is invalid")
        raw = candidate.read_bytes()
    except (OSError, ValueError) as exc:
        raise RuntimeSuccessorBuildError("bound file is unavailable or unsafe") from exc
    if len(raw) != size:
        raise RuntimeSuccessorBuildError("bound file changed while it was read")
    return raw


def _require_length(value: object, label: str, maximum: int) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 1 <= value <= maximum
    ):
        raise RuntimeSuccessorBuildError(f"{label} length is invalid")
    return value


def _stable_public_snapshot(root: Path, paths: list[str]) -> dict[str, bytes]:
    if len(paths) != len(set(paths)):
        raise RuntimeSuccessorBuildError("bound paths contain a duplicate")
    for path in paths:
        _relative_path(path)
    first = {
        path: _read_regular(
            root,
            path,
            maximum=MAX_MANIFEST_BYTES
            if path.endswith(".json")
            else MAX_BOUND_FILE_BYTES,
        )
        for path in paths
    }
    second = {
        path: _read_regular(
            root,
            path,
            maximum=MAX_MANIFEST_BYTES
            if path.endswith(".json")
            else MAX_BOUND_FILE_BYTES,
        )
        for path in paths
    }
    if first != second:
        raise RuntimeSuccessorBuildError("a bound input changed during the build")
    return first


def _run_git(root: Path, arguments: list[str]) -> bytes:
    completed = subprocess.run(
        ["git", "-C", str(root), *arguments],
        check=False,
        capture_output=True,
    )
    if completed.returncode != 0:
        raise RuntimeSuccessorBuildError("Git baseline provenance is unavailable")
    return completed.stdout


def _git_text(root: Path, arguments: list[str]) -> str:
    try:
        return _run_git(root, arguments).decode("ascii").strip()
    except UnicodeDecodeError as exc:
        raise RuntimeSuccessorBuildError("Git baseline provenance is invalid") from exc


def _git_blob(root: Path, relative: str) -> bytes:
    path = _relative_path(relative)
    return _run_git(root, ["cat-file", "blob", f"{BASELINE_COMMIT}:{path}"])


def _verify_git_root(root: Path) -> None:
    for _attempt in range(2):
        commit = _git_text(root, ["rev-parse", "HEAD"])
        tree = _git_text(root, ["rev-parse", "HEAD^{tree}"])
        branch = _git_text(root, ["branch", "--show-current"])
        if (
            commit != BASELINE_COMMIT
            or tree != BASELINE_TREE
            or branch != BASELINE_BRANCH
            or _GIT_OID_RE.fullmatch(commit) is None
            or _GIT_OID_RE.fullmatch(tree) is None
        ):
            raise RuntimeSuccessorBuildError(
                "Git root differs from the authorized baseline"
            )


def _parse_document(raw: bytes, label: str) -> dict[str, object]:
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise RuntimeSuccessorBuildError(f"{label} is not valid JSON") from exc
    if not isinstance(document, dict):
        raise RuntimeSuccessorBuildError(f"{label} is not a JSON document")
    return cast(dict[str, object], document)


def _verify_integrity(
    document: Mapping[str, object], expected_content_sha256: str, label: str
) -> None:
    integrity = document.get("integrity")
    if (
        not isinstance(integrity, Mapping)
        or set(integrity) != {"algorithm", "scope", "content_sha256", "content_address"}
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_sha256") != expected_content_sha256
        or integrity.get("content_address") != f"sha256:{expected_content_sha256}"
        or _content_sha256(document) != expected_content_sha256
    ):
        raise RuntimeSuccessorBuildError(f"{label} content integrity differs")


def _same_json_value(value: object, expected: object) -> bool:
    if isinstance(expected, Mapping):
        return (
            isinstance(value, Mapping)
            and set(value) == set(expected)
            and all(
                _same_json_value(value[key], expected_value)
                for key, expected_value in expected.items()
            )
        )
    if isinstance(expected, list):
        return (
            isinstance(value, list)
            and len(value) == len(expected)
            and all(
                _same_json_value(actual, required)
                for actual, required in zip(value, expected, strict=True)
            )
        )
    return type(value) is type(expected) and value == expected


def _verify_r20(raw: bytes) -> dict[str, object]:
    if len(raw) != R20_LENGTH or _sha256(raw) != R20_BYTE_SHA256:
        raise RuntimeSuccessorBuildError("r20 predecessor byte identity differs")
    document = _parse_document(raw, "r20 predecessor")
    _verify_integrity(document, R20_CONTENT_SHA256, "r20 predecessor")
    parents = document.get("immutable_parents")
    authority = document.get("authority")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v20"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260813-r20"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or not isinstance(parents, Mapping)
        or not isinstance(authority, Mapping)
    ):
        raise RuntimeSuccessorBuildError("r20 predecessor structure differs")
    return document


def _verify_paper_r1(
    raw: bytes,
    snapshot: Mapping[str, bytes],
    baseline: Mapping[str, bytes],
) -> dict[str, object]:
    if len(raw) != PAPER_R1_LENGTH or _sha256(raw) != PAPER_R1_BYTE_SHA256:
        raise RuntimeSuccessorBuildError("paper authority r1 byte identity differs")
    document = _parse_document(raw, "paper authority r1")
    integrity = document.get("integrity")
    rows = document.get("source_bindings")
    companion_rows = document.get("verification_companion_bindings")
    guard = document.get("dynamic_static_guard_dependency")
    if (
        set(document)
        != {
            "schema_version",
            "manifest_id",
            "status",
            "approval_origin",
            "approval_timestamp_utc",
            "reason",
            "git_root",
            "authority",
            "historical_validation_reference",
            "dynamic_static_guard_dependency",
            "source_bindings",
            "verification_companion_bindings",
            "verification_scope",
            "private_material",
            "integrity",
        }
        or not isinstance(integrity, Mapping)
        or not isinstance(rows, list)
        or not isinstance(companion_rows, list)
        or not isinstance(guard, Mapping)
        or document.get("schema_version")
        != "paper-execution-authority-source-binding-v1"
        or document.get("manifest_id")
        != "paper-execution-authority-source-binding-20260814-r1"
        or document.get("status") != "SEALED_CURRENT_SOURCE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PAPER_EXECUTION_SOURCE_REPAIR"
        or not isinstance(document.get("approval_timestamp_utc"), str)
        or _UTC_RE.fullmatch(cast(str, document["approval_timestamp_utc"])) is None
        or not isinstance(document.get("reason"), str)
        or not 1 <= len(cast(str, document["reason"])) <= 500
        or any(value in cast(str, document["reason"]) for value in "\x00\r\n")
    ):
        raise RuntimeSuccessorBuildError("paper authority r1 structure differs")
    _verify_integrity(document, PAPER_R1_CONTENT_SHA256, "paper authority r1")

    if not _same_json_value(
        document.get("git_root"),
        {
            "branch": BASELINE_BRANCH,
            "baseline_commit": BASELINE_COMMIT,
            "baseline_tree": BASELINE_TREE,
            "revision_identity": (
                "BASELINE_GIT_TREE_PLUS_EXACT_EFFECTIVE_SOURCE_HASHES"
            ),
        },
    ):
        raise RuntimeSuccessorBuildError("paper authority Git root differs")
    if not _same_json_value(
        document.get("authority"),
        {
            "paper_endpoint": "https://paper-api.alpaca.markets",
            "paper_only": True,
            "bounded_paper_execution": "EXISTING_AUTHORITY_ONLY",
            "live_money_execution": "STRUCTURALLY_FORBIDDEN",
            "no_trade_fallback": "NO_TRADE",
            "long_only": True,
            "leverage_allowed": False,
            "account_wide_cancellation_allowed": False,
            "account_wide_liquidation_allowed": False,
            "strategy_parameters_changed": False,
            "risk_policy_changed": False,
            "execution_authority_expanded": False,
            "production_symbol_universe_changed": False,
            "runtime_git_authority": "NONE",
            "runtime_source_authority": "NONE",
            "current_session_readiness_claimed": False,
            "current_flatness_claimed": False,
            "order_instruction": "NONE",
        },
    ):
        raise RuntimeSuccessorBuildError("paper authority policy differs")

    historical = document.get("historical_validation_reference")
    if not isinstance(historical, Mapping):
        raise RuntimeSuccessorBuildError("paper historical reference is invalid")
    historical_length = historical.get("length_bytes")
    historical_digest = historical.get("manifest_byte_sha256")
    if (
        set(historical)
        != {
            "path",
            "length_bytes",
            "manifest_byte_sha256",
            "historical_only",
            "current_source_attestation",
            "current_paper_readiness_claimed",
            "current_flatness_claimed",
            "grants_execution_authority",
        }
        or not isinstance(historical.get("path"), str)
        or _relative_path(cast(str, historical["path"])).as_posix()
        != historical["path"]
        or isinstance(historical_length, bool)
        or not isinstance(historical_length, int)
        or not 1 <= historical_length <= MAX_MANIFEST_BYTES
        or not isinstance(historical_digest, str)
        or re.fullmatch(r"[0-9a-f]{64}", historical_digest) is None
        or historical.get("historical_only") is not True
        or historical.get("current_source_attestation") is not False
        or historical.get("current_paper_readiness_claimed") is not False
        or historical.get("current_flatness_claimed") is not False
        or historical.get("grants_execution_authority") is not False
    ):
        raise RuntimeSuccessorBuildError("paper historical reference is invalid")

    if len(rows) != len(PAPER_R1_SOURCE_BINDINGS):
        raise RuntimeSuccessorBuildError("paper authority source set differs")
    effective_rows: list[dict[str, object]] = []
    for row, (expected_path, expected_role) in zip(
        rows, PAPER_R1_SOURCE_BINDINGS, strict=True
    ):
        if not isinstance(row, Mapping):
            raise RuntimeSuccessorBuildError("paper authority source row is invalid")
        path = row.get("path")
        baseline_length = row.get("baseline_length_bytes")
        baseline_digest = row.get("baseline_sha256")
        length = row.get("effective_length_bytes")
        digest = row.get("effective_sha256")
        if (
            set(row)
            != {
                "path",
                "baseline_length_bytes",
                "baseline_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "authority_role",
                "scope",
            }
            or path != expected_path
            or row.get("authority_role") != expected_role
            or row.get("scope") != "EXISTING_BOUNDED_PAPER_EXECUTION_SOURCE_ONLY"
            or isinstance(baseline_length, bool)
            or not isinstance(baseline_length, int)
            or not 1 <= baseline_length <= MAX_BOUND_FILE_BYTES
            or not isinstance(baseline_digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", baseline_digest) is None
            or isinstance(length, bool)
            or not isinstance(length, int)
            or not 1 <= length <= MAX_BOUND_FILE_BYTES
            or not isinstance(digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", digest) is None
        ):
            raise RuntimeSuccessorBuildError("paper authority source row is invalid")
        prior = baseline[expected_path]
        current = snapshot.get(expected_path)
        if (
            len(prior) != baseline_length
            or _sha256(prior) != baseline_digest
            or current is None
            or len(current) != length
            or _sha256(current) != digest
        ):
            raise RuntimeSuccessorBuildError(
                "paper authority current source identity differs"
            )
        effective_rows.append(
            {
                "path": expected_path,
                "effective_length_bytes": length,
                "effective_sha256": digest,
                "authority_role": expected_role,
                "scope": "EXISTING_BOUNDED_PAPER_EXECUTION_SOURCE_ONLY",
            }
        )

    if len(companion_rows) != len(PAPER_R1_VERIFICATION_COMPANIONS):
        raise RuntimeSuccessorBuildError("paper verification companion set differs")
    for row, (expected_path, expected_role) in zip(
        companion_rows, PAPER_R1_VERIFICATION_COMPANIONS, strict=True
    ):
        if not isinstance(row, Mapping):
            raise RuntimeSuccessorBuildError("paper verification companion is invalid")
        baseline_length = row.get("baseline_length_bytes")
        effective_length = row.get("effective_length_bytes")
        baseline_digest = row.get("baseline_sha256")
        effective_digest = row.get("effective_sha256")
        prior = baseline[expected_path]
        current = snapshot.get(expected_path)
        if (
            set(row)
            != {
                "path",
                "baseline_length_bytes",
                "baseline_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "verification_role",
                "evidence_scope",
            }
            or row.get("path") != expected_path
            or row.get("verification_role") != expected_role
            or row.get("evidence_scope") != "MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY"
            or isinstance(baseline_length, bool)
            or not isinstance(baseline_length, int)
            or not 1 <= baseline_length <= MAX_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_BOUND_FILE_BYTES
            or not isinstance(baseline_digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", baseline_digest) is None
            or not isinstance(effective_digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", effective_digest) is None
            or len(prior) != baseline_length
            or _sha256(prior) != baseline_digest
            or current is None
            or len(current) != effective_length
            or _sha256(current) != effective_digest
        ):
            raise RuntimeSuccessorBuildError("paper verification companion is invalid")

    if not _same_json_value(
        document.get("verification_scope"),
        {
            "offline_network_free": True,
            "credential_reads": 0,
            "broker_clients_created": 0,
            "order_mutations": 0,
            "current_source_hashes_attested": True,
            "paper_execution_revalidated": False,
            "strategy_edge_claimed": False,
        },
    ):
        raise RuntimeSuccessorBuildError("paper verification scope differs")
    if not _same_json_value(
        document.get("private_material"),
        {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "raw_provider_payloads_included": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        },
    ):
        raise RuntimeSuccessorBuildError("paper private-material policy differs")
    static_binding = guard.get("static_guard_binding")
    if (
        set(guard)
        != {
            "artifact_path",
            "artifact_manifest_byte_sha256",
            "artifact_content_sha256",
            "static_guard_binding",
        }
        or not isinstance(static_binding, Mapping)
        or set(static_binding)
        != {
            "path",
            "effective_length_bytes",
            "effective_sha256",
            "authority_role",
        }
        or static_binding.get("authority_role") != "STATIC_SUBMIT_CALLSITE_GUARD"
        or isinstance(static_binding.get("effective_length_bytes"), bool)
    ):
        raise RuntimeSuccessorBuildError("paper dynamic static-guard structure differs")
    return {
        "path": PAPER_R1_PATH,
        "manifest_byte_sha256": _sha256(raw),
        "content_sha256": PAPER_R1_CONTENT_SHA256,
        "schema_version": document["schema_version"],
        "manifest_id": document["manifest_id"],
        "source_bindings": effective_rows,
        "dynamic_static_guard_dependency": dict(guard),
    }


def _verify_dynamic_r7(
    raw: bytes, snapshot: Mapping[str, bytes]
) -> list[dict[str, object]]:
    if _sha256(raw) != DYNAMIC_R7_BYTE_SHA256:
        raise RuntimeSuccessorBuildError("dynamic r7 byte identity differs")
    document = _parse_document(raw, "dynamic r7 artifact")
    integrity = document.get("integrity")
    if (
        not isinstance(integrity, Mapping)
        or set(integrity)
        != {
            "algorithm",
            "canonicalization",
            "scope",
            "content_sha256",
            "content_address",
        }
        or integrity.get("algorithm") != "sha256"
        or integrity.get("canonicalization") != DYNAMIC_R7_CANONICALIZATION
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_sha256") != DYNAMIC_R7_CONTENT_SHA256
        or integrity.get("content_address") != f"sha256:{DYNAMIC_R7_CONTENT_SHA256}"
        or _content_sha256(document) != DYNAMIC_R7_CONTENT_SHA256
    ):
        raise RuntimeSuccessorBuildError(
            "dynamic r7 artifact content integrity differs"
        )
    rows = document.get("replacements")
    if not isinstance(rows, list) or len(rows) != len(DYNAMIC_R7_EXPECTED_REPLACEMENTS):
        raise RuntimeSuccessorBuildError("dynamic r7 replacement set differs")
    normalized: list[dict[str, object]] = []
    for row, expected in zip(rows, DYNAMIC_R7_EXPECTED_REPLACEMENTS, strict=True):
        if not isinstance(row, Mapping):
            raise RuntimeSuccessorBuildError("dynamic r7 replacement row is invalid")
        path, group, prior, length, digest = expected
        if (
            isinstance(row.get("effective_length_bytes"), bool)
            or (
                row.get("path"),
                row.get("binding_group"),
                row.get("prior_sha256"),
                row.get("effective_length_bytes"),
                row.get("effective_sha256"),
            )
            != expected
        ):
            raise RuntimeSuccessorBuildError("dynamic r7 replacement row differs")
        current = snapshot.get(path)
        if current is None or len(current) != length or _sha256(current) != digest:
            raise RuntimeSuccessorBuildError(
                "dynamic r7 current source identity differs"
            )
        normalized.append(
            {
                "path": path,
                "binding_group": group,
                "prior_sha256": prior,
                "effective_length_bytes": length,
                "effective_sha256": digest,
            }
        )
    return normalized


def _verify_paper_dynamic_cross_pin(
    paper_dependency: Mapping[str, object],
    dynamic_rows: list[dict[str, object]],
) -> None:
    guard = paper_dependency.get("dynamic_static_guard_dependency")
    static_rows = [
        row for row in dynamic_rows if row.get("path") == "alpaca_bot/static_guard.py"
    ]
    if not isinstance(guard, Mapping) or len(static_rows) != 1:
        raise RuntimeSuccessorBuildError(
            "paper dynamic static-guard dependency differs"
        )
    static_binding = guard.get("static_guard_binding")
    static_row = static_rows[0]
    if (
        guard.get("artifact_path") != DYNAMIC_R7_PATH
        or guard.get("artifact_manifest_byte_sha256") != DYNAMIC_R7_BYTE_SHA256
        or guard.get("artifact_content_sha256") != DYNAMIC_R7_CONTENT_SHA256
        or not isinstance(static_binding, Mapping)
        or static_binding.get("path") != static_row["path"]
        or static_binding.get("effective_length_bytes")
        != static_row["effective_length_bytes"]
        or static_binding.get("effective_sha256") != static_row["effective_sha256"]
    ):
        raise RuntimeSuccessorBuildError(
            "paper dynamic static-guard dependency differs"
        )


def _verification_git_blobs(root: Path) -> dict[str, bytes]:
    paths = [path for path, _role in R21_VERIFICATION_COMPANIONS]
    if len(paths) != len(set(paths)):
        raise RuntimeSuccessorBuildError("verification companions contain a duplicate")
    if not R21_NEW_VERIFICATION_COMPANION_PATHS.issubset(paths):
        raise RuntimeSuccessorBuildError("new verification companion set is incomplete")
    baseline_paths = [
        path for path in paths if path not in R21_NEW_VERIFICATION_COMPANION_PATHS
    ]
    first = {path: _git_blob(root, path) for path in baseline_paths}
    second = {path: _git_blob(root, path) for path in baseline_paths}
    if first != second:
        raise RuntimeSuccessorBuildError(
            "verification companion Git blobs changed during the build"
        )
    for path in sorted(R21_NEW_VERIFICATION_COMPANION_PATHS):
        first_presence = _run_git(
            root,
            ["ls-tree", "-z", "--name-only", BASELINE_COMMIT, "--", path],
        )
        second_presence = _run_git(
            root,
            ["ls-tree", "-z", "--name-only", BASELINE_COMMIT, "--", path],
        )
        if first_presence != second_presence or first_presence:
            raise RuntimeSuccessorBuildError(
                "new verification companion baseline presence differs"
            )
    return first


def _paper_git_blobs(root: Path) -> dict[str, bytes]:
    paths = [
        *(path for path, _role in PAPER_R1_SOURCE_BINDINGS),
        *(path for path, _role in PAPER_R1_VERIFICATION_COMPANIONS),
    ]
    if len(paths) != len(set(paths)):
        raise RuntimeSuccessorBuildError("paper authority bindings contain a duplicate")
    first = {path: _git_blob(root, path) for path in paths}
    second = {path: _git_blob(root, path) for path in paths}
    if first != second:
        raise RuntimeSuccessorBuildError(
            "paper authority Git blobs changed during the build"
        )
    return first


def build_runtime_source_successor(
    root: Path,
    *,
    approved_at_utc: str,
    reason: str,
) -> dict[str, object]:
    supplied_root = Path(root)
    if supplied_root.is_symlink():
        raise RuntimeSuccessorBuildError("repository root is unavailable or unsafe")
    root = supplied_root.resolve()
    if not root.is_dir():
        raise RuntimeSuccessorBuildError("repository root is unavailable or unsafe")
    if _UTC_RE.fullmatch(approved_at_utc) is None:
        raise RuntimeSuccessorBuildError("approval timestamp is invalid")
    if not 1 <= len(reason) <= 500 or any(value in reason for value in "\x00\r\n"):
        raise RuntimeSuccessorBuildError("reason is invalid")
    _require_length(R20_LENGTH, "r20 predecessor", MAX_MANIFEST_BYTES)
    _require_length(PAPER_R1_LENGTH, "paper authority r1", MAX_MANIFEST_BYTES)
    _require_length(DYNAMIC_R7_PINS_LENGTH, "dynamic r7 pins", MAX_BOUND_FILE_BYTES)
    _require_length(R21_STATUS_PRIOR[1], "status predecessor", MAX_BOUND_FILE_BYTES)
    _require_length(
        R21_TIMESTAMP_PRIOR[1], "timestamp predecessor", MAX_BOUND_FILE_BYTES
    )

    replacement_paths = [row[2] for row in R21_REPLACEMENT_PRIORS]
    status_path = R21_STATUS_PRIOR[0]
    timestamp_path = R21_TIMESTAMP_PRIOR[0]
    companion_paths = [path for path, _role in R21_VERIFICATION_COMPANIONS]
    paper_companion_paths = [path for path, _role in PAPER_R1_VERIFICATION_COMPANIONS]
    all_paths = [
        R20_PATH,
        PAPER_R1_PATH,
        DYNAMIC_R7_PATH,
        DYNAMIC_R7_PINS_PATH,
        *replacement_paths,
        status_path,
        timestamp_path,
        *PAPER_R1_SOURCE_PATHS,
        *paper_companion_paths,
        *(row[0] for row in DYNAMIC_R7_EXPECTED_REPLACEMENTS),
        *companion_paths,
    ]
    _verify_git_root(root)
    snapshot = _stable_public_snapshot(root, all_paths)
    companion_priors = _verification_git_blobs(root)
    paper_priors = _paper_git_blobs(root)
    _verify_git_root(root)

    r20 = _verify_r20(snapshot[R20_PATH])
    paper_dependency = _verify_paper_r1(snapshot[PAPER_R1_PATH], snapshot, paper_priors)
    dynamic_rows = _verify_dynamic_r7(snapshot[DYNAMIC_R7_PATH], snapshot)
    _verify_paper_dynamic_cross_pin(paper_dependency, dynamic_rows)
    pin_raw = snapshot[DYNAMIC_R7_PINS_PATH]
    if (
        len(pin_raw) != DYNAMIC_R7_PINS_LENGTH
        or _sha256(pin_raw) != DYNAMIC_R7_PINS_SHA256
    ):
        raise RuntimeSuccessorBuildError("dynamic r7 pin module identity differs")

    replacement_rows: list[dict[str, object]] = []
    for parent, group, path, prior_length, prior_sha256, role in R21_REPLACEMENT_PRIORS:
        _require_length(prior_length, "r21 replacement prior", MAX_BOUND_FILE_BYTES)
        effective = snapshot[path]
        if len(effective) == prior_length and _sha256(effective) == prior_sha256:
            raise RuntimeSuccessorBuildError(
                f"{path} is unchanged from its predecessor"
            )
        replacement_rows.append(
            {
                "parent_manifest": parent,
                "binding_group": group,
                "path": path,
                "prior_length_bytes": prior_length,
                "prior_sha256": prior_sha256,
                "effective_length_bytes": len(effective),
                "effective_sha256": _sha256(effective),
                "scope": f"HUMAN_AUTHORIZED_R21_{role}_PAPER_ONLY",
            }
        )

    status_raw = snapshot[status_path]
    timestamp_raw = snapshot[timestamp_path]
    if (
        len(status_raw) == R21_STATUS_PRIOR[1]
        and _sha256(status_raw) == R21_STATUS_PRIOR[2]
    ):
        raise RuntimeSuccessorBuildError("status monitor is unchanged from r20")
    if (
        len(timestamp_raw) == R21_TIMESTAMP_PRIOR[1]
        and _sha256(timestamp_raw) == R21_TIMESTAMP_PRIOR[2]
    ):
        raise RuntimeSuccessorBuildError("timestamp diagnostics is unchanged from r18")

    verification_rows = []
    for path, role in R21_VERIFICATION_COMPANIONS:
        effective = snapshot[path]
        if path in R21_NEW_VERIFICATION_COMPANION_PATHS:
            verification_rows.append(
                {
                    "path": path,
                    "length_bytes": len(effective),
                    "sha256": _sha256(effective),
                    "verification_role": role,
                    "evidence_scope": (
                        "NEW_OFFLINE_BUILDER_AND_FAIL_CLOSED_BEHAVIOR_ONLY"
                    ),
                }
            )
            continue
        prior = companion_priors[path]
        verification_rows.append(
            {
                "path": path,
                "baseline_length_bytes": len(prior),
                "baseline_sha256": _sha256(prior),
                "effective_length_bytes": len(effective),
                "effective_sha256": _sha256(effective),
                "verification_role": role,
                "evidence_scope": "OFFLINE_MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY",
            }
        )

    parents = cast(Mapping[str, object], r20["immutable_parents"])
    authority = cast(Mapping[str, object], r20["authority"])
    document: dict[str, object] = {
        "schema_version": "strategy-v1-runtime-v9-source-amendment-v21",
        "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260814-r21",
        "status": "SEALED_ADDITIVE_PAPER_ONLY",
        "approval_origin": "HUMAN_AUTHORIZED_SESSION_RUNTIME_REPAIR",
        "approval_timestamp_utc": approved_at_utc,
        "reason": reason,
        "immutable_predecessor": {
            "path": R20_PATH,
            "manifest_byte_sha256": R20_BYTE_SHA256,
            "content_sha256": R20_CONTENT_SHA256,
        },
        "immutable_parents": dict(parents),
        "authority": dict(authority),
        "runtime_repair_contract": {
            "repair_scope": "SESSION_AUTHORITY_TIMESTAMP_STATUS_AND_SOURCE_BINDING",
            "lease_acquisition_generation_required": True,
            "stale_same_owner_lease_proof_rejected": True,
            "expired_signal_rejected_before_quote_request": True,
            "bounded_provider_clock_normalization": True,
            "same_day_terminal_failure_remains_stopped": True,
            "stale_flatness_not_claimed": True,
            "paper_execution_authority_source_bound": True,
            "dynamic_r7_external_pins_source_bound": True,
            "strategy_parameters_changed": False,
            "risk_policy_changed": False,
            "execution_authority_expanded": False,
            "live_money_authority_added": False,
        },
        "paper_execution_authority_dependency": paper_dependency,
        "dynamic_capture_r7_dependency": {
            "artifact_path": DYNAMIC_R7_PATH,
            "artifact_manifest_byte_sha256": DYNAMIC_R7_BYTE_SHA256,
            "artifact_content_sha256": DYNAMIC_R7_CONTENT_SHA256,
            "pins_module": {
                "path": DYNAMIC_R7_PINS_PATH,
                "length_bytes": DYNAMIC_R7_PINS_LENGTH,
                "sha256": DYNAMIC_R7_PINS_SHA256,
            },
            "replacement_pins": dynamic_rows,
        },
        "companion_bindings": [
            {
                "path": status_path,
                "prior_length_bytes": R21_STATUS_PRIOR[1],
                "prior_sha256": R21_STATUS_PRIOR[2],
                "effective_length_bytes": len(status_raw),
                "effective_sha256": _sha256(status_raw),
                "scope": "HUMAN_AUTHORIZED_R21_TRUTHFUL_STATUS_COMPANION",
            }
        ],
        "new_source_successor_bindings": [
            {
                "ancestor_manifest": "r18",
                "ancestor_binding_group": "new_source_bindings",
                "path": timestamp_path,
                "prior_length_bytes": R21_TIMESTAMP_PRIOR[1],
                "prior_sha256": R21_TIMESTAMP_PRIOR[2],
                "effective_length_bytes": len(timestamp_raw),
                "effective_sha256": _sha256(timestamp_raw),
                "scope": "HUMAN_AUTHORIZED_R21_TIMESTAMP_DIAGNOSTIC_SUCCESSOR",
            }
        ],
        "new_source_bindings": [
            {
                "path": DYNAMIC_R7_PINS_PATH,
                "length_bytes": DYNAMIC_R7_PINS_LENGTH,
                "sha256": DYNAMIC_R7_PINS_SHA256,
                "scope": "HUMAN_AUTHORIZED_R21_EXTERNAL_DYNAMIC_R7_PINS",
            }
        ],
        "verification_companion_bindings": verification_rows,
        "replacements": replacement_rows,
        "verification_scope": {
            "scope": "SOURCE_BINDING_AND_FULL_OFFLINE_RELEASE_BATTERY",
            "verification_companion_git_root": {
                "branch": BASELINE_BRANCH,
                "baseline_commit": BASELINE_COMMIT,
                "baseline_tree": BASELINE_TREE,
            },
            "offline_network_free": True,
            "credential_reads": 0,
            "broker_clients_created": 0,
            "order_mutations": 0,
            "paper_execution_revalidated": False,
            "strategy_edge_claimed": False,
            "terminal_head_requires_reviewed_git_commit": True,
        },
        "private_material": {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "raw_provider_payloads_included": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        },
    }
    if snapshot != _stable_public_snapshot(root, all_paths):
        raise RuntimeSuccessorBuildError("a bound input changed during the build")
    _verify_git_root(root)
    content_sha256 = _content_sha256(document)
    document["integrity"] = {
        "algorithm": "sha256",
        "scope": "canonical_json_excluding_top_level_integrity",
        "content_sha256": content_sha256,
        "content_address": f"sha256:{content_sha256}",
    }
    return document


def write_runtime_source_successor(root: Path, document: dict[str, object]) -> Path:
    supplied_root = Path(root)
    if supplied_root.is_symlink():
        raise RuntimeSuccessorBuildError("repository root is unavailable or unsafe")
    root = supplied_root.resolve()
    target = root.joinpath(*_relative_path(OUTPUT_PATH).parts)
    parent = target.parent
    try:
        resolved_parent = parent.resolve(strict=True)
        resolved_parent.relative_to(root)
    except (OSError, ValueError) as exc:
        raise RuntimeSuccessorBuildError("runtime r21 output is unsafe") from exc
    if (
        resolved_parent != parent
        or parent.is_symlink()
        or target.is_symlink()
        or target.exists()
    ):
        raise RuntimeSuccessorBuildError(
            "runtime r21 output already exists or is unsafe"
        )
    approved_at = document.get("approval_timestamp_utc")
    reason = document.get("reason")
    if not isinstance(approved_at, str) or not isinstance(reason, str):
        raise RuntimeSuccessorBuildError("runtime r21 output document is invalid")
    rebuilt = build_runtime_source_successor(
        root,
        approved_at_utc=approved_at,
        reason=reason,
    )
    if rebuilt != document:
        raise RuntimeSuccessorBuildError("runtime r21 inputs changed before output")
    if target.exists() or target.is_symlink():
        raise RuntimeSuccessorBuildError("runtime r21 output already exists")
    try:
        with target.open("xb") as handle:
            handle.write(canonical_file_bytes(document))
    except FileExistsError as exc:
        raise RuntimeSuccessorBuildError("runtime r21 output already exists") from exc
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--approved-at", required=True, help="UTC timestamp")
    parser.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    try:
        document = build_runtime_source_successor(
            args.root,
            approved_at_utc=args.approved_at,
            reason=args.reason,
        )
        target = write_runtime_source_successor(args.root, document)
    except (OSError, RuntimeSuccessorBuildError) as exc:
        print(f"RUNTIME_R21_BUILD_ERROR {exc}", file=sys.stderr)
        return 1
    integrity = cast(Mapping[str, object], document["integrity"])
    print(f"runtime r21 written: {target}")
    print(f"content_sha256: {integrity['content_sha256']}")
    print("next: do not modify a bound file; this builder does not stage or publish")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
