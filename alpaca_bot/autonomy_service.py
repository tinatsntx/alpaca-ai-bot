"""Windows autonomy control service with trusted production dispatch.

The module imports neither a broker nor the execution stack.  It coordinates
the durable :mod:`alpaca_bot.autonomy` state machine with the existing local
scheduler and a fixed application-owned phase runner.  Order-capable state can
no longer be advanced by dropping a self-attested JSON file into a directory.

Installing the tasks and acknowledging bootstrap are explicit, separate
operator actions.  Merely importing or running this module cannot create the
one-time acknowledgement and cannot submit, cancel, replace, or close an
order.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import ntpath
import os
import re
import secrets
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path, PurePosixPath
from typing import Callable, Mapping, Sequence, cast

from .autonomy import (
    GITHUB_RUNTIME_AUTHORITY,
    INITIAL_CANARY_PROFILE_ID,
    LIVE_MONEY_AUTHORITY,
    PAPER_HOST,
    PAPER_CANARY_RISK_POLICY_HASH,
    POLICY_HASH,
    PRODUCTION_PAPER_RISK_PROFILE,
    AutonomyController,
    AutonomyError,
    AutonomyState,
    active_production_paper_risk_profile,
)
from .percent_equity_risk import paper_canary_policy, paper_standard_policy
from .path_identity import path_has_link_component
from .scheduler import JobOverlap, LocalScheduler, SESSION_WORKER_LEASE_TTL


UTC = timezone.utc
TASK_SET_ID = "AAB4_WINDOWS_AUTONOMY_V1"
TASK_PATH = "\\AlpacaAdaptivePaperV4\\"
REQUIRED_TASK_NAMES = (
    "Premarket",
    "Session",
    "SessionEnd",
    "Nightly",
    "Weekly",
    "Watchdog",
)
TASK_WRAPPERS = {
    "Premarket": "run_premarket.ps1",
    "Session": "run_session.ps1",
    "SessionEnd": "run_session_end.ps1",
    "Nightly": "run_nightly_autonomy.ps1",
    "Weekly": "run_weekly_autonomy.ps1",
    "Watchdog": "run_watchdog.ps1",
}
TASK_LOCAL_TIMES = {
    "Premarket": (7, 45),
    "Session": (8, 31),
    "SessionEnd": (15, 5),
    "Nightly": (18, 0),
    "Weekly": (18, 30),
}
PRIVATE_ACL_PRINCIPALS = (
    "CURRENT_USER",
    "SYSTEM",
    "ADMINISTRATORS",
)
PHASES = (
    "premarket",
    "session",
    "session-end",
    "nightly",
    "weekly",
    "watchdog",
)
HEARTBEAT_FRESHNESS = timedelta(minutes=15)
MAX_EVIDENCE_BYTES = 512 * 1024
EXIT_BLOCKED = 3
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
FULL_AUTONOMY_HEARTBEAT_FRESHNESS = timedelta(seconds=30)
# Recursive private-ACL proof can take over 30 seconds on a loaded Windows host.
# Keep the query fail-closed while allowing bounded scheduling/IO jitter.
WINDOWS_JSON_QUERY_TIMEOUT_SECONDS = 60
DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY = "artifacts/research"
DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_manifest-"
)
DYNAMIC_COHORT_CAPTURE_MANIFEST_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260812_r6-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment-"
    "eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_BYTE_SHA256 = (
    "eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_CONTENT_SHA256 = (
    "92a290ffb582efe41e3319e829a1267ffd37c8163b9b2d3e0008af4464d48f4c"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREDECESSOR = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260805_r5-7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BYTE_SHA256 = (
    "7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_CONTENT_SHA256 = (
    "a445731ea2fc0d0ff3f160e13e7fafff07c66182210d5cba08511534bcd65b97"
)
DYNAMIC_COHORT_PARENT_MANIFEST = (
    "artifacts/research/dynamic_catalyst_watchlist_v10_manifest-"
    "890540932b53db5cae11886c67e519cb753ee6709129ba334f8ab4dbc06ff98b.json"
)
MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES = 4 * 1024 * 1024
DYNAMIC_COHORT_REQUIRED_REPLACEMENT_PATHS = frozenset(
    {
        "alpaca_bot/dashboard.py",
        "alpaca_bot/live_dashboard.py",
        "alpaca_bot/static_guard.py",
    }
)
DYNAMIC_COHORT_REQUIRED_IMPLEMENTATION_PATHS = frozenset(
    {
        "alpaca_bot/dynamic_cohort_capture.py",
        "alpaca_bot/autonomy_service.py",
        "docs/BASIC_IEX_COHORT_CUTOFF_CAPTURE_V1.md",
        "ops/autonomy/run_dynamic_cohort_capture.ps1",
        "ops/autonomy/run_premarket.ps1",
        "pyproject.toml",
        "requirements.lock",
        "requirements-ci.lock",
    }
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PATHS = frozenset(
    {"alpaca_bot/autonomy_service.py"}
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BINDINGS = {
    "alpaca_bot/dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/live_dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "pyproject.toml": "source_binding_amendment.implementation_bindings",
    "requirements-ci.lock": "source_binding_amendment.implementation_bindings",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS = {
    "alpaca_bot/live_dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS
)
_REGISTERED_DAY_RISK_POLICIES = {
    policy.stage.value: policy.policy_sha256
    for policy in (paper_canary_policy(), paper_standard_policy())
}

_HEX_64 = re.compile(r"^[0-9a-f]{64}$")
_DYNAMIC_COHORT_CAPTURE_MANIFEST_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_WINDOWS_SID = re.compile(r"^S-\d+(?:-\d+)+$")
_WINDOWS_TRIGGER_BOUNDARY = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2})?$"
)
_FORBIDDEN_KEYS = ("secret", "password", "api_key", "token", "private_key")


class AutonomyServiceError(RuntimeError):
    """A control-service operation failed closed."""


def _jsonable(value: object) -> object:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise AutonomyServiceError("timestamps must be timezone-aware")
        return value.astimezone(UTC).isoformat()
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    raise AutonomyServiceError("unsupported value in sanitized control evidence")


def _canonical(value: object) -> str:
    return json.dumps(
        _jsonable(value), sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )


def _sha256(value: object) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _verified_repository_file(
    repository_root: Path,
    relative_path: object,
    expected_sha256: object,
    *,
    name: str,
) -> bytes:
    root = Path(repository_root)
    if path_has_link_component(root):
        raise AutonomyServiceError(f"{name} repository root is unsafe")
    try:
        resolved_root = root.resolve(strict=True)
    except OSError as exc:
        raise AutonomyServiceError(f"{name} repository root is unavailable") from exc
    if not isinstance(relative_path, str) or not isinstance(expected_sha256, str):
        raise AutonomyServiceError(f"{name} binding is invalid")
    relative = PurePosixPath(relative_path)
    if (
        relative.is_absolute()
        or not relative.parts
        or any(part in {"", ".", ".."} for part in relative.parts)
        or _HEX_64.fullmatch(expected_sha256) is None
    ):
        raise AutonomyServiceError(f"{name} binding is invalid")
    candidate = resolved_root.joinpath(*relative.parts)
    if path_has_link_component(candidate):
        raise AutonomyServiceError(f"{name} bound path is unsafe")
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(resolved_root)
        if resolved != candidate or not candidate.is_file():
            raise AutonomyServiceError(f"{name} bound path is unsafe")
        raw = candidate.read_bytes()
    except (OSError, ValueError) as exc:
        raise AutonomyServiceError(f"{name} bound file is unavailable") from exc
    if not 1 <= len(raw) <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES:
        raise AutonomyServiceError(f"{name} bound file size is invalid")
    if not secrets.compare_digest(hashlib.sha256(raw).hexdigest(), expected_sha256):
        raise AutonomyServiceError(f"{name} bound file integrity did not verify")
    return raw


def _strict_manifest_document(raw: bytes) -> Mapping[str, object]:
    def reject_duplicate_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
        document: dict[str, object] = {}
        for key, value in pairs:
            if key in document:
                raise AutonomyServiceError(
                    "dynamic cohort capture manifest contains duplicate keys"
                )
            document[key] = value
        return document

    def reject_nonfinite(value: str) -> object:
        raise AutonomyServiceError(
            f"dynamic cohort capture manifest contains {value}"
        )

    try:
        document = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=reject_duplicate_pairs,
            parse_constant=reject_nonfinite,
        )
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture manifest is invalid JSON"
        ) from exc
    if not isinstance(document, Mapping):
        raise AutonomyServiceError(
            "dynamic cohort capture manifest root is invalid"
        )
    return document


def _discover_dynamic_cohort_capture_manifest(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture manifest directory is unsafe"
        )
    try:
        candidates = tuple(directory.glob(DYNAMIC_COHORT_CAPTURE_MANIFEST_GLOB))
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture manifest discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed manifest"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_MANIFEST_NAME.fullmatch(candidate.name)
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture manifest filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture manifest",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_amendment(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "source amendment"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture source amendment",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r5(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r5 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r5 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r5 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r5 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r5 source successor",
    )
    return relative_path, byte_sha256, raw


def _verify_dynamic_cohort_capture_source_amendment(
    repository_root: Path,
    *,
    predecessor_path: str,
    predecessor_byte_sha256: str,
    predecessor_specification_sha256: str,
    implementation_bindings: list[object],
) -> Mapping[str, object]:
    """Apply one exact infrastructure-only binding over the frozen capture."""

    amendment_path, amendment_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_amendment(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment structure is invalid"
        )
    excluded_paths = private.get("excluded_paths")
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    if (
        document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v1"
        or document.get("manifest_id")
        != "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-20260724-r1"
        or document.get("status")
        != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_REPAIR"
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope")
        != "canonical_json_excluding_top_level_integrity"
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(
            hashlib.sha256(canonical).hexdigest(), claimed
        )
        or integrity.get("content_address") != f"sha256:{claimed}"
        or predecessor.get("path") != predecessor_path
        or predecessor.get("manifest_byte_sha256")
        != predecessor_byte_sha256
        or predecessor.get("specification_sha256")
        != predecessor_specification_sha256
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("capture_parameters_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("cohort_symbols_changed") is not False
        or authority.get("data_feed_changed") is not False
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("individual_stock_paper_orders") != "DISABLED"
        or authority.get("broker_clients") != 0
        or authority.get("order_intents") != 0
        or authority.get("client_order_ids") != 0
        or authority.get("submissions") != 0
        or authority.get("cancellations") != 0
        or authority.get("replacements") != 0
        or authority.get("position_mutations") != 0
        or authority.get("automatic_promotion") is not False
        or authority.get("live_money") != "STRUCTURALLY_FORBIDDEN"
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
        or not isinstance(excluded_paths, list)
        or any(not isinstance(path, str) for path in excluded_paths)
        or set(excluded_paths) != {".env", "x application.txt"}
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment integrity did not verify"
        )

    parent_bindings: dict[str, Mapping[str, object]] = {}
    for row in implementation_bindings:
        if (
            not isinstance(row, Mapping)
            or not isinstance(row.get("path"), str)
            or row["path"] in parent_bindings
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture implementation binding is invalid"
            )
        parent_bindings[cast(str, row["path"])] = row

    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture source amendment row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        parent_binding = (
            parent_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PATHS
            or row.get("binding_group")
            != "source_binding_amendment.implementation_bindings"
            or not isinstance(parent_binding, Mapping)
            or parent_binding.get("sha256") != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "INFRASTRUCTURE_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture source amendment row is invalid"
            )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment replacement set is invalid"
        )
    return {
        "path": amendment_path,
        "manifest_byte_sha256": amendment_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
    }


def _verify_dynamic_cohort_capture_source_successor_r5(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str],
) -> Mapping[str, object]:
    """Verify the exact operator-reviewed successor over the sealed r1 head."""

    successor_path, successor_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_successor_r5(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    immutable_predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    private = document.get("private_material")
    audit_mapping = document.get("percentage_risk_audit_mapping")
    replacements = document.get("replacements")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(immutable_predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(audit_mapping, Mapping)
        or not isinstance(replacements, list)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source successor structure is invalid"
        )
    excluded_paths = private.get("excluded_paths")
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture source successor is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    if (
        successor_path != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREDECESSOR
        or successor_byte_sha256
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BYTE_SHA256
        or claimed != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_CONTENT_SHA256
        or document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v5"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260805-r5"
        )
        or document.get("status")
        != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_DASHBOARD_SINGLE_INSTANCE_RECOVERY"
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope")
        != "canonical_json_excluding_top_level_integrity"
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(
            hashlib.sha256(canonical).hexdigest(), claimed
        )
        or integrity.get("content_address") != f"sha256:{claimed}"
        or immutable_predecessor.get("path")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR
        or immutable_predecessor.get("manifest_byte_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_BYTE_SHA256
        or immutable_predecessor.get("content_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_CONTENT_SHA256
        or predecessor.get("path")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR
        or predecessor.get("manifest_byte_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_BYTE_SHA256
        or predecessor.get("content_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_CONTENT_SHA256
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("capture_parameters_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("cohort_symbols_changed") is not False
        or authority.get("data_feed_changed") is not False
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("individual_stock_paper_orders") != "DISABLED"
        or authority.get("broker_clients") != 0
        or authority.get("order_intents") != 0
        or authority.get("client_order_ids") != 0
        or authority.get("submissions") != 0
        or authority.get("cancellations") != 0
        or authority.get("replacements") != 0
        or authority.get("position_mutations") != 0
        or authority.get("automatic_promotion") is not False
        or authority.get("live_money") != "STRUCTURALLY_FORBIDDEN"
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
        or not isinstance(excluded_paths, list)
        or any(not isinstance(path, str) for path in excluded_paths)
        or set(excluded_paths) != {".env", "x application.txt"}
        or audit_mapping.get("retained_audit_path")
        != "artifacts/audits/percentage_equity_risk_audit.json"
        or audit_mapping.get("retained_snapshot_sha256")
        != "6eb3611cdbf1de70f126484e00a20a3358bc2de20f2f8c80c5d1ea359470084e"
        or audit_mapping.get("current_source_sha256_at_review")
        != "05cf5c02b81ad9fcdbc612e3ae0f2997f0f958a04f1fdef9b74a99d80b3c22e4"
        or audit_mapping.get("hash_matches_retained_snapshot") is not False
        or audit_mapping.get(
            "separate_successor_required_for_current_source_attestation"
        )
        is not True
        or audit_mapping.get("retained_audit_rewritten") is not False
        or audit_mapping.get("current_source_attestation")
        != "NOT_CLAIMED_BY_THIS_AMENDMENT"
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source successor integrity did not verify"
        )

    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture source successor row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        predecessor_binding = (
            effective_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        expected_group = (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BINDINGS.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PATHS
            or row.get("binding_group") != expected_group
            or predecessor_binding is None
            or predecessor_binding[0] != expected_group
            or predecessor_binding[1] != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture source successor row is invalid"
            )
        if relative_path not in downstream_replacement_paths:
            body = _verified_repository_file(
                repository_root,
                relative_path,
                effective_sha256,
                name="dynamic cohort capture successor implementation",
            )
            if len(body) != effective_length:
                raise AutonomyServiceError(
                    "dynamic cohort capture successor implementation length is invalid"
                )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture source successor replacement set is invalid"
        )
    return {
        "path": successor_path,
        "manifest_byte_sha256": successor_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
    }


def _verify_dynamic_cohort_capture_source_successor(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
) -> Mapping[str, object]:
    """Verify the additive r6 binding over the immutable r5 successor."""

    successor_path, successor_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_successor(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    immutable_predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    private = document.get("private_material")
    audit_mapping = document.get("percentage_risk_audit_mapping")
    replacements = document.get("replacements")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(immutable_predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(audit_mapping, Mapping)
        or not isinstance(replacements, list)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r6 source successor structure is invalid"
        )
    excluded_paths = private.get("excluded_paths")
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r6 source successor is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    if (
        document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v6"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260812-r6"
        )
        or document.get("status")
        != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approved_at_utc") != "2026-08-12T14:16:31Z"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_FIX"
        or document.get("reason")
        != (
            "BIND_SAFE_BRAIN_PROJECTION_AND_PRIVATE_ACL_VERIFIER_"
            "PERFORMANCE_WITH_ALL_EXISTING_CHECKS_PRESERVED"
        )
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope")
        != "canonical_json_excluding_top_level_integrity"
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(
            hashlib.sha256(canonical).hexdigest(), claimed
        )
        or integrity.get("content_address") != f"sha256:{claimed}"
        or immutable_predecessor.get("path")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREDECESSOR
        or immutable_predecessor.get("manifest_byte_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BYTE_SHA256
        or immutable_predecessor.get("content_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_CONTENT_SHA256
        or predecessor.get("path")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREDECESSOR
        or predecessor.get("manifest_byte_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BYTE_SHA256
        or predecessor.get("content_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_CONTENT_SHA256
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("capture_parameters_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("cohort_symbols_changed") is not False
        or authority.get("data_feed_changed") is not False
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("individual_stock_paper_orders") != "DISABLED"
        or authority.get("broker_clients") != 0
        or authority.get("order_intents") != 0
        or authority.get("client_order_ids") != 0
        or authority.get("submissions") != 0
        or authority.get("cancellations") != 0
        or authority.get("replacements") != 0
        or authority.get("position_mutations") != 0
        or authority.get("automatic_promotion") is not False
        or authority.get("live_money") != "STRUCTURALLY_FORBIDDEN"
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
        or not isinstance(excluded_paths, list)
        or any(not isinstance(path, str) for path in excluded_paths)
        or set(excluded_paths) != {".env", "x application.txt"}
        or audit_mapping.get("retained_audit_path")
        != "artifacts/audits/percentage_equity_risk_audit.json"
        or audit_mapping.get("retained_snapshot_sha256")
        != "6eb3611cdbf1de70f126484e00a20a3358bc2de20f2f8c80c5d1ea359470084e"
        or audit_mapping.get("current_source_sha256_at_review")
        != "05cf5c02b81ad9fcdbc612e3ae0f2997f0f958a04f1fdef9b74a99d80b3c22e4"
        or audit_mapping.get("hash_matches_retained_snapshot") is not False
        or audit_mapping.get(
            "separate_successor_required_for_current_source_attestation"
        )
        is not True
        or audit_mapping.get("retained_audit_rewritten") is not False
        or audit_mapping.get("current_source_attestation")
        != "NOT_CLAIMED_BY_THIS_AMENDMENT"
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r6 source successor integrity did not verify"
        )

    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture r6 source successor row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        predecessor_binding = (
            effective_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        expected_group = (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PATHS
            or row.get("binding_group") != expected_group
            or predecessor_binding is None
            or predecessor_binding[0] != expected_group
            or predecessor_binding[1] != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture r6 source successor row is invalid"
            )
        body = _verified_repository_file(
            repository_root,
            relative_path,
            effective_sha256,
            name="dynamic cohort capture r6 successor implementation",
        )
        if len(body) != effective_length:
            raise AutonomyServiceError(
                "dynamic cohort capture r6 successor implementation length is invalid"
            )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture r6 source successor replacement set is invalid"
        )
    return {
        "path": successor_path,
        "manifest_byte_sha256": successor_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
    }


def _verify_dynamic_cohort_capture_runtime_integrity(
    repository_root: Path,
) -> Mapping[str, object]:
    """Verify the frozen shadow-capture composition before private env access."""

    manifest_path, manifest_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_manifest(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    amendment = document.get("source_binding_amendment")
    parent = document.get("immutable_parent")
    execution = document.get("execution_authority")
    private = document.get("private_material")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(amendment, Mapping)
        or not isinstance(parent, Mapping)
        or not isinstance(execution, Mapping)
        or not isinstance(private, Mapping)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture manifest structure is invalid"
        )
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture manifest is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("specification_sha256", ""))
    if (
        document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-manifest-v1"
        or document.get("manifest_id")
        != "alpaca-adaptive-basic-iex-cohort-cutoff-capture-v1"
        or document.get("trial_id")
        != "BASIC_IEX_ESTABLISHED_30_CUTOFF_CAPTURE_V1"
        or document.get("specification_status")
        != "FROZEN_ENGINEERING_CAPTURE_V1"
        or document.get("authority") != "SHADOW_ONLY"
        or document.get("edge_claim") != "NO_EDGE_CLAIM"
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope")
        != "canonical_json_excluding_top_level_integrity"
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(
            hashlib.sha256(canonical).hexdigest(), claimed
        )
        or integrity.get("content_address") != f"sha256:{claimed}"
        or parent.get("path") != DYNAMIC_COHORT_PARENT_MANIFEST
        or parent.get("manifest_byte_sha256")
        != PurePosixPath(DYNAMIC_COHORT_PARENT_MANIFEST).stem.rsplit("-", 1)[-1]
        or execution.get("individual_stock_paper_orders") != "DISABLED"
        or execution.get("dynamic_stock_sizing_authority") != "NONE"
        or execution.get("broker_clients") != 0
        or execution.get("order_intents") != 0
        or execution.get("client_order_ids") != 0
        or execution.get("submissions") != 0
        or execution.get("cancellations") != 0
        or execution.get("replacements") != 0
        or execution.get("position_mutations") != 0
        or execution.get("automatic_promotion") is not False
        or execution.get("live_money") != "STRUCTURALLY_FORBIDDEN"
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed_for_manifest") is not False
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture manifest integrity did not verify"
        )

    _verified_repository_file(
        repository_root,
        parent.get("path"),
        parent.get("manifest_byte_sha256"),
        name="dynamic cohort immutable parent",
    )
    replacements = amendment.get("replacements_for_parent_source_bindings")
    bindings = amendment.get("implementation_bindings")
    if not isinstance(replacements, list) or not isinstance(bindings, list):
        raise AutonomyServiceError(
            "dynamic cohort capture source bindings are invalid"
        )
    observed_paths: set[str] = set()
    replacement_paths: set[str] = set()
    implementation_paths: set[str] = set()
    effective_bindings: dict[str, tuple[str, object]] = {}
    for row, hash_key, binding_group in (
        *(
            (
                row,
                "effective_sha256",
                "source_binding_amendment.replacements_for_parent_source_bindings",
            )
            for row in replacements
        ),
        *(
            (
                row,
                "sha256",
                "source_binding_amendment.implementation_bindings",
            )
            for row in bindings
        ),
    ):
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture source binding is invalid"
            )
        relative_path = row.get("path")
        if not isinstance(relative_path, str) or relative_path in observed_paths:
            raise AutonomyServiceError(
                "dynamic cohort capture source binding is invalid"
            )
        observed_paths.add(relative_path)
        if hash_key == "sha256":
            implementation_paths.add(relative_path)
        else:
            replacement_paths.add(relative_path)
        effective_bindings[relative_path] = (binding_group, row.get(hash_key))
    if (
        replacement_paths != DYNAMIC_COHORT_REQUIRED_REPLACEMENT_PATHS
        or implementation_paths != DYNAMIC_COHORT_REQUIRED_IMPLEMENTATION_PATHS
        or observed_paths
        != (
            DYNAMIC_COHORT_REQUIRED_REPLACEMENT_PATHS
            | DYNAMIC_COHORT_REQUIRED_IMPLEMENTATION_PATHS
        )
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source binding set is invalid"
        )

    source_amendment = _verify_dynamic_cohort_capture_source_amendment(
        repository_root,
        predecessor_path=manifest_path,
        predecessor_byte_sha256=manifest_byte_sha256,
        predecessor_specification_sha256=claimed,
        implementation_bindings=bindings,
    )
    source_amendment_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_amendment["replacements"],
    )
    for relative_path, row in source_amendment_replacements.items():
        predecessor_binding = effective_bindings.get(relative_path)
        if (
            predecessor_binding is None
            or predecessor_binding[0]
            != "source_binding_amendment.implementation_bindings"
            or predecessor_binding[1] != row.get("prior_sha256")
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture source amendment prior binding "
                "did not verify"
            )
        effective_bindings[relative_path] = (
            "source_binding_amendment.replacements",
            row.get("effective_sha256"),
        )

    source_successor_r5 = _verify_dynamic_cohort_capture_source_successor_r5(
        repository_root,
        predecessor=source_amendment,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PATHS,
    )
    source_successor_r5_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r5["replacements"],
    )
    for relative_path, row in source_successor_r5_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )

    source_successor = _verify_dynamic_cohort_capture_source_successor(
        repository_root,
        predecessor=source_successor_r5,
        effective_bindings=effective_bindings,
    )
    source_successor_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor["replacements"],
    )
    for relative_path, row in source_successor_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    for relative_path, (_binding_group, expected_sha256) in effective_bindings.items():
        _verified_repository_file(
            repository_root,
            relative_path,
            expected_sha256,
            name="dynamic cohort effective source binding",
        )
    return {
        "manifest_path": manifest_path,
        "manifest_byte_sha256": manifest_byte_sha256,
        "specification_sha256": claimed,
        "verified_bound_file_count": len(observed_paths),
        "verified_implementation_binding_count": len(implementation_paths),
        "source_amendment_path": source_amendment["path"],
        "source_amendment_manifest_byte_sha256": source_amendment[
            "manifest_byte_sha256"
        ],
        "source_amendment_content_sha256": source_amendment["content_sha256"],
        "source_successor_path": source_successor["path"],
        "source_successor_manifest_byte_sha256": source_successor[
            "manifest_byte_sha256"
        ],
        "source_successor_content_sha256": source_successor["content_sha256"],
        "source_successor_predecessor_path": source_successor_r5["path"],
        "source_successor_predecessor_manifest_byte_sha256": source_successor_r5[
            "manifest_byte_sha256"
        ],
        "source_successor_predecessor_content_sha256": source_successor_r5[
            "content_sha256"
        ],
        "authority": "SHADOW_ONLY",
        "credentials_read": False,
        "broker_clients_created": 0,
        "orders_submitted": 0,
        "live_money": "STRUCTURALLY_FORBIDDEN",
    }


def _parse_utc(value: str, name: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise AutonomyServiceError(f"{name} must be an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise AutonomyServiceError(f"{name} must include a UTC offset")
    return parsed.astimezone(UTC)


def _load_local_document(path: Path, name: str) -> Mapping[str, object]:
    candidate = Path(path)
    if candidate.is_symlink():
        raise AutonomyServiceError(f"{name} cannot be a symbolic link")
    try:
        size = candidate.stat().st_size
    except OSError as exc:
        raise AutonomyServiceError(f"{name} is unavailable") from exc
    if size <= 0 or size > MAX_EVIDENCE_BYTES:
        raise AutonomyServiceError(f"{name} has an invalid bounded size")
    try:
        # Windows PowerShell 5.1 writes a UTF-8 signature for ``-Encoding
        # UTF8``.  Accepting that signature does not weaken the strict JSON
        # schema or bounded-size checks.
        value = json.loads(candidate.read_text(encoding="utf-8-sig"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise AutonomyServiceError(f"{name} is not valid UTF-8 JSON") from exc
    if not isinstance(value, Mapping):
        raise AutonomyServiceError(f"{name} must contain one JSON object")
    return value


def _atomic_json(path: Path, payload: Mapping[str, object]) -> None:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(f".{destination.name}.{os.getpid()}.tmp")
    encoded = _canonical(payload) + "\n"
    try:
        with temporary.open("x", encoding="utf-8", newline="\n") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, destination)
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


def _contains_forbidden_key(value: object) -> bool:
    if isinstance(value, Mapping):
        for raw_key, item in value.items():
            key = str(raw_key).lower()
            if any(marker in key for marker in _FORBIDDEN_KEYS):
                return True
            if _contains_forbidden_key(item):
                return True
    elif isinstance(value, list):
        return any(_contains_forbidden_key(item) for item in value)
    return False


def _normalized_windows_path(value: object) -> str:
    return ntpath.normcase(ntpath.normpath(str(value).strip().strip('"')))


def _trigger_local_time(trigger: Mapping[str, object]) -> tuple[int, int] | None:
    raw = str(trigger.get("StartBoundary", ""))
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone()
    if parsed.second != 0 or parsed.microsecond != 0:
        return None
    return parsed.hour, parsed.minute


def _watchdog_start_boundary_is_valid(value: object) -> bool:
    """Accept the exact registered watchdog instant, including its seconds."""

    raw = str(value)
    if _WINDOWS_TRIGGER_BOUNDARY.fullmatch(raw) is None:
        return False
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.microsecond == 0


def _validate_windows_task_payload(
    payload: object,
    *,
    repository_root: Path,
    system_root: Path,
    expected_watchdog_start_boundary: str,
) -> bool:
    """Validate the complete, sanitized Task Scheduler query result."""

    if not isinstance(payload, Mapping):
        return False
    current_user_sid = str(payload.get("CurrentUserSid", "")).strip()
    raw_tasks = payload.get("Tasks")
    if _WINDOWS_SID.fullmatch(current_user_sid) is None or not isinstance(
        raw_tasks, list
    ):
        return False
    if len(raw_tasks) != len(REQUIRED_TASK_NAMES) or any(
        not isinstance(item, Mapping) for item in raw_tasks
    ):
        return False
    tasks = {str(item.get("Name", "")): item for item in raw_tasks}
    if set(tasks) != set(REQUIRED_TASK_NAMES):
        return False

    powershell = system_root / "System32/WindowsPowerShell/v1.0/powershell.exe"
    expected_execute = _normalized_windows_path(powershell)
    expected_working_directory = _normalized_windows_path(repository_root)
    wrapper_root = repository_root / "ops/autonomy"

    for name in REQUIRED_TASK_NAMES:
        item = tasks[name]
        wrapper = wrapper_root / TASK_WRAPPERS[name]
        expected_arguments = (
            "-NoProfile -NonInteractive -ExecutionPolicy RemoteSigned "
            f'-File "{wrapper}"'
        )
        if (
            str(item.get("Path", "")) != TASK_PATH
            or _WINDOWS_SID.fullmatch(str(item.get("UserSid", ""))) is None
            or str(item.get("UserSid", "")) != current_user_sid
            or str(item.get("RunLevel", "")).casefold() != "limited"
            or str(item.get("LogonType", "")).casefold() != "s4u"
            or str(item.get("State", "")).casefold() == "disabled"
            or item.get("Enabled") is not True
            or int(item.get("ActionCount", 0)) != 1
            or _normalized_windows_path(item.get("Execute", ""))
            != expected_execute
            or str(item.get("Arguments", "")) != expected_arguments
            or _normalized_windows_path(item.get("WorkingDirectory", ""))
            != expected_working_directory
            or str(item.get("MultipleInstances", "")).casefold() != "ignorenew"
            or int(item.get("RestartCount", 0)) != 3
            or int(item.get("RestartIntervalSeconds", 0)) != 60
            or int(item.get("ExecutionTimeLimitSeconds", 0)) != 8 * 60 * 60
            or item.get("StartWhenAvailable") is not True
            or item.get("WakeToRun") is not True
            or item.get("DisallowStartIfOnBatteries") is not False
            or item.get("StopIfGoingOnBatteries") is not False
            or str(item.get("Description", ""))
            != f"Alpaca paper-only autonomy: {name}"
        ):
            return False

        raw_triggers = item.get("Triggers")
        if not isinstance(raw_triggers, list) or any(
            not isinstance(trigger, Mapping) for trigger in raw_triggers
        ):
            return False
        triggers = list(raw_triggers)
        if any(trigger.get("Enabled") is not True for trigger in triggers):
            return False
        if name == "Watchdog":
            if len(triggers) != 2:
                return False
            by_type = {str(trigger.get("Type", "")): trigger for trigger in triggers}
            if set(by_type) != {"MSFT_TaskBootTrigger", "MSFT_TaskTimeTrigger"}:
                return False
            boot = by_type["MSFT_TaskBootTrigger"]
            repeated = by_type["MSFT_TaskTimeTrigger"]
            if (
                int(boot.get("DelaySeconds", 0)) != 0
                or bool(str(boot.get("StartBoundary", "")))
                or int(boot.get("RandomDelaySeconds", 0)) != 0
                or int(boot.get("RepetitionIntervalSeconds", 0)) != 0
                or int(boot.get("RepetitionDurationSeconds", 0)) != 0
                or str(repeated.get("StartBoundary", ""))
                != expected_watchdog_start_boundary
                or not _watchdog_start_boundary_is_valid(
                    repeated.get("StartBoundary", "")
                )
                or int(repeated.get("DelaySeconds", 0)) != 0
                or int(repeated.get("RandomDelaySeconds", 0)) != 0
                or int(repeated.get("RepetitionIntervalSeconds", 0)) != 5 * 60
                or int(repeated.get("RepetitionDurationSeconds", 0))
                != 3650 * 24 * 60 * 60
                or repeated.get("StopAtDurationEnd") is not True
            ):
                return False
            continue

        if len(triggers) != 1:
            return False
        trigger = triggers[0]
        expected_time = TASK_LOCAL_TIMES[name]
        if _trigger_local_time(trigger) != expected_time:
            return False
        if name == "Weekly":
            if (
                str(trigger.get("Type", "")) != "MSFT_TaskWeeklyTrigger"
                or int(trigger.get("DaysOfWeek", 0)) != 1
                or int(trigger.get("WeeksInterval", 0)) != 1
            ):
                return False
        elif (
            str(trigger.get("Type", "")) != "MSFT_TaskDailyTrigger"
            or int(trigger.get("DaysInterval", 0)) != 1
        ):
            return False
        if (
            int(trigger.get("DelaySeconds", 0)) != 0
            or int(trigger.get("RandomDelaySeconds", 0)) != 0
            or int(trigger.get("RepetitionIntervalSeconds", 0)) != 0
            or int(trigger.get("RepetitionDurationSeconds", 0)) != 0
        ):
            return False
    return True


@dataclass(frozen=True, slots=True)
class ServicePaths:
    state_root: Path

    @property
    def autonomy_root(self) -> Path:
        return self.state_root / "autonomy"

    @property
    def autonomy_database(self) -> Path:
        return self.autonomy_root / "autonomy.sqlite3"

    @property
    def scheduler_database(self) -> Path:
        return self.state_root / "scheduler.sqlite3"

    @property
    def task_receipt(self) -> Path:
        return self.autonomy_root / "windows_tasks.json"

    @property
    def heartbeat(self) -> Path:
        return self.autonomy_root / "heartbeat.json"

    @property
    def latest_status(self) -> Path:
        return self.autonomy_root / "latest_status.json"


class AutonomyService:
    """Durable, sanitized orchestration around the broker-neutral controller."""

    def __init__(
        self,
        state_root: Path,
        *,
        now: Callable[[], datetime] | None = None,
        phase_runner: object | None = None,
        task_verifier: Callable[[str], bool] | None = None,
        task_absence_verifier: Callable[[], bool] | None = None,
        private_acl_verifier: Callable[[], bool] | None = None,
        dynamic_capture_integrity_verifier: (
            Callable[[Path], Mapping[str, object]] | None
        ) = None,
    ) -> None:
        self.paths = ServicePaths(Path(state_root).resolve())
        self._now = now or (lambda: datetime.now(UTC))
        self.controller = AutonomyController(
            self.paths.autonomy_database, now=self._now
        )
        self.scheduler = LocalScheduler(self.paths.scheduler_database, now=self._now)
        self._task_verifier = task_verifier or self._verify_windows_task_set
        self._task_absence_verifier = (
            task_absence_verifier or self._verify_windows_task_set_absent
        )
        self._private_acl_verifier = (
            private_acl_verifier or self._verify_private_acl_contract
        )
        self._dynamic_capture_integrity_verifier = (
            dynamic_capture_integrity_verifier
            or _verify_dynamic_cohort_capture_runtime_integrity
        )
        if phase_runner is None:
            # Lazy import preserves a broker-free/read-only import boundary for
            # status and bootstrap.  The production runner itself invokes only
            # fixed local CLI workflows and never accepts external gate facts.
            from .autonomy_runtime import (
                AutonomyOwnedResearchWorkflowInvoker,
                ProductionPhaseRunner,
            )

            phase_runner = ProductionPhaseRunner(
                state_root=self.paths.state_root,
                repository_root=REPOSITORY_ROOT,
                now=self._now,
                controller=self.controller,
                invoker=AutonomyOwnedResearchWorkflowInvoker(
                    repository_root=REPOSITORY_ROOT,
                    state_root=self.paths.state_root,
                ),
            )
        self.phase_runner = phase_runner

    @staticmethod
    def _run_windows_json_query(script: str) -> object | None:
        if os.name != "nt":
            return None
        try:
            completed = subprocess.run(
                [
                    os.path.join(
                        os.environ.get("SystemRoot", r"C:\Windows"),
                        "System32",
                        "WindowsPowerShell",
                        "v1.0",
                        "powershell.exe",
                    ),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    script,
                ],
                check=False,
                capture_output=True,
                text=True,
                timeout=WINDOWS_JSON_QUERY_TIMEOUT_SECONDS,
            )
            if completed.returncode != 0:
                return None
            return json.loads(completed.stdout)
        except (OSError, subprocess.SubprocessError, json.JSONDecodeError):
            return None

    @staticmethod
    def _verify_windows_task_set(expected_watchdog_start_boundary: str) -> bool:
        """Independently re-query and prove the complete scheduler contract."""

        script = (
            "$ErrorActionPreference='Stop';"
            "function Get-Seconds($value){"
            "if([string]::IsNullOrWhiteSpace([string]$value)){return 0};"
            "try{return [int64][Xml.XmlConvert]::ToTimeSpan([string]$value).TotalSeconds}"
            "catch{return -1}};"
            "function Get-Sid($value){"
            "if([string]::IsNullOrWhiteSpace([string]$value)){return ''};"
            "try{return ([Security.Principal.NTAccount]::new([string]$value))."
            "Translate([Security.Principal.SecurityIdentifier]).Value}"
            "catch{try{return ([Security.Principal.SecurityIdentifier]::new("
            "[string]$value)).Value}catch{return ''}}};"
            "$currentIdentity=[Security.Principal.WindowsIdentity]::GetCurrent();"
            f"$tasks=@(Get-ScheduledTask -TaskPath '{TASK_PATH}' -ErrorAction Stop);"
            "$items=@();"
            "foreach($task in $tasks){"
            "$actions=@($task.Actions);$triggers=@();"
            "foreach($trigger in @($task.Triggers)){"
            "$triggers += [pscustomobject]@{"
            "Type=[string]$trigger.CimClass.CimClassName;"
            "Enabled=[bool]$trigger.Enabled;"
            "StartBoundary=[string]$trigger.StartBoundary;"
            "DaysInterval=[int]$trigger.DaysInterval;"
            "DaysOfWeek=[int]$trigger.DaysOfWeek;"
            "WeeksInterval=[int]$trigger.WeeksInterval;"
            "DelaySeconds=(Get-Seconds $trigger.Delay);"
            "RandomDelaySeconds=(Get-Seconds $trigger.RandomDelay);"
            "RepetitionIntervalSeconds=(Get-Seconds $trigger.Repetition.Interval);"
            "RepetitionDurationSeconds=(Get-Seconds $trigger.Repetition.Duration);"
            "StopAtDurationEnd=[bool]$trigger.Repetition.StopAtDurationEnd}};"
            "$action=if($actions.Count -eq 1){$actions[0]}else{$null};"
            "$items += [pscustomobject]@{"
            "Name=[string]$task.TaskName;Path=[string]$task.TaskPath;"
            "Description=[string]$task.Description;State=[string]$task.State;"
            "UserId=[string]$task.Principal.UserId;"
            "UserSid=(Get-Sid $task.Principal.UserId);"
            "RunLevel=[string]$task.Principal.RunLevel;"
            "LogonType=[string]$task.Principal.LogonType;"
            "Enabled=[bool]$task.Settings.Enabled;"
            "MultipleInstances=[string]$task.Settings.MultipleInstances;"
            "RestartCount=[int]$task.Settings.RestartCount;"
            "RestartIntervalSeconds=(Get-Seconds $task.Settings.RestartInterval);"
            "ExecutionTimeLimitSeconds=(Get-Seconds $task.Settings.ExecutionTimeLimit);"
            "StartWhenAvailable=[bool]$task.Settings.StartWhenAvailable;"
            "WakeToRun=[bool]$task.Settings.WakeToRun;"
            "DisallowStartIfOnBatteries=[bool]$task.Settings.DisallowStartIfOnBatteries;"
            "StopIfGoingOnBatteries=[bool]$task.Settings.StopIfGoingOnBatteries;"
            "ActionCount=$actions.Count;Execute=[string]$action.Execute;"
            "Arguments=[string]$action.Arguments;"
            "WorkingDirectory=[string]$action.WorkingDirectory;"
            "Triggers=@($triggers)};"
            "};"
            "$payload=[pscustomobject]@{"
            "CurrentUser=$currentIdentity.Name;"
            "CurrentUserSid=$currentIdentity.User.Value;"
            "Tasks=@($items)};"
            "$payload | ConvertTo-Json -Depth 8 -Compress"
        )
        payload = AutonomyService._run_windows_json_query(script)
        try:
            return _validate_windows_task_payload(
                payload,
                repository_root=REPOSITORY_ROOT,
                system_root=Path(os.environ.get("SystemRoot", r"C:\Windows")),
                expected_watchdog_start_boundary=expected_watchdog_start_boundary,
            )
        except (TypeError, ValueError, OSError):
            return False

    @staticmethod
    def _verify_windows_task_set_absent() -> bool:
        script = (
            "$ErrorActionPreference='Stop';"
            f"$tasks=@(Get-ScheduledTask -TaskPath '{TASK_PATH}' "
            "-ErrorAction SilentlyContinue);"
            "[pscustomobject]@{Absent=($tasks.Count -eq 0)} | "
            "ConvertTo-Json -Compress"
        )
        payload = AutonomyService._run_windows_json_query(script)
        return isinstance(payload, Mapping) and payload.get("Absent") is True

    def _verify_private_acl_contract(self) -> bool:
        targets_json = json.dumps(
            [
                str(self.paths.state_root),
                str(self.paths.autonomy_root),
                str(self.paths.scheduler_database),
                str(REPOSITORY_ROOT / ".env"),
            ],
            separators=(",", ":"),
        )
        script = (
            "$ErrorActionPreference='Stop';"
            f"$baseTargets=ConvertFrom-Json '{targets_json}';"
            "$recursiveRootPath=$baseTargets[0];"
            "$currentSid=[Security.Principal.WindowsIdentity]::GetCurrent().User.Value;"
            "$allowed=@($currentSid,'S-1-5-18','S-1-5-32-544');"
            "$comparer=[StringComparer]::OrdinalIgnoreCase;"
            "$seenPaths=[Collections.Generic.HashSet[string]]::new($comparer);"
            "$protectedTargets="
            "[Collections.Generic.HashSet[string]]::new($comparer);"
            "$targets=[Collections.Generic.List[IO.FileSystemInfo]]::new();"
            "foreach($path in $baseTargets){"
            "if([IO.Directory]::Exists($path)){"
            "$item=[IO.DirectoryInfo]::new($path)}"
            "elseif([IO.File]::Exists($path)){"
            "$item=[IO.FileInfo]::new($path)}else{"
            "[pscustomobject]@{Valid=$false}|ConvertTo-Json -Compress;exit 0};"
            "if(($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0){"
            "[pscustomobject]@{Valid=$false}|ConvertTo-Json -Compress;exit 0};"
            "[void]$seenPaths.Add($item.FullName);"
            "$targets.Add($item);"
            "[void]$protectedTargets.Add($item.FullName)};"
            "$valid=$true;"
            "if(-not ($targets[0] -is [IO.DirectoryInfo])){$valid=$false};"
            "$pending=[Collections.Generic.Stack[IO.DirectoryInfo]]::new();"
            "if($valid){$pending.Push([IO.DirectoryInfo]$targets[0])};"
            "while($valid -and $pending.Count -gt 0){"
            "$directory=$pending.Pop();"
            "foreach($child in $directory.EnumerateFileSystemInfos()) {"
            "if(($child.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0){"
            "$valid=$false;break};"
            "$alreadySeen=-not $seenPaths.Add($child.FullName);"
            "if(-not $alreadySeen){$targets.Add($child)};"
            "if($child -is [IO.DirectoryInfo]){"
            "$pending.Push([IO.DirectoryInfo]$child)}}};"
            "$accessSections="
            "[Security.AccessControl.AccessControlSections]::Access -bor "
            "[Security.AccessControl.AccessControlSections]::Owner;"
            "foreach($target in $targets){"
            "if(-not $valid){break};"
            "if(($target.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0){"
            "$valid=$false;break};"
            "$acl=if($target -is [IO.DirectoryInfo]){"
            "[IO.Directory]::GetAccessControl($target.FullName,$accessSections)}else{"
            "[IO.File]::GetAccessControl($target.FullName,$accessSections)};"
            "try{$ownerSid=$acl.GetOwner("
            "[Security.Principal.SecurityIdentifier]).Value}"
            "catch{$ownerSid=''};"
            "$requiresProtection=$protectedTargets.Contains($target.FullName);"
            "if(($requiresProtection -and -not $acl.AreAccessRulesProtected) "
            "-or $allowed -notcontains $ownerSid){$valid=$false;break};"
            "$rules=@($acl.GetAccessRules($true,$true,"
            "[Security.Principal.SecurityIdentifier]));"
            "$seen=@{};"
            "foreach($rule in $rules){"
            "$sid=$rule.IdentityReference.Value;"
            "if($rule.AccessControlType -ne [Security.AccessControl.AccessControlType]::Allow "
            "-or $allowed -notcontains $sid "
            "-or (($rule.FileSystemRights -band "
            "[Security.AccessControl.FileSystemRights]::FullControl) -ne "
            "[Security.AccessControl.FileSystemRights]::FullControl)){"
            "$valid=$false;break};$seen[$sid]=$true};"
            "if(-not $valid){break};"
            "foreach($sid in $allowed){if(-not $seen.ContainsKey($sid)){"
            "$valid=$false;break}};if(-not $valid){break}};"
            "[pscustomobject]@{Valid=$valid}|ConvertTo-Json -Compress"
        )
        payload = self._run_windows_json_query(script)
        return isinstance(payload, Mapping) and payload.get("Valid") is True

    def _now_utc(self) -> datetime:
        value = self._now()
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise AutonomyServiceError("autonomy service clock must be timezone-aware")
        return value.astimezone(UTC)

    def _task_receipt_status(self) -> dict[str, object]:
        if not self.paths.task_receipt.exists():
            return {
                "status": "NOT_INSTALLED",
                "receipt_valid": False,
                "task_count": 0,
            }
        try:
            document = _load_local_document(
                self.paths.task_receipt, "Windows task receipt"
            )
            claimed = str(document.get("receipt_sha256", ""))
            material = {
                key: value for key, value in document.items() if key != "receipt_sha256"
            }
            task_names = material.get("task_names")
            acl_principals = material.get("acl_principals")
            valid = (
                _HEX_64.fullmatch(claimed) is not None
                and _sha256(material) == claimed
                and material.get("schema_version") == 1
                and material.get("task_set_id") == TASK_SET_ID
                and material.get("task_path") == TASK_PATH
                and isinstance(task_names, list)
                and tuple(task_names) == REQUIRED_TASK_NAMES
                and material.get("run_level") == "LIMITED"
                and material.get("logon_type") == "S4U"
                and material.get("multiple_instances") == "IGNORE_NEW"
                and material.get("principal_current_user") is True
                and material.get("tasks_enabled") is True
                and material.get("exact_action_trigger_settings") is True
                and material.get("restart_count") == 3
                and material.get("restart_interval_seconds") == 60
                and material.get("execution_time_limit_seconds") == 28800
                and isinstance(acl_principals, list)
                and tuple(acl_principals) == PRIVATE_ACL_PRINCIPALS
                and material.get("runtime_parent_acl_applied") is True
                and material.get("private_state_acl_applied") is True
                and material.get("private_credential_acl_applied") is True
                and material.get("paper_only") is True
                and material.get("live_endpoint_absent") is True
                and material.get("loopback_dashboard") is True
                and isinstance(material.get("watchdog_repeat_start_boundary"), str)
                and bool(str(material.get("watchdog_repeat_start_boundary", "")))
                and material.get("status") in {"INSTALLED", "NOT_INSTALLED"}
            )
        except AutonomyServiceError:
            valid = False
            material = {}
        if not valid:
            return {
                "status": "TAMPERED_FAIL_CLOSED",
                "receipt_valid": False,
                "task_count": 0,
            }
        installed = material.get("status") == "INSTALLED"
        task_contract_valid = False
        acl_contract_valid = False
        if installed:
            task_contract_valid = self._task_verifier(
                str(material["watchdog_repeat_start_boundary"])
            )
            acl_contract_valid = self._private_acl_verifier()
        else:
            task_contract_valid = self._task_absence_verifier()
            acl_contract_valid = True
        if not task_contract_valid or not acl_contract_valid:
            return {
                "status": (
                    "INSTALLATION_NOT_REPROVED"
                    if installed
                    else "REMOVAL_NOT_REPROVED"
                ),
                "receipt_valid": True,
                "task_count": 0,
                "task_contract_valid": task_contract_valid,
                "private_acl_contract_valid": acl_contract_valid,
            }
        return {
            "status": "INSTALLED" if installed else "NOT_INSTALLED",
            "receipt_valid": True,
            "task_count": len(REQUIRED_TASK_NAMES) if installed else 0,
            "receipt_sha256": str(document["receipt_sha256"]),
            "task_contract_valid": task_contract_valid,
            "private_acl_contract_valid": acl_contract_valid,
            "principal_current_user": installed,
            "tasks_enabled": installed,
        }

    def _heartbeat_status(self) -> dict[str, object]:
        if not self.paths.heartbeat.exists():
            return {"status": "NOT_OBSERVED", "fresh": False}
        try:
            document = _load_local_document(self.paths.heartbeat, "autonomy heartbeat")
            claimed = str(document.get("heartbeat_sha256", ""))
            material = {
                key: value
                for key, value in document.items()
                if key != "heartbeat_sha256"
            }
            observed = _parse_utc(
                str(material.get("observed_at_utc")), "observed_at_utc"
            )
            age = self._now_utc() - observed
            valid = (
                _HEX_64.fullmatch(claimed) is not None
                and _sha256(material) == claimed
                and material.get("schema_version") == 1
                and material.get("policy_hash") == POLICY_HASH
                and material.get("phase") in PHASES
                and timedelta(0) <= age <= HEARTBEAT_FRESHNESS
            )
        except AutonomyServiceError:
            valid = False
            observed = None
        if not valid:
            return {"status": "STALE_OR_INVALID", "fresh": False}
        return {
            "status": "FRESH",
            "fresh": True,
            "observed_at_utc": observed.isoformat() if observed else None,
            "phase": material["phase"],
        }

    def _scheduler_executor_worker_status(self) -> dict[str, object]:
        """Re-prove a long-running session worker from its fenced lane lease."""

        method = getattr(self.scheduler, "active_lane", None)
        if not callable(method):
            return {"status": "UNAVAILABLE", "active": False}
        try:
            value = method("executor")
        except Exception:
            return {"status": "INVALID", "active": False}
        if not isinstance(value, Mapping):
            return {"status": "INVALID", "active": False}
        job_name = str(value.get("job_name", ""))
        exact_session_worker = bool(
            value.get("active") is True and job_name.startswith("autonomy_session_")
        )
        return {
            "status": "ACTIVE_SESSION_WORKER"
            if exact_session_worker
            else str(value.get("status", "INACTIVE")),
            "active": exact_session_worker,
            "lane": "executor",
            "job_id": value.get("job_id") if exact_session_worker else None,
            "job_name": job_name if exact_session_worker else None,
            "started_at_utc": (
                value.get("started_at_utc") if exact_session_worker else None
            ),
            "heartbeat_at_utc": (
                value.get("heartbeat_at_utc") if exact_session_worker else None
            ),
            "expires_at_utc": (
                value.get("expires_at_utc") if exact_session_worker else None
            ),
        }

    def _phase_work_status(self) -> dict[str, object]:
        status_method = getattr(self.phase_runner, "status", None)
        if not callable(status_method):
            return {
                "integrity_ok": False,
                "due_job_count": 0,
                "latest_receipt": None,
                "reason_code": "TRUSTED_PHASE_RUNNER_STATUS_UNAVAILABLE",
            }
        try:
            value = status_method()
        except Exception:
            return {
                "integrity_ok": False,
                "due_job_count": 0,
                "latest_receipt": None,
                "reason_code": "TRUSTED_PHASE_RUNNER_STATUS_FAILED",
            }
        if not isinstance(value, Mapping):
            return {
                "integrity_ok": False,
                "due_job_count": 0,
                "latest_receipt": None,
                "reason_code": "TRUSTED_PHASE_RUNNER_STATUS_INVALID",
            }
        return dict(value)

    def _full_autonomy_status(
        self,
        *,
        phase_work: Mapping[str, object],
        scheduler_active: bool,
        session_worker_active: bool,
    ) -> dict[str, object]:
        receipt = phase_work.get("latest_receipt")
        by_phase = phase_work.get("latest_receipts_by_phase")
        if isinstance(by_phase, Mapping) and isinstance(
            by_phase.get("session"), Mapping
        ):
            receipt = by_phase["session"]
        fresh = False
        if isinstance(receipt, Mapping):
            try:
                observed = _parse_utc(
                    str(receipt.get("observed_at_utc")), "phase receipt observed_at_utc"
                )
                age = self._now_utc() - observed
                fresh = timedelta(0) <= age <= FULL_AUTONOMY_HEARTBEAT_FRESHNESS
            except AutonomyServiceError:
                fresh = False
        receipt_risk_stage = (
            receipt.get("effective_risk_stage")
            if isinstance(receipt, Mapping)
            else None
        )
        receipt_risk_policy_sha256 = (
            receipt.get("risk_policy_sha256") if isinstance(receipt, Mapping) else None
        )
        expected_risk_policy_sha256 = (
            _REGISTERED_DAY_RISK_POLICIES.get(receipt_risk_stage)
            if isinstance(receipt_risk_stage, str)
            else None
        )
        risk_policy_bound = bool(
            expected_risk_policy_sha256 is not None
            and receipt_risk_policy_sha256 == expected_risk_policy_sha256
        )
        percentage_risk_proven = bool(
            risk_policy_bound
            and isinstance(receipt, Mapping)
            and isinstance(receipt.get("risk_budget_snapshot_sha256"), str)
            and _HEX_64.fullmatch(str(receipt.get("risk_budget_snapshot_sha256")))
            is not None
            and isinstance(receipt.get("percentage_risk_decision_sha256"), str)
            and _HEX_64.fullmatch(str(receipt.get("percentage_risk_decision_sha256")))
            is not None
            and receipt.get("percentage_risk_authority") is True
        )
        durable_lifecycle_proven = bool(
            phase_work.get("integrity_ok") is True
            and isinstance(receipt, Mapping)
            and receipt.get("producer_id") == "AAB4_TRUSTED_PHASE_RUNTIME_V1"
            and receipt.get("policy_hash") == POLICY_HASH
            and receipt.get("phase") == "session"
            and receipt.get("status") == "TRUSTED_SESSION_COMPLETE"
            and receipt.get("durable_lifecycle_proven") is True
            and receipt.get("execution_profile") == INITIAL_CANARY_PROFILE_ID
            and percentage_risk_proven
            and receipt.get("github_runtime_authority") == GITHUB_RUNTIME_AUTHORITY
            and receipt.get("automatic_git_pull") is False
            and receipt.get("automatic_source_mutation") is False
            and receipt.get("automatic_pr_merge") is False
        )
        current_session_active = bool(scheduler_active and session_worker_active)
        return {
            "status": (
                "ACTIVE"
                if current_session_active and durable_lifecycle_proven
                else "RUNNING"
                if current_session_active
                else "LIFECYCLE_PROVEN"
                if durable_lifecycle_proven
                else "NOT_PROVEN"
            ),
            "proven": durable_lifecycle_proven,
            "durable_lifecycle_proven": durable_lifecycle_proven,
            "operational_readiness_proven": durable_lifecycle_proven,
            "current_session_active": current_session_active,
            "fresh_execution_lease_receipt": current_session_active,
            "session_worker_lease_active": current_session_active,
            "effective_risk_stage": (
                receipt_risk_stage if risk_policy_bound else "PAPER_CANARY"
            ),
            "risk_policy_sha256": (
                receipt_risk_policy_sha256
                if risk_policy_bound
                else PAPER_CANARY_RISK_POLICY_HASH
            ),
            "risk_policy_bound": risk_policy_bound,
            "current_risk_budget_and_percentage_decision_proven": (
                percentage_risk_proven and fresh and current_session_active
            ),
            "reason_code": (
                "FULL_AUTONOMY_ACTIVE"
                if current_session_active and durable_lifecycle_proven
                else (
                    "SESSION_WORKER_ACTIVE_LIFECYCLE_NOT_YET_PROVEN"
                    if current_session_active
                    else (
                        "FULL_LIFECYCLE_PROVEN_WORKER_IDLE"
                        if durable_lifecycle_proven
                        else "SESSION_ENGINE_AND_ACTIVE_LEASE_NOT_PROVEN"
                    )
                )
            ),
        }

    def _persist_latest_status(self, payload: Mapping[str, object]) -> None:
        material = dict(payload)
        material.pop("status_sha256", None)
        _atomic_json(
            self.paths.latest_status,
            {**material, "status_sha256": _sha256(material)},
        )

    def status(self) -> dict[str, object]:
        controller_status = self.controller.status()
        task_status = self._task_receipt_status()
        heartbeat = self._heartbeat_status()
        executor_worker = self._scheduler_executor_worker_status()
        control_plane_active = task_status["status"] == "INSTALLED" and (
            heartbeat.get("fresh") is True or executor_worker.get("active") is True
        )
        phase_work = self._phase_work_status()
        full_autonomy = self._full_autonomy_status(
            phase_work=phase_work,
            scheduler_active=control_plane_active,
            session_worker_active=(
                executor_worker.get("active") is True
                and controller_status.state
                in {
                    AutonomyState.DETERMINISTIC_CANARY_READY,
                    AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                    AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                    AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                    AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
                    AutonomyState.NO_NEW_ENTRIES,
                    AutonomyState.RECONCILE,
                    AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                }
            ),
        )
        full_autonomy_active = full_autonomy["proven"] is True
        current_session_active = full_autonomy["current_session_active"] is True
        current_risk_authority = (
            full_autonomy["current_risk_budget_and_percentage_decision_proven"]
            is True
        )
        active_risk_stage = str(full_autonomy["effective_risk_stage"])
        active_risk_policy_sha256 = str(full_autonomy["risk_policy_sha256"])
        state = controller_status.state
        execution_validated = state in {
            AutonomyState.DETERMINISTIC_CANARY_READY,
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        deterministic_active = state in {
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        adaptive_shadow = state in {
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        entry_capable_state = state in {
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        paper_authority_active = bool(
            current_session_active
            and current_risk_authority
            and entry_capable_state
        )
        paper_authority = (
            f"ENABLED_{active_risk_stage}_FIXED_FRACTIONAL_STOP_RISK"
            if paper_authority_active
            else controller_status.paper_order_authority
        )
        if not control_plane_active:
            paper_authority = "DISABLED_AUTOMATION_NOT_HEALTHY"
        elif entry_capable_state and not paper_authority_active:
            paper_authority = (
                "DISABLED_CURRENT_RISK_SNAPSHOT_OR_DECISION_NOT_PROVEN"
                if current_session_active or full_autonomy_active
                else "DISABLED_FULL_AUTONOMY_NOT_PROVEN"
            )
        latest_receipt = phase_work.get("latest_receipt")
        latest = latest_receipt if isinstance(latest_receipt, Mapping) else {}
        active_risk_profile = active_production_paper_risk_profile(
            active_risk_stage=active_risk_stage,
            risk_policy_sha256=active_risk_policy_sha256,
        )
        current_execution_profile = (
            str(active_risk_profile["current_risk_profile_id"])
            if paper_authority_active
            else "NO_ORDER_AUTHORITY"
        )
        payload = {
            **controller_status.as_dict(),
            "schema_version": 1,
            "strategy_specification": "FROZEN_V1",
            "paper_execution_path": "VALIDATED"
            if execution_validated
            else "AWAITING_MACHINE_EVIDENCE",
            "deterministic_canary": (
                "ACTIVE_AUTONOMOUS_PAPER"
                if deterministic_active and current_session_active
                else (
                    "RUNNING_AWAITING_CANDIDATE"
                    if state is AutonomyState.DETERMINISTIC_CANARY_READY
                    and current_session_active
                    else (
                        "READY"
                        if state is AutonomyState.DETERMINISTIC_CANARY_READY
                        else (
                            "BOOTSTRAP_REQUIRED"
                            if state is AutonomyState.BOOTSTRAP_REQUIRED
                            else "NOT_ACTIVE"
                        )
                    )
                )
            ),
            "adaptive_shadow": "ACTIVE"
            if adaptive_shadow and current_session_active
            else "NOT_ACTIVE",
            "adaptive_champion": "NO_TRADE",
            "autonomous_scheduler": (
                "ACTIVE"
                if current_session_active
                else (
                    "CONTROL_PLANE_ACTIVE_LIFECYCLE_PROVEN_IDLE"
                    if control_plane_active and full_autonomy_active
                    else (
                        "CONTROL_PLANE_ACTIVE_FULL_AUTONOMY_NOT_PROVEN"
                        if control_plane_active
                        else (
                            "INSTALLED_NOT_ACTIVE"
                            if task_status["status"] == "INSTALLED"
                            else task_status["status"]
                        )
                    )
                )
            ),
            "paper_order_authority": paper_authority,
            "active_risk_stage": active_risk_stage,
            "risk_policy_sha256": active_risk_policy_sha256,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
            "edge_claim": "NO_EDGE_CLAIM",
            # Normalize the public status label without changing the durable
            # controller policy hash, whose legacy field is sealed as NONE.
            "strategy_edge_claim": "NO_EDGE_CLAIM",
            "execution_profiles": {
                "current_authorized_profile": current_execution_profile,
                "broker_plumbing_validation": {
                    "profile_id": "OWNER_SCOPED_MAX_25_BROKER_PLUMBING",
                    "purpose": "ONE_TIME_EXECUTOR_PATH_VALIDATION_ONLY",
                    "maximum_notional_usd": "25",
                    "permanent_production_sizing": False,
                },
                "initial_deterministic_canary": {
                    "profile_id": INITIAL_CANARY_PROFILE_ID,
                    "purpose": "PAPER_CANARY_FIXED_FRACTIONAL_STOP_RISK",
                    "limits": PRODUCTION_PAPER_RISK_PROFILE,
                    "risk_policy_sha256": PAPER_CANARY_RISK_POLICY_HASH,
                    "risk_budget_snapshot_required": True,
                    "percentage_risk_decision_required": True,
                    "permanent_production_sizing": False,
                    "currently_authorized": (
                        paper_authority_active
                        and active_risk_stage == "PAPER_CANARY"
                    ),
                },
                "production_paper": {
                    **active_risk_profile,
                    "active_risk_stage": active_risk_stage,
                    "risk_policy_sha256": active_risk_policy_sha256,
                    "executor_composition_profile": INITIAL_CANARY_PROFILE_ID,
                },
            },
            "github_runtime": {
                "authority": GITHUB_RUNTIME_AUTHORITY,
                "automatic_git_pull": False,
                "automatic_source_mutation": False,
                "automatic_pr_merge": False,
            },
            "task_installation": task_status,
            "scheduler_heartbeat": heartbeat,
            "scheduler_executor_worker": executor_worker,
            "control_plane": {
                "status": "ACTIVE" if control_plane_active else "NOT_ACTIVE",
                "task_installation": task_status,
                "heartbeat": heartbeat,
                "executor_worker": executor_worker,
            },
            "full_autonomy": full_autonomy,
            "phase_work": phase_work,
            "credentials_read": bool(latest.get("credentials_read", False)),
            "broker_clients_created": latest.get("broker_clients_created", 0),
            "orders_submitted": latest.get("orders_submitted", 0),
            "sanitized": True,
        }
        serialized = cast(dict[str, object], _jsonable(payload))
        self._persist_latest_status(serialized)
        return serialized

    def record_tasks_installed(
        self, manifest: Mapping[str, object]
    ) -> dict[str, object]:
        if _contains_forbidden_key(manifest):
            raise AutonomyServiceError("task manifest contains a forbidden key")
        expected = {
            "schema_version": 1,
            "task_set_id": TASK_SET_ID,
            "task_path": TASK_PATH,
            "task_names": list(REQUIRED_TASK_NAMES),
            "run_level": "LIMITED",
            "logon_type": "S4U",
            "multiple_instances": "IGNORE_NEW",
            "principal_current_user": True,
            "tasks_enabled": True,
            "exact_action_trigger_settings": True,
            "restart_count": 3,
            "restart_interval_seconds": 60,
            "execution_time_limit_seconds": 28800,
            "acl_principals": list(PRIVATE_ACL_PRINCIPALS),
            "runtime_parent_acl_applied": True,
            "private_state_acl_applied": True,
            "private_credential_acl_applied": True,
            "paper_only": True,
            "live_endpoint_absent": True,
            "loopback_dashboard": True,
        }
        for key, value in expected.items():
            if manifest.get(key) != value:
                raise AutonomyServiceError(f"task installation evidence failed: {key}")
        watchdog_start = str(manifest.get("watchdog_repeat_start_boundary", ""))
        if not _watchdog_start_boundary_is_valid(watchdog_start):
            raise AutonomyServiceError(
                "task installation evidence failed: watchdog_repeat_start_boundary"
            )
        if not self._task_verifier(watchdog_start):
            raise AutonomyServiceError(
                "the exact Windows task set could not be independently re-verified"
            )
        if not self._private_acl_verifier():
            raise AutonomyServiceError(
                "the exact private Windows ACL contract could not be independently re-verified"
            )
        installed_at = _parse_utc(
            str(manifest.get("installed_at_utc")), "installed_at_utc"
        )
        material = {
            **expected,
            "status": "INSTALLED",
            "watchdog_repeat_start_boundary": watchdog_start,
            "installed_at_utc": installed_at,
            "recorded_at_utc": self._now_utc(),
        }
        document = {**material, "receipt_sha256": _sha256(material)}
        _atomic_json(self.paths.task_receipt, document)
        return self._task_receipt_status()

    def prepare_tasks_uninstall(self) -> dict[str, object]:
        state = self.controller.status().state
        if state not in {
            AutonomyState.BOOTSTRAP_REQUIRED,
            AutonomyState.NO_NEW_ENTRIES,
            AutonomyState.RECONCILE,
            AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            AutonomyState.SAFE_DISABLED_STATE,
        }:
            self.controller.trip_safety(
                reason_code="WINDOWS_AUTOMATION_DISABLED",
                facts={
                    "safety_failure_detected": True,
                    "windows_automation_enabled": False,
                },
            )
        return {
            "status": "TASK_REMOVAL_PREPARED_FAIL_CLOSED",
            "new_entries_disabled": True,
            "credentials_read": False,
            "orders_submitted": 0,
        }

    def record_tasks_uninstalled(self) -> dict[str, object]:
        self.prepare_tasks_uninstall()
        if not self._task_absence_verifier():
            raise AutonomyServiceError(
                "the Windows task set is still present; removal was not recorded"
            )
        material = {
            "schema_version": 1,
            "task_set_id": TASK_SET_ID,
            "task_path": TASK_PATH,
            "task_names": list(REQUIRED_TASK_NAMES),
            "run_level": "LIMITED",
            "logon_type": "S4U",
            "multiple_instances": "IGNORE_NEW",
            "principal_current_user": True,
            "tasks_enabled": True,
            "exact_action_trigger_settings": True,
            "restart_count": 3,
            "restart_interval_seconds": 60,
            "execution_time_limit_seconds": 28800,
            "acl_principals": list(PRIVATE_ACL_PRINCIPALS),
            "runtime_parent_acl_applied": True,
            "private_state_acl_applied": True,
            "private_credential_acl_applied": True,
            "paper_only": True,
            "live_endpoint_absent": True,
            "loopback_dashboard": True,
            "status": "NOT_INSTALLED",
            "watchdog_repeat_start_boundary": "NOT_INSTALLED",
            "installed_at_utc": None,
            "recorded_at_utc": self._now_utc(),
        }
        document = {**material, "receipt_sha256": _sha256(material)}
        _atomic_json(self.paths.task_receipt, document)
        return self._task_receipt_status()

    def acknowledge_bootstrap(
        self,
        *,
        exact_acknowledgement: str,
        credential_rotation_confirmed: bool,
        private_credentials_present: bool,
    ) -> dict[str, object]:
        tasks = self._task_receipt_status()
        if tasks.get("status") != "INSTALLED" or tasks.get("receipt_valid") is not True:
            raise AutonomyServiceError(
                "verified Windows automation installation is required"
            )
        receipt = self.controller.acknowledge_bootstrap(
            exact_acknowledgement=exact_acknowledgement,
            credential_rotation_confirmed=credential_rotation_confirmed,
            private_credentials_present=private_credentials_present,
            windows_automation_enabled=True,
        )
        return {
            "status": "BOOTSTRAP_ACKNOWLEDGED",
            "receipt_id": receipt.receipt_id,
            "policy_hash": receipt.policy_hash,
            "acknowledged_at_utc": receipt.acknowledged_at_utc,
            "registration_origin": receipt.registration_origin,
            "paper_only": True,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
            "credentials_read": False,
            "orders_submitted": 0,
        }

    def _bootstrap_transition_if_ready(self) -> bool:
        status = self.controller.status()
        if status.state is not AutonomyState.BOOTSTRAP_REQUIRED:
            return False
        if not status.bootstrap_complete:
            return False
        tasks = self._task_receipt_status()
        if tasks.get("status") != "INSTALLED" or tasks.get("receipt_valid") is not True:
            return False
        self.controller.transition(
            AutonomyState.READ_ONLY_PREFLIGHT,
            facts={
                "bootstrap_receipt_valid": True,
                "credential_rotation_confirmed": True,
                "private_credentials_present": True,
                "windows_automation_enabled": True,
                "paper_host_exact": PAPER_HOST == "https://paper-api.alpaca.markets",
                "live_endpoint_absent": True,
            },
            reason_code="BOOTSTRAP_RECEIPT_VERIFIED",
        )
        return True

    def _require_current_windows_runtime_contract(self) -> None:
        """Re-prove the installed task and private ACL boundary before work.

        The content-addressed receipt is historical evidence, not a perpetual
        capability.  Every scheduled invocation must independently prove that
        the exact six tasks and the private runtime/credential ACL still match
        before a trusted workflow can read credentials or construct a client.
        """

        tasks = self._task_receipt_status()
        if (
            tasks.get("status") == "INSTALLED"
            and tasks.get("receipt_valid") is True
            and tasks.get("task_contract_valid") is True
            and tasks.get("private_acl_contract_valid") is True
        ):
            return

        current = self.controller.status()
        if current.state not in {
            AutonomyState.BOOTSTRAP_REQUIRED,
            AutonomyState.NO_NEW_ENTRIES,
            AutonomyState.RECONCILE,
            AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            AutonomyState.SAFE_DISABLED_STATE,
        }:
            self.controller.trip_safety(
                reason_code="WINDOWS_RUNTIME_CONTRACT_FAILED",
                facts={
                    "safety_failure_detected": True,
                    "windows_task_contract_valid": (
                        tasks.get("task_contract_valid") is True
                    ),
                    "private_acl_contract_valid": (
                        tasks.get("private_acl_contract_valid") is True
                    ),
                },
            )
        raise AutonomyServiceError(
            "the current Windows task and private ACL contract did not verify"
        )

    def _integrity_ok(self) -> bool:
        self.controller.verify_event_chain()
        for database in (self.paths.autonomy_database, self.paths.scheduler_database):
            with closing(sqlite3.connect(database)) as connection:
                row = connection.execute("PRAGMA quick_check").fetchone()
                if row is None or str(row[0]).lower() != "ok":
                    return False
        return True

    def _write_heartbeat(
        self, *, phase: str, job_id: str, result: Mapping[str, object]
    ) -> None:
        material = {
            "schema_version": 1,
            "policy_hash": POLICY_HASH,
            "phase": phase,
            "job_id": job_id,
            "job_status": str(result.get("status", "UNKNOWN")),
            "state": self.controller.status().state.value,
            "observed_at_utc": self._now_utc(),
            "live_money_authority": LIVE_MONEY_AUTHORITY,
        }
        _atomic_json(
            self.paths.heartbeat,
            {**material, "heartbeat_sha256": _sha256(material)},
        )

    def run_phase(
        self,
        phase: str,
        *,
        evidence_path: Path | None = None,
        scheduled_for_utc: datetime | None = None,
    ) -> dict[str, object]:
        if phase not in PHASES:
            raise AutonomyServiceError("autonomy phase is not allowlisted")
        if phase == "premarket":
            self._dynamic_capture_integrity_verifier(REPOSITORY_ROOT)
        if evidence_path is not None:
            raise AutonomyServiceError(
                "external transition evidence is disabled; trusted workflows produce receipts"
            )
        if phase in {"session", "watchdog"}:
            worker = self._scheduler_executor_worker_status()
            worker_state = self.controller.status().state
            if worker.get("active") is True and worker_state in {
                AutonomyState.DETERMINISTIC_CANARY_READY,
                AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
                AutonomyState.NO_NEW_ENTRIES,
                AutonomyState.RECONCILE,
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            }:
                if not self._integrity_ok():
                    raise AutonomyServiceError("durable state integrity check failed")
                self._require_current_windows_runtime_contract()
                job_id = str(worker.get("job_id", ""))
                healthy = {
                    "status": "SESSION_WORKER_HEALTHY",
                    "reason_code": "FENCED_SESSION_WORKER_ALREADY_ACTIVE",
                    "state": self.controller.status().state.value,
                    "state_integrity_verified": True,
                    "credentials_read": False,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                    "execution_lease_active": True,
                    "durable_lifecycle_proven": False,
                }
                self._write_heartbeat(phase=phase, job_id=job_id, result=healthy)
                payload = {
                    "schema_version": 1,
                    "phase": phase,
                    "job_id": job_id,
                    "job_status": "running",
                    "reused": True,
                    "result": healthy,
                    "paper_host": PAPER_HOST,
                    "live_money_authority": LIVE_MONEY_AUTHORITY,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                }
                self.status()
                return payload
        initial = self.controller.status()
        invocation_key = f"r{initial.revision}_{initial.state.value.lower()}"
        recovery_worker = bool(
            phase == "watchdog"
            and initial.state
            in {
                AutonomyState.READ_ONLY_PREFLIGHT,
                AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                AutonomyState.DETERMINISTIC_CANARY_READY,
                AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
                AutonomyState.NO_NEW_ENTRIES,
                AutonomyState.RECONCILE,
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            }
        )
        job_phase = "session_recovery" if recovery_worker else phase.replace("-", "_")
        job_name = f"autonomy_{job_phase}_{invocation_key}"
        lane = "research" if phase in {"nightly", "weekly"} else "executor"
        scheduled = scheduled_for_utc or self._stable_slot(phase)

        def handler(job_id: str) -> Mapping[str, object]:
            if not self._integrity_ok():
                raise AutonomyServiceError("durable state integrity check failed")
            self._require_current_windows_runtime_contract()
            bootstrap_advanced = False
            if phase in {"premarket", "session", "watchdog"}:
                bootstrap_advanced = self._bootstrap_transition_if_ready()
            run_method = getattr(self.phase_runner, "run_phase", None)
            if not callable(run_method):
                raise AutonomyServiceError("trusted phase runner is unavailable")
            transitions = 0
            while True:
                current = self.controller.status()
                try:
                    trusted = run_method(
                        phase,
                        state=current.state,
                        scheduled_for_utc=scheduled,
                    )
                except Exception as exc:
                    if current.state not in {
                        AutonomyState.BOOTSTRAP_REQUIRED,
                        AutonomyState.READ_ONLY_PREFLIGHT,
                        AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                        AutonomyState.DETERMINISTIC_CANARY_READY,
                        AutonomyState.NO_NEW_ENTRIES,
                        AutonomyState.RECONCILE,
                        AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                        AutonomyState.SAFE_DISABLED_STATE,
                    }:
                        self.controller.trip_safety(
                            reason_code="TRUSTED_PHASE_WORKFLOW_FAILED",
                            facts={
                                "safety_failure_detected": True,
                                "trusted_phase_workflow_valid": False,
                            },
                        )
                    raise AutonomyServiceError(
                        f"trusted phase workflow failed ({type(exc).__name__})"
                    ) from None
                source_state = getattr(trusted, "source_state", None)
                if source_state is not current.state:
                    raise AutonomyServiceError("trusted phase result source state is stale")
                target = getattr(trusted, "target_state", None)
                facts = getattr(trusted, "transition_facts", None)
                if getattr(trusted, "safety_trip", False) is True:
                    next_status = self.controller.trip_safety(
                        reason_code=str(getattr(trusted, "reason_code")),
                        facts={
                            "safety_failure_detected": True,
                            "trusted_phase_workflow_valid": False,
                        },
                    )
                elif target is not None:
                    if not isinstance(facts, Mapping) or not facts:
                        raise AutonomyServiceError("trusted transition facts are missing")
                    next_status = self.controller.transition(
                        target,
                        facts=facts,
                        reason_code=str(getattr(trusted, "reason_code")),
                    )
                else:
                    next_status = self.controller.status()
                receipt = getattr(trusted, "receipt", None)
                if not isinstance(receipt, Mapping):
                    raise AutonomyServiceError("trusted phase receipt is missing")
                result = {
                    "status": str(getattr(trusted, "status", "BLOCKED_SAFE")),
                    "reason_code": str(
                        getattr(trusted, "reason_code", "TRUSTED_RESULT_INVALID")
                    ),
                    "bootstrap_advanced": bootstrap_advanced,
                    "state": next_status.state.value,
                    "revision": next_status.revision,
                    "trusted_receipt_sha256": receipt.get("receipt_sha256"),
                    "due_job_id": getattr(trusted, "due_job_id", None),
                    "state_integrity_verified": True,
                    "credentials_read": bool(
                        getattr(trusted, "credentials_read", False)
                    ),
                    "broker_clients_created": getattr(
                        trusted, "broker_clients_created", None
                    ),
                    "orders_submitted": getattr(trusted, "orders_submitted", None),
                    "execution_lease_active": bool(
                        getattr(trusted, "execution_lease_active", False)
                    ),
                    "full_autonomy_proven": bool(
                        getattr(trusted, "full_autonomy_proven", False)
                    ),
                    "durable_lifecycle_proven": bool(
                        getattr(trusted, "durable_lifecycle_proven", False)
                    ),
                    "execution_profile": str(
                        getattr(trusted, "execution_profile", "NO_ORDER_AUTHORITY")
                    ),
                    "effective_risk_stage": str(
                        getattr(trusted, "effective_risk_stage", "PAPER_CANARY")
                    ),
                    "risk_policy_sha256": getattr(
                        trusted, "risk_policy_sha256", PAPER_CANARY_RISK_POLICY_HASH
                    ),
                    "risk_budget_snapshot_sha256": getattr(
                        trusted, "risk_budget_snapshot_sha256", None
                    ),
                    "percentage_risk_decision_sha256": getattr(
                        trusted, "percentage_risk_decision_sha256", None
                    ),
                    "percentage_risk_authority": bool(
                        getattr(trusted, "percentage_risk_authority", False)
                    ),
                }
                continue_session_startup = bool(
                    phase in {"session", "watchdog"}
                    and target is not None
                    and next_status.state
                    in {
                        AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                        AutonomyState.DETERMINISTIC_CANARY_READY,
                    }
                )
                if not continue_session_startup:
                    break
                transitions += 1
                if transitions > 2:
                    raise AutonomyServiceError(
                        "session startup exceeded the fixed trusted transition bound"
                    )
            self._write_heartbeat(phase=phase, job_id=job_id, result=result)
            return result

        result = self.scheduler.run_once(
            job_name=job_name,
            lane=lane,
            scheduled_for=scheduled,
            owner=f"autonomy-service-{os.getpid()}",
            handler=handler,
            lease_ttl=(
                timedelta(minutes=30)
                if lane == "research"
                else SESSION_WORKER_LEASE_TTL
            ),
            market_is_open=False,
        )
        payload = {
            "schema_version": 1,
            "phase": phase,
            "job_id": result.job_id,
            "job_status": result.status,
            "reused": result.reused,
            "result": result.result,
            "paper_host": PAPER_HOST,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
            "broker_clients_created": (
                result.result.get("broker_clients_created")
                if isinstance(result.result, Mapping)
                else None
            ),
            "orders_submitted": (
                result.result.get("orders_submitted")
                if isinstance(result.result, Mapping)
                else None
            ),
        }
        # Refresh and atomically publish the sanitized dashboard artifact after
        # the scheduler commit, never while a job transaction is in progress.
        self.status()
        return payload

    def _stable_slot(self, phase: str) -> datetime:
        now = self._now_utc().replace(second=0, microsecond=0)
        if phase == "watchdog":
            return now.replace(minute=now.minute - (now.minute % 5))
        if phase == "weekly":
            monday = now - timedelta(days=now.weekday())
            return monday.replace(hour=0, minute=0)
        return now.replace(hour=0, minute=0)

    def trip_safety(self, evidence_path: Path) -> dict[str, object]:
        del evidence_path
        raise AutonomyServiceError(
            "external safety evidence is disabled; trusted runtime failures trip safety"
        )

    def recover(self, evidence_path: Path) -> dict[str, object]:
        del evidence_path
        raise AutonomyServiceError(
            "external recovery evidence is disabled; trusted owner-scoped recovery is required"
        )


def _emit(payload: Mapping[str, object]) -> None:
    sys.stdout.write(_canonical(payload) + "\n")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m alpaca_bot.autonomy_service",
        description="Broker-neutral durable autonomy control service",
    )
    parser.add_argument("--state-root", default="runtime")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="show sanitized autonomy and task status")

    bootstrap = commands.add_parser(
        "acknowledge-bootstrap",
        help="record the one permitted paper-only bootstrap acknowledgement",
    )
    bootstrap.add_argument("--acknowledgement", required=True)
    bootstrap.add_argument("--credential-rotation-confirmed", action="store_true")
    bootstrap.add_argument("--private-credentials-present", action="store_true")

    installed = commands.add_parser(
        "record-tasks-installed", help="record verified generated task installation"
    )
    installed.add_argument("--manifest", required=True)
    commands.add_parser(
        "prepare-tasks-uninstall",
        help="fail closed before removing the exact Windows task set",
    )
    commands.add_parser(
        "record-tasks-uninstalled", help="record removal of the exact task set"
    )

    phase = commands.add_parser(
        "run-phase", help="run one leased fail-closed task phase"
    )
    phase.add_argument("--phase", choices=PHASES, required=True)
    phase.add_argument("--scheduled-for-utc")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        service = AutonomyService(Path(args.state_root))
        if args.command == "status":
            payload = service.status()
        elif args.command == "acknowledge-bootstrap":
            payload = service.acknowledge_bootstrap(
                exact_acknowledgement=args.acknowledgement,
                credential_rotation_confirmed=bool(args.credential_rotation_confirmed),
                private_credentials_present=bool(args.private_credentials_present),
            )
        elif args.command == "record-tasks-installed":
            payload = service.record_tasks_installed(
                _load_local_document(Path(args.manifest), "task installation manifest")
            )
        elif args.command == "prepare-tasks-uninstall":
            payload = service.prepare_tasks_uninstall()
        elif args.command == "record-tasks-uninstalled":
            payload = service.record_tasks_uninstalled()
        elif args.command == "run-phase":
            scheduled = (
                None
                if args.scheduled_for_utc is None
                else _parse_utc(args.scheduled_for_utc, "scheduled_for_utc")
            )
            payload = service.run_phase(
                args.phase,
                scheduled_for_utc=scheduled,
            )
        else:  # pragma: no cover - argparse owns this boundary
            raise AutonomyServiceError("unknown command")
    except (AutonomyError, AutonomyServiceError, JobOverlap, OSError) as exc:
        _emit(
            {
                "status": "BLOCKED_SAFELY",
                "error_type": type(exc).__name__,
                "message": str(exc),
                "credentials_read": False,
                "broker_clients_created": 0,
                "orders_submitted": 0,
                "live_money_authority": LIVE_MONEY_AUTHORITY,
            }
        )
        return EXIT_BLOCKED
    _emit(payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "AutonomyService",
    "AutonomyServiceError",
    "PHASES",
    "REQUIRED_TASK_NAMES",
    "TASK_PATH",
    "TASK_SET_ID",
    "main",
]
