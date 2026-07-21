"""Immutable JSON model registry with gated, atomic paper-only promotion.

Artifacts are data, never executable Python objects.  Only canonical JSON is
accepted, every lineage hash is verified, and pickle/joblib formats are
structurally unsupported.  Lifecycle events are append-only.  The execution
pointer starts at ``NO_TRADE`` and is changed atomically only while a single
promotion lease is held.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import sqlite3
import stat
import threading
from types import MappingProxyType
from typing import Callable, Mapping, Protocol, Sequence

from .domain import canonical_json, require_identifier, require_utc


REGISTRY_SCHEMA_VERSION = "model-registry-v1"
ARTIFACT_FORMAT_VERSION = "safe-json-v1"
POINTER_TRANSACTION_SCHEMA_VERSION = "registry-pointer-transaction-v1"
NO_TRADE = "NO_TRADE"
MAX_ARTIFACT_BYTES = 5 * 1024 * 1024
DEFAULT_PROMOTION_LEASE_TTL = timedelta(minutes=2)
MAX_PROMOTION_LEASE_TTL = timedelta(minutes=10)
ALLOWED_MODEL_FAMILIES = frozenset(
    {"no_model", "logistic_regression", "bounded_tree"}
)
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_FORBIDDEN_MODEL_KEYS = frozenset(
    {
        "pickle",
        "joblib",
        "module",
        "class",
        "callable",
        "code",
        "bytecode",
        "eval",
        "exec",
        "import",
        "path",
        "url",
    }
)


class RegistryError(RuntimeError):
    """Base class for registry failures."""


class ArtifactRejected(RegistryError):
    """Artifact is unsafe, incomplete, incompatible, or tampered."""


class PromotionRejected(RegistryError):
    """A lifecycle or activation gate failed."""


class PromotionLeaseError(RegistryError):
    """A promotion operation does not hold the sole registry lease."""


class LifecycleState(str, Enum):
    DRAFT = "draft"
    OFFLINE_BACKTEST_PASSED = "offline_backtest_passed"
    DETERMINISTIC_REPLAY_PASSED = "deterministic_replay_passed"
    SHADOW = "shadow"
    PAPER_CANARY = "paper_canary"
    PAPER_CHAMPION = "paper_champion"
    REJECTED = "rejected"
    QUARANTINED = "quarantined"
    ROLLED_BACK = "rolled_back"
    RETIRED = "retired"


FORWARD_LIFECYCLE: Mapping[LifecycleState, LifecycleState] = {
    LifecycleState.DRAFT: LifecycleState.OFFLINE_BACKTEST_PASSED,
    LifecycleState.OFFLINE_BACKTEST_PASSED: LifecycleState.DETERMINISTIC_REPLAY_PASSED,
    LifecycleState.DETERMINISTIC_REPLAY_PASSED: LifecycleState.SHADOW,
    LifecycleState.SHADOW: LifecycleState.PAPER_CANARY,
    LifecycleState.PAPER_CANARY: LifecycleState.PAPER_CHAMPION,
}
TERMINAL_STATES = frozenset(
    {
        LifecycleState.REJECTED,
        LifecycleState.QUARANTINED,
        LifecycleState.ROLLED_BACK,
        LifecycleState.RETIRED,
    }
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _require_sha256(value: str, name: str) -> str:
    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        raise ArtifactRejected(f"{name} must be a full lowercase SHA-256 digest")
    return value


def _reject_json_constant(value: str) -> None:
    raise ArtifactRejected(f"non-finite JSON constant {value!r} is forbidden")


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ArtifactRejected(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _freeze_json(value: object, *, depth: int = 0) -> object:
    if depth > 32:
        raise ArtifactRejected("JSON nesting exceeds the safe artifact bound")
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ArtifactRejected("non-finite model number is forbidden")
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ArtifactRejected("non-finite model decimal is forbidden")
        return format(value, "f")
    if isinstance(value, Mapping):
        if len(value) > 10_000:
            raise ArtifactRejected("JSON object exceeds the safe item bound")
        frozen: dict[str, object] = {}
        for key, item in value.items():
            if not isinstance(key, str) or len(key) > 256:
                raise ArtifactRejected("JSON object keys must be bounded strings")
            frozen[key] = _freeze_json(item, depth=depth + 1)
        return MappingProxyType(frozen)
    if isinstance(value, (list, tuple)):
        if len(value) > 100_000:
            raise ArtifactRejected("JSON array exceeds the safe item bound")
        return tuple(_freeze_json(item, depth=depth + 1) for item in value)
    raise ArtifactRejected(f"unsupported JSON value type: {type(value).__name__}")


def _thaw_json(value: object) -> object:
    if isinstance(value, Mapping):
        return {key: _thaw_json(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw_json(item) for item in value]
    return value


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(
        _thaw_json(value),
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _json_document(value: object) -> object:
    """Convert supported values to their canonical durable JSON representation."""

    return json.loads(canonical_json(value))


def _write_all(descriptor: int, payload: bytes) -> None:
    view = memoryview(payload)
    while view:
        written = os.write(descriptor, view)
        if written <= 0:
            raise OSError("durable write made no progress")
        view = view[written:]


def _fsync_directory(path: Path) -> None:
    """Best-effort directory durability for atomic publish/remove boundaries."""

    if os.name == "nt":
        return
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@dataclass(frozen=True, slots=True)
class EvidenceAuthorityVerification:
    """Content-addressed proof returned by a trusted evidence authority.

    Receipt hashing protects bytes from modification, but it does not establish
    that caller-authored claims are true.  Forward promotion therefore requires
    a separately injected authority to resolve those claims to an immutable
    report and return the report's digest.
    """

    authority_id: str
    report_sha256: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "authority_id", require_identifier(self.authority_id, "authority_id")
        )
        object.__setattr__(
            self,
            "report_sha256",
            _require_sha256(self.report_sha256, "authority_report_sha256"),
        )


class PromotionEvidenceAuthority(Protocol):
    """Trusted boundary that resolves receipts to immutable source evidence."""

    def verify_promotion_evidence(
        self,
        receipt: "PromotionEvidenceReceipt",
        artifact: "ModelArtifact",
        *,
        now_utc: datetime,
    ) -> EvidenceAuthorityVerification: ...

    def verify_activation_snapshot(
        self,
        receipt: "ActivationSnapshotReceipt",
        artifact: "ModelArtifact",
        *,
        now_utc: datetime,
    ) -> EvidenceAuthorityVerification: ...

    def verify_restore_evidence(
        self,
        artifact: "ModelArtifact",
        evidence: "RestoreEvidence",
        activation: "ActivationSnapshotReceipt",
        *,
        now_utc: datetime,
    ) -> EvidenceAuthorityVerification: ...


@dataclass(frozen=True, slots=True)
class SafeModelPayload:
    """A bounded JSON representation; never a serialized Python object."""

    model_family: str
    parameters: Mapping[str, object]

    def __post_init__(self) -> None:
        if self.model_family not in ALLOWED_MODEL_FAMILIES:
            raise ArtifactRejected("model family is not allowlisted")
        frozen = _freeze_json(self.parameters)
        assert isinstance(frozen, Mapping)
        keys = {key.casefold() for key in frozen}
        if keys & _FORBIDDEN_MODEL_KEYS:
            raise ArtifactRejected("model payload contains an executable/indirect key")
        if self.model_family == "no_model" and frozen:
            raise ArtifactRejected("no_model payload must be empty")
        if self.model_family == "logistic_regression":
            if set(frozen) != {"intercept", "coefficients", "calibration"}:
                raise ArtifactRejected("logistic payload has an unexpected schema")
            if not isinstance(frozen["coefficients"], Mapping):
                raise ArtifactRejected("logistic coefficients must be a JSON object")
            if len(frozen["coefficients"]) > 1_000:
                raise ArtifactRejected("logistic coefficient count exceeds the bound")
        if self.model_family == "bounded_tree":
            if set(frozen) != {"max_depth", "nodes", "calibration"}:
                raise ArtifactRejected("bounded-tree payload has an unexpected schema")
            max_depth = frozen["max_depth"]
            nodes = frozen["nodes"]
            if not isinstance(max_depth, int) or isinstance(max_depth, bool) or not 1 <= max_depth <= 6:
                raise ArtifactRejected("bounded tree max_depth must be in [1, 6]")
            if not isinstance(nodes, tuple) or len(nodes) > 255:
                raise ArtifactRejected("bounded tree node count exceeds the bound")
        object.__setattr__(self, "parameters", frozen)

    def to_dict(self) -> dict[str, object]:
        return {
            "model_family": self.model_family,
            "parameters": _thaw_json(self.parameters),
        }


@dataclass(frozen=True, slots=True)
class ModelManifest:
    artifact_id: str
    model_id: str
    model_version: str
    parent_artifact_id: str | None
    lifecycle_state: LifecycleState
    strategy_id: str
    strategy_version: str
    code_commit: str
    code_snapshot_sha256: str
    dependency_lock_sha256: str
    data_snapshot_id: str
    dataset_fingerprint_sha256: str
    feature_set_version: str
    feature_schema: tuple[str, ...]
    feature_schema_sha256: str
    label_spec_version: str
    training_window: tuple[datetime, datetime]
    validation_windows: tuple[tuple[datetime, datetime], ...]
    feed: str
    sentiment_dataset_version: str | None
    requested_model_id: str | None
    resolved_model_id: str | None
    prompt_version: str | None
    prompt_sha256: str | None
    query_version: str | None
    sentiment_schema_version: str | None
    model_family: str
    hyperparameters: Mapping[str, object]
    random_seeds: tuple[int, ...]
    trial_id: str
    cycle_trial_count: int
    search_space_sha256: str
    metrics_by_fold_regime_symbol: Mapping[str, object]
    uncertainty_metrics: Mapping[str, object]
    stress_metrics: Mapping[str, object]
    multiple_testing_metrics: Mapping[str, object]
    gate_results: Mapping[str, object]
    cost_scenarios: tuple[str, ...]
    known_limitations: tuple[str, ...]
    shadow_run_ids: tuple[str, ...]
    canary_run_ids: tuple[str, ...]
    approval_policy_sha256: str
    risk_policy_sha256: str
    library_versions: Mapping[str, object]
    created_at_utc: datetime
    rollback_target: str
    artifact_format_version: str = ARTIFACT_FORMAT_VERSION
    schema_version: str = REGISTRY_SCHEMA_VERSION
    artifact_sha256: str = ""

    def __post_init__(self) -> None:
        for name in (
            "artifact_id",
            "model_id",
            "model_version",
            "strategy_id",
            "strategy_version",
            "code_commit",
            "data_snapshot_id",
            "feature_set_version",
            "label_spec_version",
            "feed",
            "trial_id",
            "rollback_target",
        ):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        if self.parent_artifact_id is not None:
            object.__setattr__(
                self,
                "parent_artifact_id",
                require_identifier(self.parent_artifact_id, "parent_artifact_id"),
            )
        object.__setattr__(self, "lifecycle_state", LifecycleState(self.lifecycle_state))
        if self.lifecycle_state is not LifecycleState.DRAFT:
            raise ArtifactRejected("new immutable artifacts must enter the registry as draft")
        for name in (
            "code_snapshot_sha256",
            "dependency_lock_sha256",
            "dataset_fingerprint_sha256",
            "feature_schema_sha256",
            "search_space_sha256",
            "approval_policy_sha256",
            "risk_policy_sha256",
        ):
            object.__setattr__(self, name, _require_sha256(getattr(self, name), name))
        if self.prompt_sha256 is not None:
            object.__setattr__(
                self, "prompt_sha256", _require_sha256(self.prompt_sha256, "prompt_sha256")
            )
        schema = tuple(require_identifier(value, "feature_name") for value in self.feature_schema)
        if not schema or len(set(schema)) != len(schema):
            raise ArtifactRejected("feature schema must be nonempty and unique")
        object.__setattr__(self, "feature_schema", schema)
        calculated_schema_hash = _sha256_bytes(_canonical_bytes(list(schema)))
        if calculated_schema_hash != self.feature_schema_sha256:
            raise ArtifactRejected("feature schema hash does not match its exact schema")
        self._validate_window(self.training_window, "training_window")
        if not self.validation_windows:
            raise ArtifactRejected("validation windows cannot be empty")
        for window in self.validation_windows:
            self._validate_window(window, "validation_window")
        if self.model_family not in ALLOWED_MODEL_FAMILIES:
            raise ArtifactRejected("model family is not allowlisted")
        if not self.random_seeds or any(
            isinstance(seed, bool) or not isinstance(seed, int) for seed in self.random_seeds
        ):
            raise ArtifactRejected("integer random seeds are required")
        if not 1 <= self.cycle_trial_count <= 8:
            raise ArtifactRejected("cycle trial count exceeds the policy ceiling")
        for name in (
            "hyperparameters",
            "metrics_by_fold_regime_symbol",
            "uncertainty_metrics",
            "stress_metrics",
            "multiple_testing_metrics",
            "gate_results",
            "library_versions",
        ):
            frozen = _freeze_json(getattr(self, name))
            if not isinstance(frozen, Mapping):
                raise ArtifactRejected(f"{name} must be a JSON object")
            object.__setattr__(self, name, frozen)
        if not self.cost_scenarios or not self.known_limitations:
            raise ArtifactRejected("cost scenarios and known limitations are required")
        for tuple_name in (
            "cost_scenarios",
            "shadow_run_ids",
            "canary_run_ids",
        ):
            object.__setattr__(
                self,
                tuple_name,
                tuple(require_identifier(value, tuple_name) for value in getattr(self, tuple_name)),
            )
        object.__setattr__(
            self, "created_at_utc", require_utc(self.created_at_utc, "created_at_utc")
        )
        if self.artifact_format_version != ARTIFACT_FORMAT_VERSION:
            raise ArtifactRejected("artifact format is not allowlisted")
        if self.schema_version != REGISTRY_SCHEMA_VERSION:
            raise ArtifactRejected("registry schema is incompatible")
        sentiment_fields = (
            self.sentiment_dataset_version,
            self.requested_model_id,
            self.resolved_model_id,
            self.prompt_version,
            self.prompt_sha256,
            self.query_version,
            self.sentiment_schema_version,
        )
        if any(value is not None for value in sentiment_fields) and not all(
            value is not None for value in sentiment_fields
        ):
            raise ArtifactRejected("sentiment lineage must be complete or entirely absent")
        if self.requested_model_id is not None and self.requested_model_id != self.resolved_model_id:
            raise ArtifactRejected("redirected sentiment lineage must remain quarantined")
        if self.artifact_sha256 and not _SHA256_RE.fullmatch(self.artifact_sha256):
            raise ArtifactRejected("artifact_sha256 is invalid")

    @staticmethod
    def _validate_window(window: tuple[datetime, datetime], name: str) -> None:
        start = require_utc(window[0], f"{name}_start")
        end = require_utc(window[1], f"{name}_end")
        if start >= end:
            raise ArtifactRejected(f"{name} has non-positive duration")

    def to_dict(self, *, include_artifact_hash: bool = True) -> dict[str, object]:
        result: dict[str, object] = {
            "artifact_id": self.artifact_id,
            "model_id": self.model_id,
            "model_version": self.model_version,
            "parent_artifact_id": self.parent_artifact_id,
            "lifecycle_state": self.lifecycle_state.value,
            "strategy_id": self.strategy_id,
            "strategy_version": self.strategy_version,
            "code_commit": self.code_commit,
            "code_snapshot_sha256": self.code_snapshot_sha256,
            "dependency_lock_sha256": self.dependency_lock_sha256,
            "data_snapshot_id": self.data_snapshot_id,
            "dataset_fingerprint_sha256": self.dataset_fingerprint_sha256,
            "feature_set_version": self.feature_set_version,
            "feature_schema": list(self.feature_schema),
            "feature_schema_sha256": self.feature_schema_sha256,
            "label_spec_version": self.label_spec_version,
            "training_window": [item.isoformat() for item in self.training_window],
            "validation_windows": [
                [item.isoformat() for item in window] for window in self.validation_windows
            ],
            "feed": self.feed,
            "sentiment_dataset_version": self.sentiment_dataset_version,
            "requested_model_id": self.requested_model_id,
            "resolved_model_id": self.resolved_model_id,
            "prompt_version": self.prompt_version,
            "prompt_sha256": self.prompt_sha256,
            "query_version": self.query_version,
            "sentiment_schema_version": self.sentiment_schema_version,
            "model_family": self.model_family,
            "hyperparameters": _thaw_json(self.hyperparameters),
            "random_seeds": list(self.random_seeds),
            "trial_id": self.trial_id,
            "cycle_trial_count": self.cycle_trial_count,
            "search_space_sha256": self.search_space_sha256,
            "metrics_by_fold_regime_symbol": _thaw_json(
                self.metrics_by_fold_regime_symbol
            ),
            "uncertainty_metrics": _thaw_json(self.uncertainty_metrics),
            "stress_metrics": _thaw_json(self.stress_metrics),
            "multiple_testing_metrics": _thaw_json(self.multiple_testing_metrics),
            "gate_results": _thaw_json(self.gate_results),
            "cost_scenarios": list(self.cost_scenarios),
            "known_limitations": list(self.known_limitations),
            "shadow_run_ids": list(self.shadow_run_ids),
            "canary_run_ids": list(self.canary_run_ids),
            "approval_policy_sha256": self.approval_policy_sha256,
            "risk_policy_sha256": self.risk_policy_sha256,
            "library_versions": _thaw_json(self.library_versions),
            "created_at_utc": self.created_at_utc.isoformat(),
            "rollback_target": self.rollback_target,
            "artifact_format_version": self.artifact_format_version,
            "schema_version": self.schema_version,
        }
        if include_artifact_hash:
            result["artifact_sha256"] = self.artifact_sha256
        return result


@dataclass(frozen=True, slots=True)
class ModelArtifact:
    manifest: ModelManifest
    payload: SafeModelPayload

    @classmethod
    def seal(cls, manifest: ModelManifest, payload: SafeModelPayload) -> "ModelArtifact":
        if manifest.model_family != payload.model_family:
            raise ArtifactRejected("manifest and payload model families differ")
        unsigned = {
            "manifest": manifest.to_dict(include_artifact_hash=False),
            "payload": payload.to_dict(),
        }
        digest = _sha256_bytes(_canonical_bytes(unsigned))
        return cls(replace(manifest, artifact_sha256=digest), payload)

    def verify(self) -> None:
        if self.manifest.model_family != self.payload.model_family:
            raise ArtifactRejected("manifest and payload model families differ")
        unsigned = {
            "manifest": self.manifest.to_dict(include_artifact_hash=False),
            "payload": self.payload.to_dict(),
        }
        actual = _sha256_bytes(_canonical_bytes(unsigned))
        if not secrets.compare_digest(actual, self.manifest.artifact_sha256):
            raise ArtifactRejected("artifact SHA-256 verification failed")

    def to_dict(self) -> dict[str, object]:
        self.verify()
        return {"manifest": self.manifest.to_dict(), "payload": self.payload.to_dict()}


@dataclass(frozen=True, slots=True)
class PromotionPolicy:
    minimum_oos_sessions: int = 60
    minimum_chronological_folds: int = 2
    minimum_eligible_decisions: int = 100
    minimum_shadow_sessions: int = 20
    minimum_shadow_decisions: int = 100
    minimum_canary_sessions: int = 10

    def __post_init__(self) -> None:
        if (
            self.minimum_oos_sessions < 60
            or self.minimum_chronological_folds < 2
            or self.minimum_eligible_decisions < 100
            or self.minimum_shadow_sessions < 20
            or self.minimum_shadow_decisions < 100
            or self.minimum_canary_sessions < 10
        ):
            raise ValueError("promotion floors cannot be weakened below V4 defaults")


@dataclass(frozen=True, slots=True)
class PromotionEvidence:
    unique_oos_sessions: int = 0
    chronological_folds: int = 0
    eligible_decisions: int = 0
    causality_passed: bool = False
    data_integrity_passed: bool = False
    lineage_passed: bool = False
    positive_stressed_incremental_utility: bool = False
    beats_no_trade: bool = False
    beats_deterministic_parent: bool = False
    beats_frozen_champion: bool = False
    uncertainty_stability_passed: bool = False
    drawdown_passed: bool = False
    tail_loss_passed: bool = False
    turnover_passed: bool = False
    calibration_passed: bool = False
    fillability_passed: bool = False
    operational_error_rate_passed: bool = False
    time_symbol_regime_slices_passed: bool = False
    spread_slippage_latency_robustness_passed: bool = False
    parameter_stability_passed: bool = False
    multiple_testing_diagnostics_passed: bool = False
    artifact_data_code_schema_provider_verified: bool = False
    no_unresolved_integrity_defect: bool = False
    deterministic_replay_passed: bool = False
    shadow_consecutive_sessions: int = 0
    shadow_eligible_decisions: int = 0
    severe_drift_absent: bool = False
    inference_latency_slo_passed: bool = False
    availability_slo_passed: bool = False
    paper_account_dedicated: bool = False
    paper_account_flat: bool = False
    paper_account_owner_safe: bool = False
    safety_preflight_passed: bool = False
    promotion_cooldown_passed: bool = False
    exclusive_canary_window: bool = False
    canary_clean_sessions: int = 0
    order_reconciliation_cleanup_reliable: bool = False
    no_unresolved_critical_high_defects: bool = False
    offline_shadow_gates_still_valid: bool = False
    endpoint_violations: int = 0
    ownership_violations: int = 0
    duplicate_order_violations: int = 0
    risk_limit_violations: int = 0
    reconciliation_violations: int = 0


PROMOTION_QUALITATIVE_GATE_NAMES = (
    "causality_passed",
    "data_integrity_passed",
    "lineage_passed",
    "positive_stressed_incremental_utility",
    "beats_no_trade",
    "beats_deterministic_parent",
    "beats_frozen_champion",
    "uncertainty_stability_passed",
    "drawdown_passed",
    "tail_loss_passed",
    "turnover_passed",
    "calibration_passed",
    "fillability_passed",
    "operational_error_rate_passed",
    "time_symbol_regime_slices_passed",
    "spread_slippage_latency_robustness_passed",
    "parameter_stability_passed",
    "multiple_testing_diagnostics_passed",
    "artifact_data_code_schema_provider_verified",
    "no_unresolved_integrity_defect",
    "deterministic_replay_passed",
    "severe_drift_absent",
    "inference_latency_slo_passed",
    "availability_slo_passed",
    "paper_account_dedicated",
    "paper_account_flat",
    "paper_account_owner_safe",
    "safety_preflight_passed",
    "promotion_cooldown_passed",
    "exclusive_canary_window",
    "order_reconciliation_cleanup_reliable",
    "no_unresolved_critical_high_defects",
    "offline_shadow_gates_still_valid",
)


class EvidenceStage(str, Enum):
    OFFLINE_OOS = "offline_oos"
    DETERMINISTIC_REPLAY = "deterministic_replay"
    SHADOW = "shadow"
    PAPER_CANARY = "paper_canary"


@dataclass(frozen=True, slots=True)
class SupportingRunReport:
    """Content-addressed proof for one pinned run/session."""

    report_id: str
    report_sha256: str
    run_id: str
    session_id: str
    fold_id: str
    stage: EvidenceStage
    pinned_artifact_id: str
    pinned_artifact_sha256: str
    eligible_decisions: int
    sequence_index: int
    clean: bool
    endpoint_violations: int
    ownership_violations: int
    duplicate_order_violations: int
    risk_limit_violations: int
    reconciliation_violations: int
    started_at_utc: datetime
    completed_at_utc: datetime

    @classmethod
    def create(
        cls,
        *,
        run_id: str,
        session_id: str,
        fold_id: str,
        stage: EvidenceStage,
        pinned_artifact_id: str,
        pinned_artifact_sha256: str,
        eligible_decisions: int,
        sequence_index: int,
        clean: bool,
        started_at_utc: datetime,
        completed_at_utc: datetime,
        endpoint_violations: int = 0,
        ownership_violations: int = 0,
        duplicate_order_violations: int = 0,
        risk_limit_violations: int = 0,
        reconciliation_violations: int = 0,
    ) -> "SupportingRunReport":
        values = {
            "run_id": run_id,
            "session_id": session_id,
            "fold_id": fold_id,
            "stage": EvidenceStage(stage).value,
            "pinned_artifact_id": pinned_artifact_id,
            "pinned_artifact_sha256": pinned_artifact_sha256,
            "eligible_decisions": eligible_decisions,
            "sequence_index": sequence_index,
            "clean": clean,
            "endpoint_violations": endpoint_violations,
            "ownership_violations": ownership_violations,
            "duplicate_order_violations": duplicate_order_violations,
            "risk_limit_violations": risk_limit_violations,
            "reconciliation_violations": reconciliation_violations,
            "started_at_utc": require_utc(started_at_utc, "started_at_utc").isoformat(),
            "completed_at_utc": require_utc(
                completed_at_utc, "completed_at_utc"
            ).isoformat(),
        }
        digest = _sha256_bytes(_canonical_bytes(values))
        return cls(
            report_id="report_" + digest[:32],
            report_sha256=digest,
            run_id=run_id,
            session_id=session_id,
            fold_id=fold_id,
            stage=stage,
            pinned_artifact_id=pinned_artifact_id,
            pinned_artifact_sha256=pinned_artifact_sha256,
            eligible_decisions=eligible_decisions,
            sequence_index=sequence_index,
            clean=clean,
            endpoint_violations=endpoint_violations,
            ownership_violations=ownership_violations,
            duplicate_order_violations=duplicate_order_violations,
            risk_limit_violations=risk_limit_violations,
            reconciliation_violations=reconciliation_violations,
            started_at_utc=started_at_utc,
            completed_at_utc=completed_at_utc,
        )

    def __post_init__(self) -> None:
        for name in (
            "report_id",
            "run_id",
            "session_id",
            "fold_id",
            "pinned_artifact_id",
        ):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        object.__setattr__(
            self, "report_sha256", _require_sha256(self.report_sha256, "report_sha256")
        )
        object.__setattr__(
            self,
            "pinned_artifact_sha256",
            _require_sha256(self.pinned_artifact_sha256, "pinned_artifact_sha256"),
        )
        object.__setattr__(self, "stage", EvidenceStage(self.stage))
        if self.eligible_decisions < 0 or self.sequence_index < 1:
            raise ArtifactRejected("run evidence counts are invalid")
        for name in (
            "endpoint_violations",
            "ownership_violations",
            "duplicate_order_violations",
            "risk_limit_violations",
            "reconciliation_violations",
        ):
            if getattr(self, name) < 0:
                raise ArtifactRejected("violation counts cannot be negative")
        started = require_utc(self.started_at_utc, "started_at_utc")
        completed = require_utc(self.completed_at_utc, "completed_at_utc")
        if completed < started:
            raise ArtifactRejected("supporting report completion precedes its start")
        object.__setattr__(self, "started_at_utc", started)
        object.__setattr__(self, "completed_at_utc", completed)
        self.verify()

    def _unsigned_dict(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "session_id": self.session_id,
            "fold_id": self.fold_id,
            "stage": self.stage.value,
            "pinned_artifact_id": self.pinned_artifact_id,
            "pinned_artifact_sha256": self.pinned_artifact_sha256,
            "eligible_decisions": self.eligible_decisions,
            "sequence_index": self.sequence_index,
            "clean": self.clean,
            "endpoint_violations": self.endpoint_violations,
            "ownership_violations": self.ownership_violations,
            "duplicate_order_violations": self.duplicate_order_violations,
            "risk_limit_violations": self.risk_limit_violations,
            "reconciliation_violations": self.reconciliation_violations,
            "started_at_utc": self.started_at_utc.isoformat(),
            "completed_at_utc": self.completed_at_utc.isoformat(),
        }

    def verify(self) -> None:
        digest = _sha256_bytes(_canonical_bytes(self._unsigned_dict()))
        if self.report_id != "report_" + digest[:32] or not secrets.compare_digest(
            digest, self.report_sha256
        ):
            raise ArtifactRejected("supporting run report content hash is invalid")

    def to_dict(self) -> dict[str, object]:
        return {
            "report_id": self.report_id,
            "report_sha256": self.report_sha256,
            **self._unsigned_dict(),
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, object]) -> "SupportingRunReport":
        expected = set(cls.__dataclass_fields__)
        if set(value) != expected:
            raise ArtifactRejected("supporting report schema is invalid")
        parsed = dict(value)
        parsed["started_at_utc"] = datetime.fromisoformat(str(parsed["started_at_utc"]))
        parsed["completed_at_utc"] = datetime.fromisoformat(str(parsed["completed_at_utc"]))
        return cls(**parsed)


@dataclass(frozen=True, slots=True)
class PromotionEvidenceReceipt:
    """Immutable aggregate used as the sole input to a forward transition."""

    receipt_id: str
    receipt_sha256: str
    artifact_id: str
    artifact_sha256: str
    current_state: LifecycleState
    target_state: LifecycleState
    qualitative_gates: Mapping[str, bool]
    supporting_reports: tuple[SupportingRunReport, ...]
    created_at_utc: datetime
    expires_at_utc: datetime
    schema_version: str = REGISTRY_SCHEMA_VERSION

    @classmethod
    def create(
        cls,
        *,
        artifact_id: str,
        artifact_sha256: str,
        current_state: LifecycleState,
        target_state: LifecycleState,
        qualitative_gates: Mapping[str, bool],
        supporting_reports: Sequence[SupportingRunReport],
        created_at_utc: datetime,
        expires_at_utc: datetime,
    ) -> "PromotionEvidenceReceipt":
        unsigned = {
            "artifact_id": artifact_id,
            "artifact_sha256": artifact_sha256,
            "current_state": LifecycleState(current_state).value,
            "target_state": LifecycleState(target_state).value,
            "qualitative_gates": dict(qualitative_gates),
            "supporting_reports": [item.to_dict() for item in supporting_reports],
            "created_at_utc": require_utc(created_at_utc, "created_at_utc").isoformat(),
            "expires_at_utc": require_utc(expires_at_utc, "expires_at_utc").isoformat(),
            "schema_version": REGISTRY_SCHEMA_VERSION,
        }
        digest = _sha256_bytes(_canonical_bytes(unsigned))
        return cls(
            receipt_id="evidence_" + digest[:32],
            receipt_sha256=digest,
            artifact_id=artifact_id,
            artifact_sha256=artifact_sha256,
            current_state=current_state,
            target_state=target_state,
            qualitative_gates=qualitative_gates,
            supporting_reports=tuple(supporting_reports),
            created_at_utc=created_at_utc,
            expires_at_utc=expires_at_utc,
        )

    def __post_init__(self) -> None:
        object.__setattr__(self, "receipt_id", require_identifier(self.receipt_id, "receipt_id"))
        object.__setattr__(
            self, "receipt_sha256", _require_sha256(self.receipt_sha256, "receipt_sha256")
        )
        object.__setattr__(
            self, "artifact_id", require_identifier(self.artifact_id, "artifact_id")
        )
        object.__setattr__(
            self, "artifact_sha256", _require_sha256(self.artifact_sha256, "artifact_sha256")
        )
        current = LifecycleState(self.current_state)
        target = LifecycleState(self.target_state)
        if FORWARD_LIFECYCLE.get(current) is not target:
            raise ArtifactRejected("evidence receipt is not bound to an adjacent transition")
        object.__setattr__(self, "current_state", current)
        object.__setattr__(self, "target_state", target)
        if set(self.qualitative_gates) != set(PROMOTION_QUALITATIVE_GATE_NAMES) or any(
            not isinstance(value, bool) for value in self.qualitative_gates.values()
        ):
            raise ArtifactRejected("evidence receipt qualitative gate schema is incomplete")
        object.__setattr__(
            self,
            "qualitative_gates",
            MappingProxyType(dict(self.qualitative_gates)),
        )
        reports = tuple(self.supporting_reports)
        if not reports:
            raise ArtifactRejected("evidence receipt requires supporting run reports")
        for report in reports:
            report.verify()
            if (
                report.pinned_artifact_id != self.artifact_id
                or report.pinned_artifact_sha256 != self.artifact_sha256
            ):
                raise ArtifactRejected("supporting run is pinned to a different artifact")
        for values, name in (
            ([item.report_id for item in reports], "report IDs"),
            ([item.report_sha256 for item in reports], "report hashes"),
            ([item.run_id for item in reports], "run IDs"),
            ([item.session_id for item in reports], "session IDs"),
        ):
            if len(values) != len(set(values)):
                raise ArtifactRejected(f"supporting {name} must be unique")
        for stage in EvidenceStage:
            indexes = sorted(item.sequence_index for item in reports if item.stage is stage)
            if indexes and indexes != list(range(1, len(indexes) + 1)):
                raise ArtifactRejected(f"{stage.value} sequence indexes are not consecutive")
        object.__setattr__(self, "supporting_reports", reports)
        created = require_utc(self.created_at_utc, "created_at_utc")
        expires = require_utc(self.expires_at_utc, "expires_at_utc")
        if not created < expires:
            raise ArtifactRejected("evidence receipt expiry must follow creation")
        object.__setattr__(self, "created_at_utc", created)
        object.__setattr__(self, "expires_at_utc", expires)
        if self.schema_version != REGISTRY_SCHEMA_VERSION:
            raise ArtifactRejected("evidence receipt schema is incompatible")
        self.verify()

    def _unsigned_dict(self) -> dict[str, object]:
        return {
            "artifact_id": self.artifact_id,
            "artifact_sha256": self.artifact_sha256,
            "current_state": self.current_state.value,
            "target_state": self.target_state.value,
            "qualitative_gates": dict(self.qualitative_gates),
            "supporting_reports": [item.to_dict() for item in self.supporting_reports],
            "created_at_utc": self.created_at_utc.isoformat(),
            "expires_at_utc": self.expires_at_utc.isoformat(),
            "schema_version": self.schema_version,
        }

    def verify(self) -> None:
        digest = _sha256_bytes(_canonical_bytes(self._unsigned_dict()))
        if self.receipt_id != "evidence_" + digest[:32] or not secrets.compare_digest(
            digest, self.receipt_sha256
        ):
            raise ArtifactRejected("promotion evidence receipt content hash is invalid")

    def to_dict(self) -> dict[str, object]:
        return {
            "receipt_id": self.receipt_id,
            "receipt_sha256": self.receipt_sha256,
            **self._unsigned_dict(),
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, object]) -> "PromotionEvidenceReceipt":
        expected = set(cls.__dataclass_fields__)
        if set(value) != expected:
            raise ArtifactRejected("promotion evidence receipt schema is invalid")
        parsed = dict(value)
        reports = parsed["supporting_reports"]
        if not isinstance(reports, list):
            raise ArtifactRejected("supporting_reports must be an array")
        parsed["supporting_reports"] = tuple(
            SupportingRunReport.from_dict(item) for item in reports if isinstance(item, dict)
        )
        if len(parsed["supporting_reports"]) != len(reports):
            raise ArtifactRejected("supporting report entry is invalid")
        parsed["created_at_utc"] = datetime.fromisoformat(str(parsed["created_at_utc"]))
        parsed["expires_at_utc"] = datetime.fromisoformat(str(parsed["expires_at_utc"]))
        return cls(**parsed)

    def derived_evidence(self) -> PromotionEvidence:
        clean = [item for item in self.supporting_reports if item.clean]
        offline = [item for item in clean if item.stage is EvidenceStage.OFFLINE_OOS]
        shadow = [item for item in clean if item.stage is EvidenceStage.SHADOW]
        canary = [item for item in clean if item.stage is EvidenceStage.PAPER_CANARY]
        violations = {
            name: sum(getattr(item, name) for item in self.supporting_reports)
            for name in (
                "endpoint_violations",
                "ownership_violations",
                "duplicate_order_violations",
                "risk_limit_violations",
                "reconciliation_violations",
            )
        }
        return PromotionEvidence(
            unique_oos_sessions=len({item.session_id for item in offline}),
            chronological_folds=len({item.fold_id for item in offline}),
            eligible_decisions=sum(item.eligible_decisions for item in offline),
            shadow_consecutive_sessions=len(shadow),
            shadow_eligible_decisions=sum(item.eligible_decisions for item in shadow),
            canary_clean_sessions=len(canary),
            **dict(self.qualitative_gates),
            **violations,
        )


@dataclass(frozen=True, slots=True)
class ActivationSnapshotReceipt:
    """Fresh content-addressed paper-account truth used for pointer activation."""

    receipt_id: str
    receipt_sha256: str
    artifact_id: str
    artifact_sha256: str
    target_state: LifecycleState
    authoritative_report_sha256: str
    paper_endpoint_verified: bool
    account_identity_verified: bool
    account_dedicated: bool
    account_flat: bool
    account_owner_safe: bool
    market_is_open: bool
    owned_open_order_hashes: tuple[str, ...]
    unexplained_open_order_hashes: tuple[str, ...]
    reconciliation_healthy: bool
    safety_preflight_passed: bool
    exclusive_canary: bool
    observed_at_utc: datetime
    valid_until_utc: datetime
    schema_version: str = REGISTRY_SCHEMA_VERSION

    @classmethod
    def create(cls, **values: object) -> "ActivationSnapshotReceipt":
        unsigned = dict(values)
        unsigned["target_state"] = LifecycleState(values["target_state"]).value
        unsigned["owned_open_order_hashes"] = list(values["owned_open_order_hashes"])
        unsigned["unexplained_open_order_hashes"] = list(
            values["unexplained_open_order_hashes"]
        )
        unsigned["observed_at_utc"] = require_utc(
            values["observed_at_utc"], "observed_at_utc"
        ).isoformat()
        unsigned["valid_until_utc"] = require_utc(
            values["valid_until_utc"], "valid_until_utc"
        ).isoformat()
        unsigned["schema_version"] = REGISTRY_SCHEMA_VERSION
        digest = _sha256_bytes(_canonical_bytes(unsigned))
        return cls(
            receipt_id="activation_" + digest[:32],
            receipt_sha256=digest,
            schema_version=REGISTRY_SCHEMA_VERSION,
            **values,
        )

    def __post_init__(self) -> None:
        object.__setattr__(self, "receipt_id", require_identifier(self.receipt_id, "receipt_id"))
        object.__setattr__(
            self, "receipt_sha256", _require_sha256(self.receipt_sha256, "receipt_sha256")
        )
        object.__setattr__(
            self, "artifact_id", require_identifier(self.artifact_id, "artifact_id")
        )
        for name in (
            "artifact_sha256",
            "authoritative_report_sha256",
        ):
            object.__setattr__(self, name, _require_sha256(getattr(self, name), name))
        target = LifecycleState(self.target_state)
        if target not in {LifecycleState.PAPER_CANARY, LifecycleState.PAPER_CHAMPION}:
            raise ArtifactRejected("activation snapshot target is not paper order-eligible")
        object.__setattr__(self, "target_state", target)
        for name in ("owned_open_order_hashes", "unexplained_open_order_hashes"):
            hashes = tuple(_require_sha256(value, name) for value in getattr(self, name))
            if len(hashes) != len(set(hashes)):
                raise ArtifactRejected("activation order hashes must be unique")
            object.__setattr__(self, name, hashes)
        observed = require_utc(self.observed_at_utc, "observed_at_utc")
        valid_until = require_utc(self.valid_until_utc, "valid_until_utc")
        if not observed < valid_until <= observed + timedelta(minutes=5):
            raise ArtifactRejected("activation snapshot freshness window exceeds five minutes")
        object.__setattr__(self, "observed_at_utc", observed)
        object.__setattr__(self, "valid_until_utc", valid_until)
        if self.schema_version != REGISTRY_SCHEMA_VERSION:
            raise ArtifactRejected("activation snapshot schema is incompatible")
        self.verify()

    def _unsigned_dict(self) -> dict[str, object]:
        return {
            "artifact_id": self.artifact_id,
            "artifact_sha256": self.artifact_sha256,
            "target_state": self.target_state.value,
            "authoritative_report_sha256": self.authoritative_report_sha256,
            "paper_endpoint_verified": self.paper_endpoint_verified,
            "account_identity_verified": self.account_identity_verified,
            "account_dedicated": self.account_dedicated,
            "account_flat": self.account_flat,
            "account_owner_safe": self.account_owner_safe,
            "market_is_open": self.market_is_open,
            "owned_open_order_hashes": list(self.owned_open_order_hashes),
            "unexplained_open_order_hashes": list(self.unexplained_open_order_hashes),
            "reconciliation_healthy": self.reconciliation_healthy,
            "safety_preflight_passed": self.safety_preflight_passed,
            "exclusive_canary": self.exclusive_canary,
            "observed_at_utc": self.observed_at_utc.isoformat(),
            "valid_until_utc": self.valid_until_utc.isoformat(),
            "schema_version": self.schema_version,
        }

    def verify(self) -> None:
        digest = _sha256_bytes(_canonical_bytes(self._unsigned_dict()))
        if self.receipt_id != "activation_" + digest[:32] or not secrets.compare_digest(
            digest, self.receipt_sha256
        ):
            raise ArtifactRejected("activation snapshot content hash is invalid")

    def to_dict(self) -> dict[str, object]:
        return {
            "receipt_id": self.receipt_id,
            "receipt_sha256": self.receipt_sha256,
            **self._unsigned_dict(),
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, object]) -> "ActivationSnapshotReceipt":
        if set(value) != set(cls.__dataclass_fields__):
            raise ArtifactRejected("activation snapshot schema is invalid")
        parsed = dict(value)
        parsed["owned_open_order_hashes"] = tuple(parsed["owned_open_order_hashes"])
        parsed["unexplained_open_order_hashes"] = tuple(
            parsed["unexplained_open_order_hashes"]
        )
        parsed["observed_at_utc"] = datetime.fromisoformat(str(parsed["observed_at_utc"]))
        parsed["valid_until_utc"] = datetime.fromisoformat(str(parsed["valid_until_utc"]))
        return cls(**parsed)

    def validate_for_activation(
        self, artifact: ModelArtifact, target: LifecycleState, now_utc: datetime
    ) -> PromotionContext:
        now = require_utc(now_utc, "now_utc")
        if (
            self.artifact_id != artifact.manifest.artifact_id
            or self.artifact_sha256 != artifact.manifest.artifact_sha256
            or self.target_state is not target
        ):
            raise PromotionRejected("activation snapshot lineage/target mismatch")
        if not self.observed_at_utc <= now <= self.valid_until_utc:
            raise PromotionRejected("activation snapshot is stale or future-dated")
        if not all(
            (
                self.paper_endpoint_verified,
                self.account_identity_verified,
                self.account_dedicated,
                self.account_owner_safe,
                self.reconciliation_healthy,
                self.safety_preflight_passed,
            )
        ):
            raise PromotionRejected("authoritative activation safety snapshot failed")
        context = PromotionContext(
            market_is_open=self.market_is_open,
            account_is_flat=self.account_flat,
            owned_open_orders=len(self.owned_open_order_hashes),
            unexplained_open_orders=len(self.unexplained_open_order_hashes),
            exclusive_canary=self.exclusive_canary,
        )
        context.validate_for_activation(target)
        return context


@dataclass(frozen=True, slots=True)
class GateEvaluation:
    current: LifecycleState
    target: LifecycleState
    passed: bool
    failed_reason_codes: tuple[str, ...]


def evaluate_transition(
    current: LifecycleState,
    target: LifecycleState,
    evidence: PromotionEvidence,
    *,
    policy: PromotionPolicy = PromotionPolicy(),
) -> GateEvaluation:
    """Evaluate the exact adjacent lifecycle transition and every V4 gate."""

    current = LifecycleState(current)
    target = LifecycleState(target)
    if target in TERMINAL_STATES:
        return GateEvaluation(
            current,
            target,
            False,
            ("TERMINAL_STATE_REQUIRES_NO_TRADE_FIRST_API",),
        )
    if FORWARD_LIFECYCLE.get(current) is not target:
        return GateEvaluation(current, target, False, ("NON_ADJACENT_TRANSITION",))

    failed: list[str] = []

    def gate(condition: bool, reason: str) -> None:
        if not condition:
            failed.append(reason)

    violation_total = sum(
        (
            evidence.endpoint_violations,
            evidence.ownership_violations,
            evidence.duplicate_order_violations,
            evidence.risk_limit_violations,
            evidence.reconciliation_violations,
        )
    )

    offline_checks = target in {
        LifecycleState.OFFLINE_BACKTEST_PASSED,
        LifecycleState.DETERMINISTIC_REPLAY_PASSED,
        LifecycleState.SHADOW,
    }
    if offline_checks:
        gate(evidence.unique_oos_sessions >= policy.minimum_oos_sessions, "OOS_SESSIONS")
        gate(
            evidence.chronological_folds >= policy.minimum_chronological_folds,
            "CHRONOLOGICAL_FOLDS",
        )
        gate(
            evidence.eligible_decisions >= policy.minimum_eligible_decisions,
            "ELIGIBLE_DECISIONS",
        )
        gate(evidence.causality_passed, "CAUSALITY")
        gate(evidence.data_integrity_passed, "DATA_INTEGRITY")
        gate(evidence.lineage_passed, "LINEAGE")
        gate(
            evidence.positive_stressed_incremental_utility,
            "STRESSED_INCREMENTAL_UTILITY",
        )
        gate(evidence.beats_no_trade, "NO_TRADE_CONTROL")
        gate(evidence.beats_deterministic_parent, "DETERMINISTIC_PARENT_CONTROL")
        gate(evidence.beats_frozen_champion, "FROZEN_CHAMPION_CONTROL")
        gate(evidence.uncertainty_stability_passed, "UNCERTAINTY_STABILITY")
        gate(evidence.drawdown_passed, "DRAWDOWN")
        gate(evidence.tail_loss_passed, "TAIL_LOSS")
        gate(evidence.turnover_passed, "TURNOVER")
        gate(evidence.calibration_passed, "CALIBRATION")
        gate(evidence.fillability_passed, "FILLABILITY")
        gate(evidence.operational_error_rate_passed, "OPERATIONAL_ERROR_RATE")
        gate(evidence.time_symbol_regime_slices_passed, "TIME_SYMBOL_REGIME_SLICES")
        gate(
            evidence.spread_slippage_latency_robustness_passed,
            "SPREAD_SLIPPAGE_LATENCY_ROBUSTNESS",
        )
        gate(evidence.parameter_stability_passed, "PARAMETER_STABILITY")
        gate(
            evidence.multiple_testing_diagnostics_passed,
            "MULTIPLE_TESTING_DIAGNOSTICS",
        )
        gate(
            evidence.artifact_data_code_schema_provider_verified,
            "IDENTITY_VERIFICATION",
        )
        gate(evidence.no_unresolved_integrity_defect, "UNRESOLVED_INTEGRITY_DEFECT")
        gate(violation_total == 0, "SAFETY_VIOLATIONS")
    if target in {
        LifecycleState.DETERMINISTIC_REPLAY_PASSED,
        LifecycleState.SHADOW,
    }:
        gate(evidence.deterministic_replay_passed, "DETERMINISTIC_REPLAY")
    if target is LifecycleState.PAPER_CANARY:
        gate(
            evidence.shadow_consecutive_sessions >= policy.minimum_shadow_sessions,
            "SHADOW_SESSIONS",
        )
        gate(
            evidence.shadow_eligible_decisions >= policy.minimum_shadow_decisions,
            "SHADOW_DECISIONS",
        )
        gate(evidence.severe_drift_absent, "SEVERE_DRIFT")
        gate(evidence.inference_latency_slo_passed, "INFERENCE_LATENCY_SLO")
        gate(evidence.availability_slo_passed, "AVAILABILITY_SLO")
        gate(evidence.paper_account_dedicated, "DEDICATED_PAPER_ACCOUNT")
        gate(evidence.paper_account_flat, "FLAT_PAPER_ACCOUNT")
        gate(evidence.paper_account_owner_safe, "OWNER_SAFE_PAPER_ACCOUNT")
        gate(evidence.safety_preflight_passed, "SAFETY_PREFLIGHT")
        gate(evidence.promotion_cooldown_passed, "PROMOTION_COOLDOWN")
        gate(evidence.exclusive_canary_window, "EXCLUSIVE_CANARY")
        gate(violation_total == 0, "SAFETY_VIOLATIONS")
    if target is LifecycleState.PAPER_CHAMPION:
        gate(
            evidence.canary_clean_sessions >= policy.minimum_canary_sessions,
            "CANARY_SESSIONS",
        )
        gate(
            evidence.order_reconciliation_cleanup_reliable,
            "ORDER_RECONCILIATION_CLEANUP",
        )
        gate(
            evidence.no_unresolved_critical_high_defects,
            "CRITICAL_HIGH_DEFECTS",
        )
        gate(evidence.offline_shadow_gates_still_valid, "OFFLINE_SHADOW_GATES")
        gate(violation_total == 0, "SAFETY_VIOLATIONS")
    return GateEvaluation(current, target, not failed, tuple(failed))


@dataclass(frozen=True, slots=True)
class PromotionContext:
    market_is_open: bool
    account_is_flat: bool
    owned_open_orders: int
    unexplained_open_orders: int
    exclusive_canary: bool

    def validate_for_activation(self, target: LifecycleState) -> None:
        if self.market_is_open:
            raise PromotionRejected("PROMOTION_REQUIRES_OFF_HOURS")
        if not self.account_is_flat:
            raise PromotionRejected("PROMOTION_REQUIRES_FLAT_ACCOUNT")
        if self.owned_open_orders != 0 or self.unexplained_open_orders != 0:
            raise PromotionRejected("PROMOTION_REQUIRES_NO_OPEN_ORDERS")
        if target is LifecycleState.PAPER_CANARY and not self.exclusive_canary:
            raise PromotionRejected("CANARY_REQUIRES_EXCLUSIVE_WINDOW")


class PromotionLease:
    """Bounded SQLite lease with transactional stale takeover and fencing.

    The database retains a monotonically increasing fencing token even after a
    clean release.  An orphaned owner blocks promotion only until its bounded
    expiry, while a recovered/stale process can no longer verify or release a
    successor's lease.
    """

    def __init__(
        self,
        path: Path,
        owner: str,
        *,
        clock: Callable[[], datetime] | None = None,
        ttl: timedelta = DEFAULT_PROMOTION_LEASE_TTL,
    ) -> None:
        if not isinstance(ttl, timedelta):
            raise TypeError("promotion lease ttl must be a timedelta")
        if ttl <= timedelta(0) or ttl > MAX_PROMOTION_LEASE_TTL:
            raise ValueError(
                "promotion lease ttl must be positive and at most 10 minutes"
            )
        self.path = path
        self.owner = require_identifier(owner, "owner")
        self.ttl = ttl
        self._clock = clock or _utc_now
        self.token = ""
        self.fencing_token: int | None = None
        self._held = False

    def _now(self) -> datetime:
        return require_utc(self._clock(), "promotion_lease_now_utc")

    def _connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.is_symlink():
            raise PromotionLeaseError("promotion lease database cannot be a symlink")
        connection: sqlite3.Connection | None = None
        try:
            connection = sqlite3.connect(
                self.path,
                timeout=5.0,
                isolation_level=None,
            )
            connection.execute("PRAGMA busy_timeout = 5000")
            connection.execute("PRAGMA synchronous = FULL")
            connection.execute("PRAGMA trusted_schema = OFF")
        except sqlite3.Error as exc:
            if connection is not None:
                connection.close()
            raise PromotionLeaseError("promotion lease database is unavailable") from exc
        assert connection is not None
        try:
            self.path.chmod(stat.S_IRUSR | stat.S_IWUSR)
        except OSError:
            pass
        return connection

    @staticmethod
    def _ensure_schema(connection: sqlite3.Connection) -> None:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS promotion_lease_v1 (
                singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                owner TEXT,
                token TEXT,
                fencing_token INTEGER NOT NULL CHECK (fencing_token >= 0),
                acquired_at_utc TEXT,
                heartbeat_at_utc TEXT,
                expires_at_utc TEXT,
                CHECK (
                    (owner IS NULL AND token IS NULL)
                    OR (owner IS NOT NULL AND token IS NOT NULL)
                )
            )
            """
        )
        connection.execute(
            """
            INSERT OR IGNORE INTO promotion_lease_v1 (
                singleton, owner, token, fencing_token,
                acquired_at_utc, heartbeat_at_utc, expires_at_utc
            ) VALUES (1, NULL, NULL, 0, NULL, NULL, NULL)
            """
        )

    @staticmethod
    def _stored_utc(value: object, name: str) -> datetime:
        if not isinstance(value, str):
            raise PromotionLeaseError(f"promotion lease {name} metadata is invalid")
        try:
            parsed = datetime.fromisoformat(value)
            return require_utc(parsed, name)
        except (TypeError, ValueError) as exc:
            raise PromotionLeaseError(
                f"promotion lease {name} metadata is invalid"
            ) from exc

    @staticmethod
    def _rollback_quietly(connection: sqlite3.Connection) -> None:
        try:
            connection.rollback()
        except sqlite3.Error:
            pass

    def acquire(self) -> "PromotionLease":
        if self._held:
            raise PromotionLeaseError("promotion lease is already held by this owner")
        now = self._now()
        token = secrets.token_hex(16)
        connection = self._connect()
        try:
            connection.execute("BEGIN IMMEDIATE")
            self._ensure_schema(connection)
            row = connection.execute(
                """
                SELECT owner, token, fencing_token, expires_at_utc
                FROM promotion_lease_v1 WHERE singleton = 1
                """
            ).fetchone()
            if row is None:
                raise PromotionLeaseError("promotion lease metadata is unavailable")
            current_owner, _current_token, current_fence, expires_raw = row
            if current_owner is not None:
                expires_at = self._stored_utc(expires_raw, "expires_at_utc")
                if now < expires_at:
                    raise PromotionLeaseError("promotion lease is already held")
            if not isinstance(current_fence, int) or current_fence < 0:
                raise PromotionLeaseError("promotion lease fencing metadata is invalid")
            next_fence = current_fence + 1
            expires_at = now + self.ttl
            connection.execute(
                """
                UPDATE promotion_lease_v1
                SET owner = ?, token = ?, fencing_token = ?,
                    acquired_at_utc = ?, heartbeat_at_utc = ?, expires_at_utc = ?
                WHERE singleton = 1
                """,
                (
                    self.owner,
                    token,
                    next_fence,
                    now.isoformat(),
                    now.isoformat(),
                    expires_at.isoformat(),
                ),
            )
            connection.commit()
        except PromotionLeaseError:
            self._rollback_quietly(connection)
            raise
        except sqlite3.Error as exc:
            self._rollback_quietly(connection)
            raise PromotionLeaseError("promotion lease acquisition failed safely") from exc
        finally:
            connection.close()
        self.token = token
        self.fencing_token = next_fence
        self._held = True
        return self

    def verify(self) -> None:
        """Verify the fencing token and renew the bounded lease heartbeat."""

        if not self._held or self.fencing_token is None or not self.token:
            raise PromotionLeaseError("promotion lease is not held")
        now = self._now()
        connection = self._connect()
        try:
            connection.execute("BEGIN IMMEDIATE")
            self._ensure_schema(connection)
            row = connection.execute(
                """
                SELECT owner, token, fencing_token, expires_at_utc
                FROM promotion_lease_v1 WHERE singleton = 1
                """
            ).fetchone()
            if row is None:
                raise PromotionLeaseError("promotion lease metadata is unavailable")
            owner, token, fencing_token, expires_raw = row
            if (
                owner != self.owner
                or not isinstance(token, str)
                or not secrets.compare_digest(token, self.token)
                or fencing_token != self.fencing_token
            ):
                raise PromotionLeaseError("promotion lease ownership was fenced")
            expires_at = self._stored_utc(expires_raw, "expires_at_utc")
            if now >= expires_at:
                raise PromotionLeaseError("promotion lease expired")
            renewed_until = now + self.ttl
            updated = connection.execute(
                """
                UPDATE promotion_lease_v1
                SET heartbeat_at_utc = ?, expires_at_utc = ?
                WHERE singleton = 1 AND owner = ? AND token = ? AND fencing_token = ?
                """,
                (
                    now.isoformat(),
                    renewed_until.isoformat(),
                    self.owner,
                    self.token,
                    self.fencing_token,
                ),
            )
            if updated.rowcount != 1:
                raise PromotionLeaseError("promotion lease ownership was fenced")
            connection.commit()
        except PromotionLeaseError:
            self._rollback_quietly(connection)
            raise
        except sqlite3.Error as exc:
            self._rollback_quietly(connection)
            raise PromotionLeaseError("promotion lease verification failed safely") from exc
        finally:
            connection.close()

    def heartbeat(self) -> None:
        self.verify()

    def release(self) -> None:
        if not self._held:
            return
        if self.fencing_token is None or not self.token:
            self._held = False
            raise PromotionLeaseError("promotion lease metadata is invalid")
        now = self._now()
        connection = self._connect()
        fenced = False
        try:
            connection.execute("BEGIN IMMEDIATE")
            self._ensure_schema(connection)
            updated = connection.execute(
                """
                UPDATE promotion_lease_v1
                SET owner = NULL, token = NULL,
                    acquired_at_utc = NULL, heartbeat_at_utc = ?, expires_at_utc = ?
                WHERE singleton = 1 AND owner = ? AND token = ? AND fencing_token = ?
                """,
                (
                    now.isoformat(),
                    now.isoformat(),
                    self.owner,
                    self.token,
                    self.fencing_token,
                ),
            )
            fenced = updated.rowcount != 1
            connection.commit()
        except sqlite3.Error as exc:
            self._rollback_quietly(connection)
            raise PromotionLeaseError("promotion lease release failed safely") from exc
        finally:
            connection.close()
            self._held = False
        if fenced:
            raise PromotionLeaseError("promotion lease ownership was fenced")

    def __enter__(self) -> "PromotionLease":
        return self.acquire()

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.release()


@dataclass(frozen=True, slots=True)
class ActiveModelPointer:
    artifact_id: str
    artifact_sha256: str | None
    lifecycle_state: str
    updated_at_utc: datetime
    reason_code: str


@dataclass(frozen=True, slots=True)
class PinnedRunModel:
    run_id: str
    artifact_id: str
    artifact_sha256: str | None
    lifecycle_state: str
    pinned_at_utc: datetime

    @property
    def is_no_trade(self) -> bool:
        return self.artifact_id == NO_TRADE


@dataclass(frozen=True, slots=True)
class RestoreEvidence:
    current_data_health_passed: bool
    current_lineage_passed: bool
    current_safety_passed: bool
    cooldown_passed: bool
    risk_not_increased: bool

    @property
    def passed(self) -> bool:
        return all(
            (
                self.current_data_health_passed,
                self.current_lineage_passed,
                self.current_safety_passed,
                self.cooldown_passed,
                self.risk_not_increased,
            )
        )


class ImmutableModelRegistry:
    """Trusted-path artifact store plus append-only lifecycle journal."""

    def __init__(
        self,
        root: Path,
        *,
        now: Callable[[], datetime] | None = None,
        policy: PromotionPolicy = PromotionPolicy(),
        evidence_authority: PromotionEvidenceAuthority | None = None,
    ) -> None:
        self.root = root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.artifacts_dir = self.root / "artifacts"
        self.artifacts_dir.mkdir(exist_ok=True)
        self.evidence_dir = self.root / "promotion_evidence"
        self.evidence_dir.mkdir(exist_ok=True)
        self.events_path = self.root / "lifecycle.jsonl"
        self.pointer_path = self.root / "active_model.json"
        self.pointer_transaction_path = self.root / "pending_pointer_transaction.json"
        self.lease_path = self.root / "promotion_lease.sqlite3"
        self._now = now or _utc_now
        self.policy = policy
        self.evidence_authority = evidence_authority
        self._lock = threading.Lock()
        self._verify_trusted_path()
        if not self.pointer_path.exists():
            self._write_pointer_unleased(
                ActiveModelPointer(
                    artifact_id=NO_TRADE,
                    artifact_sha256=None,
                    lifecycle_state=NO_TRADE,
                    updated_at_utc=require_utc(self._now(), "updated_at_utc"),
                    reason_code="REGISTRY_INITIALIZED_SAFE",
                )
            )
        if self.pointer_transaction_path.exists():
            # A durable intent means all gates completed before a process died
            # between the journal and pointer write boundaries.  Recovery is
            # exclusive and idempotent; an unexpired foreign lease blocks this
            # startup safely until its bounded TTL elapses.
            with self.promotion_lease("registry_recovery") as recovery_lease:
                try:
                    self._recover_pointer_transaction(recovery_lease)
                except PromotionRejected:
                    self._abort_pointer_transaction_to_no_trade(
                        recovery_lease,
                        reason_code="PENDING_FORWARD_TRANSACTION_FAILED_CLOSED",
                    )

    def _verify_trusted_path(self) -> None:
        for path in (self.root, self.artifacts_dir, self.evidence_dir):
            if path.is_symlink():
                raise ArtifactRejected("registry path cannot be a symlink")
            mode = path.stat().st_mode
            if os.name != "nt" and mode & stat.S_IWOTH:
                raise ArtifactRejected("registry path cannot be world-writable")

    def promotion_lease(
        self,
        owner: str,
        *,
        ttl: timedelta = DEFAULT_PROMOTION_LEASE_TTL,
    ) -> PromotionLease:
        return PromotionLease(self.lease_path, owner, clock=self._now, ttl=ttl)

    def _prepare_mutation(self, lease: PromotionLease) -> None:
        lease.verify()
        self._recover_pointer_transaction(lease)

    def _prepare_emergency_no_trade(self, lease: PromotionLease) -> None:
        lease.verify()
        try:
            self._recover_pointer_transaction(lease)
        except PromotionRejected:
            self._abort_pointer_transaction_to_no_trade(
                lease,
                reason_code="PENDING_FORWARD_TRANSACTION_FAILED_CLOSED",
            )

    def _require_evidence_authority(self) -> PromotionEvidenceAuthority:
        authority = self.evidence_authority
        if authority is None:
            raise PromotionRejected(
                "trusted promotion evidence authority is not configured"
            )
        return authority

    @staticmethod
    def _validated_authority_result(
        value: object, *, operation: str
    ) -> EvidenceAuthorityVerification:
        if not isinstance(value, EvidenceAuthorityVerification):
            raise PromotionRejected(
                f"trusted evidence authority returned an invalid {operation} proof"
            )
        return value

    def _verify_authoritative_promotion_evidence(
        self,
        receipt: PromotionEvidenceReceipt,
        artifact: ModelArtifact,
        *,
        now_utc: datetime,
    ) -> EvidenceAuthorityVerification:
        authority = self._require_evidence_authority()
        try:
            result = authority.verify_promotion_evidence(
                receipt, artifact, now_utc=now_utc
            )
        except RegistryError:
            raise
        except Exception as exc:
            raise PromotionRejected(
                "trusted evidence authority rejected the promotion receipt"
            ) from exc
        return self._validated_authority_result(result, operation="promotion")

    def _verify_authoritative_activation_snapshot(
        self,
        receipt: ActivationSnapshotReceipt,
        artifact: ModelArtifact,
        *,
        now_utc: datetime,
    ) -> EvidenceAuthorityVerification:
        authority = self._require_evidence_authority()
        try:
            result = authority.verify_activation_snapshot(
                receipt, artifact, now_utc=now_utc
            )
        except RegistryError:
            raise
        except Exception as exc:
            raise PromotionRejected(
                "trusted evidence authority rejected the activation snapshot"
            ) from exc
        verified = self._validated_authority_result(result, operation="activation")
        if not secrets.compare_digest(
            verified.report_sha256, receipt.authoritative_report_sha256
        ):
            raise PromotionRejected(
                "activation authority did not resolve the authoritative report digest"
            )
        return verified

    def _verify_authoritative_restore_evidence(
        self,
        artifact: ModelArtifact,
        evidence: RestoreEvidence,
        activation: ActivationSnapshotReceipt,
        *,
        now_utc: datetime,
    ) -> EvidenceAuthorityVerification:
        authority = self._require_evidence_authority()
        try:
            result = authority.verify_restore_evidence(
                artifact, evidence, activation, now_utc=now_utc
            )
        except RegistryError:
            raise
        except Exception as exc:
            raise PromotionRejected(
                "trusted evidence authority rejected the restore evidence"
            ) from exc
        return self._validated_authority_result(result, operation="restore")

    def _publish_receipt(self, receipt_id: str, document: Mapping[str, object]) -> Path:
        receipt_id = require_identifier(receipt_id, "receipt_id")
        target = self.evidence_dir / f"{receipt_id}.json"
        if target.exists():
            existing = target.read_bytes()
            encoded = _canonical_bytes(document)
            if existing == encoded:
                return target
            raise ImmutableRecordConflict("content-addressed receipt ID already exists")
        encoded = _canonical_bytes(document)
        if len(encoded) > MAX_ARTIFACT_BYTES:
            raise ArtifactRejected("promotion receipt exceeds the safe file-size bound")
        temporary = self.evidence_dir / f".{receipt_id}.{secrets.token_hex(8)}.tmp"
        descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            os.write(descriptor, encoded)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        try:
            os.link(temporary, target)
        except FileExistsError as exc:
            raise ImmutableRecordConflict("receipt won a concurrent registration race") from exc
        finally:
            temporary.unlink(missing_ok=True)
        try:
            target.chmod(stat.S_IRUSR | stat.S_IRGRP)
        except OSError:
            pass
        return target

    def register_promotion_evidence(
        self, receipt: PromotionEvidenceReceipt, *, lease: PromotionLease
    ) -> str:
        """Register verified content-addressed evidence before a transition."""

        self._prepare_mutation(lease)
        receipt.verify()
        artifact = self.load(receipt.artifact_id)
        if artifact.manifest.artifact_sha256 != receipt.artifact_sha256:
            raise PromotionRejected("evidence receipt artifact hash mismatch")
        if self.current_state(receipt.artifact_id) is not receipt.current_state:
            raise PromotionRejected("evidence receipt is not for the current lifecycle state")
        now = require_utc(self._now(), "now_utc")
        if not receipt.created_at_utc <= now <= receipt.expires_at_utc:
            raise PromotionRejected("promotion evidence receipt is stale or future-dated")
        stages = {item.stage for item in receipt.supporting_reports}
        required_stage = {
            LifecycleState.OFFLINE_BACKTEST_PASSED: EvidenceStage.OFFLINE_OOS,
            LifecycleState.DETERMINISTIC_REPLAY_PASSED: EvidenceStage.DETERMINISTIC_REPLAY,
            LifecycleState.SHADOW: EvidenceStage.DETERMINISTIC_REPLAY,
            LifecycleState.PAPER_CANARY: EvidenceStage.SHADOW,
            LifecycleState.PAPER_CHAMPION: EvidenceStage.PAPER_CANARY,
        }[receipt.target_state]
        if required_stage not in stages:
            raise PromotionRejected("evidence receipt lacks the target-stage report lineage")
        if receipt.target_state in {
            LifecycleState.OFFLINE_BACKTEST_PASSED,
            LifecycleState.DETERMINISTIC_REPLAY_PASSED,
            LifecycleState.SHADOW,
        } and EvidenceStage.OFFLINE_OOS not in stages:
            raise PromotionRejected("offline evidence receipt lacks OOS session lineage")
        if receipt.target_state is LifecycleState.PAPER_CANARY:
            run_ids = tuple(
                item.run_id
                for item in sorted(
                    (
                        item
                        for item in receipt.supporting_reports
                        if item.stage is EvidenceStage.SHADOW
                    ),
                    key=lambda item: item.sequence_index,
                )
            )
            if not artifact.manifest.shadow_run_ids or run_ids != artifact.manifest.shadow_run_ids:
                raise PromotionRejected("shadow receipt run lineage differs from the artifact manifest")
        if receipt.target_state is LifecycleState.PAPER_CHAMPION:
            run_ids = tuple(
                item.run_id
                for item in sorted(
                    (
                        item
                        for item in receipt.supporting_reports
                        if item.stage is EvidenceStage.PAPER_CANARY
                    ),
                    key=lambda item: item.sequence_index,
                )
            )
            if not artifact.manifest.canary_run_ids or run_ids != artifact.manifest.canary_run_ids:
                raise PromotionRejected("canary receipt run lineage differs from the artifact manifest")
        authority_verification = self._verify_authoritative_promotion_evidence(
            receipt, artifact, now_utc=now
        )
        self._publish_receipt(receipt.receipt_id, receipt.to_dict())
        self._append_event(
            {
                "event_type": "promotion_evidence_registered",
                "artifact_id": receipt.artifact_id,
                "artifact_sha256": receipt.artifact_sha256,
                "receipt_id": receipt.receipt_id,
                "receipt_sha256": receipt.receipt_sha256,
                "from_state": receipt.current_state.value,
                "state": receipt.target_state.value,
                "occurred_at_utc": now,
                "supporting_report_sha256s": [
                    item.report_sha256 for item in receipt.supporting_reports
                ],
                "evidence_authority_id": authority_verification.authority_id,
                "authority_report_sha256": authority_verification.report_sha256,
            }
        )
        return receipt.receipt_id

    def load_promotion_evidence(self, receipt_id: str) -> PromotionEvidenceReceipt:
        document = self._load_receipt_document(receipt_id, "evidence_")
        receipt = PromotionEvidenceReceipt.from_dict(document)
        receipt.verify()
        return receipt

    def register_activation_snapshot(
        self, receipt: ActivationSnapshotReceipt, *, lease: PromotionLease
    ) -> str:
        self._prepare_mutation(lease)
        receipt.verify()
        artifact = self.load(receipt.artifact_id)
        if artifact.manifest.artifact_sha256 != receipt.artifact_sha256:
            raise PromotionRejected("activation snapshot artifact hash mismatch")
        expected_current = {
            LifecycleState.PAPER_CANARY: LifecycleState.SHADOW,
            LifecycleState.PAPER_CHAMPION: LifecycleState.PAPER_CANARY,
        }[receipt.target_state]
        current = self.current_state(receipt.artifact_id)
        recovery_snapshot = (
            receipt.target_state is LifecycleState.PAPER_CHAMPION
            and current is LifecycleState.PAPER_CHAMPION
            and self.active_pointer().artifact_id == NO_TRADE
        )
        if current is not expected_current and not recovery_snapshot:
            raise PromotionRejected("activation snapshot is not for the current lifecycle state")
        now = require_utc(self._now(), "now_utc")
        receipt.validate_for_activation(artifact, receipt.target_state, now)
        authority_verification = self._verify_authoritative_activation_snapshot(
            receipt, artifact, now_utc=now
        )
        self._publish_receipt(receipt.receipt_id, receipt.to_dict())
        self._append_event(
            {
                "event_type": "activation_snapshot_registered",
                "artifact_id": receipt.artifact_id,
                "artifact_sha256": receipt.artifact_sha256,
                "receipt_id": receipt.receipt_id,
                "receipt_sha256": receipt.receipt_sha256,
                "state": receipt.target_state.value,
                "occurred_at_utc": now,
                "authoritative_report_sha256": receipt.authoritative_report_sha256,
                "evidence_authority_id": authority_verification.authority_id,
            }
        )
        return receipt.receipt_id

    def load_activation_snapshot(self, receipt_id: str) -> ActivationSnapshotReceipt:
        document = self._load_receipt_document(receipt_id, "activation_")
        receipt = ActivationSnapshotReceipt.from_dict(document)
        receipt.verify()
        return receipt

    def _load_receipt_document(
        self, receipt_id: str, required_prefix: str
    ) -> Mapping[str, object]:
        receipt_id = require_identifier(receipt_id, "receipt_id")
        if not receipt_id.startswith(required_prefix):
            raise ArtifactRejected("receipt type prefix is invalid")
        path = self.evidence_dir / f"{receipt_id}.json"
        if path.is_symlink():
            raise ArtifactRejected("promotion receipt cannot be a symlink")
        try:
            if not 1 <= path.stat().st_size <= MAX_ARTIFACT_BYTES:
                raise ArtifactRejected("promotion receipt file size is invalid")
            value = json.loads(
                path.read_text(encoding="utf-8"),
                object_pairs_hook=_reject_duplicate_keys,
                parse_constant=_reject_json_constant,
            )
        except (OSError, json.JSONDecodeError) as exc:
            raise ArtifactRejected("promotion receipt is not valid UTF-8 JSON") from exc
        if not isinstance(value, dict):
            raise ArtifactRejected("promotion receipt must be a JSON object")
        return value

    def register(self, artifact: ModelArtifact) -> Path:
        artifact.verify()
        artifact_id = require_identifier(artifact.manifest.artifact_id, "artifact_id")
        target = self.artifacts_dir / f"{artifact_id}.json"
        if target.exists():
            raise ImmutableRecordConflict("artifact ID is immutable and already exists")
        encoded = _canonical_bytes(artifact.to_dict())
        if len(encoded) > MAX_ARTIFACT_BYTES:
            raise ArtifactRejected("artifact exceeds the safe file-size bound")
        temporary = self.artifacts_dir / f".{artifact_id}.{secrets.token_hex(8)}.tmp"
        descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            os.write(descriptor, encoded)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        try:
            # A hard link publishes the fully fsynced inode atomically and fails
            # instead of replacing an immutable artifact that won a race.
            os.link(temporary, target)
        except FileExistsError as exc:
            raise ImmutableRecordConflict("artifact ID won a concurrent registration race") from exc
        finally:
            temporary.unlink(missing_ok=True)
        try:
            target.chmod(stat.S_IRUSR | stat.S_IRGRP)
        except OSError:
            # Hash verification remains authoritative on filesystems without
            # useful POSIX mode semantics (notably Windows).
            pass
        self._append_event(
            {
                "event_type": "artifact_registered",
                "artifact_id": artifact_id,
                "artifact_sha256": artifact.manifest.artifact_sha256,
                "state": LifecycleState.DRAFT.value,
                "occurred_at_utc": require_utc(self._now(), "occurred_at_utc"),
                "reason_codes": ["IMMUTABLE_ARTIFACT_REGISTERED"],
            }
        )
        return target

    def load(self, artifact_id: str) -> ModelArtifact:
        artifact_id = require_identifier(artifact_id, "artifact_id")
        path = self.artifacts_dir / f"{artifact_id}.json"
        if path.suffix != ".json" or path.is_symlink():
            raise ArtifactRejected("only direct non-symlink JSON artifacts may be loaded")
        try:
            size = path.stat().st_size
        except FileNotFoundError as exc:
            raise ArtifactRejected("artifact does not exist") from exc
        if not 1 <= size <= MAX_ARTIFACT_BYTES:
            raise ArtifactRejected("artifact file size is invalid")
        try:
            document = json.loads(
                path.read_text(encoding="utf-8"),
                object_pairs_hook=_reject_duplicate_keys,
                parse_constant=_reject_json_constant,
            )
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ArtifactRejected("artifact is not valid UTF-8 JSON") from exc
        artifact = self._artifact_from_document(document)
        if artifact.manifest.artifact_id != artifact_id:
            raise ArtifactRejected("artifact path and manifest ID differ")
        artifact.verify()
        return artifact

    @staticmethod
    def _artifact_from_document(document: object) -> ModelArtifact:
        if not isinstance(document, dict) or set(document) != {"manifest", "payload"}:
            raise ArtifactRejected("artifact envelope schema is invalid")
        manifest_raw = document["manifest"]
        payload_raw = document["payload"]
        if not isinstance(manifest_raw, dict) or not isinstance(payload_raw, dict):
            raise ArtifactRejected("artifact manifest/payload must be objects")
        expected_manifest_keys = set(ModelManifest.__dataclass_fields__)
        if set(manifest_raw) != expected_manifest_keys:
            raise ArtifactRejected("manifest keys do not match the exact registry schema")
        if set(payload_raw) != {"model_family", "parameters"}:
            raise ArtifactRejected("payload keys do not match the exact registry schema")
        parsed = dict(manifest_raw)
        for name in ("training_window",):
            value = parsed[name]
            if not isinstance(value, list) or len(value) != 2:
                raise ArtifactRejected(f"{name} is invalid")
            parsed[name] = tuple(datetime.fromisoformat(item) for item in value)
        windows = parsed["validation_windows"]
        if not isinstance(windows, list):
            raise ArtifactRejected("validation_windows is invalid")
        parsed["validation_windows"] = tuple(
            tuple(datetime.fromisoformat(item) for item in window) for window in windows
        )
        parsed["created_at_utc"] = datetime.fromisoformat(str(parsed["created_at_utc"]))
        for name in (
            "feature_schema",
            "random_seeds",
            "cost_scenarios",
            "known_limitations",
            "shadow_run_ids",
            "canary_run_ids",
        ):
            parsed[name] = tuple(parsed[name])
        manifest = ModelManifest(**parsed)
        payload = SafeModelPayload(
            model_family=str(payload_raw["model_family"]),
            parameters=payload_raw["parameters"],
        )
        return ModelArtifact(manifest, payload)

    def current_state(self, artifact_id: str) -> LifecycleState:
        artifact = self.load(artifact_id)
        state = artifact.manifest.lifecycle_state
        for event in self.events():
            if event.get("artifact_id") == artifact_id and event.get("event_type") in {
                "lifecycle_transition",
                "artifact_quarantined",
                "artifact_rolled_back",
                "artifact_retired",
                "artifact_rejected",
                "frozen_champion_restored",
            }:
                state = LifecycleState(str(event["state"]))
        return state

    def advance_lifecycle(
        self,
        artifact_id: str,
        *,
        target: LifecycleState,
        evidence_receipt_id: str,
        lease: PromotionLease,
        activation_snapshot_receipt_id: str | None = None,
        reason_codes: Sequence[str] = (),
    ) -> GateEvaluation:
        self._prepare_mutation(lease)
        artifact = self.load(artifact_id)
        current = self.current_state(artifact_id)
        target = LifecycleState(target)
        if target in TERMINAL_STATES:
            raise PromotionRejected(
                "terminal states require set_terminal_state so an active pointer "
                "moves to NO_TRADE first"
            )
        receipt = self.load_promotion_evidence(evidence_receipt_id)
        if (
            receipt.artifact_id != artifact_id
            or receipt.artifact_sha256 != artifact.manifest.artifact_sha256
            or receipt.current_state is not current
            or receipt.target_state is not target
        ):
            raise PromotionRejected("promotion evidence receipt binding mismatch")
        now = require_utc(self._now(), "now_utc")
        if not receipt.created_at_utc <= now <= receipt.expires_at_utc:
            raise PromotionRejected("promotion evidence receipt is stale or future-dated")
        authority_verification = self._verify_authoritative_promotion_evidence(
            receipt, artifact, now_utc=now
        )
        if not any(
            event.get("event_type") == "promotion_evidence_registered"
            and event.get("receipt_id") == receipt.receipt_id
            and event.get("receipt_sha256") == receipt.receipt_sha256
            and event.get("evidence_authority_id") == authority_verification.authority_id
            and event.get("authority_report_sha256")
            == authority_verification.report_sha256
            for event in self.events()
        ):
            raise PromotionRejected(
                "promotion evidence was not authoritatively registered before transition"
            )
        evidence = receipt.derived_evidence()
        activation: ActivationSnapshotReceipt | None = None
        activation_verification: EvidenceAuthorityVerification | None = None
        if target in {LifecycleState.PAPER_CANARY, LifecycleState.PAPER_CHAMPION}:
            if activation_snapshot_receipt_id is None:
                raise PromotionRejected("fresh authoritative activation snapshot is required")
            activation = self.load_activation_snapshot(activation_snapshot_receipt_id)
            activation.validate_for_activation(artifact, target, now)
            activation_verification = self._verify_authoritative_activation_snapshot(
                activation, artifact, now_utc=now
            )
            if not any(
                event.get("event_type") == "activation_snapshot_registered"
                and event.get("receipt_id") == activation.receipt_id
                and event.get("receipt_sha256") == activation.receipt_sha256
                and event.get("evidence_authority_id")
                == activation_verification.authority_id
                and event.get("authoritative_report_sha256")
                == activation_verification.report_sha256
                for event in self.events()
            ):
                raise PromotionRejected(
                    "activation snapshot was not authoritatively registered before transition"
                )
            # Account/preflight truth is authoritative only from the fresh
            # activation snapshot, never from qualitative receipt booleans.
            evidence = replace(
                evidence,
                paper_account_dedicated=activation.account_dedicated,
                paper_account_flat=activation.account_flat,
                paper_account_owner_safe=activation.account_owner_safe,
                safety_preflight_passed=activation.safety_preflight_passed,
                exclusive_canary_window=activation.exclusive_canary,
            )
        evaluation = evaluate_transition(current, target, evidence, policy=self.policy)
        if not evaluation.passed:
            raise PromotionRejected(
                "promotion gates failed: " + ",".join(evaluation.failed_reason_codes)
            )
        event = {
            "event_type": "lifecycle_transition",
            "artifact_id": artifact_id,
            "artifact_sha256": artifact.manifest.artifact_sha256,
            "evidence_receipt_id": receipt.receipt_id,
            "evidence_receipt_sha256": receipt.receipt_sha256,
            "evidence_authority_id": authority_verification.authority_id,
            "authority_report_sha256": authority_verification.report_sha256,
            "activation_snapshot_receipt_id": (
                None if activation is None else activation.receipt_id
            ),
            "activation_snapshot_receipt_sha256": (
                None if activation is None else activation.receipt_sha256
            ),
            "activation_evidence_authority_id": (
                None
                if activation_verification is None
                else activation_verification.authority_id
            ),
            "activation_authoritative_report_sha256": (
                None
                if activation_verification is None
                else activation_verification.report_sha256
            ),
            "from_state": current.value,
            "state": target.value,
            "occurred_at_utc": require_utc(self._now(), "occurred_at_utc"),
            "reason_codes": list(reason_codes) or ["ALL_PROMOTION_GATES_PASSED"],
            "failed_gate_reason_codes": [],
        }
        with self._lock:
            # Recheck after taking the in-process lock; the external lease is
            # the cross-process authority.
            lease.verify()
            if self.current_state(artifact_id) is not current:
                raise PromotionRejected("artifact state changed during promotion")
            receipt.verify()
            if activation is not None:
                activation.verify()
            if target in {LifecycleState.PAPER_CANARY, LifecycleState.PAPER_CHAMPION}:
                prior_pointer = self.active_pointer()
                next_pointer = ActiveModelPointer(
                    artifact_id=artifact_id,
                    artifact_sha256=artifact.manifest.artifact_sha256,
                    lifecycle_state=target.value,
                    updated_at_utc=require_utc(self._now(), "updated_at_utc"),
                    reason_code="PAPER_ACTIVATION_GATES_PASSED",
                )
                self._commit_pointer_transaction(
                    operation="paper_activation",
                    prior_pointer=prior_pointer,
                    next_pointer=next_pointer,
                    audit_event=event,
                    lease=lease,
                )
            else:
                self._append_event(event)
        return evaluation

    def set_terminal_state(
        self,
        artifact_id: str,
        *,
        target: LifecycleState,
        reason_code: str,
        lease: PromotionLease,
    ) -> None:
        self._prepare_emergency_no_trade(lease)
        target = LifecycleState(target)
        if target not in TERMINAL_STATES:
            raise ValueError("set_terminal_state requires a side/terminal state")
        require_identifier(reason_code, "reason_code")
        artifact = self.load(artifact_id)
        active = self.active_pointer()
        event_type = {
            LifecycleState.QUARANTINED: "artifact_quarantined",
            LifecycleState.ROLLED_BACK: "artifact_rolled_back",
            LifecycleState.RETIRED: "artifact_retired",
            LifecycleState.REJECTED: "artifact_rejected",
        }[target]
        event = {
            "event_type": event_type,
            "artifact_id": artifact_id,
            "artifact_sha256": artifact.manifest.artifact_sha256,
            "state": target.value,
            "occurred_at_utc": require_utc(self._now(), "occurred_at_utc"),
            "reason_codes": [reason_code],
        }
        if active.artifact_id == artifact_id:
            # Safety invariant: pointer moves to NO_TRADE before any attempt to
            # record or restore a previous champion.
            pointer = ActiveModelPointer(
                artifact_id=NO_TRADE,
                artifact_sha256=None,
                lifecycle_state=NO_TRADE,
                updated_at_utc=require_utc(self._now(), "updated_at_utc"),
                reason_code=reason_code,
            )
            self._commit_pointer_transaction(
                operation="terminal_no_trade",
                prior_pointer=active,
                next_pointer=pointer,
                audit_event=event,
                lease=lease,
            )
        else:
            self._append_event(event)

    def rollback_to_no_trade(
        self, *, reason_code: str, lease: PromotionLease
    ) -> ActiveModelPointer:
        """Atomically select NO_TRADE first; never jump to a prior champion."""

        self._prepare_emergency_no_trade(lease)
        require_identifier(reason_code, "reason_code")
        prior = self.active_pointer()
        pointer = ActiveModelPointer(
            artifact_id=NO_TRADE,
            artifact_sha256=None,
            lifecycle_state=NO_TRADE,
            updated_at_utc=require_utc(self._now(), "updated_at_utc"),
            reason_code=reason_code,
        )
        event = {
            "event_type": "no_trade_selected",
            "artifact_id": prior.artifact_id,
            "prior_artifact_sha256": prior.artifact_sha256,
            "state": LifecycleState.ROLLED_BACK.value,
            "occurred_at_utc": pointer.updated_at_utc,
            "reason_codes": [reason_code],
        }
        self._commit_pointer_transaction(
            operation="rollback_to_no_trade",
            prior_pointer=prior,
            next_pointer=pointer,
            audit_event=event,
            lease=lease,
        )
        return pointer

    def restore_frozen_champion(
        self,
        artifact_id: str,
        *,
        evidence: RestoreEvidence,
        activation_snapshot_receipt_id: str,
        lease: PromotionLease,
    ) -> ActiveModelPointer:
        self._prepare_mutation(lease)
        prior_pointer = self.active_pointer()
        if prior_pointer.artifact_id != NO_TRADE:
            raise PromotionRejected("recovery must begin from an atomic NO_TRADE state")
        if not evidence.passed:
            raise PromotionRejected("frozen champion failed current recovery gates")
        artifact = self.load(artifact_id)
        activation = self.load_activation_snapshot(activation_snapshot_receipt_id)
        now = require_utc(self._now(), "now_utc")
        activation.validate_for_activation(
            artifact, LifecycleState.PAPER_CHAMPION, now
        )
        activation_verification = self._verify_authoritative_activation_snapshot(
            activation, artifact, now_utc=now
        )
        if not any(
            event.get("event_type") == "activation_snapshot_registered"
            and event.get("receipt_id") == activation.receipt_id
            and event.get("receipt_sha256") == activation.receipt_sha256
            and event.get("evidence_authority_id")
            == activation_verification.authority_id
            and event.get("authoritative_report_sha256")
            == activation_verification.report_sha256
            for event in self.events()
        ):
            raise PromotionRejected(
                "recovery activation snapshot was not authoritatively registered"
            )
        restore_verification = self._verify_authoritative_restore_evidence(
            artifact, evidence, activation, now_utc=now
        )
        historical_states = {
            str(event.get("state"))
            for event in self.events()
            if event.get("artifact_id") == artifact_id
        }
        if LifecycleState.PAPER_CHAMPION.value not in historical_states:
            raise PromotionRejected("artifact has no frozen paper-champion history")
        pointer = ActiveModelPointer(
            artifact_id=artifact_id,
            artifact_sha256=artifact.manifest.artifact_sha256,
            lifecycle_state=LifecycleState.PAPER_CHAMPION.value,
            updated_at_utc=require_utc(self._now(), "updated_at_utc"),
            reason_code="FROZEN_CHAMPION_RECOVERY_GATES_PASSED",
        )
        event = {
            "event_type": "frozen_champion_restored",
            "artifact_id": artifact_id,
            "artifact_sha256": artifact.manifest.artifact_sha256,
            "activation_snapshot_receipt_id": activation.receipt_id,
            "activation_snapshot_receipt_sha256": activation.receipt_sha256,
            "activation_evidence_authority_id": activation_verification.authority_id,
            "activation_authoritative_report_sha256": (
                activation_verification.report_sha256
            ),
            "restore_evidence_authority_id": restore_verification.authority_id,
            "restore_authority_report_sha256": restore_verification.report_sha256,
            "restore_evidence": {
                "current_data_health_passed": evidence.current_data_health_passed,
                "current_lineage_passed": evidence.current_lineage_passed,
                "current_safety_passed": evidence.current_safety_passed,
                "cooldown_passed": evidence.cooldown_passed,
                "risk_not_increased": evidence.risk_not_increased,
            },
            "state": LifecycleState.PAPER_CHAMPION.value,
            "occurred_at_utc": pointer.updated_at_utc,
            "reason_codes": [pointer.reason_code],
        }
        self._commit_pointer_transaction(
            operation="frozen_champion_restore",
            prior_pointer=prior_pointer,
            next_pointer=pointer,
            audit_event=event,
            lease=lease,
        )
        return pointer

    @staticmethod
    def _transaction_write_order(operation: str) -> str:
        orders = {
            "paper_activation": "event_then_pointer",
            "rollback_to_no_trade": "pointer_then_event",
            "terminal_no_trade": "pointer_then_event",
            "frozen_champion_restore": "pointer_then_event",
        }
        try:
            return orders[operation]
        except KeyError as exc:
            raise ValueError("unsupported pointer transaction operation") from exc

    def _build_pointer_transaction(
        self,
        *,
        operation: str,
        prior_pointer: ActiveModelPointer,
        next_pointer: ActiveModelPointer,
        audit_event: Mapping[str, object],
    ) -> dict[str, object]:
        write_order = self._transaction_write_order(operation)
        event_document = _json_document(dict(audit_event))
        if not isinstance(event_document, dict):
            raise ArtifactRejected("pointer transaction audit event is invalid")
        if "schema_version" in event_document or "registry_transaction_id" in event_document:
            raise ArtifactRejected("pointer transaction audit event contains reserved keys")
        id_material = {
            "schema_version": POINTER_TRANSACTION_SCHEMA_VERSION,
            "operation": operation,
            "write_order": write_order,
            "prior_pointer": self._pointer_document(prior_pointer),
            "next_pointer": self._pointer_document(next_pointer),
            "audit_event": event_document,
        }
        transaction_id = "registry_txn_" + _sha256_bytes(
            _canonical_bytes(id_material)
        )
        return {
            **id_material,
            "transaction_id": transaction_id,
            "audit_event": {
                **event_document,
                "registry_transaction_id": transaction_id,
            },
        }

    def _validate_pointer_transaction(
        self, raw: object
    ) -> dict[str, object]:
        expected_keys = {
            "schema_version",
            "transaction_id",
            "operation",
            "write_order",
            "prior_pointer",
            "next_pointer",
            "audit_event",
        }
        if not isinstance(raw, dict) or set(raw) != expected_keys:
            raise ArtifactRejected("pending pointer transaction schema is invalid")
        if raw["schema_version"] != POINTER_TRANSACTION_SCHEMA_VERSION:
            raise ArtifactRejected("pending pointer transaction version is invalid")
        operation = str(raw["operation"])
        write_order = self._transaction_write_order(operation)
        if raw["write_order"] != write_order:
            raise ArtifactRejected("pending pointer transaction order is invalid")
        prior_raw = raw["prior_pointer"]
        next_raw = raw["next_pointer"]
        prior = self._parse_pointer_document(
            prior_raw, enforce_lifecycle_consistency=False
        )
        next_pointer = self._parse_pointer_document(
            next_raw, enforce_lifecycle_consistency=False
        )
        if self._pointer_document(prior) != prior_raw:
            raise ArtifactRejected("pending prior pointer is not canonical")
        if self._pointer_document(next_pointer) != next_raw:
            raise ArtifactRejected("pending next pointer is not canonical")
        event = raw["audit_event"]
        if not isinstance(event, dict):
            raise ArtifactRejected("pending pointer audit event is invalid")
        transaction_id = require_identifier(
            str(raw["transaction_id"]), "registry_transaction_id"
        )
        if event.get("registry_transaction_id") != transaction_id:
            raise ArtifactRejected("pending pointer audit transaction binding is invalid")
        event_without_id = dict(event)
        event_without_id.pop("registry_transaction_id")
        id_material = {
            "schema_version": POINTER_TRANSACTION_SCHEMA_VERSION,
            "operation": operation,
            "write_order": write_order,
            "prior_pointer": prior_raw,
            "next_pointer": next_raw,
            "audit_event": event_without_id,
        }
        expected_id = "registry_txn_" + _sha256_bytes(
            _canonical_bytes(id_material)
        )
        if not secrets.compare_digest(transaction_id, expected_id):
            raise ArtifactRejected("pending pointer transaction hash is invalid")

        event_type = event.get("event_type")
        if operation == "paper_activation":
            if (
                event_type != "lifecycle_transition"
                or next_pointer.artifact_id == NO_TRADE
                or next_pointer.lifecycle_state
                not in {
                    LifecycleState.PAPER_CANARY.value,
                    LifecycleState.PAPER_CHAMPION.value,
                }
                or event.get("artifact_id") != next_pointer.artifact_id
                or event.get("artifact_sha256") != next_pointer.artifact_sha256
                or event.get("state") != next_pointer.lifecycle_state
            ):
                raise ArtifactRejected("pending paper activation binding is invalid")
        elif operation == "rollback_to_no_trade":
            if event_type != "no_trade_selected" or next_pointer.artifact_id != NO_TRADE:
                raise ArtifactRejected("pending rollback binding is invalid")
        elif operation == "terminal_no_trade":
            if (
                event_type
                not in {
                    "artifact_quarantined",
                    "artifact_rolled_back",
                    "artifact_retired",
                    "artifact_rejected",
                }
                or next_pointer.artifact_id != NO_TRADE
            ):
                raise ArtifactRejected("pending terminal transition binding is invalid")
        elif operation == "frozen_champion_restore":
            if (
                event_type != "frozen_champion_restored"
                or next_pointer.lifecycle_state
                != LifecycleState.PAPER_CHAMPION.value
                or event.get("artifact_id") != next_pointer.artifact_id
                or event.get("artifact_sha256") != next_pointer.artifact_sha256
            ):
                raise ArtifactRejected("pending frozen restore binding is invalid")
        return raw

    def _load_pointer_transaction(self) -> dict[str, object]:
        path = self.pointer_transaction_path
        if path.is_symlink():
            raise ArtifactRejected("pending pointer transaction cannot be a symlink")
        try:
            if not 1 <= path.stat().st_size <= MAX_ARTIFACT_BYTES:
                raise ArtifactRejected("pending pointer transaction size is invalid")
            raw = json.loads(
                path.read_text(encoding="utf-8"),
                object_pairs_hook=_reject_duplicate_keys,
                parse_constant=_reject_json_constant,
            )
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ArtifactRejected("pending pointer transaction is invalid") from exc
        return self._validate_pointer_transaction(raw)

    def _publish_pointer_transaction(self, transaction: Mapping[str, object]) -> None:
        encoded = _canonical_bytes(transaction)
        if not 1 <= len(encoded) <= MAX_ARTIFACT_BYTES:
            raise ArtifactRejected("pending pointer transaction size is invalid")
        if self.pointer_transaction_path.exists():
            existing = self._load_pointer_transaction()
            if existing == transaction:
                return
            raise PromotionLeaseError(
                "another pending pointer transaction requires recovery"
            )
        temporary = self.root / f".pointer-transaction.{secrets.token_hex(8)}.tmp"
        descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            _write_all(descriptor, encoded)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        try:
            os.replace(temporary, self.pointer_transaction_path)
            _fsync_directory(self.root)
        finally:
            temporary.unlink(missing_ok=True)

    def _pointer_transaction_event_present(
        self, transaction: Mapping[str, object]
    ) -> bool:
        transaction_id = str(transaction["transaction_id"])
        audit_event = transaction["audit_event"]
        assert isinstance(audit_event, dict)
        expected_event = {
            "schema_version": REGISTRY_SCHEMA_VERSION,
            **audit_event,
        }
        matches = tuple(
            event
            for event in self.events()
            if event.get("registry_transaction_id") == transaction_id
        )
        if len(matches) > 1 or (matches and matches[0] != expected_event):
            raise ArtifactRejected(
                "pointer transaction audit event is duplicated or inconsistent"
            )
        return bool(matches)

    @staticmethod
    def _transaction_occurred_at(event: Mapping[str, object]) -> datetime:
        try:
            return require_utc(
                datetime.fromisoformat(str(event["occurred_at_utc"])),
                "occurred_at_utc",
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ArtifactRejected(
                "pending pointer transaction time is invalid"
            ) from exc

    def _verify_pending_paper_activation(
        self, transaction: Mapping[str, object]
    ) -> None:
        event = transaction["audit_event"]
        assert isinstance(event, dict)
        occurred_at = self._transaction_occurred_at(event)
        artifact_id = require_identifier(str(event["artifact_id"]), "artifact_id")
        artifact = self.load(artifact_id)
        receipt = self.load_promotion_evidence(str(event["evidence_receipt_id"]))
        activation = self.load_activation_snapshot(
            str(event["activation_snapshot_receipt_id"])
        )
        try:
            target = LifecycleState(str(event["state"]))
            current = LifecycleState(str(event["from_state"]))
        except (KeyError, ValueError) as exc:
            raise ArtifactRejected(
                "pending paper activation lifecycle binding is invalid"
            ) from exc
        if target not in {
            LifecycleState.PAPER_CANARY,
            LifecycleState.PAPER_CHAMPION,
        }:
            raise ArtifactRejected("pending paper activation target is invalid")
        if (
            receipt.artifact_id != artifact_id
            or receipt.artifact_sha256 != artifact.manifest.artifact_sha256
            or receipt.current_state is not current
            or receipt.target_state is not target
            or event.get("evidence_receipt_sha256") != receipt.receipt_sha256
            or activation.artifact_id != artifact_id
            or activation.artifact_sha256 != artifact.manifest.artifact_sha256
            or activation.target_state is not target
            or event.get("activation_snapshot_receipt_sha256")
            != activation.receipt_sha256
            or not receipt.created_at_utc <= occurred_at <= receipt.expires_at_utc
        ):
            raise ArtifactRejected("pending paper activation receipt binding is invalid")
        activation.validate_for_activation(artifact, target, occurred_at)
        promotion_verification = self._verify_authoritative_promotion_evidence(
            receipt, artifact, now_utc=occurred_at
        )
        activation_verification = self._verify_authoritative_activation_snapshot(
            activation, artifact, now_utc=occurred_at
        )
        if (
            event.get("evidence_authority_id")
            != promotion_verification.authority_id
            or event.get("authority_report_sha256")
            != promotion_verification.report_sha256
            or event.get("activation_evidence_authority_id")
            != activation_verification.authority_id
            or event.get("activation_authoritative_report_sha256")
            != activation_verification.report_sha256
        ):
            raise ArtifactRejected("pending paper activation authority binding is invalid")
        durable_events = self.events()
        if not any(
            item.get("event_type") == "promotion_evidence_registered"
            and item.get("receipt_id") == receipt.receipt_id
            and item.get("receipt_sha256") == receipt.receipt_sha256
            and item.get("evidence_authority_id")
            == promotion_verification.authority_id
            and item.get("authority_report_sha256")
            == promotion_verification.report_sha256
            for item in durable_events
        ):
            raise ArtifactRejected(
                "pending paper activation evidence was not authoritatively registered"
            )
        if not any(
            item.get("event_type") == "activation_snapshot_registered"
            and item.get("receipt_id") == activation.receipt_id
            and item.get("receipt_sha256") == activation.receipt_sha256
            and item.get("evidence_authority_id")
            == activation_verification.authority_id
            and item.get("authoritative_report_sha256")
            == activation_verification.report_sha256
            for item in durable_events
        ):
            raise ArtifactRejected(
                "pending paper activation snapshot was not authoritatively registered"
            )
        evidence = replace(
            receipt.derived_evidence(),
            paper_account_dedicated=activation.account_dedicated,
            paper_account_flat=activation.account_flat,
            paper_account_owner_safe=activation.account_owner_safe,
            safety_preflight_passed=activation.safety_preflight_passed,
            exclusive_canary_window=activation.exclusive_canary,
        )
        if not evaluate_transition(current, target, evidence, policy=self.policy).passed:
            raise PromotionRejected(
                "pending paper activation no longer satisfies promotion gates"
            )

    def _verify_pending_frozen_restore(
        self, transaction: Mapping[str, object]
    ) -> None:
        event = transaction["audit_event"]
        assert isinstance(event, dict)
        occurred_at = self._transaction_occurred_at(event)
        artifact_id = require_identifier(str(event["artifact_id"]), "artifact_id")
        artifact = self.load(artifact_id)
        activation = self.load_activation_snapshot(
            str(event["activation_snapshot_receipt_id"])
        )
        if (
            event.get("artifact_sha256") != artifact.manifest.artifact_sha256
            or activation.artifact_id != artifact_id
            or activation.artifact_sha256 != artifact.manifest.artifact_sha256
            or activation.target_state is not LifecycleState.PAPER_CHAMPION
            or event.get("activation_snapshot_receipt_sha256")
            != activation.receipt_sha256
        ):
            raise ArtifactRejected("pending frozen restore receipt binding is invalid")
        activation.validate_for_activation(
            artifact, LifecycleState.PAPER_CHAMPION, occurred_at
        )
        activation_verification = self._verify_authoritative_activation_snapshot(
            activation, artifact, now_utc=occurred_at
        )
        restore_raw = event.get("restore_evidence")
        restore_keys = {
            "current_data_health_passed",
            "current_lineage_passed",
            "current_safety_passed",
            "cooldown_passed",
            "risk_not_increased",
        }
        if (
            not isinstance(restore_raw, dict)
            or set(restore_raw) != restore_keys
            or not all(isinstance(value, bool) for value in restore_raw.values())
        ):
            raise ArtifactRejected("pending frozen restore evidence is invalid")
        restore_evidence = RestoreEvidence(**restore_raw)
        if not restore_evidence.passed:
            raise PromotionRejected("pending frozen restore evidence no longer passes")
        restore_verification = self._verify_authoritative_restore_evidence(
            artifact,
            restore_evidence,
            activation,
            now_utc=occurred_at,
        )
        if (
            event.get("activation_evidence_authority_id")
            != activation_verification.authority_id
            or event.get("activation_authoritative_report_sha256")
            != activation_verification.report_sha256
            or event.get("restore_evidence_authority_id")
            != restore_verification.authority_id
            or event.get("restore_authority_report_sha256")
            != restore_verification.report_sha256
        ):
            raise ArtifactRejected("pending frozen restore authority binding is invalid")
        durable_events = self.events()
        if not any(
            item.get("event_type") == "activation_snapshot_registered"
            and item.get("receipt_id") == activation.receipt_id
            and item.get("receipt_sha256") == activation.receipt_sha256
            and item.get("evidence_authority_id")
            == activation_verification.authority_id
            and item.get("authoritative_report_sha256")
            == activation_verification.report_sha256
            for item in durable_events
        ):
            raise ArtifactRejected(
                "pending frozen restore snapshot was not authoritatively registered"
            )
        if not any(
            item.get("artifact_id") == artifact_id
            and item.get("state") == LifecycleState.PAPER_CHAMPION.value
            for item in durable_events
        ):
            raise ArtifactRejected(
                "pending frozen restore has no paper-champion history"
            )

    def _verify_pointer_transaction_authority(
        self, transaction: Mapping[str, object]
    ) -> None:
        operation = transaction["operation"]
        if operation == "paper_activation":
            self._verify_pending_paper_activation(transaction)
        elif operation == "frozen_champion_restore":
            self._verify_pending_frozen_restore(transaction)

    def _clear_pointer_transaction(self, transaction_id: str) -> None:
        current = self._load_pointer_transaction()
        if current["transaction_id"] != transaction_id:
            raise PromotionLeaseError("pending pointer transaction ownership changed")
        self.pointer_transaction_path.unlink()
        _fsync_directory(self.root)

    def _abort_pointer_transaction_to_no_trade(
        self,
        lease: PromotionLease,
        *,
        reason_code: str,
    ) -> None:
        """Fail an unverifiable forward intent closed without blocking rollback."""

        lease.verify()
        reason_code = require_identifier(reason_code, "reason_code")
        transaction = self._load_pointer_transaction()
        transaction_id = str(transaction["transaction_id"])
        operation = str(transaction["operation"])
        if operation not in {"paper_activation", "frozen_champion_restore"}:
            raise PromotionRejected(
                "only an unverifiable forward pointer transaction may be aborted"
            )
        prior_raw = transaction["prior_pointer"]
        next_raw = transaction["next_pointer"]
        assert isinstance(prior_raw, dict)
        assert isinstance(next_raw, dict)
        current_pointer = self._read_pointer_file(
            enforce_lifecycle_consistency=False
        )
        current_raw = self._pointer_document(current_pointer)
        already_aborted = (
            current_pointer.artifact_id == NO_TRADE
            and current_pointer.reason_code == reason_code
        )
        if current_raw not in (prior_raw, next_raw) and not already_aborted:
            raise ArtifactRejected(
                "unverifiable forward transaction conflicts with the durable pointer"
            )
        aborted_pointer = ActiveModelPointer(
            artifact_id=NO_TRADE,
            artifact_sha256=None,
            lifecycle_state=NO_TRADE,
            updated_at_utc=require_utc(self._now(), "updated_at_utc"),
            reason_code=reason_code,
        )
        if not already_aborted:
            self._write_pointer(aborted_pointer, lease)
        abort_matches = tuple(
            event
            for event in self.events()
            if event.get("aborted_registry_transaction_id") == transaction_id
        )
        if len(abort_matches) > 1:
            raise ArtifactRejected("forward transaction abort audit is duplicated")
        if abort_matches:
            existing = abort_matches[0]
            if (
                existing.get("event_type")
                != "pointer_transaction_aborted_to_no_trade"
                or existing.get("intended_operation") != operation
                or existing.get("reason_codes") != [reason_code]
            ):
                raise ArtifactRejected("forward transaction abort audit is inconsistent")
        else:
            intended_pointer = self._parse_pointer_document(
                next_raw, enforce_lifecycle_consistency=False
            )
            self._append_event(
                {
                    "event_type": "pointer_transaction_aborted_to_no_trade",
                    "aborted_registry_transaction_id": transaction_id,
                    "intended_operation": operation,
                    "artifact_id": intended_pointer.artifact_id,
                    "artifact_sha256": intended_pointer.artifact_sha256,
                    "intended_state": intended_pointer.lifecycle_state,
                    "state": LifecycleState.ROLLED_BACK.value,
                    "occurred_at_utc": require_utc(
                        self._now(), "occurred_at_utc"
                    ),
                    "reason_codes": [reason_code],
                }
            )
        durable_pointer = self._read_pointer_file(
            enforce_lifecycle_consistency=False
        )
        if durable_pointer.artifact_id != NO_TRADE:
            raise ArtifactRejected("forward transaction abort did not select NO_TRADE")
        lease.verify()
        self._clear_pointer_transaction(transaction_id)

    def _recover_pointer_transaction(
        self, lease: PromotionLease
    ) -> str | None:
        if not self.pointer_transaction_path.exists():
            return None
        lease.verify()
        transaction = self._load_pointer_transaction()
        self._verify_pointer_transaction_authority(transaction)
        prior_raw = transaction["prior_pointer"]
        next_raw = transaction["next_pointer"]
        assert isinstance(prior_raw, dict)
        assert isinstance(next_raw, dict)
        current_pointer = self._read_pointer_file(
            enforce_lifecycle_consistency=False
        )
        current_raw = self._pointer_document(current_pointer)
        if current_raw not in (prior_raw, next_raw):
            raise ArtifactRejected(
                "pending pointer transaction conflicts with the durable pointer"
            )
        event_present = self._pointer_transaction_event_present(transaction)
        next_pointer = self._parse_pointer_document(
            next_raw, enforce_lifecycle_consistency=False
        )
        audit_event = transaction["audit_event"]
        assert isinstance(audit_event, dict)

        def ensure_pointer() -> None:
            nonlocal current_raw
            if current_raw != next_raw:
                lease.verify()
                self._write_pointer(next_pointer, lease)
                current_raw = next_raw

        def ensure_event() -> None:
            nonlocal event_present
            if not event_present:
                lease.verify()
                self._append_event(audit_event)
                event_present = True

        if transaction["write_order"] == "event_then_pointer":
            ensure_event()
            ensure_pointer()
        else:
            ensure_pointer()
            ensure_event()

        durable_pointer = self._pointer_document(
            self._read_pointer_file(enforce_lifecycle_consistency=False)
        )
        if durable_pointer != next_raw or not self._pointer_transaction_event_present(
            transaction
        ):
            raise ArtifactRejected("pointer transaction recovery did not become durable")
        lease.verify()
        transaction_id = str(transaction["transaction_id"])
        self._clear_pointer_transaction(transaction_id)
        return transaction_id

    def _commit_pointer_transaction(
        self,
        *,
        operation: str,
        prior_pointer: ActiveModelPointer,
        next_pointer: ActiveModelPointer,
        audit_event: Mapping[str, object],
        lease: PromotionLease,
    ) -> None:
        lease.verify()
        self._recover_pointer_transaction(lease)
        durable_prior = self._pointer_document(
            self._read_pointer_file(enforce_lifecycle_consistency=True)
        )
        if durable_prior != self._pointer_document(prior_pointer):
            raise PromotionRejected("active pointer changed before durable transaction")
        transaction = self._build_pointer_transaction(
            operation=operation,
            prior_pointer=prior_pointer,
            next_pointer=next_pointer,
            audit_event=audit_event,
        )
        self._publish_pointer_transaction(transaction)
        self._recover_pointer_transaction(lease)

    @staticmethod
    def _pointer_document(pointer: ActiveModelPointer) -> dict[str, object]:
        return {
            "artifact_id": pointer.artifact_id,
            "artifact_sha256": pointer.artifact_sha256,
            "lifecycle_state": pointer.lifecycle_state,
            "updated_at_utc": require_utc(
                pointer.updated_at_utc, "updated_at_utc"
            ).isoformat(),
            "reason_code": require_identifier(pointer.reason_code, "reason_code"),
        }

    def _parse_pointer_document(
        self,
        raw: object,
        *,
        enforce_lifecycle_consistency: bool,
    ) -> ActiveModelPointer:
        expected = {
            "artifact_id",
            "artifact_sha256",
            "lifecycle_state",
            "updated_at_utc",
            "reason_code",
        }
        if not isinstance(raw, dict) or set(raw) != expected:
            raise ArtifactRejected("active pointer schema is invalid")
        try:
            pointer = ActiveModelPointer(
                artifact_id=require_identifier(str(raw["artifact_id"]), "artifact_id"),
                artifact_sha256=(
                    None
                    if raw["artifact_sha256"] is None
                    else _require_sha256(
                        str(raw["artifact_sha256"]), "artifact_sha256"
                    )
                ),
                lifecycle_state=str(raw["lifecycle_state"]),
                updated_at_utc=require_utc(
                    datetime.fromisoformat(str(raw["updated_at_utc"])),
                    "updated_at_utc",
                ),
                reason_code=require_identifier(str(raw["reason_code"]), "reason_code"),
            )
        except (TypeError, ValueError) as exc:
            raise ArtifactRejected("active pointer fields are invalid") from exc
        if pointer.artifact_id == NO_TRADE:
            if pointer.artifact_sha256 is not None or pointer.lifecycle_state != NO_TRADE:
                raise ArtifactRejected("NO_TRADE pointer contains artifact authority")
            return pointer
        artifact = self.load(pointer.artifact_id)
        if pointer.artifact_sha256 != artifact.manifest.artifact_sha256:
            raise ArtifactRejected("active pointer artifact hash mismatch")
        if pointer.lifecycle_state not in {
            LifecycleState.PAPER_CANARY.value,
            LifecycleState.PAPER_CHAMPION.value,
        }:
            raise ArtifactRejected("active pointer state is not order-eligible")
        if enforce_lifecycle_consistency:
            current = self.current_state(pointer.artifact_id)
            if current.value != pointer.lifecycle_state:
                raise ArtifactRejected(
                    "active pointer disagrees with current lifecycle state"
                )
        return pointer

    def _read_pointer_file(
        self, *, enforce_lifecycle_consistency: bool
    ) -> ActiveModelPointer:
        try:
            raw = json.loads(
                self.pointer_path.read_text(encoding="utf-8"),
                object_pairs_hook=_reject_duplicate_keys,
                parse_constant=_reject_json_constant,
            )
        except (OSError, json.JSONDecodeError) as exc:
            raise ArtifactRejected("active pointer is invalid") from exc
        return self._parse_pointer_document(
            raw,
            enforce_lifecycle_consistency=enforce_lifecycle_consistency,
        )

    def active_pointer(self) -> ActiveModelPointer:
        if self.pointer_transaction_path.exists():
            raise ArtifactRejected(
                "active pointer transaction is pending exclusive recovery"
            )
        return self._read_pointer_file(enforce_lifecycle_consistency=True)

    def pin_for_run(self, run_id: str) -> PinnedRunModel:
        """Read the pointer once; callers retain this immutable pin through exits."""

        run_id = require_identifier(run_id, "run_id")
        pointer = self.active_pointer()
        return PinnedRunModel(
            run_id=run_id,
            artifact_id=pointer.artifact_id,
            artifact_sha256=pointer.artifact_sha256,
            lifecycle_state=pointer.lifecycle_state,
            pinned_at_utc=require_utc(self._now(), "pinned_at_utc"),
        )

    def _write_pointer(self, pointer: ActiveModelPointer, lease: PromotionLease) -> None:
        lease.verify()
        self._write_pointer_unleased(pointer)

    def _write_pointer_unleased(self, pointer: ActiveModelPointer) -> None:
        encoded = _canonical_bytes(self._pointer_document(pointer))
        temporary = self.root / f".active.{secrets.token_hex(8)}.tmp"
        descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            _write_all(descriptor, encoded)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        try:
            os.replace(temporary, self.pointer_path)
            _fsync_directory(self.root)
        finally:
            temporary.unlink(missing_ok=True)

    def _append_event(self, event: Mapping[str, object]) -> None:
        envelope = {
            "schema_version": REGISTRY_SCHEMA_VERSION,
            **event,
        }
        encoded = canonical_json(envelope) + "\n"
        descriptor = os.open(
            self.events_path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600
        )
        try:
            _write_all(descriptor, encoded.encode("utf-8"))
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def events(self) -> tuple[Mapping[str, object], ...]:
        if not self.events_path.exists():
            return ()
        events: list[Mapping[str, object]] = []
        for line in self.events_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                value = json.loads(
                    line,
                    object_pairs_hook=_reject_duplicate_keys,
                    parse_constant=_reject_json_constant,
                )
                if not isinstance(value, dict):
                    raise ArtifactRejected("lifecycle journal contains a non-object event")
                events.append(value)
        return tuple(events)


# Imported lazily above would create an unhelpful dependency solely for one
# exception name.  Keep the registry's immutable-conflict type local instead.
class ImmutableRecordConflict(RegistryError):
    pass
