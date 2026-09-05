"""Automatic, evidence-gated governance for adaptive paper-model artifacts.

This is a control-plane module.  It has no broker, executor, endpoint, secret,
or order-state dependency.  It can advance an immutable model reference only
when a separately supplied machine-evidence authority verifies a complete,
content-addressed report.  The default authority is therefore shadow-only.

The durable journal is lifetime-global for the configured database.  Every
registration, evaluation attempt, failure, advancement, health check, and
demotion is chained to the prior event hash.  Materialized state is checked
against the journal before it can grant any paper overlay authority.
"""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from pathlib import Path
from types import MappingProxyType
from typing import Callable, Iterator, Mapping, Protocol, Sequence

from .learning import META_REDUCTION_FACTORS, MetaAction


UTC = timezone.utc
GOVERNANCE_SCHEMA_VERSION = "adaptive-governance-v1"
STRATEGY_ID = "ORB_30M_EXPIRY_5M_V1"
STRATEGY_UNIVERSE = frozenset({"SPY", "QQQ", "IWM", "DIA"})
STRATEGY_DIRECTION = "BUY"
LIVE_MONEY_AUTHORITY = "STRUCTURALLY_FORBIDDEN"
STRATEGY_EDGE_CLAIM = "NONE"
SHADOW_ONLY = "SHADOW_ONLY"
AUTOMATIC_MUTATION_SCOPE = "VERSIONED_MODEL_ARTIFACTS_ONLY"
ALLOWED_MODEL_FAMILIES = frozenset(
    {"no_model", "logistic_regression", "bounded_tree"}
)

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_FORBIDDEN_AUTHORITY_WORDS = ("human", "manual", "operator", "interactive", "approval")


class GovernanceError(RuntimeError):
    """Base class for adaptive-governance failures."""


class GovernanceIntegrityError(GovernanceError):
    """Durable policy, journal, or materialized state failed verification."""


class EvidenceRejected(GovernanceError):
    """An evidence or attestation envelope is malformed or untrusted."""


class ArtifactConflict(GovernanceError):
    """An immutable artifact identity was reused with different content."""


def _require_identifier(value: str, name: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER_RE.fullmatch(value):
        raise EvidenceRejected(f"{name} must be a bounded identifier")
    return value


def _require_sha256(value: str, name: str) -> str:
    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        raise EvidenceRejected(f"{name} must be a lowercase SHA-256 digest")
    return value


def _require_utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise EvidenceRejected(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _jsonable(value: object) -> object:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise EvidenceRejected("non-finite decimals are forbidden")
        return format(value, "f")
    if isinstance(value, datetime):
        return _require_utc(value, "timestamp").isoformat()
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list, set, frozenset)):
        return [_jsonable(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    raise EvidenceRejected(f"unsupported durable value: {type(value).__name__}")


def _canonical(value: object) -> str:
    return json.dumps(
        _jsonable(value),
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _sha256(value: object) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _strict_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise GovernanceIntegrityError("journal JSON contains a duplicate key")
        result[key] = value
    return result


def _strict_loads(value: str) -> object:
    try:
        return json.loads(value, object_pairs_hook=_strict_object)
    except (json.JSONDecodeError, TypeError) as exc:
        raise GovernanceIntegrityError("journal JSON is invalid") from exc


class AdaptiveStage(str, Enum):
    RESEARCH = "RESEARCH"
    OFFLINE_ELIGIBLE = "OFFLINE_ELIGIBLE"
    LIVE_SHADOW = "LIVE_SHADOW"
    TINY_PAPER_CANARY = "TINY_PAPER_CANARY"
    BOUNDED_PAPER_CHAMPION = "BOUNDED_PAPER_CHAMPION"


PROGRESSION: Mapping[AdaptiveStage, AdaptiveStage] = MappingProxyType(
    {
        AdaptiveStage.RESEARCH: AdaptiveStage.OFFLINE_ELIGIBLE,
        AdaptiveStage.OFFLINE_ELIGIBLE: AdaptiveStage.LIVE_SHADOW,
        AdaptiveStage.LIVE_SHADOW: AdaptiveStage.TINY_PAPER_CANARY,
        AdaptiveStage.TINY_PAPER_CANARY: AdaptiveStage.BOUNDED_PAPER_CHAMPION,
    }
)


class ArtifactDisposition(str, Enum):
    ACTIVE = "ACTIVE"
    REJECTED = "REJECTED"
    QUARANTINED = "QUARANTINED"
    RETIRED = "RETIRED"


class MandatoryGate(str, Enum):
    DATA_QUALITY = "data_quality"
    LINEAGE = "lineage"
    DRIFT = "drift"
    CALIBRATION = "calibration"
    STABILITY = "stability"
    EXECUTION_COST = "execution_cost"
    DRAWDOWN = "drawdown"
    OWNERSHIP = "ownership"
    SAFETY = "safety"
    RECONCILIATION = "reconciliation"


MANDATORY_GATES = tuple(gate.value for gate in MandatoryGate)


class EvidenceKind(str, Enum):
    OFFLINE_WALK_FORWARD = "OFFLINE_WALK_FORWARD"
    LIVE_SHADOW_READINESS = "LIVE_SHADOW_READINESS"
    LIVE_SHADOW = "LIVE_SHADOW"
    PAPER_CANARY = "PAPER_CANARY"
    CONTINUOUS_HEALTH = "CONTINUOUS_HEALTH"


class EvidencePurpose(str, Enum):
    ADVANCE = "ADVANCE"
    HEALTH = "HEALTH"


@dataclass(frozen=True, slots=True)
class FixedGatePolicy:
    evidence_kind: EvidenceKind
    minimum_sessions: int
    minimum_opportunities: int
    minimum_chronological_folds: int
    maximum_validity_minutes: int


FIXED_GATE_POLICIES: Mapping[
    tuple[AdaptiveStage, AdaptiveStage], FixedGatePolicy
] = MappingProxyType(
    {
        (
            AdaptiveStage.RESEARCH,
            AdaptiveStage.OFFLINE_ELIGIBLE,
        ): FixedGatePolicy(EvidenceKind.OFFLINE_WALK_FORWARD, 60, 100, 2, 1440),
        (
            AdaptiveStage.OFFLINE_ELIGIBLE,
            AdaptiveStage.LIVE_SHADOW,
        ): FixedGatePolicy(EvidenceKind.LIVE_SHADOW_READINESS, 1, 1, 1, 1440),
        (
            AdaptiveStage.LIVE_SHADOW,
            AdaptiveStage.TINY_PAPER_CANARY,
        ): FixedGatePolicy(EvidenceKind.LIVE_SHADOW, 20, 100, 1, 120),
        (
            AdaptiveStage.TINY_PAPER_CANARY,
            AdaptiveStage.BOUNDED_PAPER_CHAMPION,
        ): FixedGatePolicy(EvidenceKind.PAPER_CANARY, 10, 1, 1, 120),
    }
)


GOVERNANCE_POLICY_HASH = _sha256(
    {
        "schema_version": GOVERNANCE_SCHEMA_VERSION,
        "strategy_id": STRATEGY_ID,
        "universe": sorted(STRATEGY_UNIVERSE),
        "direction": STRATEGY_DIRECTION,
        "progression": {
            source.value: target.value for source, target in PROGRESSION.items()
        },
        "mandatory_gates": MANDATORY_GATES,
        "fixed_gate_policies": {
            f"{source.value}->{target.value}": {
                "evidence_kind": policy.evidence_kind.value,
                "minimum_sessions": policy.minimum_sessions,
                "minimum_opportunities": policy.minimum_opportunities,
                "minimum_chronological_folds": policy.minimum_chronological_folds,
                "maximum_validity_minutes": policy.maximum_validity_minutes,
            }
            for (source, target), policy in FIXED_GATE_POLICIES.items()
        },
        "adaptive_actions": sorted(action.value for action in MetaAction),
        "reduction_factors": sorted(format(value, "f") for value in META_REDUCTION_FACTORS),
        "live_money_authority": LIVE_MONEY_AUTHORITY,
        "strategy_edge_claim": STRATEGY_EDGE_CLAIM,
        "automatic_changes": AUTOMATIC_MUTATION_SCOPE,
        "allowed_model_families": sorted(ALLOWED_MODEL_FAMILIES),
    }
)


@dataclass(frozen=True, slots=True)
class GovernedArtifact:
    """Identity-only reference to an immutable safe-JSON model artifact."""

    artifact_id: str
    artifact_sha256: str
    parent_artifact_sha256: str
    lineage_sha256: str
    feature_schema_sha256: str
    code_revision_sha256: str
    strategy_specification_sha256: str
    created_at_utc: datetime
    artifact_format: str = "safe-json-v1"
    strategy_id: str = STRATEGY_ID

    def __post_init__(self) -> None:
        object.__setattr__(self, "artifact_id", _require_identifier(self.artifact_id, "artifact_id"))
        for name in (
            "artifact_sha256",
            "parent_artifact_sha256",
            "lineage_sha256",
            "feature_schema_sha256",
            "code_revision_sha256",
            "strategy_specification_sha256",
        ):
            object.__setattr__(self, name, _require_sha256(getattr(self, name), name))
        object.__setattr__(self, "created_at_utc", _require_utc(self.created_at_utc, "created_at_utc"))
        if self.artifact_format != "safe-json-v1":
            raise EvidenceRejected("only immutable safe-json-v1 artifacts are governable")
        if self.strategy_id != STRATEGY_ID:
            raise EvidenceRejected("artifact is not bound to frozen Strategy V1")

    def to_dict(self) -> dict[str, object]:
        return {
            "artifact_id": self.artifact_id,
            "artifact_sha256": self.artifact_sha256,
            "parent_artifact_sha256": self.parent_artifact_sha256,
            "lineage_sha256": self.lineage_sha256,
            "feature_schema_sha256": self.feature_schema_sha256,
            "code_revision_sha256": self.code_revision_sha256,
            "strategy_specification_sha256": self.strategy_specification_sha256,
            "created_at_utc": self.created_at_utc,
            "artifact_format": self.artifact_format,
            "strategy_id": self.strategy_id,
        }


@dataclass(frozen=True, slots=True)
class MachineEvidenceReport:
    """Content-addressed evidence bound to one artifact and one exact gate step."""

    evidence_id: str
    evidence_sha256: str
    artifact_id: str
    artifact_sha256: str
    purpose: EvidencePurpose
    evidence_kind: EvidenceKind
    current_stage: AdaptiveStage
    target_stage: AdaptiveStage
    window_start_utc: datetime
    window_end_utc: datetime
    created_at_utc: datetime
    valid_until_utc: datetime
    independent_sessions: int
    independent_opportunities: int
    chronological_folds: int
    source_run_ids: tuple[str, ...]
    source_report_sha256s: tuple[str, ...]
    gate_results: Mapping[str, bool]
    gate_report_sha256s: Mapping[str, str]
    producer_id: str
    strategy_id: str = STRATEGY_ID
    schema_version: str = GOVERNANCE_SCHEMA_VERSION

    @classmethod
    def create(
        cls,
        *,
        artifact_id: str,
        artifact_sha256: str,
        purpose: EvidencePurpose,
        evidence_kind: EvidenceKind,
        current_stage: AdaptiveStage,
        target_stage: AdaptiveStage,
        window_start_utc: datetime,
        window_end_utc: datetime,
        created_at_utc: datetime,
        valid_until_utc: datetime,
        independent_sessions: int,
        independent_opportunities: int,
        chronological_folds: int,
        source_run_ids: Sequence[str],
        source_report_sha256s: Sequence[str],
        gate_results: Mapping[str, bool],
        gate_report_sha256s: Mapping[str, str],
        producer_id: str,
    ) -> "MachineEvidenceReport":
        unsigned = {
            "artifact_id": artifact_id,
            "artifact_sha256": artifact_sha256,
            "purpose": EvidencePurpose(purpose).value,
            "evidence_kind": EvidenceKind(evidence_kind).value,
            "current_stage": AdaptiveStage(current_stage).value,
            "target_stage": AdaptiveStage(target_stage).value,
            "window_start_utc": _require_utc(window_start_utc, "window_start_utc"),
            "window_end_utc": _require_utc(window_end_utc, "window_end_utc"),
            "created_at_utc": _require_utc(created_at_utc, "created_at_utc"),
            "valid_until_utc": _require_utc(valid_until_utc, "valid_until_utc"),
            "independent_sessions": independent_sessions,
            "independent_opportunities": independent_opportunities,
            "chronological_folds": chronological_folds,
            "source_run_ids": tuple(source_run_ids),
            "source_report_sha256s": tuple(source_report_sha256s),
            "gate_results": dict(gate_results),
            "gate_report_sha256s": dict(gate_report_sha256s),
            "producer_id": producer_id,
            "strategy_id": STRATEGY_ID,
            "schema_version": GOVERNANCE_SCHEMA_VERSION,
        }
        digest = _sha256(unsigned)
        return cls(
            evidence_id="governance_evidence_" + digest[:32],
            evidence_sha256=digest,
            **unsigned,
        )

    def __post_init__(self) -> None:
        object.__setattr__(self, "evidence_id", _require_identifier(self.evidence_id, "evidence_id"))
        object.__setattr__(self, "evidence_sha256", _require_sha256(self.evidence_sha256, "evidence_sha256"))
        object.__setattr__(self, "artifact_id", _require_identifier(self.artifact_id, "artifact_id"))
        object.__setattr__(self, "artifact_sha256", _require_sha256(self.artifact_sha256, "artifact_sha256"))
        object.__setattr__(self, "producer_id", _require_identifier(self.producer_id, "producer_id"))
        purpose = EvidencePurpose(self.purpose)
        kind = EvidenceKind(self.evidence_kind)
        current = AdaptiveStage(self.current_stage)
        target = AdaptiveStage(self.target_stage)
        object.__setattr__(self, "purpose", purpose)
        object.__setattr__(self, "evidence_kind", kind)
        object.__setattr__(self, "current_stage", current)
        object.__setattr__(self, "target_stage", target)
        if purpose is EvidencePurpose.ADVANCE and PROGRESSION.get(current) is not target:
            raise EvidenceRejected("advancement evidence must bind an adjacent fixed stage")
        if purpose is EvidencePurpose.HEALTH and current is not target:
            raise EvidenceRejected("health evidence must bind the current stage")
        if purpose is EvidencePurpose.HEALTH and kind is not EvidenceKind.CONTINUOUS_HEALTH:
            raise EvidenceRejected("health evidence kind must be CONTINUOUS_HEALTH")
        start = _require_utc(self.window_start_utc, "window_start_utc")
        end = _require_utc(self.window_end_utc, "window_end_utc")
        created = _require_utc(self.created_at_utc, "created_at_utc")
        valid_until = _require_utc(self.valid_until_utc, "valid_until_utc")
        if not start < end <= created <= valid_until:
            raise EvidenceRejected("evidence timestamps are non-causal or expired at creation")
        maximum_validity = (
            30
            if purpose is EvidencePurpose.HEALTH
            else FIXED_GATE_POLICIES[(current, target)].maximum_validity_minutes
        )
        if valid_until - created > timedelta(minutes=maximum_validity):
            raise EvidenceRejected("machine evidence validity exceeds the fixed policy")
        object.__setattr__(self, "window_start_utc", start)
        object.__setattr__(self, "window_end_utc", end)
        object.__setattr__(self, "created_at_utc", created)
        object.__setattr__(self, "valid_until_utc", valid_until)
        for name in (
            "independent_sessions",
            "independent_opportunities",
            "chronological_folds",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise EvidenceRejected(f"{name} must be a nonnegative integer")
        run_ids = tuple(_require_identifier(item, "source_run_id") for item in self.source_run_ids)
        report_hashes = tuple(
            _require_sha256(item, "source_report_sha256")
            for item in self.source_report_sha256s
        )
        if not run_ids or len(run_ids) != len(set(run_ids)):
            raise EvidenceRejected("evidence requires unique source run IDs")
        if len(run_ids) != len(report_hashes):
            raise EvidenceRejected("every source run must have one report hash")
        object.__setattr__(self, "source_run_ids", run_ids)
        object.__setattr__(self, "source_report_sha256s", report_hashes)
        if set(self.gate_results) != set(MANDATORY_GATES) or any(
            not isinstance(value, bool) for value in self.gate_results.values()
        ):
            raise EvidenceRejected("mandatory gate-result schema is incomplete")
        if set(self.gate_report_sha256s) != set(MANDATORY_GATES):
            raise EvidenceRejected("every mandatory gate requires a report hash")
        gate_hashes = {
            key: _require_sha256(value, f"gate_report_sha256s[{key}]")
            for key, value in self.gate_report_sha256s.items()
        }
        object.__setattr__(self, "gate_results", MappingProxyType(dict(self.gate_results)))
        object.__setattr__(self, "gate_report_sha256s", MappingProxyType(gate_hashes))
        if self.strategy_id != STRATEGY_ID or self.schema_version != GOVERNANCE_SCHEMA_VERSION:
            raise EvidenceRejected("evidence strategy or schema binding is incompatible")
        self.verify()

    def _unsigned_dict(self) -> dict[str, object]:
        return {
            "artifact_id": self.artifact_id,
            "artifact_sha256": self.artifact_sha256,
            "purpose": self.purpose.value,
            "evidence_kind": self.evidence_kind.value,
            "current_stage": self.current_stage.value,
            "target_stage": self.target_stage.value,
            "window_start_utc": self.window_start_utc,
            "window_end_utc": self.window_end_utc,
            "created_at_utc": self.created_at_utc,
            "valid_until_utc": self.valid_until_utc,
            "independent_sessions": self.independent_sessions,
            "independent_opportunities": self.independent_opportunities,
            "chronological_folds": self.chronological_folds,
            "source_run_ids": self.source_run_ids,
            "source_report_sha256s": self.source_report_sha256s,
            "gate_results": dict(self.gate_results),
            "gate_report_sha256s": dict(self.gate_report_sha256s),
            "producer_id": self.producer_id,
            "strategy_id": self.strategy_id,
            "schema_version": self.schema_version,
        }

    def verify(self) -> None:
        digest = _sha256(self._unsigned_dict())
        if self.evidence_id != "governance_evidence_" + digest[:32] or not secrets.compare_digest(
            digest, self.evidence_sha256
        ):
            raise EvidenceRejected("machine evidence content hash is invalid")


@dataclass(frozen=True, slots=True)
class MachineEvidenceAttestation:
    attestation_id: str
    attestation_sha256: str
    authority_id: str
    evidence_id: str
    evidence_sha256: str
    artifact_id: str
    artifact_sha256: str
    attested_at_utc: datetime
    valid_until_utc: datetime
    authority_kind: str = "AUTOMATED_MACHINE_EVIDENCE"

    @classmethod
    def create(
        cls,
        report: MachineEvidenceReport,
        *,
        authority_id: str,
        attested_at_utc: datetime,
        valid_until_utc: datetime | None = None,
    ) -> "MachineEvidenceAttestation":
        unsigned = {
            "authority_id": authority_id,
            "evidence_id": report.evidence_id,
            "evidence_sha256": report.evidence_sha256,
            "artifact_id": report.artifact_id,
            "artifact_sha256": report.artifact_sha256,
            "attested_at_utc": _require_utc(attested_at_utc, "attested_at_utc"),
            "valid_until_utc": _require_utc(
                valid_until_utc or report.valid_until_utc, "valid_until_utc"
            ),
            "authority_kind": "AUTOMATED_MACHINE_EVIDENCE",
        }
        digest = _sha256(unsigned)
        return cls(
            attestation_id="machine_attestation_" + digest[:32],
            attestation_sha256=digest,
            **unsigned,
        )

    def __post_init__(self) -> None:
        object.__setattr__(self, "attestation_id", _require_identifier(self.attestation_id, "attestation_id"))
        object.__setattr__(self, "attestation_sha256", _require_sha256(self.attestation_sha256, "attestation_sha256"))
        authority = _require_identifier(self.authority_id, "authority_id")
        if any(word in authority.lower() for word in _FORBIDDEN_AUTHORITY_WORDS):
            raise EvidenceRejected("recurring human approval is not a machine authority")
        object.__setattr__(self, "authority_id", authority)
        object.__setattr__(self, "evidence_id", _require_identifier(self.evidence_id, "evidence_id"))
        object.__setattr__(self, "evidence_sha256", _require_sha256(self.evidence_sha256, "evidence_sha256"))
        object.__setattr__(self, "artifact_id", _require_identifier(self.artifact_id, "artifact_id"))
        object.__setattr__(self, "artifact_sha256", _require_sha256(self.artifact_sha256, "artifact_sha256"))
        attested = _require_utc(self.attested_at_utc, "attested_at_utc")
        valid_until = _require_utc(self.valid_until_utc, "valid_until_utc")
        if attested > valid_until:
            raise EvidenceRejected("machine attestation is expired at creation")
        object.__setattr__(self, "attested_at_utc", attested)
        object.__setattr__(self, "valid_until_utc", valid_until)
        if self.authority_kind != "AUTOMATED_MACHINE_EVIDENCE":
            raise EvidenceRejected("attestation authority kind is incompatible")
        self.verify()

    def _unsigned_dict(self) -> dict[str, object]:
        return {
            "authority_id": self.authority_id,
            "evidence_id": self.evidence_id,
            "evidence_sha256": self.evidence_sha256,
            "artifact_id": self.artifact_id,
            "artifact_sha256": self.artifact_sha256,
            "attested_at_utc": self.attested_at_utc,
            "valid_until_utc": self.valid_until_utc,
            "authority_kind": self.authority_kind,
        }

    def verify(self) -> None:
        digest = _sha256(self._unsigned_dict())
        if self.attestation_id != "machine_attestation_" + digest[:32] or not secrets.compare_digest(
            digest, self.attestation_sha256
        ):
            raise EvidenceRejected("machine attestation content hash is invalid")

    def verify_binding(self, report: MachineEvidenceReport, now_utc: datetime) -> None:
        self.verify()
        now = _require_utc(now_utc, "now_utc")
        if (
            self.evidence_id != report.evidence_id
            or self.evidence_sha256 != report.evidence_sha256
            or self.artifact_id != report.artifact_id
            or self.artifact_sha256 != report.artifact_sha256
        ):
            raise EvidenceRejected("machine attestation binding differs from evidence")
        if not report.created_at_utc <= self.attested_at_utc <= now:
            raise EvidenceRejected("machine attestation is future-dated or predates evidence")
        if self.valid_until_utc != report.valid_until_utc:
            raise EvidenceRejected("machine attestation validity differs from evidence")
        if now > min(self.valid_until_utc, report.valid_until_utc):
            raise EvidenceRejected("machine evidence or attestation is stale")


class MachineEvidenceAuthority(Protocol):
    """Independent resolver for content-addressed pipeline evidence."""

    def verify(
        self, report: MachineEvidenceReport, *, now_utc: datetime
    ) -> MachineEvidenceAttestation:
        ...


MACHINE_EVIDENCE_ACK_SCHEMA = "adaptive_governance_machine_evidence_ack_v1"
MACHINE_EVIDENCE_ACK_TEXT = (
    "ENABLE_CONTENT_ADDRESSED_MACHINE_EVIDENCE_REVERIFICATION_REPORT_ONLY"
)


class ContentAddressedMachineEvidenceAuthority:
    """Independently re-verify report lineage from immutable local JSON bytes.

    Construction requires a one-time, operator-authored acknowledgment whose
    filename and internal digest bind the exact evidence root.  This phase is
    intentionally report-only: successful verification returns a real
    attestation, while ``automatic_advancement_enabled`` remains false.
    """

    authority_id = "content_addressed_machine_evidence_v1"
    automatic_advancement_enabled = False

    def __init__(self, evidence_root: Path, acknowledgment_path: Path) -> None:
        self.evidence_root = Path(evidence_root).resolve()
        self.acknowledgment_path = Path(acknowledgment_path).resolve()
        self._verify_acknowledgment()

    @staticmethod
    def acknowledgment_unsigned(
        evidence_root: Path, *, created_at_utc: datetime
    ) -> dict[str, object]:
        """Return the exact fields an operator must deliberately acknowledge."""

        return {
            "schema_version": MACHINE_EVIDENCE_ACK_SCHEMA,
            "authority_id": ContentAddressedMachineEvidenceAuthority.authority_id,
            "acknowledgment": MACHINE_EVIDENCE_ACK_TEXT,
            "evidence_root": str(Path(evidence_root).resolve()),
            "created_at_utc": _require_utc(
                created_at_utc, "acknowledgment created_at_utc"
            ),
            "automatic_advancement": "HELD_SHADOW_ONLY",
            "live_money_authority": LIVE_MONEY_AUTHORITY,
        }

    @classmethod
    def acknowledgment_document(
        cls, evidence_root: Path, *, created_at_utc: datetime
    ) -> dict[str, object]:
        """Return the exact content-addressed document for deliberate review."""

        unsigned = cls.acknowledgment_unsigned(
            evidence_root, created_at_utc=created_at_utc
        )
        normalized = json.loads(_canonical(unsigned))
        assert isinstance(normalized, dict)
        return {**normalized, "acknowledgment_sha256": _sha256(unsigned)}

    def _verify_acknowledgment(self) -> None:
        if (
            not self.evidence_root.exists()
            or not self.evidence_root.is_dir()
            or self.evidence_root.is_symlink()
        ):
            raise EvidenceRejected("machine evidence root must be one real directory")
        if (
            not self.acknowledgment_path.is_file()
            or self.acknowledgment_path.is_symlink()
        ):
            raise EvidenceRejected("machine evidence acknowledgment is missing")
        try:
            raw = self.acknowledgment_path.read_text(encoding="utf-8")
            document = json.loads(raw, object_pairs_hook=_strict_object)
        except (OSError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
            raise EvidenceRejected(
                "machine evidence acknowledgment is not strict JSON"
            ) from exc
        if not isinstance(document, dict):
            raise EvidenceRejected("machine evidence acknowledgment must be an object")
        expected = {
            "schema_version",
            "authority_id",
            "acknowledgment",
            "evidence_root",
            "created_at_utc",
            "automatic_advancement",
            "live_money_authority",
            "acknowledgment_sha256",
        }
        if set(document) != expected:
            raise EvidenceRejected("machine evidence acknowledgment schema is not exact")
        digest = document.get("acknowledgment_sha256")
        unsigned = {
            key: value
            for key, value in document.items()
            if key != "acknowledgment_sha256"
        }
        if (
            document.get("schema_version") != MACHINE_EVIDENCE_ACK_SCHEMA
            or document.get("authority_id") != self.authority_id
            or document.get("acknowledgment") != MACHINE_EVIDENCE_ACK_TEXT
            or document.get("evidence_root") != str(self.evidence_root)
            or document.get("automatic_advancement") != "HELD_SHADOW_ONLY"
            or document.get("live_money_authority") != LIVE_MONEY_AUTHORITY
            or not isinstance(document.get("created_at_utc"), str)
            or not isinstance(digest, str)
            or not secrets.compare_digest(_sha256(unsigned), digest)
            or self.acknowledgment_path.stem != digest
        ):
            raise EvidenceRejected(
                "machine evidence acknowledgment content address is invalid"
            )
        _require_utc(
            datetime.fromisoformat(str(document["created_at_utc"])),
            "acknowledgment created_at_utc",
        )

    def _artifact_bytes(self, digest: str) -> bytes:
        _require_sha256(digest, "lineage_sha256")
        candidates = [
            path
            for path in self.evidence_root.rglob(f"{digest}.json")
            if path.is_file()
        ]
        if len(candidates) != 1:
            raise EvidenceRejected(
                "machine evidence lineage has a missing or ambiguous artifact"
            )
        path = candidates[0]
        if path.is_symlink():
            raise EvidenceRejected("machine evidence links are forbidden")
        try:
            path.resolve().relative_to(self.evidence_root)
        except ValueError as exc:
            raise EvidenceRejected("machine evidence path escapes its root") from exc
        raw = path.read_bytes()
        if not secrets.compare_digest(hashlib.sha256(raw).hexdigest(), digest):
            raise EvidenceRejected("machine evidence artifact hash mismatch")
        try:
            parsed = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
        except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
            raise EvidenceRejected("machine evidence artifact is not strict JSON") from exc
        if not isinstance(parsed, dict):
            raise EvidenceRejected("machine evidence artifact must be an object")
        return raw

    def verify(
        self, report: MachineEvidenceReport, *, now_utc: datetime
    ) -> MachineEvidenceAttestation:
        report.verify()
        now = _require_utc(now_utc, "now_utc")
        if not report.created_at_utc <= now <= report.valid_until_utc:
            raise EvidenceRejected("machine evidence is stale or future-dated")
        lineage = tuple(report.source_report_sha256s)
        gates = tuple(report.gate_report_sha256s.values())
        if len(lineage) != len(report.source_run_ids) or len(lineage) != len(
            set(lineage)
        ):
            raise EvidenceRejected("machine evidence source lineage has a gap")
        for digest in tuple(dict.fromkeys((*lineage, *gates))):
            self._artifact_bytes(digest)
        return MachineEvidenceAttestation.create(
            report,
            authority_id=self.authority_id,
            attested_at_utc=now,
        )


class ResearchTrialOutcome(str, Enum):
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    ABANDONED = "ABANDONED"


@dataclass(frozen=True, slots=True)
class ResearchTrialAttempt:
    """Pre-metrics record for every trained, failed, or abandoned challenger."""

    trial_id: str
    cycle_id: str
    parent_artifact_sha256: str
    research_plan_sha256: str
    bounded_search_space_sha256: str
    code_revision_sha256: str
    model_family: str
    changed_dimension: str
    registered_at_utc: datetime
    strategy_id: str = STRATEGY_ID

    def __post_init__(self) -> None:
        for name in ("trial_id", "cycle_id", "changed_dimension"):
            object.__setattr__(self, name, _require_identifier(getattr(self, name), name))
        for name in (
            "parent_artifact_sha256",
            "research_plan_sha256",
            "bounded_search_space_sha256",
            "code_revision_sha256",
        ):
            object.__setattr__(self, name, _require_sha256(getattr(self, name), name))
        if self.model_family not in ALLOWED_MODEL_FAMILIES:
            raise EvidenceRejected("research trial model family is not allowlisted")
        object.__setattr__(
            self,
            "registered_at_utc",
            _require_utc(self.registered_at_utc, "registered_at_utc"),
        )
        if self.strategy_id != STRATEGY_ID:
            raise EvidenceRejected("research trial is not bound to frozen Strategy V1")

    def to_dict(self) -> dict[str, object]:
        return {
            "trial_id": self.trial_id,
            "cycle_id": self.cycle_id,
            "parent_artifact_sha256": self.parent_artifact_sha256,
            "research_plan_sha256": self.research_plan_sha256,
            "bounded_search_space_sha256": self.bounded_search_space_sha256,
            "code_revision_sha256": self.code_revision_sha256,
            "model_family": self.model_family,
            "changed_dimension": self.changed_dimension,
            "registered_at_utc": self.registered_at_utc,
            "strategy_id": self.strategy_id,
        }

    @property
    def trial_sha256(self) -> str:
        return _sha256(self.to_dict())


class EvaluationOutcome(str, Enum):
    ADVANCED = "ADVANCED"
    HEALTHY = "HEALTHY"
    HELD_INSUFFICIENT_EVIDENCE = "HELD_INSUFFICIENT_EVIDENCE"
    REJECTED = "REJECTED"
    DEMOTED_TO_SHADOW = "DEMOTED_TO_SHADOW"


@dataclass(frozen=True, slots=True)
class GovernanceEvaluation:
    artifact_id: str
    prior_stage: AdaptiveStage
    resulting_stage: AdaptiveStage
    outcome: EvaluationOutcome
    reason_codes: tuple[str, ...]
    evidence_id: str
    revision: int
    receipt_sha256: str


@dataclass(frozen=True, slots=True)
class ArtifactStatus:
    artifact_id: str
    artifact_sha256: str
    stage: AdaptiveStage
    disposition: ArtifactDisposition
    revision: int
    registered_at_utc: datetime
    updated_at_utc: datetime
    last_evidence_id: str | None
    last_evidence_sha256: str | None
    last_evidence_valid_until_utc: datetime | None
    last_reason_code: str


@dataclass(frozen=True, slots=True)
class AdaptiveAuthoritySnapshot:
    artifact_id: str | None
    artifact_sha256: str | None
    stage: str
    adaptive_model_authority: str
    paper_overlay_enabled: bool
    allowed_actions: tuple[str, ...]
    deterministic_execution_policy: str
    strategy_edge_claim: str
    live_money_authority: str
    reason_code: str
    policy_hash: str = GOVERNANCE_POLICY_HASH
    artifact_kind: str = "MODEL_ARTIFACT"
    paper_canary_registered: bool = False


class AutomaticAdaptiveGovernance:
    """SQLite-backed automatic model governance with no order authority."""

    def __init__(
        self,
        database: Path,
        *,
        evidence_authority: MachineEvidenceAuthority | None = None,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        self._authority = evidence_authority
        self._now = now or (lambda: datetime.now(UTC))
        self._migrate()

    def _now_utc(self) -> datetime:
        return _require_utc(self._now(), "governance_clock")

    def machine_evidence_authority_status(self) -> Mapping[str, object]:
        policy_sha256 = getattr(self._authority, "policy_sha256", None)
        automatic = getattr(
            self._authority, "automatic_advancement_enabled", False
        )
        configured = bool(
            self._authority is not None
            and isinstance(policy_sha256, str)
            and _SHA256_RE.fullmatch(policy_sha256)
            and automatic is True
        )
        return MappingProxyType(
            {
                "configured": configured,
                "authority_id": getattr(self._authority, "authority_id", None),
                "policy_sha256": policy_sha256,
                "automatic_advancement": configured,
                "automatic_demotion": True,
                "paper_order_authority": "NONE_CONTROL_PLANE_ONLY",
                "live_money_authority": LIVE_MONEY_AUTHORITY,
            }
        )

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database, timeout=5.0, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA trusted_schema=OFF")
        connection.execute("PRAGMA busy_timeout=5000")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            yield connection
        finally:
            connection.close()

    def _migrate(self) -> None:
        with self._connection() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS adaptive_governance_policy_v1 (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    policy_sha256 TEXT NOT NULL,
                    schema_version TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS adaptive_governance_artifacts_v1 (
                    artifact_id TEXT PRIMARY KEY,
                    artifact_sha256 TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    disposition TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    registered_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    last_evidence_id TEXT,
                    last_evidence_sha256 TEXT,
                    last_evidence_valid_until_utc TEXT,
                    last_reason_code TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS adaptive_governance_pointer_v1 (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    artifact_id TEXT,
                    artifact_sha256 TEXT,
                    updated_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS adaptive_governance_events_v1 (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    prior_hash TEXT NOT NULL,
                    event_hash TEXT NOT NULL UNIQUE,
                    event_json TEXT NOT NULL
                );
                """
            )
            connection.execute("BEGIN IMMEDIATE")
            try:
                policy = connection.execute(
                    "SELECT policy_sha256,schema_version FROM adaptive_governance_policy_v1 WHERE singleton=1"
                ).fetchone()
                if policy is None:
                    connection.execute(
                        "INSERT INTO adaptive_governance_policy_v1 VALUES(1,?,?)",
                        (GOVERNANCE_POLICY_HASH, GOVERNANCE_SCHEMA_VERSION),
                    )
                elif (
                    str(policy["policy_sha256"]) != GOVERNANCE_POLICY_HASH
                    or str(policy["schema_version"]) != GOVERNANCE_SCHEMA_VERSION
                ):
                    raise GovernanceIntegrityError("durable governance policy hash differs")
                pointer = connection.execute(
                    "SELECT singleton FROM adaptive_governance_pointer_v1 WHERE singleton=1"
                ).fetchone()
                if pointer is None:
                    connection.execute(
                        "INSERT INTO adaptive_governance_pointer_v1 VALUES(1,NULL,NULL,?)",
                        (self._now_utc().isoformat(),),
                    )
                event_count = int(
                    connection.execute(
                        "SELECT COUNT(*) FROM adaptive_governance_events_v1"
                    ).fetchone()[0]
                )
                if event_count == 0:
                    self._append_event(
                        connection,
                        {
                            "event_type": "governance_policy_initialized",
                            "occurred_at_utc": self._now_utc(),
                            "policy_sha256": GOVERNANCE_POLICY_HASH,
                            "schema_version": GOVERNANCE_SCHEMA_VERSION,
                            "adaptive_model_authority": SHADOW_ONLY,
                        },
                    )
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise

    @staticmethod
    def _append_event(
        connection: sqlite3.Connection, payload: Mapping[str, object]
    ) -> str:
        prior = connection.execute(
            "SELECT event_hash FROM adaptive_governance_events_v1 ORDER BY sequence DESC LIMIT 1"
        ).fetchone()
        prior_hash = "0" * 64 if prior is None else str(prior["event_hash"])
        material = {"prior_hash": prior_hash, "payload": dict(payload)}
        encoded = _canonical(material)
        event_hash = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        connection.execute(
            "INSERT INTO adaptive_governance_events_v1(prior_hash,event_hash,event_json) VALUES(?,?,?)",
            (prior_hash, event_hash, encoded),
        )
        return event_hash

    @staticmethod
    def _state_dict(row: sqlite3.Row) -> dict[str, object]:
        return {
            "artifact_id": str(row["artifact_id"]),
            "artifact_sha256": str(row["artifact_sha256"]),
            "stage": str(row["stage"]),
            "disposition": str(row["disposition"]),
            "revision": int(row["revision"]),
            "registered_at_utc": str(row["registered_at_utc"]),
            "updated_at_utc": str(row["updated_at_utc"]),
            "last_evidence_id": (
                None if row["last_evidence_id"] is None else str(row["last_evidence_id"])
            ),
            "last_evidence_sha256": (
                None
                if row["last_evidence_sha256"] is None
                else str(row["last_evidence_sha256"])
            ),
            "last_evidence_valid_until_utc": (
                None
                if row["last_evidence_valid_until_utc"] is None
                else str(row["last_evidence_valid_until_utc"])
            ),
            "last_reason_code": str(row["last_reason_code"]),
        }

    @staticmethod
    def _verify_locked(connection: sqlite3.Connection) -> None:
        policy = connection.execute(
            "SELECT policy_sha256,schema_version FROM adaptive_governance_policy_v1 WHERE singleton=1"
        ).fetchone()
        if (
            policy is None
            or str(policy["policy_sha256"]) != GOVERNANCE_POLICY_HASH
            or str(policy["schema_version"]) != GOVERNANCE_SCHEMA_VERSION
        ):
            raise GovernanceIntegrityError("governance policy integrity failed")
        prior_hash = "0" * 64
        expected_sequence = 1
        journal_states: dict[str, dict[str, object]] = {}
        for row in connection.execute(
            "SELECT sequence,prior_hash,event_hash,event_json FROM adaptive_governance_events_v1 ORDER BY sequence"
        ):
            if int(row["sequence"]) != expected_sequence:
                raise GovernanceIntegrityError("governance journal sequence is discontinuous")
            encoded = str(row["event_json"])
            document = _strict_loads(encoded)
            if not isinstance(document, dict) or set(document) != {"prior_hash", "payload"}:
                raise GovernanceIntegrityError("governance journal envelope is invalid")
            if _canonical(document) != encoded:
                raise GovernanceIntegrityError("governance journal is not canonical")
            if str(row["prior_hash"]) != prior_hash or document["prior_hash"] != prior_hash:
                raise GovernanceIntegrityError("governance journal prior hash differs")
            actual = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
            if not secrets.compare_digest(actual, str(row["event_hash"])):
                raise GovernanceIntegrityError("governance journal event hash differs")
            payload = document["payload"]
            if not isinstance(payload, dict):
                raise GovernanceIntegrityError("governance event payload is invalid")
            state = payload.get("artifact_state")
            if state is not None:
                if not isinstance(state, dict) or "artifact_id" not in state:
                    raise GovernanceIntegrityError("governance state snapshot is invalid")
                journal_states[str(state["artifact_id"])] = state
            prior_hash = actual
            expected_sequence += 1
        database_rows = tuple(
            connection.execute(
                "SELECT * FROM adaptive_governance_artifacts_v1 ORDER BY artifact_id"
            )
        )
        database_states = {
            str(row["artifact_id"]): AutomaticAdaptiveGovernance._state_dict(row)
            for row in database_rows
        }
        if set(database_states) != set(journal_states):
            raise GovernanceIntegrityError("materialized artifact set differs from journal")
        for artifact_id, state in database_states.items():
            if _canonical(state) != _canonical(journal_states[artifact_id]):
                raise GovernanceIntegrityError("materialized artifact state differs from journal")
        paper_rows = [
            row
            for row in database_rows
            if str(row["disposition"]) == ArtifactDisposition.ACTIVE.value
            and str(row["stage"])
            in {
                AdaptiveStage.TINY_PAPER_CANARY.value,
                AdaptiveStage.BOUNDED_PAPER_CHAMPION.value,
            }
        ]
        if len(paper_rows) > 1:
            raise GovernanceIntegrityError("multiple adaptive paper pointers are forbidden")
        pointer = connection.execute(
            "SELECT artifact_id,artifact_sha256 FROM adaptive_governance_pointer_v1 WHERE singleton=1"
        ).fetchone()
        if pointer is None:
            raise GovernanceIntegrityError("adaptive pointer is missing")
        expected_id = None if not paper_rows else str(paper_rows[0]["artifact_id"])
        expected_sha = None if not paper_rows else str(paper_rows[0]["artifact_sha256"])
        if pointer["artifact_id"] != expected_id or pointer["artifact_sha256"] != expected_sha:
            raise GovernanceIntegrityError("adaptive pointer differs from verified artifact state")

    @staticmethod
    def _status_from_row(row: sqlite3.Row) -> ArtifactStatus:
        return ArtifactStatus(
            artifact_id=str(row["artifact_id"]),
            artifact_sha256=str(row["artifact_sha256"]),
            stage=AdaptiveStage(str(row["stage"])),
            disposition=ArtifactDisposition(str(row["disposition"])),
            revision=int(row["revision"]),
            registered_at_utc=datetime.fromisoformat(str(row["registered_at_utc"])),
            updated_at_utc=datetime.fromisoformat(str(row["updated_at_utc"])),
            last_evidence_id=(
                None if row["last_evidence_id"] is None else str(row["last_evidence_id"])
            ),
            last_evidence_sha256=(
                None
                if row["last_evidence_sha256"] is None
                else str(row["last_evidence_sha256"])
            ),
            last_evidence_valid_until_utc=(
                None
                if row["last_evidence_valid_until_utc"] is None
                else datetime.fromisoformat(str(row["last_evidence_valid_until_utc"]))
            ),
            last_reason_code=str(row["last_reason_code"]),
        )

    def status(self, artifact_id: str) -> ArtifactStatus:
        artifact_id = _require_identifier(artifact_id, "artifact_id")
        with self._connection() as connection:
            self._verify_locked(connection)
            row = connection.execute(
                "SELECT * FROM adaptive_governance_artifacts_v1 WHERE artifact_id=?",
                (artifact_id,),
            ).fetchone()
            if row is None:
                raise EvidenceRejected("artifact is not registered")
            return self._status_from_row(row)

    @classmethod
    def _artifact_kind_locked(
        cls, connection: sqlite3.Connection, artifact_id: str
    ) -> str:
        kind = "MODEL_ARTIFACT"
        found = False
        for payload in cls._payloads_locked(connection):
            state = payload.get("artifact_state")
            state_id = state.get("artifact_id") if isinstance(state, dict) else None
            if state_id != artifact_id:
                continue
            candidate = payload.get("artifact_kind")
            if candidate is None and isinstance(payload.get("artifact"), dict):
                candidate = payload["artifact"].get("artifact_kind")
            if candidate is not None:
                if candidate not in {"MODEL_ARTIFACT", "STRATEGY_DATA"}:
                    raise GovernanceIntegrityError("artifact kind is not recognized")
                kind = str(candidate)
            found = True
        if not found:
            raise GovernanceIntegrityError("artifact has no journaled registration")
        return kind

    def artifact_kind(self, artifact_id: str) -> str:
        """Return the hash-journaled artifact class, defaulting legacy rows safely."""

        artifact_id = _require_identifier(artifact_id, "artifact_id")
        with self._connection() as connection:
            self._verify_locked(connection)
            return self._artifact_kind_locked(connection, artifact_id)

    def register_artifact(self, artifact: GovernedArtifact) -> ArtifactStatus:
        now = self._now_utc()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                self._verify_locked(connection)
                existing = connection.execute(
                    "SELECT * FROM adaptive_governance_artifacts_v1 WHERE artifact_id=?",
                    (artifact.artifact_id,),
                ).fetchone()
                if existing is not None:
                    event_type = (
                        "artifact_registration_replayed"
                        if str(existing["artifact_sha256"]) == artifact.artifact_sha256
                        else "artifact_registration_conflict"
                    )
                    self._append_event(
                        connection,
                        {
                            "event_type": event_type,
                            "occurred_at_utc": now,
                            "artifact_id": artifact.artifact_id,
                            "attempted_artifact_sha256": artifact.artifact_sha256,
                        },
                    )
                    connection.execute("COMMIT")
                    if event_type == "artifact_registration_conflict":
                        raise ArtifactConflict("artifact ID is already bound to different content")
                    return self._status_from_row(existing)
                connection.execute(
                    """
                    INSERT INTO adaptive_governance_artifacts_v1(
                        artifact_id,artifact_sha256,stage,disposition,revision,
                        registered_at_utc,updated_at_utc,last_evidence_id,
                        last_evidence_sha256,last_evidence_valid_until_utc,last_reason_code
                    ) VALUES(?,?,?,?,0,?,?,NULL,NULL,NULL,?)
                    """,
                    (
                        artifact.artifact_id,
                        artifact.artifact_sha256,
                        AdaptiveStage.RESEARCH.value,
                        ArtifactDisposition.ACTIVE.value,
                        now.isoformat(),
                        now.isoformat(),
                        "ARTIFACT_REGISTERED_SHADOW_ONLY",
                    ),
                )
                row = connection.execute(
                    "SELECT * FROM adaptive_governance_artifacts_v1 WHERE artifact_id=?",
                    (artifact.artifact_id,),
                ).fetchone()
                assert row is not None
                self._append_event(
                    connection,
                    {
                        "event_type": "artifact_registered",
                        "occurred_at_utc": now,
                        "artifact": artifact.to_dict(),
                        "artifact_kind": "MODEL_ARTIFACT",
                        "registration_origin": "AUTOMATED_GOVERNED_RESEARCH_PIPELINE",
                        "artifact_state": self._state_dict(row),
                    },
                )
                connection.execute("COMMIT")
                return self._status_from_row(row)
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise

    def register_shadow_artifact(
        self,
        *,
        artifact_id: str,
        artifact_sha256: str,
        registration_evidence_sha256s: Sequence[str],
        artifact_kind: str = "STRATEGY_DATA",
    ) -> ArtifactStatus:
        """Register immutable arena strategy data directly into live shadow.

        This is a control-plane lifecycle registration only.  It grants no
        interpreter or order authority, and it cannot occupy the exclusive
        adaptive paper pointer until separately attested machine gates pass.
        """

        artifact_id = _require_identifier(artifact_id, "artifact_id")
        artifact_sha256 = _require_sha256(artifact_sha256, "artifact_sha256")
        if artifact_kind != "STRATEGY_DATA":
            raise EvidenceRejected("automatic shadow registration accepts strategy data only")
        evidence_hashes = tuple(
            _require_sha256(value, "registration_evidence_sha256")
            for value in registration_evidence_sha256s
        )
        if not evidence_hashes or len(evidence_hashes) != len(set(evidence_hashes)):
            raise EvidenceRejected("shadow registration requires unique content evidence")
        now = self._now_utc()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                self._verify_locked(connection)
                existing = connection.execute(
                    "SELECT * FROM adaptive_governance_artifacts_v1 WHERE artifact_id=?",
                    (artifact_id,),
                ).fetchone()
                if existing is not None:
                    conflict = bool(
                        str(existing["artifact_sha256"]) != artifact_sha256
                        or self._artifact_kind_locked(connection, artifact_id)
                        != artifact_kind
                    )
                    self._append_event(
                        connection,
                        {
                            "event_type": (
                                "shadow_registration_conflict"
                                if conflict
                                else "shadow_registration_replayed"
                            ),
                            "occurred_at_utc": now,
                            "artifact_id": artifact_id,
                            "attempted_artifact_sha256": artifact_sha256,
                            "artifact_kind": artifact_kind,
                            "registration_evidence_sha256s": evidence_hashes,
                        },
                    )
                    connection.execute("COMMIT")
                    if conflict:
                        raise ArtifactConflict(
                            "artifact ID is already bound to different content"
                        )
                    return self._status_from_row(existing)
                connection.execute(
                    """
                    INSERT INTO adaptive_governance_artifacts_v1(
                        artifact_id,artifact_sha256,stage,disposition,revision,
                        registered_at_utc,updated_at_utc,last_evidence_id,
                        last_evidence_sha256,last_evidence_valid_until_utc,last_reason_code
                    ) VALUES(?,?,?,?,0,?,?,NULL,NULL,NULL,?)
                    """,
                    (
                        artifact_id,
                        artifact_sha256,
                        AdaptiveStage.LIVE_SHADOW.value,
                        ArtifactDisposition.ACTIVE.value,
                        now.isoformat(),
                        now.isoformat(),
                        "ARENA_WINNER_REGISTERED_LIVE_SHADOW_AUTOMATICALLY",
                    ),
                )
                row = connection.execute(
                    "SELECT * FROM adaptive_governance_artifacts_v1 WHERE artifact_id=?",
                    (artifact_id,),
                ).fetchone()
                assert row is not None
                self._append_event(
                    connection,
                    {
                        "event_type": "arena_winner_registered_live_shadow_automatically",
                        "occurred_at_utc": now,
                        "artifact_id": artifact_id,
                        "artifact_sha256": artifact_sha256,
                        "artifact_kind": artifact_kind,
                        "registration_evidence_sha256s": evidence_hashes,
                        "interpreter_authority": "NONE_STAGE_1",
                        "paper_order_authority": "NONE_CONTROL_PLANE_ONLY",
                        "live_money_authority": LIVE_MONEY_AUTHORITY,
                        "artifact_state": self._state_dict(row),
                    },
                )
                connection.execute("COMMIT")
                return self._status_from_row(row)
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise

    @staticmethod
    def _payloads_locked(connection: sqlite3.Connection) -> tuple[dict[str, object], ...]:
        payloads: list[dict[str, object]] = []
        for row in connection.execute(
            "SELECT event_json FROM adaptive_governance_events_v1 ORDER BY sequence"
        ):
            document = _strict_loads(str(row["event_json"]))
            if not isinstance(document, dict) or not isinstance(document.get("payload"), dict):
                raise GovernanceIntegrityError("governance event payload is invalid")
            payloads.append(dict(document["payload"]))
        return tuple(payloads)

    def register_research_trial(self, attempt: ResearchTrialAttempt) -> str:
        """Append a complete trial before metrics are viewed or training starts."""

        now = self._now_utc()
        if attempt.registered_at_utc > now:
            raise EvidenceRejected("research trial registration is future-dated")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                self._verify_locked(connection)
                registrations = [
                    payload
                    for payload in self._payloads_locked(connection)
                    if payload.get("event_type") == "research_trial_registered"
                    and payload.get("trial_id") == attempt.trial_id
                ]
                if registrations:
                    same = registrations[-1].get("trial_sha256") == attempt.trial_sha256
                    event_hash = self._append_event(
                        connection,
                        {
                            "event_type": (
                                "research_trial_registration_replayed"
                                if same
                                else "research_trial_registration_conflict"
                            ),
                            "occurred_at_utc": now,
                            "trial_id": attempt.trial_id,
                            "attempted_trial_sha256": attempt.trial_sha256,
                        },
                    )
                    connection.execute("COMMIT")
                    if not same:
                        raise ArtifactConflict(
                            "research trial ID is bound to a different preregistration"
                        )
                    return event_hash
                event_hash = self._append_event(
                    connection,
                    {
                        "event_type": "research_trial_registered",
                        "occurred_at_utc": now,
                        "trial_id": attempt.trial_id,
                        "trial_sha256": attempt.trial_sha256,
                        "trial": attempt.to_dict(),
                        "metrics_viewed": False,
                        "automatic_mutation_scope": AUTOMATIC_MUTATION_SCOPE,
                    },
                )
                connection.execute("COMMIT")
                return event_hash
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise

    def record_research_trial_result(
        self,
        trial_id: str,
        *,
        outcome: ResearchTrialOutcome,
        result_report_sha256: str,
        completed_at_utc: datetime,
        reason_codes: Sequence[str] = (),
    ) -> str:
        """Append a terminal result, retaining failed and abandoned trials forever."""

        trial_id = _require_identifier(trial_id, "trial_id")
        outcome = ResearchTrialOutcome(outcome)
        result_report_sha256 = _require_sha256(
            result_report_sha256, "result_report_sha256"
        )
        completed = _require_utc(completed_at_utc, "completed_at_utc")
        reasons = tuple(_require_identifier(item, "reason_code") for item in reason_codes)
        if outcome is not ResearchTrialOutcome.COMPLETED and not reasons:
            raise EvidenceRejected("failed or abandoned trials require a reason code")
        now = self._now_utc()
        if completed > now:
            raise EvidenceRejected("research trial completion is future-dated")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                self._verify_locked(connection)
                payloads = self._payloads_locked(connection)
                self._append_event(
                    connection,
                    {
                        "event_type": "research_trial_result_attempted",
                        "occurred_at_utc": now,
                        "trial_id": trial_id,
                        "outcome": outcome.value,
                        "result_report_sha256": result_report_sha256,
                    },
                )
                registrations = [
                    payload
                    for payload in payloads
                    if payload.get("event_type") == "research_trial_registered"
                    and payload.get("trial_id") == trial_id
                ]
                if not registrations:
                    event_hash = self._append_event(
                        connection,
                        {
                            "event_type": "research_trial_result_rejected",
                            "occurred_at_utc": now,
                            "trial_id": trial_id,
                            "reason_codes": ("TRIAL_NOT_PREREGISTERED",),
                        },
                    )
                    connection.execute("COMMIT")
                    raise EvidenceRejected(
                        "research trial must be registered before metrics"
                    )
                trial_document = registrations[-1].get("trial")
                if not isinstance(trial_document, dict):
                    raise GovernanceIntegrityError(
                        "research trial registration payload is invalid"
                    )
                registered_at = datetime.fromisoformat(
                    str(trial_document["registered_at_utc"])
                )
                if completed < registered_at:
                    self._append_event(
                        connection,
                        {
                            "event_type": "research_trial_result_rejected",
                            "occurred_at_utc": now,
                            "trial_id": trial_id,
                            "reason_codes": ("RESULT_PRECEDES_PREREGISTRATION",),
                        },
                    )
                    connection.execute("COMMIT")
                    raise EvidenceRejected(
                        "research trial result predates preregistration"
                    )
                prior_results = [
                    payload
                    for payload in payloads
                    if payload.get("event_type") == "research_trial_result"
                    and payload.get("trial_id") == trial_id
                ]
                if prior_results:
                    same = (
                        prior_results[-1].get("outcome") == outcome.value
                        and prior_results[-1].get("result_report_sha256")
                        == result_report_sha256
                        and tuple(prior_results[-1].get("reason_codes", ())) == reasons
                    )
                    event_hash = self._append_event(
                        connection,
                        {
                            "event_type": (
                                "research_trial_result_replayed"
                                if same
                                else "research_trial_result_conflict"
                            ),
                            "occurred_at_utc": now,
                            "trial_id": trial_id,
                            "outcome": outcome.value,
                            "result_report_sha256": result_report_sha256,
                        },
                    )
                    connection.execute("COMMIT")
                    if not same:
                        raise ArtifactConflict("research trial result is immutable")
                    return event_hash
                event_hash = self._append_event(
                    connection,
                    {
                        "event_type": "research_trial_result",
                        "occurred_at_utc": now,
                        "trial_id": trial_id,
                        "trial_sha256": registrations[-1]["trial_sha256"],
                        "outcome": outcome.value,
                        "result_report_sha256": result_report_sha256,
                        "completed_at_utc": completed,
                        "reason_codes": reasons,
                    },
                )
                connection.execute("COMMIT")
                return event_hash
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise

    def _begin_attempt(
        self, report: MachineEvidenceReport, operation: str
    ) -> ArtifactStatus:
        report.verify()
        now = self._now_utc()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                self._verify_locked(connection)
                row = connection.execute(
                    "SELECT * FROM adaptive_governance_artifacts_v1 WHERE artifact_id=?",
                    (report.artifact_id,),
                ).fetchone()
                if row is None:
                    raise EvidenceRejected("evidence artifact is not registered")
                status = self._status_from_row(row)
                self._append_event(
                    connection,
                    {
                        "event_type": "governance_evaluation_attempted",
                        "occurred_at_utc": now,
                        "operation": operation,
                        "artifact_id": report.artifact_id,
                        "artifact_sha256": report.artifact_sha256,
                        "evidence_id": report.evidence_id,
                        "evidence_sha256": report.evidence_sha256,
                        "current_stage_claim": report.current_stage.value,
                        "target_stage_claim": report.target_stage.value,
                        "starting_revision": status.revision,
                    },
                )
                connection.execute("COMMIT")
                return status
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise

    def _machine_attestation(
        self, report: MachineEvidenceReport, now: datetime
    ) -> tuple[MachineEvidenceAttestation | None, str | None]:
        if self._authority is None:
            return None, "MACHINE_EVIDENCE_AUTHORITY_UNAVAILABLE"
        try:
            attestation = self._authority.verify(report, now_utc=now)
            if not isinstance(attestation, MachineEvidenceAttestation):
                raise EvidenceRejected("machine authority returned an invalid attestation type")
            attestation.verify_binding(report, now)
        except Exception:
            return None, "MACHINE_EVIDENCE_AUTHORITY_REJECTED"
        return attestation, None

    @staticmethod
    def _failed_gate_codes(report: MachineEvidenceReport) -> tuple[str, ...]:
        return tuple(
            f"GATE_{gate.upper()}_FAILED"
            for gate in MANDATORY_GATES
            if report.gate_results[gate] is not True
        )

    @staticmethod
    def _threshold_codes(
        report: MachineEvidenceReport, policy: FixedGatePolicy
    ) -> tuple[str, ...]:
        failed: list[str] = []
        if report.evidence_kind is not policy.evidence_kind:
            failed.append("EVIDENCE_KIND_MISMATCH")
        if report.independent_sessions < policy.minimum_sessions:
            failed.append("MINIMUM_INDEPENDENT_SESSIONS_NOT_MET")
        if report.independent_opportunities < policy.minimum_opportunities:
            failed.append("MINIMUM_INDEPENDENT_OPPORTUNITIES_NOT_MET")
        if report.chronological_folds < policy.minimum_chronological_folds:
            failed.append("MINIMUM_CHRONOLOGICAL_FOLDS_NOT_MET")
        return tuple(failed)

    def _update_state_locked(
        self,
        connection: sqlite3.Connection,
        prior: ArtifactStatus,
        *,
        stage: AdaptiveStage,
        disposition: ArtifactDisposition,
        reason_code: str,
        now: datetime,
        report: MachineEvidenceReport | None,
        authority_verified: bool,
    ) -> sqlite3.Row:
        evidence_id = prior.last_evidence_id
        evidence_sha = prior.last_evidence_sha256
        valid_until = prior.last_evidence_valid_until_utc
        if report is not None and authority_verified:
            evidence_id = report.evidence_id
            evidence_sha = report.evidence_sha256
            valid_until = report.valid_until_utc
        connection.execute(
            """
            UPDATE adaptive_governance_artifacts_v1
            SET stage=?, disposition=?, revision=revision+1, updated_at_utc=?,
                last_evidence_id=?, last_evidence_sha256=?,
                last_evidence_valid_until_utc=?, last_reason_code=?
            WHERE artifact_id=? AND revision=?
            """,
            (
                stage.value,
                disposition.value,
                now.isoformat(),
                evidence_id,
                evidence_sha,
                None if valid_until is None else valid_until.isoformat(),
                reason_code,
                prior.artifact_id,
                prior.revision,
            ),
        )
        changed = connection.execute("SELECT changes()").fetchone()[0]
        if int(changed) != 1:
            raise GovernanceIntegrityError("artifact revision changed during evaluation")
        paper_active = disposition is ArtifactDisposition.ACTIVE and stage in {
            AdaptiveStage.TINY_PAPER_CANARY,
            AdaptiveStage.BOUNDED_PAPER_CHAMPION,
        }
        if paper_active:
            pointer = connection.execute(
                "SELECT artifact_id FROM adaptive_governance_pointer_v1 WHERE singleton=1"
            ).fetchone()
            if pointer is None or pointer["artifact_id"] not in (None, prior.artifact_id):
                raise GovernanceIntegrityError("another adaptive paper artifact is already active")
            connection.execute(
                "UPDATE adaptive_governance_pointer_v1 SET artifact_id=?,artifact_sha256=?,updated_at_utc=? WHERE singleton=1",
                (prior.artifact_id, prior.artifact_sha256, now.isoformat()),
            )
        else:
            connection.execute(
                """
                UPDATE adaptive_governance_pointer_v1
                SET artifact_id=NULL,artifact_sha256=NULL,updated_at_utc=?
                WHERE singleton=1 AND artifact_id=?
                """,
                (now.isoformat(), prior.artifact_id),
            )
        row = connection.execute(
            "SELECT * FROM adaptive_governance_artifacts_v1 WHERE artifact_id=?",
            (prior.artifact_id,),
        ).fetchone()
        assert row is not None
        return row

    def _finalize_evaluation(
        self,
        prior: ArtifactStatus,
        report: MachineEvidenceReport,
        *,
        attestation: MachineEvidenceAttestation | None,
        authority_failure: str | None,
        health: bool,
    ) -> GovernanceEvaluation:
        now = self._now_utc()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                self._verify_locked(connection)
                row = connection.execute(
                    "SELECT * FROM adaptive_governance_artifacts_v1 WHERE artifact_id=?",
                    (report.artifact_id,),
                ).fetchone()
                if row is None:
                    raise EvidenceRejected("artifact disappeared during evaluation")
                current = self._status_from_row(row)
                reasons: tuple[str, ...]
                outcome: EvaluationOutcome
                stage = current.stage
                disposition = current.disposition
                verified = attestation is not None
                verified_for_state = verified and (
                    current.revision == prior.revision
                    and current.stage is prior.stage
                    and current.artifact_sha256 == report.artifact_sha256
                    and report.current_stage is current.stage
                    and report.created_at_utc <= now <= report.valid_until_utc
                )
                if (
                    current.revision != prior.revision
                    or current.stage is not prior.stage
                    or current.artifact_sha256 != report.artifact_sha256
                    or report.current_stage is not current.stage
                ):
                    reasons = ("STALE_OR_CONFLICTING_EVALUATION",)
                    outcome = EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE
                elif current.disposition is not ArtifactDisposition.ACTIVE:
                    reasons = ("ARTIFACT_NOT_ACTIVE",)
                    outcome = EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE
                elif not report.created_at_utc <= now <= report.valid_until_utc:
                    reasons = ("EVIDENCE_STALE_OR_FUTURE_DATED",)
                    if health and current.stage in {
                        AdaptiveStage.TINY_PAPER_CANARY,
                        AdaptiveStage.BOUNDED_PAPER_CHAMPION,
                    }:
                        stage = AdaptiveStage.LIVE_SHADOW
                        disposition = ArtifactDisposition.QUARANTINED
                        outcome = EvaluationOutcome.DEMOTED_TO_SHADOW
                    else:
                        outcome = EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE
                elif authority_failure is not None:
                    reasons = (authority_failure,)
                    if health and current.stage in {
                        AdaptiveStage.TINY_PAPER_CANARY,
                        AdaptiveStage.BOUNDED_PAPER_CHAMPION,
                    }:
                        stage = AdaptiveStage.LIVE_SHADOW
                        disposition = ArtifactDisposition.QUARANTINED
                        outcome = EvaluationOutcome.DEMOTED_TO_SHADOW
                    else:
                        outcome = EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE
                elif (
                    not health
                    and attestation is not None
                    and getattr(
                        self._authority,
                        "automatic_advancement_enabled",
                        True,
                    )
                    is False
                ):
                    reasons = ("AUTOMATIC_ADVANCEMENT_HELD_SHADOW_ONLY",)
                    outcome = EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE
                else:
                    gate_failures = self._failed_gate_codes(report)
                    if gate_failures:
                        reasons = gate_failures
                        if current.stage in {
                            AdaptiveStage.TINY_PAPER_CANARY,
                            AdaptiveStage.BOUNDED_PAPER_CHAMPION,
                        }:
                            stage = AdaptiveStage.LIVE_SHADOW
                            disposition = ArtifactDisposition.QUARANTINED
                            outcome = EvaluationOutcome.DEMOTED_TO_SHADOW
                        else:
                            disposition = ArtifactDisposition.REJECTED
                            outcome = EvaluationOutcome.REJECTED
                    elif health:
                        reasons = ("ALL_MANDATORY_HEALTH_GATES_PASSED",)
                        outcome = EvaluationOutcome.HEALTHY
                    else:
                        policy = FIXED_GATE_POLICIES.get(
                            (current.stage, report.target_stage)
                        )
                        if policy is None:
                            reasons = ("NON_ADJACENT_FIXED_PROGRESSION",)
                            outcome = EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE
                        else:
                            threshold_failures = self._threshold_codes(report, policy)
                            if threshold_failures:
                                reasons = threshold_failures
                                outcome = EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE
                            else:
                                pointer = connection.execute(
                                    "SELECT artifact_id FROM adaptive_governance_pointer_v1 WHERE singleton=1"
                                ).fetchone()
                                if (
                                    report.target_stage
                                    in {
                                        AdaptiveStage.TINY_PAPER_CANARY,
                                        AdaptiveStage.BOUNDED_PAPER_CHAMPION,
                                    }
                                    and pointer is not None
                                    and pointer["artifact_id"] not in (None, current.artifact_id)
                                ):
                                    reasons = ("EXCLUSIVE_ADAPTIVE_PAPER_POINTER_OCCUPIED",)
                                    outcome = EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE
                                else:
                                    stage = report.target_stage
                                    reasons = ("FIXED_MACHINE_GATES_PASSED",)
                                    outcome = EvaluationOutcome.ADVANCED
                reason_code = reasons[0]
                updated = self._update_state_locked(
                    connection,
                    current,
                    stage=stage,
                    disposition=disposition,
                    reason_code=reason_code,
                    now=now,
                    report=report,
                    authority_verified=verified_for_state,
                )
                event_type = {
                    EvaluationOutcome.ADVANCED: "artifact_advanced_automatically",
                    EvaluationOutcome.HEALTHY: "artifact_health_verified",
                    EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE: "artifact_advancement_held",
                    EvaluationOutcome.REJECTED: "artifact_rejected_automatically",
                    EvaluationOutcome.DEMOTED_TO_SHADOW: "artifact_demoted_automatically",
                }[outcome]
                receipt_sha256 = self._append_event(
                    connection,
                    {
                        "event_type": event_type,
                        "occurred_at_utc": now,
                        "artifact_id": report.artifact_id,
                        "evidence_id": report.evidence_id,
                        "evidence_sha256": report.evidence_sha256,
                        "machine_attestation_id": (
                            None if attestation is None else attestation.attestation_id
                        ),
                        "machine_attestation_sha256": (
                            None if attestation is None else attestation.attestation_sha256
                        ),
                        "machine_authority_id": (
                            None if attestation is None else attestation.authority_id
                        ),
                        "machine_policy_sha256": getattr(
                            self._authority, "policy_sha256", None
                        ),
                        "source_report_sha256s": report.source_report_sha256s,
                        "gate_report_sha256s": dict(report.gate_report_sha256s),
                        "gate_results": dict(report.gate_results),
                        "outcome": outcome.value,
                        "reason_codes": reasons,
                        "artifact_state": self._state_dict(updated),
                    },
                )
                connection.execute("COMMIT")
                status = self._status_from_row(updated)
                return GovernanceEvaluation(
                    artifact_id=status.artifact_id,
                    prior_stage=prior.stage,
                    resulting_stage=status.stage,
                    outcome=outcome,
                    reason_codes=reasons,
                    evidence_id=report.evidence_id,
                    revision=status.revision,
                    receipt_sha256=receipt_sha256,
                )
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise

    def evaluate_advancement(
        self, report: MachineEvidenceReport
    ) -> GovernanceEvaluation:
        if report.purpose is not EvidencePurpose.ADVANCE:
            raise EvidenceRejected("advancement requires ADVANCE evidence")
        prior = self._begin_attempt(report, "ADVANCE")
        now = self._now_utc()
        attestation, failure = self._machine_attestation(report, now)
        return self._finalize_evaluation(
            prior,
            report,
            attestation=attestation,
            authority_failure=failure,
            health=False,
        )

    def monitor_health(self, report: MachineEvidenceReport) -> GovernanceEvaluation:
        if report.purpose is not EvidencePurpose.HEALTH:
            raise EvidenceRejected("health monitoring requires HEALTH evidence")
        prior = self._begin_attempt(report, "HEALTH")
        now = self._now_utc()
        attestation, failure = self._machine_attestation(report, now)
        return self._finalize_evaluation(
            prior,
            report,
            attestation=attestation,
            authority_failure=failure,
            health=True,
        )

    def recover_on_startup(self, artifact_id: str) -> AdaptiveAuthoritySnapshot:
        """Demote stale paper authority on restart; never infer missing evidence."""

        artifact_id = _require_identifier(artifact_id, "artifact_id")
        now = self._now_utc()
        try:
            with self._connection() as connection:
                connection.execute("BEGIN IMMEDIATE")
                self._verify_locked(connection)
                row = connection.execute(
                    "SELECT * FROM adaptive_governance_artifacts_v1 WHERE artifact_id=?",
                    (artifact_id,),
                ).fetchone()
                if row is None:
                    connection.execute("ROLLBACK")
                    return self._shadow_snapshot(None, "ARTIFACT_NOT_REGISTERED")
                status = self._status_from_row(row)
                stale = (
                    status.last_evidence_valid_until_utc is None
                    or now > status.last_evidence_valid_until_utc
                )
                paper_stage = status.stage in {
                    AdaptiveStage.TINY_PAPER_CANARY,
                    AdaptiveStage.BOUNDED_PAPER_CHAMPION,
                }
                if paper_stage and stale:
                    last_gate_hashes: Mapping[str, object] = {}
                    last_source_hashes: Sequence[object] = ()
                    last_machine_policy_sha256: object = None
                    for payload in reversed(self._payloads_locked(connection)):
                        if (
                            payload.get("artifact_id") == artifact_id
                            and isinstance(payload.get("gate_report_sha256s"), dict)
                        ):
                            last_gate_hashes = dict(payload["gate_report_sha256s"])
                            sources = payload.get("source_report_sha256s")
                            if isinstance(sources, list):
                                last_source_hashes = tuple(sources)
                            last_machine_policy_sha256 = payload.get(
                                "machine_policy_sha256"
                            )
                            break
                    updated = self._update_state_locked(
                        connection,
                        status,
                        stage=AdaptiveStage.LIVE_SHADOW,
                        disposition=ArtifactDisposition.QUARANTINED,
                        reason_code="STARTUP_EVIDENCE_STALE_FAIL_CLOSED",
                        now=now,
                        report=None,
                        authority_verified=False,
                    )
                    self._append_event(
                        connection,
                        {
                            "event_type": "artifact_demoted_on_restart",
                            "occurred_at_utc": now,
                            "artifact_id": artifact_id,
                            "reason_codes": ("STARTUP_EVIDENCE_STALE_FAIL_CLOSED",),
                            "last_evidence_sha256": status.last_evidence_sha256,
                            "machine_policy_sha256": last_machine_policy_sha256,
                            "source_report_sha256s": last_source_hashes,
                            "gate_report_sha256s": last_gate_hashes,
                            "artifact_state": self._state_dict(updated),
                        },
                    )
                else:
                    self._append_event(
                        connection,
                        {
                            "event_type": "governance_restart_verified",
                            "occurred_at_utc": now,
                            "artifact_id": artifact_id,
                            "artifact_revision": status.revision,
                        },
                    )
                connection.execute("COMMIT")
        except (GovernanceError, sqlite3.Error):
            return self._shadow_snapshot(artifact_id, "GOVERNANCE_INTEGRITY_FAILURE")
        return self.authority_snapshot(artifact_id)

    @staticmethod
    def _shadow_snapshot(
        artifact_id: str | None, reason_code: str
    ) -> AdaptiveAuthoritySnapshot:
        return AdaptiveAuthoritySnapshot(
            artifact_id=artifact_id,
            artifact_sha256=None,
            stage="UNKNOWN",
            adaptive_model_authority=SHADOW_ONLY,
            paper_overlay_enabled=False,
            allowed_actions=tuple(sorted(action.value for action in MetaAction)),
            deterministic_execution_policy=STRATEGY_ID,
            strategy_edge_claim=STRATEGY_EDGE_CLAIM,
            live_money_authority=LIVE_MONEY_AUTHORITY,
            reason_code=reason_code,
            artifact_kind="UNKNOWN",
            paper_canary_registered=False,
        )

    def authority_snapshot(self, artifact_id: str) -> AdaptiveAuthoritySnapshot:
        """Return a safe capability view; corruption and stale evidence deny paper use."""

        artifact_id = _require_identifier(artifact_id, "artifact_id")
        now = self._now_utc()
        try:
            status = self.status(artifact_id)
            artifact_kind = self.artifact_kind(artifact_id)
            fresh = (
                status.last_evidence_valid_until_utc is not None
                and now <= status.last_evidence_valid_until_utc
            )
            enabled = (
                status.disposition is ArtifactDisposition.ACTIVE
                and status.stage
                in {
                    AdaptiveStage.TINY_PAPER_CANARY,
                    AdaptiveStage.BOUNDED_PAPER_CHAMPION,
                }
                and fresh
            )
            overlay_enabled = enabled and artifact_kind == "MODEL_ARTIFACT"
            if enabled and artifact_kind == "STRATEGY_DATA":
                authority = "PAPER_CANARY_REGISTRATION_CONTROL_PLANE_ONLY"
            elif overlay_enabled and status.stage is AdaptiveStage.TINY_PAPER_CANARY:
                authority = "TINY_PAPER_CANARY_OVERLAY"
            elif overlay_enabled:
                authority = "BOUNDED_PAPER_CHAMPION_OVERLAY"
            else:
                authority = SHADOW_ONLY
            reason = status.last_reason_code
            if not fresh and status.stage in {
                AdaptiveStage.TINY_PAPER_CANARY,
                AdaptiveStage.BOUNDED_PAPER_CHAMPION,
            }:
                reason = "EVIDENCE_STALE_FAIL_CLOSED"
            return AdaptiveAuthoritySnapshot(
                artifact_id=status.artifact_id,
                artifact_sha256=status.artifact_sha256,
                stage=status.stage.value,
                adaptive_model_authority=authority,
                paper_overlay_enabled=overlay_enabled,
                allowed_actions=tuple(sorted(action.value for action in MetaAction)),
                deterministic_execution_policy=STRATEGY_ID,
                strategy_edge_claim=STRATEGY_EDGE_CLAIM,
                live_money_authority=LIVE_MONEY_AUTHORITY,
                reason_code=reason,
                artifact_kind=artifact_kind,
                paper_canary_registered=enabled,
            )
        except (GovernanceError, sqlite3.Error, ValueError):
            return self._shadow_snapshot(artifact_id, "GOVERNANCE_INTEGRITY_FAILURE")

    def ledger_events(self) -> tuple[Mapping[str, object], ...]:
        with self._connection() as connection:
            self._verify_locked(connection)
            return tuple(
                MappingProxyType(dict(_strict_loads(str(row["event_json"]))))
                for row in connection.execute(
                    "SELECT event_json FROM adaptive_governance_events_v1 ORDER BY sequence"
                )
            )


@dataclass(frozen=True, slots=True)
class DeterministicCandidateEnvelope:
    """The immutable Strategy V1 candidate an adaptive model may only constrain."""

    candidate_id: str
    session_id: str
    symbol: str
    side: str
    order_notional: Decimal
    stop_price: Decimal
    strategy_specification_sha256: str
    risk_policy_sha256: str
    strategy_id: str = STRATEGY_ID

    def __post_init__(self) -> None:
        object.__setattr__(self, "candidate_id", _require_identifier(self.candidate_id, "candidate_id"))
        object.__setattr__(self, "session_id", _require_identifier(self.session_id, "session_id"))
        if self.strategy_id != STRATEGY_ID:
            raise EvidenceRejected("adaptive overlay requires frozen Strategy V1")
        symbol = self.symbol.strip().upper()
        if symbol not in STRATEGY_UNIVERSE:
            raise EvidenceRejected("candidate symbol is outside the frozen universe")
        object.__setattr__(self, "symbol", symbol)
        if self.side != STRATEGY_DIRECTION:
            raise EvidenceRejected("Strategy V1 adaptive overlay is long-only")
        notional = Decimal(self.order_notional)
        stop = Decimal(self.stop_price)
        if notional <= 0 or notional > Decimal("25"):
            raise EvidenceRejected("candidate notional exceeds the fixed paper canary bound")
        if stop <= 0:
            raise EvidenceRejected("candidate stop must be positive")
        object.__setattr__(self, "order_notional", notional)
        object.__setattr__(self, "stop_price", stop)
        object.__setattr__(
            self,
            "strategy_specification_sha256",
            _require_sha256(
                self.strategy_specification_sha256, "strategy_specification_sha256"
            ),
        )
        object.__setattr__(self, "risk_policy_sha256", _require_sha256(self.risk_policy_sha256, "risk_policy_sha256"))


@dataclass(frozen=True, slots=True)
class AdaptiveModelOutput:
    """A deliberately narrow output schema with no trade-originating fields."""

    candidate_id: str
    artifact_id: str
    artifact_sha256: str
    action: MetaAction
    participation_factor: Decimal
    produced_at_utc: datetime

    def __post_init__(self) -> None:
        object.__setattr__(self, "candidate_id", _require_identifier(self.candidate_id, "candidate_id"))
        object.__setattr__(self, "artifact_id", _require_identifier(self.artifact_id, "artifact_id"))
        object.__setattr__(self, "artifact_sha256", _require_sha256(self.artifact_sha256, "artifact_sha256"))
        action = MetaAction(self.action)
        factor = Decimal(self.participation_factor)
        if not factor.is_finite() or factor < 0 or factor > 1:
            raise EvidenceRejected("adaptive participation cannot be negative or increase size")
        if action in {MetaAction.ACCEPT, MetaAction.ABSTAIN} and factor != 1:
            raise EvidenceRejected("ACCEPT and ABSTAIN preserve deterministic size")
        if action is MetaAction.VETO and factor != 0:
            raise EvidenceRejected("VETO must reduce deterministic size to zero")
        if action is MetaAction.REDUCE and factor not in META_REDUCTION_FACTORS:
            raise EvidenceRejected("REDUCE factor is outside the fixed allowlist")
        object.__setattr__(self, "action", action)
        object.__setattr__(self, "participation_factor", factor)
        object.__setattr__(self, "produced_at_utc", _require_utc(self.produced_at_utc, "produced_at_utc"))


@dataclass(frozen=True, slots=True)
class BoundedAdaptiveOverlay:
    candidate_id: str
    symbol: str
    side: str
    action: MetaAction
    original_notional: Decimal
    resulting_notional: Decimal
    stop_price: Decimal
    strategy_specification_sha256: str
    risk_policy_sha256: str
    execution_authorized: bool


def apply_adaptive_overlay(
    candidate: DeterministicCandidateEnvelope,
    output: AdaptiveModelOutput,
    authority: AdaptiveAuthoritySnapshot,
    *,
    for_paper_execution: bool,
) -> BoundedAdaptiveOverlay:
    """Apply only a veto/reduction to an already existing deterministic candidate."""

    if output.candidate_id != candidate.candidate_id:
        raise EvidenceRejected("adaptive output cannot originate or replace a candidate")
    if (
        authority.artifact_id != output.artifact_id
        or authority.artifact_sha256 != output.artifact_sha256
    ):
        raise EvidenceRejected("adaptive output artifact differs from governed authority")
    if for_paper_execution and not authority.paper_overlay_enabled:
        raise EvidenceRejected("adaptive artifact remains SHADOW_ONLY")
    resulting = candidate.order_notional * output.participation_factor
    if resulting > candidate.order_notional:
        raise EvidenceRejected("adaptive overlay cannot increase deterministic size")
    return BoundedAdaptiveOverlay(
        candidate_id=candidate.candidate_id,
        symbol=candidate.symbol,
        side=candidate.side,
        action=output.action,
        original_notional=candidate.order_notional,
        resulting_notional=resulting,
        stop_price=candidate.stop_price,
        strategy_specification_sha256=candidate.strategy_specification_sha256,
        risk_policy_sha256=candidate.risk_policy_sha256,
        execution_authorized=for_paper_execution and authority.paper_overlay_enabled,
    )
