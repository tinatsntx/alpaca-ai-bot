"""Sealed machine evidence and proposal ingestion for adaptive paper registration.

This module is a broker-free control plane.  It verifies one hash-pinned gate
policy, content-addressed source and gate reports, and immutable proposal
envelopes before asking :mod:`adaptive_governance` to change lifecycle state.
It never constructs an executor, broker client, order, or source-code update.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
from types import MappingProxyType
from typing import Callable, Mapping

from .adaptive_governance import (
    AdaptiveStage,
    AutomaticAdaptiveGovernance,
    EvidenceKind,
    EvidencePurpose,
    EvidenceRejected,
    GovernanceEvaluation,
    MachineEvidenceAttestation,
    MachineEvidenceReport,
    MANDATORY_GATES,
)


UTC = timezone.utc
POLICY_RELATIVE_PATH = Path(
    "artifacts/baselines/adaptive_machine_gate_policy_v1.json"
)
POLICY_SCHEMA = "adaptive-machine-gate-policy-v1"
POLICY_ID = "adaptive-machine-gate-policy-20260804-v1"
POLICY_CONTENT_SHA256 = "0981ed9609f405c9d34b796147f92f2546102c2339706fb4fed2ac0286338c48"
POLICY_BYTE_SHA256 = "ac746cec2c779bde7a0042efb3a0eee43f214668b3327ca34dc44d9244e8b42c"
GATE_EVIDENCE_SCHEMA = "adaptive-machine-gate-evidence-v1"
SOURCE_EVIDENCE_SCHEMA = "adaptive-source-evidence-v1"
HOLDOUT_LEDGER_EVIDENCE_SCHEMA = "weekly-holdout-access-ledger-event-v1"
PROMOTION_PROPOSAL_SCHEMA = "adaptive-machine-promotion-proposal-v1"
ARENA_ARTIFACT_SCHEMA = "arena-strategy-data-v1"
ARENA_STRATEGY_ID = "ARENA_STRATEGY_DATA_V1"
MACHINE_GATE_PRODUCER_ID = "sealed_gate_evaluator_v1"
MAX_EVIDENCE_BYTES = 5 * 1024 * 1024
MAX_PROPOSAL_BYTES = 512 * 1024

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_FORBIDDEN_KEYS = frozenset(
    {
        "account_id",
        "api_key",
        "authorization",
        "command",
        "destination",
        "password",
        "prompt",
        "provider_payload",
        "raw_social_text",
        "raw_text",
        "reasoning",
        "secret",
        "token",
        "url",
    }
)

_POLICY_METRICS: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        "data_quality": (
            "holdout_score_bps",
            "holdout_sample_count",
            "evidence_maturity_days",
        ),
        "drift": (
            "live_shadow_sessions",
            "live_shadow_decisions",
            "shadow_realized_divergence_bps",
        ),
        "drawdown": ("maximum_drawdown_bps",),
        "execution_cost": ("turnover_bps_per_session",),
    }
)


class AdaptivePromotionError(RuntimeError):
    """A sealed policy, evidence record, or proposal failed verification."""


class ProposalRejected(AdaptivePromotionError):
    """A proposal was malformed, tampered, stale, or not content addressed."""


def _strict_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise AdaptivePromotionError("strict JSON contains a duplicate key")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise AdaptivePromotionError(f"non-finite JSON constant {value!r} is forbidden")


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _parse_document(raw: bytes, *, description: str) -> dict[str, object]:
    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_strict_object,
            parse_constant=_reject_constant,
        )
    except (UnicodeError, json.JSONDecodeError, ValueError) as exc:
        raise AdaptivePromotionError(f"{description} is not strict UTF-8 JSON") from exc
    if not isinstance(value, dict):
        raise AdaptivePromotionError(f"{description} must be a JSON object")
    return value


def _require_sha256(value: object, field: str) -> str:
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise AdaptivePromotionError(f"{field} must be a lowercase SHA-256")
    return value


def _require_identifier(value: object, field: str) -> str:
    if not isinstance(value, str) or _IDENTIFIER_RE.fullmatch(value) is None:
        raise AdaptivePromotionError(f"{field} must be a bounded identifier")
    return value


def _require_int(value: object, field: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise AdaptivePromotionError(f"{field} must be an integer >= {minimum}")
    return value


def _require_signed_int(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise AdaptivePromotionError(f"{field} must be an integer")
    return value


def _parse_utc(value: object, field: str) -> datetime:
    if not isinstance(value, str):
        raise AdaptivePromotionError(f"{field} must be an ISO-8601 timestamp")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise AdaptivePromotionError(f"{field} must be an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise AdaptivePromotionError(f"{field} must be timezone-aware")
    return parsed.astimezone(UTC)


def _assert_secret_safe(value: object, *, depth: int = 0) -> None:
    if depth > 32:
        raise AdaptivePromotionError("evidence JSON nesting exceeds the bound")
    if isinstance(value, Mapping):
        for key, item in value.items():
            if str(key).casefold() in _FORBIDDEN_KEYS:
                raise AdaptivePromotionError("evidence contains a forbidden sensitive field")
            _assert_secret_safe(item, depth=depth + 1)
    elif isinstance(value, list):
        if len(value) > 100_000:
            raise AdaptivePromotionError("evidence JSON array exceeds the bound")
        for item in value:
            _assert_secret_safe(item, depth=depth + 1)


def _atomic_publish(path: Path, raw: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if path.is_symlink() or path.read_bytes() != raw:
            raise AdaptivePromotionError("immutable content-addressed record conflicts")
        return path
    temporary = path.parent / f".{path.name}.{os.getpid()}.tmp"
    descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        view = memoryview(raw)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("durable write made no progress")
            view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    try:
        os.link(temporary, path)
    except FileExistsError:
        if path.is_symlink() or path.read_bytes() != raw:
            raise AdaptivePromotionError("immutable content-addressed record conflicts")
    finally:
        temporary.unlink(missing_ok=True)
    return path


def publish_content_addressed_json(root: Path, value: Mapping[str, object]) -> Path:
    """Append one canonical, secret-safe JSON document under its byte hash."""

    material = dict(value)
    _assert_secret_safe(material)
    raw = _canonical_bytes(material)
    if not 1 <= len(raw) <= MAX_EVIDENCE_BYTES:
        raise AdaptivePromotionError("content-addressed evidence size is invalid")
    digest = hashlib.sha256(raw).hexdigest()
    return _atomic_publish(Path(root).resolve() / f"{digest}.json", raw)


@dataclass(frozen=True, slots=True)
class SealedMachineGatePolicy:
    path: Path
    content_sha256: str
    byte_sha256: str
    minimum_holdout_score_bps: int
    minimum_holdout_sample_count: int
    minimum_live_shadow_sessions: int
    minimum_live_shadow_decisions: int
    maximum_shadow_realized_divergence_bps: int
    maximum_drawdown_bps: int
    maximum_turnover_bps_per_session: int
    minimum_evidence_maturity_days: int


def load_sealed_machine_gate_policy(repository_root: Path) -> SealedMachineGatePolicy:
    """Load the sole production policy from its fixed repository-relative path."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*POLICY_RELATIVE_PATH.parts)
    try:
        resolved = path.resolve(strict=True)
        resolved.relative_to(root)
        if resolved != path or path.is_symlink() or not path.is_file():
            raise AdaptivePromotionError("sealed machine gate policy path is unsafe")
        raw = path.read_bytes()
    except (OSError, ValueError) as exc:
        raise AdaptivePromotionError("sealed machine gate policy is unavailable") from exc
    byte_sha256 = hashlib.sha256(raw).hexdigest()
    if not secrets.compare_digest(byte_sha256, POLICY_BYTE_SHA256):
        raise AdaptivePromotionError("sealed machine gate policy byte hash differs")
    document = _parse_document(raw, description="sealed machine gate policy")
    expected = {
        "schema_version",
        "policy_id",
        "status",
        "amendment_revision",
        "authority",
        "gates",
        "evidence_contract",
        "integrity",
    }
    if set(document) != expected:
        raise AdaptivePromotionError("sealed machine gate policy schema is not exact")
    integrity = document.get("integrity")
    authority = document.get("authority")
    gates = document.get("gates")
    contract = document.get("evidence_contract")
    if not all(isinstance(item, Mapping) for item in (integrity, authority, gates, contract)):
        raise AdaptivePromotionError("sealed machine gate policy structure is invalid")
    assert isinstance(integrity, Mapping)
    assert isinstance(authority, Mapping)
    assert isinstance(gates, Mapping)
    assert isinstance(contract, Mapping)
    material = {key: value for key, value in document.items() if key != "integrity"}
    content_sha256 = hashlib.sha256(_canonical_bytes(material)).hexdigest()
    if (
        document.get("schema_version") != POLICY_SCHEMA
        or document.get("policy_id") != POLICY_ID
        or document.get("status") != "SEALED_FRAMEWORK_POLICY"
        or document.get("amendment_revision") != "r12"
        or not secrets.compare_digest(content_sha256, POLICY_CONTENT_SHA256)
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_sha256") != content_sha256
        or integrity.get("content_address") != f"sha256:{content_sha256}"
        or authority.get("automatic_shadow_registration") is not True
        or authority.get("automatic_paper_canary_promotion") is not True
        or authority.get("automatic_demotion_on_decay") is not True
        or authority.get("maximum_active_paper_challengers") != 1
        or authority.get("paper_only") is not True
        or authority.get("long_only") is not True
        or authority.get("live_money_execution") != "STRUCTURALLY_FORBIDDEN"
        or authority.get("paper_order_authority") != "NONE_CONTROL_PLANE_ONLY"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or contract.get("holdout_access") != "WEEKLY_ONLY_APPEND_ONLY_LEDGER"
        or contract.get("promotion_requires_every_gate") is not True
        or contract.get("missing_or_tampered_evidence")
        != "REJECT_OR_DEMOTE_TO_LIVE_SHADOW"
        or contract.get("receipt_requires_exact_gate_hashes") is not True
        or contract.get("provider_payloads") != "FORBIDDEN"
        or contract.get("secrets") != "FORBIDDEN"
    ):
        raise AdaptivePromotionError("sealed machine gate policy integrity failed")

    def gate_value(name: str) -> int:
        row = gates.get(name)
        if not isinstance(row, Mapping) or set(row) != {
            "value",
            "comparison",
            "unit",
            "rationale",
        }:
            raise AdaptivePromotionError("sealed machine gate row is invalid")
        value = _require_int(row.get("value"), name)
        if not isinstance(row.get("rationale"), str) or not row.get("rationale"):
            raise AdaptivePromotionError("sealed machine gate rationale is missing")
        return value

    return SealedMachineGatePolicy(
        path=path,
        content_sha256=content_sha256,
        byte_sha256=byte_sha256,
        minimum_holdout_score_bps=gate_value("minimum_holdout_score_bps"),
        minimum_holdout_sample_count=gate_value("minimum_holdout_sample_count"),
        minimum_live_shadow_sessions=gate_value("minimum_live_shadow_sessions"),
        minimum_live_shadow_decisions=gate_value("minimum_live_shadow_decisions"),
        maximum_shadow_realized_divergence_bps=gate_value(
            "maximum_shadow_realized_divergence_bps"
        ),
        maximum_drawdown_bps=gate_value("maximum_drawdown_bps"),
        maximum_turnover_bps_per_session=gate_value(
            "maximum_turnover_bps_per_session"
        ),
        minimum_evidence_maturity_days=gate_value(
            "minimum_evidence_maturity_days"
        ),
    )


class SealedMachineEvidenceAuthority:
    """Re-verify every report and apply the hash-pinned numeric policy."""

    authority_id = "sealed_adaptive_machine_evidence_v1"
    automatic_advancement_enabled = True

    def __init__(self, evidence_root: Path, policy: SealedMachineGatePolicy) -> None:
        self.evidence_root = Path(evidence_root).resolve()
        self.evidence_root.mkdir(parents=True, exist_ok=True)
        if self.evidence_root.is_symlink() or not self.evidence_root.is_dir():
            raise AdaptivePromotionError("machine evidence root is unsafe")
        self.policy = policy
        self.policy_sha256 = policy.content_sha256

    def _document(self, digest: str) -> dict[str, object]:
        digest = _require_sha256(digest, "evidence_sha256")
        path = self.evidence_root / f"{digest}.json"
        try:
            resolved = path.resolve(strict=True)
            resolved.relative_to(self.evidence_root)
            if resolved != path or path.is_symlink() or not path.is_file():
                raise AdaptivePromotionError("machine evidence path is unsafe")
            raw = path.read_bytes()
        except (OSError, ValueError) as exc:
            raise AdaptivePromotionError("machine evidence artifact is missing") from exc
        if not 1 <= len(raw) <= MAX_EVIDENCE_BYTES:
            raise AdaptivePromotionError("machine evidence artifact size is invalid")
        if not secrets.compare_digest(hashlib.sha256(raw).hexdigest(), digest):
            raise AdaptivePromotionError("machine evidence artifact hash mismatch")
        document = _parse_document(raw, description="machine evidence artifact")
        if _canonical_bytes(document) != raw:
            raise AdaptivePromotionError("machine evidence artifact is not canonical")
        _assert_secret_safe(document)
        return document

    def _policy_passed(self, gate: str, metrics: Mapping[str, object]) -> bool:
        if gate == "data_quality":
            return bool(
                _require_signed_int(
                    metrics.get("holdout_score_bps"), "holdout_score_bps"
                )
                >= self.policy.minimum_holdout_score_bps
                and _require_int(
                    metrics.get("holdout_sample_count"), "holdout_sample_count"
                )
                >= self.policy.minimum_holdout_sample_count
                and _require_int(
                    metrics.get("evidence_maturity_days"), "evidence_maturity_days"
                )
                >= self.policy.minimum_evidence_maturity_days
            )
        if gate == "drift":
            return bool(
                _require_int(
                    metrics.get("live_shadow_sessions"), "live_shadow_sessions"
                )
                >= self.policy.minimum_live_shadow_sessions
                and _require_int(
                    metrics.get("live_shadow_decisions"), "live_shadow_decisions"
                )
                >= self.policy.minimum_live_shadow_decisions
                and _require_int(
                    metrics.get("shadow_realized_divergence_bps"),
                    "shadow_realized_divergence_bps",
                )
                <= self.policy.maximum_shadow_realized_divergence_bps
            )
        if gate == "drawdown":
            return bool(
                _require_int(
                    metrics.get("maximum_drawdown_bps"), "maximum_drawdown_bps"
                )
                <= self.policy.maximum_drawdown_bps
            )
        if gate == "execution_cost":
            return bool(
                _require_int(
                    metrics.get("turnover_bps_per_session"),
                    "turnover_bps_per_session",
                )
                <= self.policy.maximum_turnover_bps_per_session
            )
        raise AdaptivePromotionError("gate has no sealed numeric policy")

    def _verify_sources(self, report: MachineEvidenceReport) -> set[str]:
        expected = {
            "schema_version",
            "source_run_id",
            "artifact_id",
            "artifact_sha256",
            "observed_at_utc",
            "evidence_class",
            "weekly_holdout_access",
            "holdout_ledger_event_sha256",
            "paper_fills_used_as_alpha_labels",
            "secret_values_included",
        }
        holdout_sources = 0
        observed_run_ids: list[str] = []
        for digest in report.source_report_sha256s:
            document = self._document(digest)
            if set(document) != expected:
                raise AdaptivePromotionError("machine source evidence schema is not exact")
            run_id = _require_identifier(document.get("source_run_id"), "source_run_id")
            observed = _parse_utc(document.get("observed_at_utc"), "observed_at_utc")
            weekly = document.get("weekly_holdout_access")
            evidence_class = document.get("evidence_class")
            ledger_sha256 = document.get("holdout_ledger_event_sha256")
            if (
                document.get("schema_version") != SOURCE_EVIDENCE_SCHEMA
                or document.get("artifact_id") != report.artifact_id
                or document.get("artifact_sha256") != report.artifact_sha256
                or not report.window_start_utc <= observed <= report.window_end_utc
                or type(weekly) is not bool
                or document.get("paper_fills_used_as_alpha_labels") is not False
                or document.get("secret_values_included") is not False
            ):
                raise AdaptivePromotionError("machine source evidence binding differs")
            if weekly:
                holdout_sources += 1
                ledger_digest = _require_sha256(
                    ledger_sha256, "holdout_ledger_event_sha256"
                )
                ledger = self._document(ledger_digest)
                if set(ledger) != {
                    "schema_version",
                    "source_run_id",
                    "artifact_id",
                    "artifact_sha256",
                    "accessed_at_utc",
                    "access_frequency",
                    "append_only",
                    "secret_values_included",
                }:
                    raise AdaptivePromotionError("holdout ledger evidence schema is not exact")
                accessed = _parse_utc(ledger.get("accessed_at_utc"), "accessed_at_utc")
                if (
                    evidence_class != "WEEKLY_HOLDOUT"
                    or ledger.get("schema_version") != HOLDOUT_LEDGER_EVIDENCE_SCHEMA
                    or ledger.get("source_run_id") != run_id
                    or ledger.get("artifact_id") != report.artifact_id
                    or ledger.get("artifact_sha256") != report.artifact_sha256
                    or ledger.get("access_frequency") != "WEEKLY_ONLY"
                    or ledger.get("append_only") is not True
                    or ledger.get("secret_values_included") is not False
                    or not report.window_start_utc <= accessed <= observed
                ):
                    raise AdaptivePromotionError("holdout ledger evidence binding differs")
            elif evidence_class != "LIVE_SHADOW" or ledger_sha256 is not None:
                raise AdaptivePromotionError("non-holdout source evidence is invalid")
            observed_run_ids.append(run_id)
        if holdout_sources != 1 or tuple(observed_run_ids) != report.source_run_ids:
            raise AdaptivePromotionError("weekly holdout source lineage is not exact")
        if report.window_end_utc - report.window_start_utc < timedelta(
            days=self.policy.minimum_evidence_maturity_days
        ):
            raise AdaptivePromotionError("machine evidence maturity window is too short")
        return set(report.source_report_sha256s)

    def _verify_gate(
        self,
        *,
        gate: str,
        digest: str,
        report: MachineEvidenceReport,
        source_hashes: set[str],
    ) -> None:
        document = self._document(digest)
        expected = {
            "schema_version",
            "policy_content_sha256",
            "artifact_id",
            "artifact_sha256",
            "gate",
            "observed_at_utc",
            "passed",
            "metrics",
            "source_evidence_sha256s",
            "producer_id",
            "secret_values_included",
        }
        if set(document) != expected:
            raise AdaptivePromotionError("machine gate evidence schema is not exact")
        metrics = document.get("metrics")
        sources = document.get("source_evidence_sha256s")
        if not isinstance(metrics, Mapping) or not isinstance(sources, list) or not sources:
            raise AdaptivePromotionError("machine gate evidence structure is invalid")
        expected_metric_names = set(_POLICY_METRICS.get(gate, ()))
        if set(metrics) != expected_metric_names:
            raise AdaptivePromotionError("machine gate metric schema is not exact")
        normalized_sources = tuple(
            _require_sha256(value, "source_evidence_sha256") for value in sources
        )
        if len(normalized_sources) != len(set(normalized_sources)) or not set(
            normalized_sources
        ) <= source_hashes:
            raise AdaptivePromotionError("machine gate source lineage is incomplete")
        for source_digest in normalized_sources:
            self._document(source_digest)
        observed = _parse_utc(document.get("observed_at_utc"), "observed_at_utc")
        if (
            document.get("schema_version") != GATE_EVIDENCE_SCHEMA
            or document.get("policy_content_sha256") != self.policy.content_sha256
            or document.get("artifact_id") != report.artifact_id
            or document.get("artifact_sha256") != report.artifact_sha256
            or document.get("gate") != gate
            or not report.window_start_utc <= observed <= report.created_at_utc
            or document.get("producer_id") != MACHINE_GATE_PRODUCER_ID
            or document.get("secret_values_included") is not False
            or type(document.get("passed")) is not bool
            or document.get("passed") is not report.gate_results[gate]
        ):
            raise AdaptivePromotionError("machine gate evidence binding differs")
        if gate in _POLICY_METRICS and document.get("passed") is not self._policy_passed(
            gate, metrics
        ):
            raise AdaptivePromotionError("machine gate result contradicts sealed policy")

    def verify(
        self, report: MachineEvidenceReport, *, now_utc: datetime
    ) -> MachineEvidenceAttestation:
        report.verify()
        now = now_utc.astimezone(UTC)
        if not report.created_at_utc <= now <= report.valid_until_utc:
            raise EvidenceRejected("machine evidence is stale or future-dated")
        if report.producer_id != MACHINE_GATE_PRODUCER_ID:
            raise EvidenceRejected("machine evidence producer is not sealed")
        source_hashes = self._verify_sources(report)
        for gate in MANDATORY_GATES:
            self._verify_gate(
                gate=gate,
                digest=report.gate_report_sha256s[gate],
                report=report,
                source_hashes=source_hashes,
            )
        return MachineEvidenceAttestation.create(
            report,
            authority_id=self.authority_id,
            attested_at_utc=now,
        )


@dataclass(frozen=True, slots=True)
class LoadedPromotionProposal:
    proposal_sha256: str
    report: MachineEvidenceReport
    artifact_kind: str


class PromotionProposalInbox:
    """Strict, content-addressed inbox; a proposal has no authority by itself."""

    def __init__(
        self,
        inbox_root: Path,
        artifact_root: Path,
        *,
        policy: SealedMachineGatePolicy,
    ) -> None:
        self.inbox_root = Path(inbox_root).resolve()
        self.artifact_root = Path(artifact_root).resolve()
        self.policy = policy
        self.inbox_root.mkdir(parents=True, exist_ok=True)
        self.artifact_root.mkdir(parents=True, exist_ok=True)
        if (
            self.inbox_root.is_symlink()
            or not self.inbox_root.is_dir()
            or self.artifact_root.is_symlink()
            or not self.artifact_root.is_dir()
        ):
            raise AdaptivePromotionError("promotion inbox roots are unsafe")

    def load(self, path: Path) -> LoadedPromotionProposal:
        supplied = Path(path)
        if not supplied.is_absolute():
            supplied = self.inbox_root / supplied
        try:
            supplied.absolute().relative_to(self.inbox_root)
            candidate = supplied.resolve(strict=True)
            candidate.relative_to(self.inbox_root)
        except (OSError, ValueError) as exc:
            raise ProposalRejected("proposal path escapes the inbox") from exc
        if (
            candidate != supplied.absolute()
            or candidate.parent != self.inbox_root
            or candidate.suffix != ".json"
            or candidate.is_symlink()
            or not candidate.is_file()
        ):
            raise ProposalRejected("proposal must be one direct immutable JSON file")
        raw = candidate.read_bytes()
        if not 1 <= len(raw) <= MAX_PROPOSAL_BYTES:
            raise ProposalRejected("proposal size is invalid")
        proposal_sha256 = hashlib.sha256(raw).hexdigest()
        if candidate.stem != proposal_sha256:
            raise ProposalRejected("proposal filename does not match its content hash")
        try:
            document = _parse_document(raw, description="promotion proposal")
        except AdaptivePromotionError as exc:
            raise ProposalRejected(str(exc)) from exc
        if _canonical_bytes(document) != raw:
            raise ProposalRejected("proposal is not canonical JSON")
        expected = {
            "schema_version",
            "proposal_kind",
            "policy_content_sha256",
            "artifact_id",
            "artifact_sha256",
            "artifact_kind",
            "purpose",
            "evidence_kind",
            "current_stage",
            "target_stage",
            "window_start_utc",
            "window_end_utc",
            "created_at_utc",
            "valid_until_utc",
            "independent_sessions",
            "independent_opportunities",
            "chronological_folds",
            "source_run_ids",
            "source_report_sha256s",
            "gate_results",
            "gate_report_sha256s",
            "producer_id",
            "secret_values_included",
        }
        if set(document) != expected:
            raise ProposalRejected("proposal schema is not exact")
        try:
            artifact_sha256 = _require_sha256(
                document.get("artifact_sha256"), "artifact_sha256"
            )
        except AdaptivePromotionError as exc:
            raise ProposalRejected("proposal artifact hash is invalid") from exc
        artifact_path = self.artifact_root / f"{artifact_sha256}.json"
        try:
            artifact_raw = artifact_path.read_bytes()
        except OSError as exc:
            raise ProposalRejected("proposal artifact is missing") from exc
        if (
            artifact_path.is_symlink()
            or not artifact_path.is_file()
            or not secrets.compare_digest(
                hashlib.sha256(artifact_raw).hexdigest(), artifact_sha256
            )
        ):
            raise ProposalRejected("proposal artifact hash is invalid")
        try:
            artifact_document = _parse_document(
                artifact_raw, description="arena strategy artifact"
            )
            _assert_secret_safe(artifact_document)
        except AdaptivePromotionError as exc:
            raise ProposalRejected("proposal artifact is not safe strict JSON") from exc
        if _canonical_bytes(artifact_document) != artifact_raw or set(
            artifact_document
        ) != {
            "schema_version",
            "artifact_kind",
            "artifact_id",
            "strategy_id",
            "strategy_schema_version",
            "payload",
            "interpreter_authority",
            "paper_order_authority",
            "live_money_authority",
        }:
            raise ProposalRejected("proposal artifact schema is not exact")
        if (
            document.get("schema_version") != PROMOTION_PROPOSAL_SCHEMA
            or document.get("proposal_kind") != "ARENA_WINNER_MACHINE_GATE"
            or document.get("policy_content_sha256")
            != self.policy.content_sha256
            or document.get("artifact_kind") != "STRATEGY_DATA"
            or document.get("producer_id") != MACHINE_GATE_PRODUCER_ID
            or document.get("secret_values_included") is not False
            or artifact_document.get("schema_version") != ARENA_ARTIFACT_SCHEMA
            or artifact_document.get("artifact_kind") != "STRATEGY_DATA"
            or artifact_document.get("artifact_id") != document.get("artifact_id")
            or artifact_document.get("strategy_id") != ARENA_STRATEGY_ID
            or artifact_document.get("paper_order_authority") != "NONE"
            or artifact_document.get("live_money_authority")
            != "STRUCTURALLY_FORBIDDEN"
        ):
            raise ProposalRejected("proposal framework binding is invalid")
        artifact_payload = artifact_document.get("payload")
        try:
            from .evolution.domain import StrategyGenome
            from .evolution.grammar import (
                GRAMMAR_INTERPRETER_AUTHORITY,
                GrammarGenome,
            )
            from .evolution.grammar_interpreter import SealedGrammarInterpreter

            if (
                isinstance(artifact_payload, Mapping)
                and artifact_payload.get("artifact_kind") == "STRATEGY_GRAMMAR"
            ):
                grammar_genome = GrammarGenome.from_payload(artifact_payload)
                SealedGrammarInterpreter().compile(grammar_genome)
                if (
                    grammar_genome.genome_id != artifact_document.get("artifact_id")
                    or artifact_document.get("interpreter_authority")
                    != GRAMMAR_INTERPRETER_AUTHORITY
                ):
                    raise AdaptivePromotionError("grammar artifact binding differs")
            else:
                if not isinstance(artifact_payload, Mapping):
                    raise AdaptivePromotionError("parameter artifact payload is invalid")
                parameter_genome = StrategyGenome.from_payload(artifact_payload)
                if (
                    parameter_genome.genome_id != artifact_document.get("artifact_id")
                    or artifact_document.get("interpreter_authority")
                    != "NOT_IMPLEMENTED_STAGE_1"
                ):
                    raise AdaptivePromotionError("parameter artifact binding differs")
        except (ValueError, AdaptivePromotionError) as exc:
            raise ProposalRejected("proposal strategy artifact is invalid") from exc
        source_run_ids = document.get("source_run_ids")
        source_hashes = document.get("source_report_sha256s")
        gate_results = document.get("gate_results")
        gate_hashes = document.get("gate_report_sha256s")
        if not (
            isinstance(source_run_ids, list)
            and isinstance(source_hashes, list)
            and isinstance(gate_results, Mapping)
            and isinstance(gate_hashes, Mapping)
        ):
            raise ProposalRejected("proposal evidence collections are invalid")
        try:
            normalized_gate_results: dict[str, bool] = {}
            for key, value in gate_results.items():
                if not isinstance(key, str) or not isinstance(value, bool):
                    raise AdaptivePromotionError("gate result is not strict boolean data")
                normalized_gate_results[key] = value
            report = MachineEvidenceReport.create(
                artifact_id=_require_identifier(
                    document.get("artifact_id"), "artifact_id"
                ),
                artifact_sha256=artifact_sha256,
                purpose=EvidencePurpose(str(document.get("purpose"))),
                evidence_kind=EvidenceKind(str(document.get("evidence_kind"))),
                current_stage=AdaptiveStage(str(document.get("current_stage"))),
                target_stage=AdaptiveStage(str(document.get("target_stage"))),
                window_start_utc=_parse_utc(
                    document.get("window_start_utc"), "window_start_utc"
                ),
                window_end_utc=_parse_utc(
                    document.get("window_end_utc"), "window_end_utc"
                ),
                created_at_utc=_parse_utc(
                    document.get("created_at_utc"), "created_at_utc"
                ),
                valid_until_utc=_parse_utc(
                    document.get("valid_until_utc"), "valid_until_utc"
                ),
                independent_sessions=_require_int(
                    document.get("independent_sessions"), "independent_sessions"
                ),
                independent_opportunities=_require_int(
                    document.get("independent_opportunities"),
                    "independent_opportunities",
                ),
                chronological_folds=_require_int(
                    document.get("chronological_folds"), "chronological_folds"
                ),
                source_run_ids=tuple(
                    _require_identifier(value, "source_run_id")
                    for value in source_run_ids
                ),
                source_report_sha256s=tuple(
                    _require_sha256(value, "source_report_sha256")
                    for value in source_hashes
                ),
                gate_results=normalized_gate_results,
                gate_report_sha256s={
                    _require_identifier(key, "gate_name"): _require_sha256(
                        value, "gate_report_sha256"
                    )
                    for key, value in gate_hashes.items()
                },
                producer_id=MACHINE_GATE_PRODUCER_ID,
            )
        except (ValueError, EvidenceRejected, AdaptivePromotionError) as exc:
            raise ProposalRejected("proposal could not produce valid machine evidence") from exc
        return LoadedPromotionProposal(
            proposal_sha256=proposal_sha256,
            report=report,
            artifact_kind="STRATEGY_DATA",
        )


def publish_arena_strategy_artifact(artifact_root: Path, genome: object) -> tuple[Path, str]:
    """Publish one arena genome as immutable strategy data, not executable code."""

    from .evolution.domain import StrategyGenome
    from .evolution.grammar import (
        GRAMMAR_INTERPRETER_AUTHORITY,
        GrammarGenome,
    )
    from .evolution.grammar_interpreter import SealedGrammarInterpreter

    if not isinstance(genome, StrategyGenome | GrammarGenome):
        raise AdaptivePromotionError("arena artifact requires an arena genome")
    if isinstance(genome, GrammarGenome):
        SealedGrammarInterpreter().compile(genome)
        interpreter_authority = GRAMMAR_INTERPRETER_AUTHORITY
    else:
        interpreter_authority = "NOT_IMPLEMENTED_STAGE_1"
    document: dict[str, object] = {
        "schema_version": ARENA_ARTIFACT_SCHEMA,
        "artifact_kind": "STRATEGY_DATA",
        "artifact_id": genome.genome_id,
        "strategy_id": ARENA_STRATEGY_ID,
        "strategy_schema_version": genome.schema_version,
        "payload": genome.to_payload(),
        "interpreter_authority": interpreter_authority,
        "paper_order_authority": "NONE",
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }
    path = publish_content_addressed_json(artifact_root, document)
    return path, path.stem


class AutomaticPromotionCoordinator:
    """Consume verified proposals and persist content-addressed outcomes."""

    def __init__(
        self,
        *,
        governance: AutomaticAdaptiveGovernance,
        inbox: PromotionProposalInbox,
        receipt_root: Path,
        transition_recorder: Callable[[Mapping[str, object]], object] | None = None,
    ) -> None:
        self.governance = governance
        self.inbox = inbox
        self.receipt_root = Path(receipt_root).resolve()
        self._transition_recorder = transition_recorder

    def _receipt(
        self,
        loaded: LoadedPromotionProposal,
        evaluation: GovernanceEvaluation,
    ) -> Path:
        report = loaded.report
        document: dict[str, object] = {
            "schema_version": "adaptive-machine-promotion-receipt-v1",
            "proposal_sha256": loaded.proposal_sha256,
            "policy_content_sha256": self.inbox.policy.content_sha256,
            "artifact_id": evaluation.artifact_id,
            "artifact_sha256": report.artifact_sha256,
            "prior_stage": evaluation.prior_stage.value,
            "resulting_stage": evaluation.resulting_stage.value,
            "outcome": evaluation.outcome.value,
            "reason_codes": list(evaluation.reason_codes),
            "governance_receipt_sha256": evaluation.receipt_sha256,
            "source_report_sha256s": list(report.source_report_sha256s),
            "gate_report_sha256s": dict(report.gate_report_sha256s),
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            "paper_order_authority": "NONE_CONTROL_PLANE_ONLY",
            "secret_values_included": False,
        }
        path = publish_content_addressed_json(self.receipt_root, document)
        if self._transition_recorder is not None:
            try:
                self._transition_recorder(document)
            except Exception:
                # Brain memory is observational and cannot roll back or alter
                # a governance decision or its durable control-plane receipt.
                pass
        return path

    def process(self, proposal_path: Path) -> tuple[GovernanceEvaluation, Path]:
        loaded = self.inbox.load(proposal_path)
        return self._process_loaded(loaded)

    def _process_loaded(
        self,
        loaded: LoadedPromotionProposal,
    ) -> tuple[GovernanceEvaluation, Path]:
        self.governance.register_shadow_artifact(
            artifact_id=loaded.report.artifact_id,
            artifact_sha256=loaded.report.artifact_sha256,
            registration_evidence_sha256s=loaded.report.source_report_sha256s,
            artifact_kind=loaded.artifact_kind,
        )
        if loaded.report.purpose is EvidencePurpose.ADVANCE:
            evaluation = self.governance.evaluate_advancement(loaded.report)
        else:
            evaluation = self.governance.monitor_health(loaded.report)
        return evaluation, self._receipt(loaded, evaluation)

    def _processed_proposal_sha256s(self) -> frozenset[str]:
        if not self.receipt_root.exists():
            return frozenset()
        if self.receipt_root.is_symlink() or not self.receipt_root.is_dir():
            raise AdaptivePromotionError("machine promotion receipt root is unsafe")
        processed: set[str] = set()
        for path in sorted(self.receipt_root.iterdir(), key=lambda item: item.name):
            if path.suffix != ".json":
                continue
            if path.is_symlink() or not path.is_file():
                raise AdaptivePromotionError("machine promotion receipt path is unsafe")
            digest = _require_sha256(path.stem, "machine_promotion_receipt_sha256")
            raw = path.read_bytes()
            if not 1 <= len(raw) <= MAX_EVIDENCE_BYTES:
                raise AdaptivePromotionError("machine promotion receipt size is invalid")
            if not secrets.compare_digest(hashlib.sha256(raw).hexdigest(), digest):
                raise AdaptivePromotionError("machine promotion receipt hash differs")
            document = _parse_document(raw, description="machine promotion receipt")
            if _canonical_bytes(document) != raw:
                raise AdaptivePromotionError("machine promotion receipt is not canonical")
            _assert_secret_safe(document)
            if document.get("schema_version") != "adaptive-machine-promotion-receipt-v1":
                raise AdaptivePromotionError("machine promotion receipt schema differs")
            processed.add(
                _require_sha256(document.get("proposal_sha256"), "proposal_sha256")
            )
        return frozenset(processed)

    def process_pending(self) -> dict[str, int]:
        """Consume every verified immutable inbox proposal exactly once."""

        inbox_root = self.inbox.inbox_root
        if not inbox_root.exists():
            return {"processed": 0, "rejected": 0, "already_processed": 0}
        if inbox_root.is_symlink() or not inbox_root.is_dir():
            raise AdaptivePromotionError("machine promotion inbox root is unsafe")
        processed = self._processed_proposal_sha256s()
        counts = {"processed": 0, "rejected": 0, "already_processed": 0}
        for path in sorted(inbox_root.iterdir(), key=lambda item: item.name):
            if path.suffix != ".json":
                continue
            try:
                loaded = self.inbox.load(path)
            except AdaptivePromotionError:
                counts["rejected"] += 1
                continue
            if loaded.proposal_sha256 in processed:
                counts["already_processed"] += 1
                continue
            self._process_loaded(loaded)
            counts["processed"] += 1
        return counts


def build_sealed_governance(
    *,
    state_root: Path,
    repository_root: Path,
    now: Callable[[], datetime] | None = None,
) -> tuple[AutomaticAdaptiveGovernance, SealedMachineEvidenceAuthority]:
    """Compose the production gate authority from fixed local paths only."""

    policy = load_sealed_machine_gate_policy(repository_root)
    root = Path(state_root).resolve() / "evolution" / "governance"
    authority = SealedMachineEvidenceAuthority(root / "evidence", policy)
    governance = AutomaticAdaptiveGovernance(
        Path(state_root).resolve() / "autonomy" / "adaptive_governance.sqlite3",
        evidence_authority=authority,
        now=now,
    )
    return governance, authority


__all__ = [
    "ARENA_STRATEGY_ID",
    "AdaptivePromotionError",
    "AutomaticPromotionCoordinator",
    "LoadedPromotionProposal",
    "MACHINE_GATE_PRODUCER_ID",
    "POLICY_BYTE_SHA256",
    "POLICY_CONTENT_SHA256",
    "POLICY_RELATIVE_PATH",
    "PROMOTION_PROPOSAL_SCHEMA",
    "ProposalRejected",
    "PromotionProposalInbox",
    "SealedMachineEvidenceAuthority",
    "SealedMachineGatePolicy",
    "build_sealed_governance",
    "load_sealed_machine_gate_policy",
    "publish_arena_strategy_artifact",
    "publish_content_addressed_json",
]
