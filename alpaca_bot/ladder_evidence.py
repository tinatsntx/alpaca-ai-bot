"""Fail-closed Autonomy Ladder V1 evidence assembly and receipt publication.

The assembler reads only immutable ``autonomous_paper_session_evidence_v1``
documents.  A session record is accepted only when its bytes match the SHA-256
encoded in its filename and its kind matches the containing record directory.
Paper-session counts are derived from verified session receipts; they are never
accepted from a caller-supplied aggregate.

Session evidence alone cannot honestly establish historical, shadow, operational
health, daily-loss, or live-account fields.  Those fields remain ``None`` and
are named in ``field_reasons``.  The resulting sealed ``LadderEvidence`` is
therefore deliberately non-promotion-capable until independently produced,
content-addressed artifacts cover every frozen-policy field.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Callable, Mapping, Sequence

from .autonomy_ladder import (
    AutonomyStage,
    ContinuityMode,
    CriterionResult,
    Decision,
    ExitRecommendation,
    LadderEvidence,
    RiskCeiling,
    RuntimePosture,
    TransitionReceipt,
    ZERO_SHA256,
    canonical_json,
    canonical_sha256,
    evaluate_autonomy_ladder,
)


UTC = timezone.utc
SESSION_EVIDENCE_SCHEMA = "autonomous_paper_session_evidence_v1"
EVALUATION_RECEIPT_SCHEMA = "autonomy_ladder_evaluation_receipt_v1"
ASSEMBLY_SCHEMA = "autonomy_ladder_assembly_v1"
STRATEGY_EDGE_CLAIM = "NO_EDGE_CLAIM"
LIVE_MONEY_AUTHORITY = "STRUCTURALLY_FORBIDDEN"
DEFAULT_CHAIN_ID = "AUTONOMY_LADDER_V1"
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_SESSION_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MAX_SESSION_EVIDENCE_ARTIFACTS = 10_000
MAX_SESSION_EVIDENCE_DISCOVERY_ENTRIES = 20_000
MAX_SESSION_EVIDENCE_ARTIFACT_BYTES = 1 * 1024 * 1024
MAX_SESSION_EVIDENCE_TOTAL_BYTES = 64 * 1024 * 1024
MAX_EVALUATION_RECEIPTS = 10_000
MAX_EVALUATION_RECEIPT_DISCOVERY_ENTRIES = 20_000
MAX_EVALUATION_RECEIPT_BYTES = 1 * 1024 * 1024
MAX_EVALUATION_RECEIPT_TOTAL_BYTES = 64 * 1024 * 1024


class LadderEvidenceError(RuntimeError):
    """Evidence or receipt bytes violate the immutable assembly contract."""


class AssemblyStatus(str, Enum):
    COMPLETE = "COMPLETE"
    INSUFFICIENT_EVIDENCE = "INSUFFICIENT_EVIDENCE"


@dataclass(frozen=True, slots=True)
class VerifiedSessionArtifact:
    kind: str
    sha256: str
    path: Path
    payload: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class PriorReceipt:
    envelope_sha256: str
    path: Path
    transition: TransitionReceipt


@dataclass(frozen=True, slots=True)
class AssemblyResult:
    status: AssemblyStatus
    evidence: LadderEvidence | None
    field_reasons: tuple[tuple[str, str], ...]
    input_sha256s: tuple[str, ...]
    artifact_count: int
    session_count: int
    prior_receipt: PriorReceipt | None
    assembly_sha256: str

    def to_dict(self, *, include_evidence: bool = True) -> dict[str, object]:
        payload: dict[str, object] = {
            "schema_version": ASSEMBLY_SCHEMA,
            "status": self.status.value,
            "field_reasons": [
                {"field": field, "reason_code": reason}
                for field, reason in self.field_reasons
            ],
            "input_sha256s": self.input_sha256s,
            "artifact_count": self.artifact_count,
            "session_count": self.session_count,
            "prior_receipt_sha256": (
                None
                if self.prior_receipt is None
                else self.prior_receipt.transition.receipt_sha256
            ),
            "assembly_sha256": self.assembly_sha256,
        }
        if include_evidence:
            payload["evidence"] = (
                None if self.evidence is None else self.evidence.canonical_payload()
            )
            payload["evidence_sha256"] = (
                None if self.evidence is None else self.evidence.evidence_sha256
            )
        return payload


@dataclass(frozen=True, slots=True)
class LadderEvaluationResult:
    assembly: AssemblyResult
    transition: TransitionReceipt
    envelope: Mapping[str, object]
    envelope_sha256: str
    persisted_path: Path | None

    def to_dict(self) -> dict[str, object]:
        return {
            **dict(self.envelope),
            "evaluation_receipt_sha256": self.envelope_sha256,
            "persisted_path": (
                None if self.persisted_path is None else str(self.persisted_path)
            ),
        }


def _require_utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise LadderEvidenceError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _parse_utc(value: object, name: str) -> datetime:
    if not isinstance(value, str):
        raise LadderEvidenceError(f"{name} must be a UTC timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise LadderEvidenceError(f"{name} must be a UTC timestamp") from exc
    return _require_utc(parsed, name)


def _strict_json(raw: bytes, name: str) -> dict[str, object]:
    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=lambda item: (_ for _ in ()).throw(
                ValueError(f"non-finite JSON constant {item}")
            ),
        )
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        raise LadderEvidenceError(f"{name} is not strict JSON") from exc
    if not isinstance(value, dict):
        raise LadderEvidenceError(f"{name} must be a JSON object")
    return value


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _is_link_or_reparse(path: Path, name: str = "path") -> bool:
    try:
        metadata = path.lstat()
    except OSError as exc:
        raise LadderEvidenceError(f"{name} metadata is unavailable") from exc
    reparse_attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    file_attributes = getattr(metadata, "st_file_attributes", 0)
    return stat.S_ISLNK(metadata.st_mode) or bool(
        file_attributes & reparse_attribute
    )


def _safe_root(path: Path, name: str) -> Path:
    supplied = Path(path)
    if (supplied.exists() or supplied.is_symlink()) and _is_link_or_reparse(
        supplied, name
    ):
        raise LadderEvidenceError(f"{name} may not be a link or reparse point")
    return supplied.resolve()


def _require_contained_path(path: Path, root: Path, name: str) -> None:
    try:
        resolved = path.resolve(strict=True)
        resolved.relative_to(root)
    except (OSError, ValueError) as exc:
        raise LadderEvidenceError(f"{name} escapes its trusted root") from exc


def _bounded_tree_files(
    root: Path,
    *,
    max_entries: int,
    bound_name: str,
    link_name: str,
) -> tuple[Path, ...]:
    """Discover regular files deterministically without unbounded listing."""

    files: list[Path] = []
    pending = [root]
    discovered_entries = 0
    while pending:
        directory = pending.pop()
        names: list[str] = []
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    discovered_entries += 1
                    if discovered_entries > max_entries:
                        raise LadderEvidenceError(bound_name)
                    # This per-directory buffer is itself bounded by the global
                    # discovery ceiling, so deterministic sorting cannot
                    # materialize an attacker-sized directory.
                    names.append(entry.name)
        except LadderEvidenceError:
            raise
        except OSError as exc:
            raise LadderEvidenceError(
                f"{link_name} directory enumeration failed"
            ) from exc
        child_directories: list[Path] = []
        for name in sorted(names):
            child = directory / name
            if _is_link_or_reparse(child, link_name):
                raise LadderEvidenceError(
                    f"{link_name} links or reparse points are forbidden"
                )
            _require_contained_path(child, root, link_name)
            if child.is_dir():
                child_directories.append(child)
            elif child.is_file():
                files.append(child)
            else:
                raise LadderEvidenceError(f"{link_name} must be a regular file")
        pending.extend(reversed(child_directories))
    return tuple(files)


def _artifact_files(root: Path) -> tuple[Path, ...]:
    if not root.exists():
        return ()
    if not root.is_dir():
        raise LadderEvidenceError("evidence root must be a directory")
    files: list[Path] = []
    # Walk in deterministic order and enforce the bound while discovering,
    # rather than first materializing an unbounded rglob result.  This hook is
    # report-only; an oversized runtime must skip its snapshot promptly instead
    # of exhausting memory and preventing Nightly from recording its real
    # terminal result.
    discovered = _bounded_tree_files(
        root,
        max_entries=MAX_SESSION_EVIDENCE_DISCOVERY_ENTRIES,
        bound_name="session evidence exceeds the fixed report-only discovery bound",
        link_name="evidence",
    )
    for path in discovered:
        if not path.name.endswith(".json"):
            continue
        if path.name.startswith("SYNTHETIC_MECHANICS_ONLY"):
            continue
        relative = path.relative_to(root)
        if path.parent.name == "nightly_inbox":
            continue
        if "swing_execution" in relative.parts:
            # Swing receipts are co-located for operator evidence but are
            # not day-strategy ladder observations.
            continue
        files.append(path)
        if len(files) > MAX_SESSION_EVIDENCE_ARTIFACTS:
            raise LadderEvidenceError(
                "session evidence exceeds the fixed report-only artifact bound"
            )
    return tuple(files)


def load_session_artifacts(evidence_root: Path) -> tuple[VerifiedSessionArtifact, ...]:
    """Strictly load content-addressed durable session artifacts."""

    root = _safe_root(evidence_root, "evidence root")
    verified: list[VerifiedSessionArtifact] = []
    total_bytes = 0
    for path in _artifact_files(root):
        if _is_link_or_reparse(path, "evidence"):
            raise LadderEvidenceError("evidence links or reparse points are forbidden")
        _require_contained_path(path, root, "evidence artifact")
        relative = path.relative_to(root)
        if len(relative.parts) < 2:
            raise LadderEvidenceError(
                f"evidence artifact is outside a record-type directory: {relative}"
            )
        digest = path.stem
        if _SHA256.fullmatch(digest) is None:
            raise LadderEvidenceError(f"evidence filename is not content-addressed: {relative}")
        try:
            size = path.stat().st_size
        except OSError as exc:
            raise LadderEvidenceError(
                f"evidence artifact metadata is unavailable: {relative}"
            ) from exc
        if not 1 <= size <= MAX_SESSION_EVIDENCE_ARTIFACT_BYTES:
            raise LadderEvidenceError(
                f"evidence artifact exceeds its fixed byte bound: {relative}"
            )
        total_bytes += size
        if total_bytes > MAX_SESSION_EVIDENCE_TOTAL_BYTES:
            raise LadderEvidenceError(
                "session evidence exceeds the fixed report-only byte bound"
            )
        if _is_link_or_reparse(path, "evidence"):
            raise LadderEvidenceError("evidence links or reparse points are forbidden")
        _require_contained_path(path, root, "evidence artifact")
        raw = path.read_bytes()
        if len(raw) != size:
            raise LadderEvidenceError(
                f"evidence artifact changed during verification: {relative}"
            )
        if hashlib.sha256(raw).hexdigest() != digest:
            raise LadderEvidenceError(f"evidence content hash mismatch: {relative}")
        document = _strict_json(raw, f"evidence artifact {relative}")
        if set(document) != {
            "schema_version",
            "kind",
            "payload",
            "live_money_authority",
        }:
            raise LadderEvidenceError(f"evidence artifact schema is not exact: {relative}")
        if document["schema_version"] != SESSION_EVIDENCE_SCHEMA:
            raise LadderEvidenceError(f"evidence schema version mismatch: {relative}")
        kind = document["kind"]
        if not isinstance(kind, str) or kind != relative.parts[0]:
            raise LadderEvidenceError(f"evidence kind/path mismatch: {relative}")
        payload = document["payload"]
        if not isinstance(payload, dict):
            raise LadderEvidenceError(f"evidence payload must be an object: {relative}")
        if document["live_money_authority"] != LIVE_MONEY_AUTHORITY:
            raise LadderEvidenceError(f"evidence authority binding mismatch: {relative}")
        verified.append(
            VerifiedSessionArtifact(
                kind=kind,
                sha256=digest,
                path=path,
                payload=payload,
            )
        )
    hashes = [item.sha256 for item in verified]
    if len(hashes) != len(set(hashes)):
        raise LadderEvidenceError("duplicate evidence content address")
    return tuple(verified)


def _decimal(value: object | None, name: str) -> Decimal | None:
    if value is None:
        return None
    try:
        result = Decimal(str(value))
    except Exception as exc:
        raise LadderEvidenceError(f"{name} is not a decimal") from exc
    if not result.is_finite():
        raise LadderEvidenceError(f"{name} is not finite")
    return result


def _criterion(value: object) -> CriterionResult:
    if not isinstance(value, dict) or set(value) != {
        "criterion",
        "passed",
        "requirement",
        "observed",
    }:
        raise LadderEvidenceError("transition criterion schema is invalid")
    if type(value["passed"]) is not bool:
        raise LadderEvidenceError("transition criterion result is invalid")
    return CriterionResult(
        criterion=str(value["criterion"]),
        passed=value["passed"],
        requirement=str(value["requirement"]),
        observed=str(value["observed"]),
    )


def _risk_ceiling(value: object) -> RiskCeiling:
    if not isinstance(value, dict):
        raise LadderEvidenceError("transition risk ceiling is invalid")
    decimal_fields = {
        "risk_per_trade_pct",
        "max_position_notional_pct",
        "gross_exposure_pct",
        "max_total_open_risk_pct",
        "max_order_notional_usd",
        "max_order_notional_equity_pct",
        "buying_power_reserve_factor",
        "max_cluster_notional_pct",
        "max_cluster_open_risk_pct",
        "soft_daily_loss_pct",
        "hard_daily_loss_pct",
        "risk_capital_ceiling",
        "leverage_cap",
    }
    values = dict(value)
    values["stage"] = AutonomyStage(str(values["stage"]))
    for name in decimal_fields:
        values[name] = _decimal(values.get(name), f"risk_ceiling.{name}")
    try:
        return RiskCeiling(**values)  # type: ignore[arg-type]
    except (TypeError, ValueError) as exc:
        raise LadderEvidenceError("transition risk ceiling schema is invalid") from exc


def transition_receipt_from_dict(value: object) -> TransitionReceipt:
    """Reconstruct and re-verify a frozen-policy transition receipt."""

    if not isinstance(value, dict):
        raise LadderEvidenceError("transition receipt must be an object")
    expected = {field.name for field in dataclasses.fields(TransitionReceipt)}
    if set(value) != expected:
        raise LadderEvidenceError("transition receipt schema is not exact")
    values = dict(value)
    values["continuity_mode"] = ContinuityMode(str(values["continuity_mode"]))
    values["from_stage"] = AutonomyStage(str(values["from_stage"]))
    values["requested_target"] = (
        None
        if values["requested_target"] is None
        else AutonomyStage(str(values["requested_target"]))
    )
    values["proposed_target"] = (
        None
        if values["proposed_target"] is None
        else AutonomyStage(str(values["proposed_target"]))
    )
    values["to_stage"] = AutonomyStage(str(values["to_stage"]))
    values["decision"] = Decision(str(values["decision"]))
    values["runtime_posture"] = RuntimePosture(str(values["runtime_posture"]))
    values["exit_recommendation"] = ExitRecommendation(
        str(values["exit_recommendation"])
    )
    values["evaluated_at_utc"] = _parse_utc(
        values["evaluated_at_utc"], "receipt evaluated_at_utc"
    )
    values["entry_lock_until_utc"] = (
        None
        if values["entry_lock_until_utc"] is None
        else _parse_utc(values["entry_lock_until_utc"], "entry_lock_until_utc")
    )
    values["risk_ceiling"] = _risk_ceiling(values["risk_ceiling"])
    values["reasons"] = tuple(str(item) for item in values["reasons"])
    values["evaluated_metrics"] = tuple(
        (str(item[0]), str(item[1])) for item in values["evaluated_metrics"]
    )
    values["criterion_results"] = tuple(
        _criterion(item) for item in values["criterion_results"]
    )
    values["paper_drawdown_recovery_session_ids"] = tuple(
        str(item) for item in values["paper_drawdown_recovery_session_ids"]
    )
    for name in (
        "risk_multiplier",
        "daily_hard_loss_threshold_amount",
        "daily_soft_loss_threshold_amount",
        "projected_daily_loss_before_entry",
        "daily_loss_risk_equity",
    ):
        values[name] = _decimal(values[name], name)
    try:
        receipt = TransitionReceipt(**values)  # type: ignore[arg-type]
    except (TypeError, ValueError) as exc:
        raise LadderEvidenceError("transition receipt is invalid") from exc
    if not receipt.verify_hash():
        raise LadderEvidenceError("transition receipt hash mismatch")
    return receipt


def _receipt_envelopes(receipts_root: Path) -> tuple[PriorReceipt, ...]:
    root = _safe_root(receipts_root, "receipts root")
    if not root.exists():
        return ()
    if not root.is_dir():
        raise LadderEvidenceError("receipts root must be a directory")
    receipts: list[PriorReceipt] = []
    total_bytes = 0
    files: list[tuple[Path, int]] = []
    discovered = _bounded_tree_files(
        root,
        max_entries=MAX_EVALUATION_RECEIPT_DISCOVERY_ENTRIES,
        bound_name="evaluation receipts exceed the fixed discovery bound",
        link_name="receipt",
    )
    for path in discovered:
        if not path.name.endswith(".json"):
            continue
        if _SHA256.fullmatch(path.stem) is None:
            raise LadderEvidenceError("receipt filename is not content-addressed")
        try:
            size = path.stat().st_size
        except OSError as exc:
            raise LadderEvidenceError(
                "evaluation receipt metadata is unavailable"
            ) from exc
        if not 1 <= size <= MAX_EVALUATION_RECEIPT_BYTES:
            raise LadderEvidenceError(
                "evaluation receipt exceeds its fixed byte bound"
            )
        total_bytes += size
        if total_bytes > MAX_EVALUATION_RECEIPT_TOTAL_BYTES:
            raise LadderEvidenceError(
                "evaluation receipts exceed the fixed aggregate byte bound"
            )
        files.append((path, size))
        if len(files) > MAX_EVALUATION_RECEIPTS:
            raise LadderEvidenceError(
                "evaluation receipts exceed the fixed receipt-count bound"
            )
    for path, expected_size in files:
        if _is_link_or_reparse(path, "receipt"):
            raise LadderEvidenceError("receipt links or reparse points are forbidden")
        _require_contained_path(path, root, "evaluation receipt")
        raw = path.read_bytes()
        if len(raw) != expected_size:
            raise LadderEvidenceError("evaluation receipt changed during verification")
        if hashlib.sha256(raw).hexdigest() != path.stem:
            raise LadderEvidenceError("evaluation receipt content hash mismatch")
        document = _strict_json(raw, "evaluation receipt")
        if document.get("schema_version") != EVALUATION_RECEIPT_SCHEMA:
            raise LadderEvidenceError("evaluation receipt schema version mismatch")
        transition = transition_receipt_from_dict(document.get("transition_receipt"))
        receipts.append(PriorReceipt(path.stem, path, transition))
    return tuple(receipts)


def load_prior_receipt(receipts_root: Path) -> PriorReceipt | None:
    """Return the unique verified chain head, rejecting forks and tampering."""

    receipts = _receipt_envelopes(receipts_root)
    if not receipts:
        return None
    by_hash = {item.transition.receipt_sha256: item for item in receipts}
    referenced = {
        item.transition.previous_receipt_sha256
        for item in receipts
        if item.transition.previous_receipt_sha256 != ZERO_SHA256
    }
    missing = referenced - set(by_hash)
    if missing:
        raise LadderEvidenceError("evaluation receipt chain has a missing predecessor")
    heads = [
        item
        for item in receipts
        if item.transition.receipt_sha256 not in referenced
    ]
    if len(heads) != 1:
        raise LadderEvidenceError("evaluation receipt chain is ambiguous")
    head = heads[0]
    cursor = head
    visited: set[str] = set()
    while cursor.transition.previous_receipt_sha256 != ZERO_SHA256:
        digest = cursor.transition.receipt_sha256
        if digest in visited:
            raise LadderEvidenceError("evaluation receipt chain contains a cycle")
        visited.add(digest)
        previous = by_hash[cursor.transition.previous_receipt_sha256]
        if previous.transition.chain_id != head.transition.chain_id:
            raise LadderEvidenceError("evaluation receipt chain ID mismatch")
        if previous.transition.chain_sequence + 1 != cursor.transition.chain_sequence:
            raise LadderEvidenceError("evaluation receipt sequence has a gap")
        cursor = previous
    if len(visited) + 1 != len(receipts):
        raise LadderEvidenceError("evaluation receipt directory contains a fork")
    return head


def _session_receipts(
    artifacts: Sequence[VerifiedSessionArtifact],
) -> tuple[tuple[str, VerifiedSessionArtifact], ...]:
    by_session: dict[str, VerifiedSessionArtifact] = {}
    for item in artifacts:
        if item.kind != "session_receipt":
            continue
        session_date = item.payload.get("session_date")
        if not isinstance(session_date, str) or _SESSION_DATE.fullmatch(session_date) is None:
            raise LadderEvidenceError("session receipt has an invalid session date")
        if session_date in by_session:
            raise LadderEvidenceError("multiple terminal receipts exist for one session")
        by_session[session_date] = item
    return tuple(sorted(by_session.items()))


def _reason(field: str, code: str) -> tuple[str, str]:
    return (field, code)


def _assembly_material(
    *,
    evidence: LadderEvidence | None,
    reasons: Sequence[tuple[str, str]],
    input_sha256s: Sequence[str],
    artifact_count: int,
    session_count: int,
    prior: PriorReceipt | None,
) -> dict[str, object]:
    return {
        "schema_version": ASSEMBLY_SCHEMA,
        "evidence_sha256": None if evidence is None else evidence.evidence_sha256,
        "field_reasons": tuple(reasons),
        "input_sha256s": tuple(input_sha256s),
        "artifact_count": artifact_count,
        "session_count": session_count,
        "prior_receipt_sha256": (
            None if prior is None else prior.transition.receipt_sha256
        ),
    }


def assemble_ladder_evidence(
    evidence_root: Path,
    *,
    receipts_root: Path,
    now_utc: datetime,
) -> AssemblyResult:
    """Assemble exact durable counts and a sealed, fail-closed evidence snapshot."""

    now = _require_utc(now_utc, "assembly clock")
    reasons: list[tuple[str, str]] = []
    try:
        artifacts = load_session_artifacts(evidence_root)
    except LadderEvidenceError as exc:
        reasons.append(_reason("session_evidence", f"ARTIFACT_REJECTED:{exc}"))
        artifacts = ()
    try:
        prior = load_prior_receipt(receipts_root)
    except LadderEvidenceError as exc:
        reasons.append(_reason("continuity", f"PRIOR_RECEIPT_REJECTED:{exc}"))
        prior = None
    input_hashes = tuple(sorted(item.sha256 for item in artifacts))
    if not artifacts:
        reasons.append(_reason("source_sha256s", "NO_VERIFIED_SESSION_ARTIFACTS"))
    try:
        receipts = _session_receipts(artifacts)
    except LadderEvidenceError as exc:
        reasons.append(_reason("session_receipt", f"SESSION_RECEIPT_REJECTED:{exc}"))
        receipts = ()
    if not receipts:
        reasons.append(_reason("session_receipt", "NO_VERIFIED_TERMINAL_SESSION_RECEIPTS"))

    artifact_hashes = set(input_hashes)
    referenced_complete = True
    captured_times: list[datetime] = []
    paper_canary = 0
    paper_standard = 0
    closed = 0
    no_trade = 0
    reconciled = 0
    hard_limit_breaches = 0
    execution_violations = 0
    session_integrity_violations = 0
    specification_hashes: set[str] = set()
    latest_receipt_hash: str | None = None
    latest_session_id: str | None = None
    latest_close: datetime | None = None
    for session_date, item in receipts:
        payload = item.payload
        status = payload.get("status")
        stage = payload.get("active_risk_stage")
        reasons_value = payload.get("reason_codes")
        referenced = payload.get("evidence_sha256s")
        recorded = _parse_utc(payload.get("recorded_at_utc"), "session recorded_at_utc")
        close = _parse_utc(payload.get("official_close_utc"), "official_close_utc")
        captured_times.append(recorded)
        if recorded < close:
            session_integrity_violations += 1
            reasons.append(
                _reason(
                    f"session:{session_date}",
                    "TERMINAL_RECEIPT_PRECEDES_OFFICIAL_CLOSE",
                )
            )
        if not isinstance(referenced, list):
            referenced_complete = False
            session_integrity_violations += 1
            reasons.append(
                _reason(f"session:{session_date}", "EVIDENCE_HASH_LIST_MISSING")
            )
            referenced = []
        missing = [
            value
            for value in referenced
            if not isinstance(value, str) or value not in artifact_hashes
        ]
        if missing:
            referenced_complete = False
            session_integrity_violations += 1
            reasons.append(
                _reason(f"session:{session_date}", "REFERENCED_ARTIFACT_MISSING")
            )
        if not isinstance(reasons_value, list):
            session_integrity_violations += 1
            reasons.append(_reason(f"session:{session_date}", "REASON_CODES_MISSING"))
            reasons_value = []
        if status not in {"COMPLETE", "NO_TRADE"}:
            session_integrity_violations += 1
            reasons.append(_reason(f"session:{session_date}", "SESSION_NOT_CLEAN_TERMINAL"))
        else:
            if stage == "PAPER_CANARY":
                paper_canary += 1
            elif stage == "PAPER_STANDARD":
                paper_standard += 1
            else:
                session_integrity_violations += 1
                reasons.append(
                    _reason(f"session:{session_date}", "RISK_STAGE_NOT_RECOGNIZED")
                )
            if status == "COMPLETE":
                closed += 1
                reconciled += 1
            else:
                no_trade += 1
        reason_texts = tuple(str(value) for value in reasons_value)
        hard_limit_breaches += sum("HARD_DAILY_LIMIT" in value for value in reason_texts)
        execution_violations += sum("EXECUTION_VIOLATION" in value for value in reason_texts)
        specification_hash = payload.get("specification_sha256")
        if isinstance(specification_hash, str) and _SHA256.fullmatch(specification_hash):
            specification_hashes.add(specification_hash)
        else:
            session_integrity_violations += 1
            reasons.append(
                _reason(f"session:{session_date}", "SPECIFICATION_HASH_MISSING")
            )
        if latest_session_id is None or session_date > latest_session_id:
            latest_session_id = session_date
            latest_receipt_hash = item.sha256
            latest_close = close

    if prior is None:
        current_stage = AutonomyStage.NO_TRADE
        continuity_mode = ContinuityMode.TRUSTED_GENESIS
        chain_sequence = 0
        authoritative_head = ZERO_SHA256
        previous_receipt = None
    else:
        current_stage = prior.transition.to_stage
        continuity_mode = ContinuityMode.VERIFIED_PRIOR_RECEIPT
        chain_sequence = prior.transition.chain_sequence + 1
        authoritative_head = prior.transition.receipt_sha256
        previous_receipt = prior.transition

    evidence: LadderEvidence | None = None
    if artifacts:
        capture = now
        valid_until = now + timedelta(minutes=10)
        continuity_checkpoint = input_hashes[0]
        values: dict[str, object] = {
            "evidence_id": "ladder_" + canonical_sha256(
                {
                    "inputs": input_hashes,
                    "now_utc": now,
                    "chain_sequence": chain_sequence,
                }
            )[:32],
            "captured_at_utc": capture,
            "valid_until_utc": valid_until,
            "source_sha256s": input_hashes,
            "continuity_mode": continuity_mode,
            "chain_id": DEFAULT_CHAIN_ID,
            "chain_sequence": chain_sequence,
            "authoritative_head_receipt_sha256": authoritative_head,
            "continuity_attestation_verified": False,
            "continuity_attestation_sha256": continuity_checkpoint,
            "continuity_checkpoint_sha256": continuity_checkpoint,
            "evidence_authority_verified": False,
            "evidence_authority_receipt_sha256": continuity_checkpoint,
            "source_evidence_valid_until_utc": valid_until,
            "latest_planned_session_verified": (
                bool(receipts) and referenced_complete
            ),
            "latest_planned_session_id": latest_session_id,
            "latest_session_report_sha256": latest_receipt_hash,
            "observed_through_utc": latest_close,
            "official_session_close_utc": latest_close,
            "evaluation_session_id": latest_session_id,
            "evaluation_session_close_utc": latest_close,
            "stage_activation_stage": current_stage,
            "count_lineage_stage": current_stage,
            "operational_health_stage": current_stage,
            "paper_gate_integrity_verified": bool(receipts) and referenced_complete,
            "paper_canary_clean_sessions": paper_canary,
            "paper_standard_clean_sessions": paper_standard,
            "paper_total_clean_sessions": paper_canary + paper_standard,
            "paper_closed_owner_scoped_trades": closed,
            "paper_retained_no_trade_sessions": no_trade,
            "paper_reconciled_lifecycles": reconciled,
            "paper_unresolved_integrity_violations": (
                session_integrity_violations
            ),
            "paper_canary_hard_daily_limit_breaches": hard_limit_breaches,
            "complete_session_reports": bool(receipts) and referenced_complete,
            "strategy_specification_unchanged": len(specification_hashes) == 1,
            "paper_lifecycle_validated": closed > 0 and referenced_complete,
            "execution_violations": execution_violations,
            "integrity_passed": False,
            "paper_drawdown_recovery_active": None,
            "paper_clean_reconciled_sessions_since_drawdown": None,
            "proven_owned_exposure": None,
        }
        # A prior receipt is source-bound for frozen continuity.
        if previous_receipt is not None:
            values["source_sha256s"] = tuple(
                sorted((*input_hashes, previous_receipt.receipt_sha256))
            )
        evidence = LadderEvidence.create(**values)

        for failure in evidence.integrity_failures(now_utc=now):
            reasons.append(_reason("ladder_integrity", failure))
        for name in (
            "historical_gate_passed",
            "gate_zero_verified",
            "gate_one_integrity_verified",
            "gate_two_integrity_verified",
            "shadow_consecutive_sessions",
            "operational_health_attestation_sha256",
            "daily_loss_state_sha256",
            "stage_activation_sha256",
            "count_lineage_sha256",
            "latest_reconciliation_sha256",
            "data_feed_healthy",
            "material_causal_feed_failure",
            "consecutive_degraded_sessions",
        ):
            if getattr(evidence, name) is None:
                reasons.append(_reason(name, "INDEPENDENT_ARTIFACT_NOT_AVAILABLE"))

    unique_reasons = tuple(dict.fromkeys(reasons))
    status = (
        AssemblyStatus.COMPLETE
        if evidence is not None and not unique_reasons
        else AssemblyStatus.INSUFFICIENT_EVIDENCE
    )
    material = _assembly_material(
        evidence=evidence,
        reasons=unique_reasons,
        input_sha256s=input_hashes,
        artifact_count=len(artifacts),
        session_count=len(receipts),
        prior=prior,
    )
    return AssemblyResult(
        status=status,
        evidence=evidence,
        field_reasons=unique_reasons,
        input_sha256s=input_hashes,
        artifact_count=len(artifacts),
        session_count=len(receipts),
        prior_receipt=prior,
        assembly_sha256=canonical_sha256(material),
    )


def _persist_immutable(root: Path, payload: Mapping[str, object]) -> tuple[Path, str]:
    resolved = _safe_root(root, "receipts root")
    encoded = canonical_json(payload).encode("utf-8") + b"\n"
    digest = hashlib.sha256(encoded).hexdigest()
    directory = resolved / digest[:2]
    directory.mkdir(parents=True, exist_ok=True)
    if _is_link_or_reparse(resolved, "receipts root"):
        raise LadderEvidenceError(
            "receipts root may not be a link or reparse point"
        )
    if not resolved.is_dir():
        raise LadderEvidenceError("receipts root must be a regular directory")
    if _is_link_or_reparse(directory, "receipt shard"):
        raise LadderEvidenceError(
            "receipt shard may not be a link or reparse point"
        )
    _require_contained_path(directory, resolved, "receipt shard")
    if not directory.is_dir():
        raise LadderEvidenceError("receipt shard must be a regular directory")
    target = directory / f"{digest}.json"
    if target.exists() or target.is_symlink():
        if _is_link_or_reparse(target, "evaluation receipt"):
            raise LadderEvidenceError(
                "evaluation receipt may not be a link or reparse point"
            )
        _require_contained_path(target, resolved, "evaluation receipt")
        if not target.is_file() or target.read_bytes() != encoded:
            raise LadderEvidenceError("evaluation receipt content address is inconsistent")
        return target, digest
    descriptor, temporary_name = tempfile.mkstemp(
        dir=directory, prefix=f".{digest}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    descriptor_open = True
    try:
        if _is_link_or_reparse(temporary, "temporary evaluation receipt"):
            raise LadderEvidenceError(
                "temporary evaluation receipt may not be a link or reparse point"
            )
        _require_contained_path(temporary, resolved, "temporary evaluation receipt")
        if not temporary.is_file():
            raise LadderEvidenceError(
                "temporary evaluation receipt must be a regular file"
            )
        handle = os.fdopen(descriptor, "wb")
        descriptor_open = False
        with handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, target)
        except FileExistsError:
            if _is_link_or_reparse(target, "evaluation receipt"):
                raise LadderEvidenceError(
                    "evaluation receipt may not be a link or reparse point"
                ) from None
            _require_contained_path(target, resolved, "evaluation receipt")
            if not target.is_file() or target.read_bytes() != encoded:
                raise LadderEvidenceError(
                    "evaluation receipt publication raced with different bytes"
                ) from None
        if _is_link_or_reparse(target, "evaluation receipt"):
            raise LadderEvidenceError(
                "evaluation receipt may not be a link or reparse point"
            )
        _require_contained_path(target, resolved, "evaluation receipt")
        if not target.is_file():
            raise LadderEvidenceError("evaluation receipt must be a regular file")
    finally:
        if descriptor_open:
            os.close(descriptor)
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    return target, digest


def evaluate_and_record(
    evidence_root: Path,
    *,
    receipts_root: Path,
    now_utc: datetime,
    dry_run: bool = False,
) -> LadderEvaluationResult:
    """Assemble, evaluate one frozen transition, and optionally persist it."""

    now = _require_utc(now_utc, "evaluation clock")
    assembly = assemble_ladder_evidence(
        evidence_root,
        receipts_root=receipts_root,
        now_utc=now,
    )
    continuity_rejected = any(
        field == "continuity" and reason.startswith("PRIOR_RECEIPT_REJECTED:")
        for field, reason in assembly.field_reasons
    )
    if continuity_rejected:
        # An unreadable/tampered/over-bound prior set is not trusted genesis.
        # Refuse publication so report-only handling cannot create a fork.
        raise LadderEvidenceError(
            "prior receipt continuity is invalid; publication is forbidden"
        )
    previous = (
        None
        if assembly.prior_receipt is None
        else assembly.prior_receipt.transition
    )
    current_stage = (
        AutonomyStage.NO_TRADE if previous is None else previous.to_stage
    )
    transition = evaluate_autonomy_ladder(
        current_stage=current_stage,
        evidence=assembly.evidence,
        now_utc=now,
        previous_receipt=previous,
        previous_receipt_sha256=(
            None if previous is None else previous.receipt_sha256
        ),
    )
    envelope: dict[str, object] = {
        "schema_version": EVALUATION_RECEIPT_SCHEMA,
        "assembly": assembly.to_dict(),
        "transition_receipt": transition,
        "input_sha256s": assembly.input_sha256s,
        "evaluation_mode": "REPORT_ONLY",
        "automatic_advancement": "HELD_SHADOW_ONLY",
        "strategy_edge_claim": STRATEGY_EDGE_CLAIM,
        "live_money_authority": LIVE_MONEY_AUTHORITY,
        "broker_clients_constructed": 0,
        "orders_submitted": 0,
    }
    encoded = canonical_json(envelope).encode("utf-8") + b"\n"
    digest = hashlib.sha256(encoded).hexdigest()
    persisted: Path | None = None
    if not dry_run:
        persisted, persisted_digest = _persist_immutable(receipts_root, envelope)
        if persisted_digest != digest:
            raise LadderEvidenceError("persisted evaluation receipt hash changed")
    return LadderEvaluationResult(
        assembly=assembly,
        transition=transition,
        envelope=envelope,
        envelope_sha256=digest,
        persisted_path=persisted,
    )


def report_only_nightly_hook(
    *,
    state_root: Path,
    evaluated_at_utc: datetime,
    evaluator: Callable[..., LadderEvaluationResult] = evaluate_and_record,
) -> LadderEvaluationResult | None:
    """Append a ladder receipt without changing any nightly result or exception."""

    try:
        return evaluator(
            Path(state_root) / "autonomy" / "session_evidence",
            receipts_root=Path(state_root) / "autonomy" / "ladder_receipts",
            now_utc=_require_utc(evaluated_at_utc, "nightly ladder clock"),
            dry_run=False,
        )
    except Exception:
        # The hook is explicitly report-only.  Existing nightly status and reason
        # codes remain authoritative even when ladder inputs are unreadable.
        return None


__all__ = [
    "ASSEMBLY_SCHEMA",
    "AssemblyResult",
    "AssemblyStatus",
    "EVALUATION_RECEIPT_SCHEMA",
    "LadderEvaluationResult",
    "LadderEvidenceError",
    "assemble_ladder_evidence",
    "evaluate_and_record",
    "load_prior_receipt",
    "load_session_artifacts",
    "report_only_nightly_hook",
    "transition_receipt_from_dict",
]
