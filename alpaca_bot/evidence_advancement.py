"""Truthful stability and advancement gates for the evidence-first roadmap."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
from typing import Sequence

from .autonomous_session import FROZEN_UNIVERSE
from .domain import canonical_json
from .market_calendar import MarketSession
from .path_identity import canonical_path, path_has_link_component


ETF_STABILITY_SCHEMA = "etf-five-session-stability-proof-v1"
ETF_STABILITY_POINTER_SCHEMA = "etf-five-session-stability-pointer-v1"


class EvidenceAdvancementError(RuntimeError):
    """An advancement proof could not be published without weakening lineage."""


@dataclass(frozen=True, slots=True)
class EtfPlannedSessionProof:
    session_date: date
    official_session_sha256: str
    pre_stack_exception_count: int
    stale_worker_count: int
    denominator_symbols: tuple[str, ...]
    terminal_decision_symbols: tuple[str, ...]
    fresh_market_evidence: bool
    deterministic_replay_passed: bool
    reconciliation_flat: bool
    unresolved_intents: int
    evidence_sha256s: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class RestartDrillProof:
    session_date: date
    decisions_before_restart: int
    decisions_after_restart: int
    duplicate_decisions: int
    missing_decisions: int
    reconciliation_flat: bool
    evidence_sha256s: tuple[str, ...]


def etf_stability_gate(
    *,
    official_sessions: Sequence[MarketSession],
    proofs: Sequence[EtfPlannedSessionProof],
    restart_drills: Sequence[RestartDrillProof],
) -> tuple[bool, tuple[str, ...]]:
    sessions = tuple(official_sessions)
    rows = tuple(proofs)
    reasons: set[str] = set()
    if len(sessions) != 5 or len(rows) != 5:
        reasons.add("FIVE_PLANNED_SESSIONS_NOT_COMPLETE")
    expected = tuple(session.session_date for session in sessions)
    observed = tuple(row.session_date for row in rows)
    if expected != tuple(sorted(expected)) or observed != expected:
        reasons.add("PLANNED_SESSION_SEQUENCE_DIFFERS")
    for session, row in zip(sessions, rows):
        if row.official_session_sha256 != session.checksum:
            reasons.add("OFFICIAL_SESSION_LINEAGE_DIFFERS")
        if row.pre_stack_exception_count:
            reasons.add("PRE_STACK_EXCEPTION_OBSERVED")
        if row.stale_worker_count:
            reasons.add("STALE_WORKER_OBSERVED")
        if row.denominator_symbols != FROZEN_UNIVERSE:
            reasons.add("ETF_DENOMINATOR_INCOMPLETE")
        if row.terminal_decision_symbols != FROZEN_UNIVERSE:
            reasons.add("ETF_TERMINAL_DECISIONS_INCOMPLETE")
        if not row.fresh_market_evidence:
            reasons.add("MARKET_EVIDENCE_NOT_FRESH")
        if not row.deterministic_replay_passed:
            reasons.add("DETERMINISTIC_REPLAY_FAILED")
        if not row.reconciliation_flat:
            reasons.add("RECONCILIATION_NOT_FLAT")
        if row.unresolved_intents:
            reasons.add("UNRESOLVED_INTENT_PRESENT")
        if len(row.evidence_sha256s) < 4 or not _valid_hashes(row.evidence_sha256s):
            reasons.add("SESSION_EVIDENCE_LINEAGE_INCOMPLETE")
    if len(restart_drills) < 1:
        reasons.add("CONTROLLED_RESTART_DRILL_MISSING")
    for drill in restart_drills:
        if (
            drill.decisions_before_restart != drill.decisions_after_restart
            or drill.duplicate_decisions
            or drill.missing_decisions
            or not drill.reconciliation_flat
            or not drill.evidence_sha256s
            or not _valid_hashes(drill.evidence_sha256s)
        ):
            reasons.add("CONTROLLED_RESTART_DRILL_FAILED")
    ordered = tuple(sorted(reasons))
    return not ordered, ordered


def publish_etf_stability_proof(
    *,
    state_root: Path,
    official_sessions: Sequence[MarketSession],
    proofs: Sequence[EtfPlannedSessionProof],
    restart_drills: Sequence[RestartDrillProof],
) -> dict[str, object]:
    """Publish one immutable proof and update the non-authoritative pass pointer.

    Failed proofs are retained as evidence, but only a passing proof can update
    ``latest-passed.json``.  The task consumes that pointer and re-verifies the
    content-addressed artifact before doing any research work.
    """

    sessions = tuple(official_sessions)
    rows = tuple(proofs)
    drills = tuple(restart_drills)
    passed, reasons = etf_stability_gate(
        official_sessions=sessions,
        proofs=rows,
        restart_drills=drills,
    )
    payload: dict[str, object] = {
        "schema_version": ETF_STABILITY_SCHEMA,
        "passed": passed,
        "reason_codes": list(reasons),
        "planned_session_sha256s": [session.checksum for session in sessions],
        "planned_session_dates": [session.session_date.isoformat() for session in sessions],
        "session_proofs": [
            {
                "session_date": row.session_date.isoformat(),
                "official_session_sha256": row.official_session_sha256,
                "pre_stack_exception_count": row.pre_stack_exception_count,
                "stale_worker_count": row.stale_worker_count,
                "denominator_symbols": list(row.denominator_symbols),
                "terminal_decision_symbols": list(row.terminal_decision_symbols),
                "fresh_market_evidence": row.fresh_market_evidence,
                "deterministic_replay_passed": row.deterministic_replay_passed,
                "reconciliation_flat": row.reconciliation_flat,
                "unresolved_intents": row.unresolved_intents,
                "evidence_sha256s": list(row.evidence_sha256s),
            }
            for row in rows
        ],
        "restart_drills": [
            {
                "session_date": drill.session_date.isoformat(),
                "decisions_before_restart": drill.decisions_before_restart,
                "decisions_after_restart": drill.decisions_after_restart,
                "duplicate_decisions": drill.duplicate_decisions,
                "missing_decisions": drill.missing_decisions,
                "reconciliation_flat": drill.reconciliation_flat,
                "evidence_sha256s": list(drill.evidence_sha256s),
            }
            for drill in drills
        ],
        "controlled_restart_drill_passed": passed and bool(drills),
        "activation_authority": "SHADOW_RESEARCH_ONLY" if passed else "NONE",
        "broker_clients_created": 0,
        "orders_submitted": 0,
        "live_money": "STRUCTURALLY_FORBIDDEN",
        "secret_values_included": False,
    }
    root = _safe_directory(Path(state_root) / "research" / "etf-stability")
    raw = (canonical_json(payload) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    artifact = root / f"{digest}.json"
    _write_once(artifact, raw)
    if passed:
        pointer = {
            "schema_version": ETF_STABILITY_POINTER_SCHEMA,
            "artifact_path": str(artifact),
            "artifact_sha256": digest,
            "authority": "POINTER_ONLY_NO_EXECUTION_AUTHORITY",
        }
        _replace_pointer(
            root / "latest-passed.json",
            (canonical_json(pointer) + "\n").encode("utf-8"),
        )
    return {**payload, "artifact_path": str(artifact), "artifact_sha256": digest}


def _safe_directory(path: Path) -> Path:
    selected = canonical_path(path)
    if path_has_link_component(selected):
        raise EvidenceAdvancementError("advancement path traverses a link")
    selected.mkdir(parents=True, exist_ok=True)
    if path_has_link_component(selected) or not selected.is_dir():
        raise EvidenceAdvancementError("advancement path is unsafe")
    return selected


def _valid_hashes(values: Sequence[str]) -> bool:
    selected = tuple(values)
    return len(selected) == len(set(selected)) and all(
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
        for value in selected
    )


def _write_once(path: Path, raw: bytes) -> None:
    if path.exists():
        if path.is_symlink() or not path.is_file() or path.read_bytes() != raw:
            raise EvidenceAdvancementError("immutable advancement proof conflicts")
        return
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())


def _replace_pointer(path: Path, raw: bytes) -> None:
    if path.exists() and (path.is_symlink() or not path.is_file()):
        raise EvidenceAdvancementError("advancement pointer is unsafe")
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if raw != (canonical_json(loaded) + "\n").encode("utf-8"):
        raise EvidenceAdvancementError("advancement pointer readback differs")


def live_shadow_gate(
    *,
    clean_planned_sessions: int,
    terminal_decisions: int,
    replay_fraction: Decimal,
    restart_drills_passed: int,
    broker_clients_created: int,
    order_mutations: int,
) -> tuple[bool, tuple[str, ...]]:
    checks = {
        "CLEAN_SHADOW_SESSIONS_BELOW_40": clean_planned_sessions >= 40,
        "TERMINAL_DECISIONS_BELOW_200": terminal_decisions >= 200,
        "DETERMINISTIC_REPLAY_BELOW_100_PERCENT": replay_fraction == Decimal(1),
        "RESTART_DRILLS_BELOW_3": restart_drills_passed >= 3,
        "BROKER_AUTHORITY_OBSERVED": broker_clients_created == 0,
        "ORDER_AUTHORITY_OBSERVED": order_mutations == 0,
    }
    reasons = tuple(key for key, passed in checks.items() if not passed)
    return not reasons, reasons


def sip_graduation_exam(
    *,
    observed_sessions: int,
    decision_flip_fraction: Decimal,
    entry_price_p95_bps: Decimal,
    outcome_disagreement_fraction: Decimal,
) -> dict[str, object]:
    complete = observed_sessions >= 20
    ongoing_required = complete and (
        decision_flip_fraction > Decimal("0.05")
        or entry_price_p95_bps > Decimal("20")
        or outcome_disagreement_fraction > Decimal("0.05")
    )
    return {
        "exam_complete": complete,
        "ongoing_sip_required": ongoing_required,
        "cancel_before_renewal": complete and not ongoing_required,
        "owner_purchase_authority_required": True,
        "parameter_changes_during_exam": "FORBIDDEN",
        "live_orders": "FORBIDDEN",
    }


FUTURE_STOCK_PAPER_CANARY_CEILINGS = {
    "registration_required": True,
    "effective_equity_risk_per_trade_maximum": "0.0010",
    "gross_exposure_maximum": "0.02",
    "positions_maximum": 1,
    "new_entries_per_session_maximum": 1,
    "maximum_hold_official_sessions": 3,
    "long_only": True,
    "paper_endpoint_only": True,
    "day_lane_overlap": "FORBIDDEN",
    "automatic_risk_increase": False,
    "live_money": "STRUCTURALLY_FORBIDDEN",
    "current_authority": "NONE_FUTURE_REGISTRATION_REQUIRED",
}


__all__ = [
    "ETF_STABILITY_POINTER_SCHEMA",
    "ETF_STABILITY_SCHEMA",
    "EtfPlannedSessionProof",
    "EvidenceAdvancementError",
    "FUTURE_STOCK_PAPER_CANARY_CEILINGS",
    "RestartDrillProof",
    "etf_stability_gate",
    "live_shadow_gate",
    "publish_etf_stability_proof",
    "sip_graduation_exam",
]
