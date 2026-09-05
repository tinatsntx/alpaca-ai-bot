"""Sanitized, report-only projection of the immutable autonomy ladder.

This module turns the verified chain head produced by :mod:`ladder_evidence`
into a small dashboard-safe document.  It deliberately has no broker,
executor, scheduler, network, credential, or activation authority.  In
particular, a recorded ladder stage remains policy evidence, not permission to
activate a runtime or submit an order.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import os
from pathlib import Path
import re
import stat

from .autonomy_ladder import (
    ADJACENT_PROMOTION,
    AUTONOMY_LADDER_V1_POLICY_SHA256,
    AutonomyStage,
    Decision,
)
from .ladder_evidence import LadderEvidenceError, PriorReceipt, load_prior_receipt
from .path_identity import absolute_path, path_has_link_component


UTC = timezone.utc
SCHEMA_VERSION = "autonomy-progression-v1"
_SAFE_CODE = re.compile(r"^[A-Z][A-Z0-9_:-]{0,127}$")
_MAX_BLOCKERS = 24
_MAX_EVIDENCE_AGE_SECONDS = 36 * 60 * 60
_MAX_FUTURE_SKEW_SECONDS = 5 * 60


def _unverified(reason_code: str) -> dict[str, object]:
    """Return a stable locked shape without inventing ladder state."""

    return {
        "schema_version": SCHEMA_VERSION,
        "verification_status": "UNVERIFIED",
        "reason_code": reason_code,
        "policy_id": None,
        "receipt_hash_prefix": None,
        "evaluated_at_utc": None,
        "evidence_age_seconds": None,
        "current_stage": "UNVERIFIED",
        "previous_stage": None,
        "next_stage": None,
        "decision": "UNVERIFIED",
        "demotion": {"active": False, "from_stage": None, "to_stage": None},
        "criteria": {
            "total_count": None,
            "passed_count": None,
            "failed_count": None,
            "blockers": [],
        },
        "decision_blockers": [],
        "risk_ceiling": None,
        "risk_multiplier": None,
        "rollback_target": "NO_TRADE",
        "runtime_posture": "UNVERIFIED",
        "entry_lock_active": None,
        "paper_drawdown_recovery_active": None,
        "enrollment_state": "NOT_IMPLEMENTED",
        "live_unlock_status": "DISABLED",
        "runtime": {
            "paper_only": True,
            "live_money": "STRUCTURALLY_FORBIDDEN",
            "runtime_activation_authorized": False,
            "broker_writes_authorized": False,
            "order_submission_authorized": False,
            "live_route_authorized": False,
        },
    }


def _safe_code(value: object) -> str:
    """Expose only compact policy codes, never unbounded receipt text."""

    text = str(value)
    return text if _SAFE_CODE.fullmatch(text) else "UNSPECIFIED_BLOCKER"


def _decimal_text(value: Decimal | None) -> str | None:
    return None if value is None else format(value, "f")


def _is_link_or_reparse(path: Path, metadata: os.stat_result) -> bool:
    """Return true for a link-like component without resolving it."""

    reparse_attribute = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
    file_attributes = int(getattr(metadata, "st_file_attributes", 0))
    is_junction = getattr(path, "is_junction", None)
    try:
        junction = bool(is_junction()) if callable(is_junction) else False
    except OSError:
        return True
    return (
        stat.S_ISLNK(metadata.st_mode)
        or bool(file_attributes & reparse_attribute)
        or junction
    )


def _safe_state_root(state_root: Path) -> Path | None:
    """Return an absolute root only when the root itself is a real directory."""

    root = absolute_path(state_root)
    if path_has_link_component(root):
        return None
    try:
        metadata = root.lstat()
    except OSError:
        return None
    if _is_link_or_reparse(root, metadata) or not stat.S_ISDIR(metadata.st_mode):
        return None
    return root


def _has_unsafe_component(root: Path, components: tuple[str, ...]) -> bool:
    """Reject linked or non-directory ancestors below ``root``.

    Resolution is deliberately avoided so a linked component cannot redirect a
    read outside the supplied state root. Missing evidence stays distinct from
    unsafe evidence and is handled by the normal no-receipt path.
    """

    current = root
    for index, component in enumerate(components):
        current /= component
        try:
            metadata = current.lstat()
        except FileNotFoundError:
            return False
        except OSError:
            return True
        if _is_link_or_reparse(current, metadata):
            return True
        if index < len(components) - 1 and not stat.S_ISDIR(metadata.st_mode):
            return True
    return False


def _risk_projection(receipt: PriorReceipt) -> dict[str, object]:
    risk = receipt.transition.risk_ceiling
    return {
        "stage": risk.stage.value,
        "risk_per_trade_pct": _decimal_text(risk.risk_per_trade_pct),
        "max_position_notional_pct": _decimal_text(risk.max_position_notional_pct),
        "gross_exposure_pct": _decimal_text(risk.gross_exposure_pct),
        "max_total_open_risk_pct": _decimal_text(risk.max_total_open_risk_pct),
        "max_open_positions": risk.max_open_positions,
        "max_round_trips_per_session": risk.max_round_trips_per_session,
        "authority_class": _safe_code(risk.authority_class),
    }


def _verified_projection(receipt: PriorReceipt, *, now: datetime) -> dict[str, object]:
    transition = receipt.transition
    failed_criteria = [
        _safe_code(item.criterion)
        for item in transition.criterion_results
        if not item.passed
    ]
    current = transition.to_stage
    next_stage = ADJACENT_PROMOTION.get(current)
    age_seconds = int((now - transition.evaluated_at_utc).total_seconds())
    decision = transition.decision
    return {
        "schema_version": SCHEMA_VERSION,
        "verification_status": "VERIFIED",
        "reason_code": "LADDER_RECEIPT_VERIFIED",
        "policy_id": transition.policy_id,
        "receipt_hash_prefix": receipt.envelope_sha256[:12],
        "evaluated_at_utc": transition.evaluated_at_utc.isoformat(),
        "evidence_age_seconds": age_seconds,
        "current_stage": current.value,
        "previous_stage": transition.from_stage.value,
        "next_stage": None if next_stage is None else next_stage.value,
        "decision": decision.value,
        "demotion": {
            "active": decision is Decision.DEMOTED,
            "from_stage": transition.from_stage.value
            if decision is Decision.DEMOTED
            else None,
            "to_stage": transition.to_stage.value
            if decision is Decision.DEMOTED
            else None,
        },
        "criteria": {
            "total_count": len(transition.criterion_results),
            "passed_count": sum(
                1 for item in transition.criterion_results if item.passed
            ),
            "failed_count": len(failed_criteria),
            "blockers": failed_criteria[:_MAX_BLOCKERS],
        },
        "decision_blockers": []
        if decision is Decision.PROMOTED
        else [
            _safe_code(reason) for reason in transition.reasons[:_MAX_BLOCKERS]
        ],
        "risk_ceiling": _risk_projection(receipt),
        "risk_multiplier": _decimal_text(transition.risk_multiplier),
        "rollback_target": AutonomyStage.NO_TRADE.value,
        "runtime_posture": transition.runtime_posture.value,
        "entry_lock_active": transition.entry_lock_until_utc is not None
        and transition.entry_lock_until_utc > now,
        "paper_drawdown_recovery_active": transition.paper_drawdown_recovery_active,
        # This is intentionally static for the current paper-only product.
        # A ladder eligibility receipt is not an enrollment implementation.
        "enrollment_state": "NOT_IMPLEMENTED",
        "live_unlock_status": "DISABLED",
        "runtime": {
            "paper_only": True,
            "live_money": "STRUCTURALLY_FORBIDDEN",
            "runtime_activation_authorized": False,
            "broker_writes_authorized": False,
            "order_submission_authorized": False,
            "live_route_authorized": False,
        },
    }


def load_autonomy_progression(
    state_root: Path,
    *,
    now_utc: datetime | None = None,
) -> dict[str, object]:
    """Load one verified ladder-chain head as a non-authoritative projection.

    Missing, linked, malformed, forked, or otherwise unverifiable evidence
    always produces an explicitly locked document.  No fallback stage is
    inferred from untrusted local state.
    """

    now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    root = _safe_state_root(state_root)
    if root is None:
        return _unverified("AUTONOMY_PROGRESSION_ROOT_UNAVAILABLE")
    if _has_unsafe_component(root, ("autonomy", "ladder_receipts")):
        return _unverified("AUTONOMY_PROGRESSION_RECEIPT_INVALID")
    try:
        receipt = load_prior_receipt(root / "autonomy" / "ladder_receipts")
    except (LadderEvidenceError, OSError, TypeError, ValueError, KeyError, IndexError):
        return _unverified("AUTONOMY_PROGRESSION_RECEIPT_INVALID")
    if receipt is None:
        return _unverified("AUTONOMY_PROGRESSION_NOT_RECORDED")
    if (
        receipt.transition.policy_sha256 != AUTONOMY_LADDER_V1_POLICY_SHA256
        or receipt.transition.chain_continuity_verified is not True
    ):
        return _unverified("AUTONOMY_PROGRESSION_RECEIPT_INVALID")
    age_seconds = int((now - receipt.transition.evaluated_at_utc).total_seconds())
    if age_seconds < -_MAX_FUTURE_SKEW_SECONDS:
        return _unverified("AUTONOMY_PROGRESSION_RECEIPT_FUTURE_DATED")
    if age_seconds > _MAX_EVIDENCE_AGE_SECONDS:
        return _unverified("AUTONOMY_PROGRESSION_RECEIPT_STALE")
    return _verified_projection(receipt, now=now)


__all__ = ["SCHEMA_VERSION", "load_autonomy_progression"]
