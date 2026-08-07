"""Small, read-only Windows status monitor for the autonomous paper bot.

The monitor deliberately consumes the same sanitized local evidence as the
loopback dashboard.  It has no broker client, execution adapter, order route,
or strategy control.  A healthy zero-order session is rendered as an active
scanner, not as a failure.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
import json
from pathlib import Path
import queue
import sys
import threading
from typing import Callable, Mapping, Sequence
import webbrowser
from zoneinfo import ZoneInfo

from .clock_skew_monitor import analyze_clock_skew
from .brain import load_brain_snapshot
from .dashboard import DashboardState, build_server
from .evolution.scheduled import load_scheduled_evolution_status
from .live_dashboard import build_live_state


WINDOW_TITLE = "Alpaca Bot Status"
GREEN = "GREEN"
AMBER = "AMBER"
RED = "RED"
_NEW_YORK = ZoneInfo("America/New_York")
_ACTIVE_CANARY_STATES = {
    "RUNNING_AWAITING_CANDIDATE",
    "ACTIVE_AUTONOMOUS_PAPER",
}
_ACTIVE_AUTONOMY_STATES = {"RUNNING", "ACTIVE"}
_HEALTHY_IDLE_REASONS = {
    "OFFICIAL_CLOSURE",
    "OFFICIAL_SESSION_CLOSED",
    "OFFICIAL_SESSION_NOT_OPEN",
    "WAITING_FOR_OPEN",
    "NEXT_SESSION_DUE",
    "NO_CANDIDATE_SESSION_COMPLETE",
    "NO_QUALIFYING_BREAKOUT",
    "NO_QUALIFYING_CANDIDATE",
}
_OFFICIAL_CLOSED_REASONS = {
    "OFFICIAL_CLOSURE",
    "OFFICIAL_SESSION_CLOSED",
}
_HEALTHY_COMPLETED_SESSION_REASONS = {
    "OWNER_SCOPED_LIFECYCLE_COMPLETE",
}
_HEALTHY_TERMINAL_RECORD_REASONS = {
    "SESSION_TERMINAL_RECORD_REUSED",
}
_DANGEROUS_STATE_PARTS = (
    "SAFE_DISABLED",
    "TAMPERED",
    "MISMATCH",
    "FROZEN",
    "NO_NEW_ENTRIES",
    "RECONCILE",
    "OWNER_SCOPED_CANCEL_OR_EXIT",
)
_BAD_RECONCILIATION_PARTS = (
    "BLOCK",
    "FAIL",
    "INVALID",
    "MISMATCH",
    "FROZEN",
    "UNRESOLVED",
)
_SESSION_PHASES = {"SESSION", "WATCHDOG"}
_BLOCKED_PHASE_STATUSES = {
    "BLOCKED_SAFE",
    "BLOCKED_SAFELY",
    "FAILED",
    "SAFE_DISABLED",
}
_WATCHDOG_FRESHNESS_SECONDS = 15 * 60
_OFFICIAL_PREMARKET_STATES = frozenset({"PRE_MARKET", "PREMARKET"})
_OFFICIAL_OPEN_STATES = frozenset({"OPEN"})
_OFFICIAL_CLOSED_STATES = frozenset(
    {"AFTER_HOURS", "CLOSED", "OFFICIAL_CLOSURE", "OFFICIAL_SESSION_CLOSED"}
)
_MINIMUM_WINDOW_WIDTH = 430
_MINIMUM_WINDOW_HEIGHT = 390
_SCREEN_WIDTH_MARGIN = 40
_SCREEN_HEIGHT_MARGIN = 80


def _mapping(value: object) -> Mapping[str, object]:
    return value if isinstance(value, Mapping) else {}


def _label(value: object, default: str = "UNKNOWN") -> str:
    return value.strip().upper() if isinstance(value, str) and value.strip() else default


def _parse_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc)


def _age_seconds(value: object, now_utc: datetime) -> float | None:
    parsed = _parse_timestamp(value)
    if parsed is None:
        return None
    return max(0.0, (now_utc - parsed).total_seconds())


def _count(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _same_new_york_date(value: object, now_utc: datetime) -> bool:
    parsed = _parse_timestamp(value)
    return bool(
        parsed is not None
        and parsed.astimezone(_NEW_YORK).date()
        == now_utc.astimezone(_NEW_YORK).date()
    )


def _official_session_phase(
    payload: Mapping[str, object], now_utc: datetime
) -> str:
    """Derive phase only from a current official-calendar clock artifact."""

    clock = _mapping(payload.get("market_clock"))
    expected_session = now_utc.astimezone(_NEW_YORK).date().isoformat()
    if (
        clock.get("official_calendar_loaded") is not True
        or clock.get("session_date") != expected_session
    ):
        return "UNKNOWN"
    status = _label(clock.get("status"), "UNKNOWN")
    if status == "OFFICIAL_CLOSURE":
        return "CLOSED"
    opened = _parse_timestamp(clock.get("session_open_utc"))
    closed = _parse_timestamp(clock.get("session_close_utc"))
    if opened is None or closed is None or closed <= opened:
        return "UNKNOWN"
    if now_utc < opened:
        return "PRE_MARKET"
    if now_utc < closed:
        return "OPEN"
    return "CLOSED"


def _window_size(
    requested_width: int,
    requested_height: int,
    current_width: int,
    current_height: int,
    screen_width: int,
    screen_height: int,
) -> tuple[int, int]:
    """Return a non-shrinking content size bounded to the visible screen."""

    maximum_width = max(
        _MINIMUM_WINDOW_WIDTH, screen_width - _SCREEN_WIDTH_MARGIN
    )
    maximum_height = max(
        _MINIMUM_WINDOW_HEIGHT, screen_height - _SCREEN_HEIGHT_MARGIN
    )
    return (
        min(
            max(_MINIMUM_WINDOW_WIDTH, requested_width, current_width),
            maximum_width,
        ),
        min(
            max(_MINIMUM_WINDOW_HEIGHT, requested_height, current_height),
            maximum_height,
        ),
    )


def _task_contract_valid(raw_autonomy: Mapping[str, object]) -> bool:
    task = _mapping(raw_autonomy.get("task_installation"))
    return bool(
        task.get("status") == "INSTALLED"
        and task.get("receipt_valid") is True
        and task.get("task_contract_valid") is True
        and task.get("private_acl_contract_valid") is True
        and task.get("tasks_enabled") is True
        and task.get("task_count") == 6
    )


def _broker_text(reconciliation: Mapping[str, object]) -> str:
    status = _label(reconciliation.get("status"), "NOT VERIFIED")
    orders = _count(reconciliation.get("owned_open_orders"))
    positions = _count(reconciliation.get("owned_positions"))
    if status == "RECONCILED_FLAT" and orders == 0 and positions == 0:
        return "Flat - no owned open orders"
    if orders is not None and positions is not None:
        return f"{positions} owned position(s), {orders} owned open order(s)"
    return status.replace("_", " ").title()


@dataclass(frozen=True, slots=True)
class CompactStatus:
    lamp: str
    headline: str
    message: str
    activity: str
    data: str
    broker: str
    trade_status: str
    safety: str
    last_verified_at_utc: str | None
    last_activity_age_seconds: int | None
    reason_code: str

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


def _status(
    lamp: str,
    headline: str,
    message: str,
    *,
    activity: str,
    data: str,
    broker: str,
    trade_status: str,
    last_verified: object,
    age_seconds: float | None,
    reason_code: str,
) -> CompactStatus:
    parsed = _parse_timestamp(last_verified)
    return CompactStatus(
        lamp=lamp,
        headline=headline,
        message=message,
        activity=activity,
        data=data,
        broker=broker,
        trade_status=trade_status,
        safety="PAPER ONLY - live money locked",
        last_verified_at_utc=None if parsed is None else parsed.isoformat(),
        last_activity_age_seconds=(
            None if age_seconds is None else int(round(age_seconds))
        ),
        reason_code=reason_code,
    )


def project_compact_status(
    payload: Mapping[str, object],
    *,
    now_utc: datetime | None = None,
) -> CompactStatus:
    """Reduce sanitized runtime evidence to a conservative operator lamp."""

    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    view = _mapping(payload.get("operator_view"))
    refresh = _mapping(payload.get("dashboard_refresh"))
    safety = _mapping(view.get("safety"))
    autonomy = _mapping(view.get("autonomy"))
    raw_autonomy = _mapping(payload.get("autonomy"))
    executor_worker = _mapping(raw_autonomy.get("scheduler_executor_worker"))
    phase_work = _mapping(raw_autonomy.get("phase_work"))
    latest_receipt = _mapping(phase_work.get("latest_receipt"))
    latest_receipts_by_phase = _mapping(
        phase_work.get("latest_receipts_by_phase")
    )
    latest_session_receipt = _mapping(
        latest_receipts_by_phase.get("session")
    )
    market = _mapping(view.get("market"))
    reconciliation = _mapping(view.get("reconciliation"))
    session_resilience = _mapping(payload.get("session_resilience"))
    session_reason_values = session_resilience.get("reason_codes")
    session_reasons = (
        tuple(item for item in session_reason_values if isinstance(item, str))
        if isinstance(session_reason_values, (list, tuple))
        else ()
    )
    session_display_value = autonomy.get("session_display")
    session_display = (
        session_display_value
        if isinstance(session_display_value, str)
        else "SESSION STATUS NOT RECORDED"
    )

    observed_at = market.get("observed_at_utc") or refresh.get("observed_at_utc")
    age = _age_seconds(observed_at, now)
    broker = _broker_text(reconciliation)
    canary = _label(autonomy.get("deterministic_canary"), "NOT ACTIVE")
    full_autonomy = _label(autonomy.get("full_autonomy"), "NOT PROVEN")
    state = _label(autonomy.get("state"), "UNKNOWN")
    latest_reason = _label(autonomy.get("latest_reason"), "NOT RECORDED")
    control_plane = _label(autonomy.get("control_plane"), "NOT ACTIVE")
    feed_status = _label(market.get("feed_status"), "UNKNOWN")
    freshness = _label(market.get("freshness_status"), "UNKNOWN")
    worker_active = executor_worker.get("active") is True
    scheduler_heartbeat = _mapping(raw_autonomy.get("scheduler_heartbeat"))
    scheduler_heartbeat_at = scheduler_heartbeat.get("observed_at_utc")
    scheduler_heartbeat_age = _age_seconds(scheduler_heartbeat_at, now)
    watchdog_fresh = bool(
        scheduler_heartbeat.get("fresh") is True
        and scheduler_heartbeat_age is not None
        and scheduler_heartbeat_age <= _WATCHDOG_FRESHNESS_SECONDS
    )
    latest_phase = _label(latest_receipt.get("phase"), "NOT RECORDED")
    latest_phase_status = _label(
        latest_receipt.get("status"), "NOT RECORDED"
    )
    latest_phase_reason = _label(
        latest_receipt.get("reason_code"), latest_reason
    )
    reconciliation_status = _label(
        reconciliation.get("status"), "NOT VERIFIED"
    )
    official_session_phase = _official_session_phase(payload, now)

    hard_failures: list[str] = []
    if refresh.get("status") != "LIVE_LOCAL_SNAPSHOT":
        hard_failures.append("LOCAL_STATUS_REFRESH_NOT_CURRENT")
    if safety.get("paper_only") is not True:
        hard_failures.append("PAPER_ONLY_LOCK_NOT_PROVEN")
    if safety.get("live_order_routing") is not False:
        hard_failures.append("LIVE_ROUTING_PROHIBITION_NOT_PROVEN")
    if autonomy.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN":
        hard_failures.append("LIVE_MONEY_LOCK_NOT_PROVEN")
    if safety.get("kill_switch") is True:
        hard_failures.append("KILL_SWITCH_ACTIVE")
    if not _task_contract_valid(raw_autonomy):
        hard_failures.append("WINDOWS_TASK_CONTRACT_NOT_PROVEN")
    if any(part in state for part in _DANGEROUS_STATE_PARTS):
        hard_failures.append(f"RUNTIME_STATE_{state}")
    if any(part in reconciliation_status for part in _BAD_RECONCILIATION_PARTS):
        hard_failures.append(f"RECONCILIATION_{reconciliation_status}")
    if _label(raw_autonomy.get("status")) == "TAMPERED_FAIL_CLOSED":
        hard_failures.append("AUTONOMY_STATUS_INTEGRITY_FAILED")

    if hard_failures:
        reason = hard_failures[0]
        return _status(
            RED,
            "STOPPED SAFELY",
            "The bot needs attention before it can keep monitoring.",
            activity=state.replace("_", " ").title(),
            data=feed_status.replace("_", " ").title(),
            broker=broker,
            trade_status="No new strategy order expected",
            last_verified=observed_at,
            age_seconds=age,
            reason_code=reason,
        )

    active_session = bool(
        worker_active
        and canary in _ACTIVE_CANARY_STATES
        and full_autonomy in _ACTIVE_AUTONOMY_STATES
        and control_plane == "ACTIVE"
    )
    session_receipt_status = _label(
        latest_session_receipt.get("status"), "NOT RECORDED"
    )
    session_receipt_reason = _label(
        latest_session_receipt.get("reason_code"), "SESSION_ATTEMPT_FAILED"
    )
    if (
        not worker_active
        and session_receipt_status in _BLOCKED_PHASE_STATUSES
        and session_receipt_reason not in _HEALTHY_IDLE_REASONS
        and _same_new_york_date(
            latest_session_receipt.get("observed_at_utc"), now
        )
    ):
        session_observed_at = latest_session_receipt.get("observed_at_utc")
        return _status(
            RED,
            "STOPPED SAFELY",
            "Today's trusted session attempt stopped and the worker is no longer active.",
            activity="Autonomous session worker is inactive",
            data=feed_status.replace("_", " ").title(),
            broker=broker,
            trade_status="No new strategy order expected",
            last_verified=session_observed_at or observed_at,
            age_seconds=_age_seconds(session_observed_at or observed_at, now),
            reason_code=session_receipt_reason,
        )
    if (
        not worker_active
        and latest_phase in _SESSION_PHASES
        and latest_phase_status in _BLOCKED_PHASE_STATUSES
        and latest_phase_reason not in _HEALTHY_IDLE_REASONS
    ):
        return _status(
            RED,
            "STOPPED SAFELY",
            "The latest trusted session attempt stopped before the worker became active.",
            activity="Autonomous session worker is inactive",
            data=feed_status.replace("_", " ").title(),
            broker=broker,
            trade_status="No new strategy order expected",
            last_verified=latest_receipt.get("observed_at_utc") or observed_at,
            age_seconds=_age_seconds(
                latest_receipt.get("observed_at_utc") or observed_at, now
            ),
            reason_code=latest_phase_reason,
        )
    if active_session:
        if _label(autonomy.get("paper_execution_path")) != "VALIDATED":
            return _status(
                RED,
                "STOPPED SAFELY",
                "The validated paper execution path is not currently proven.",
                activity="Session worker evidence is incomplete",
                data=feed_status.replace("_", " ").title(),
                broker=broker,
                trade_status="No new strategy order expected",
                last_verified=observed_at,
                age_seconds=age,
                reason_code="PAPER_EXECUTION_PATH_NOT_VALIDATED",
            )
        session = market.get("session")
        expected_session = now.astimezone(_NEW_YORK).date().isoformat()
        if market.get("startup_bound") is not True:
            return _status(
                RED,
                "STOPPED SAFELY",
                "Today's market session is not bound to the worker.",
                activity="Session worker evidence is incomplete",
                data=feed_status.replace("_", " ").title(),
                broker=broker,
                trade_status="No new strategy order expected",
                last_verified=observed_at,
                age_seconds=age,
                reason_code="SESSION_STARTUP_NOT_BOUND",
            )
        if session != expected_session:
            return _status(
                RED,
                "STOPPED SAFELY",
                "The market-data evidence is bound to the wrong session.",
                activity=f"Expected session {expected_session}",
                data=feed_status.replace("_", " ").title(),
                broker=broker,
                trade_status="No new strategy order expected",
                last_verified=observed_at,
                age_seconds=age,
                reason_code="SESSION_DATE_MISMATCH",
            )
        if age is None or age > 60:
            return _status(
                RED,
                "STOPPED OR STALE",
                "Current session activity has not been verified recently.",
                activity="Session evidence is stale",
                data=feed_status.replace("_", " ").title(),
                broker=broker,
                trade_status="No new strategy order expected",
                last_verified=observed_at,
                age_seconds=age,
                reason_code="SESSION_ACTIVITY_STALE",
            )
        if "INFRASTRUCTURE_RETRY_IN_PROGRESS" in session_reasons:
            return _status(
                AMBER,
                session_display,
                "A bounded infrastructure retry is using the original causal candidate.",
                activity="Infrastructure retry in progress",
                data=feed_status.replace("_", " ").title(),
                broker=broker,
                trade_status="No new symbol is selected during this retry",
                last_verified=session_resilience.get("recorded_at_utc") or observed_at,
                age_seconds=_age_seconds(
                    session_resilience.get("recorded_at_utc") or observed_at, now
                ),
                reason_code="INFRASTRUCTURE_RETRY_IN_PROGRESS",
            )
        if "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES" in session_reasons:
            return _status(
                GREEN,
                session_display,
                "The expired symbol is exhausted; remaining frozen symbols are scanning.",
                activity="Autonomous session worker is scanning",
                data=feed_status.replace("_", " ").title(),
                broker=broker,
                trade_status="Waiting for a qualifying setup on an untried symbol",
                last_verified=session_resilience.get("recorded_at_utc") or observed_at,
                age_seconds=_age_seconds(
                    session_resilience.get("recorded_at_utc") or observed_at, now
                ),
                reason_code="SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
            )
        trade_status = (
            "No qualifying setup yet"
            if canary == "RUNNING_AWAITING_CANDIDATE"
            else "Qualified setup is being managed"
        )
        if feed_status == "STREAM_ASSISTED" and freshness == "STREAM_FRESH":
            return _status(
                GREEN,
                "WORKING",
                "Watching the market - no order is required to prove health.",
                activity="Autonomous session worker is active",
                data="Live IEX stream is fresh",
                broker=broker,
                trade_status=trade_status,
                last_verified=observed_at,
                age_seconds=age,
                reason_code="ACTIVE_SESSION_STREAM_HEALTHY",
            )
        if (
            feed_status == "REST_AUTHORITATIVE_FALLBACK"
            and _label(market.get("decision_authority"))
            == "FIXED_ORIGIN_IEX_REST"
            and _label(market.get("quote_authority"))
            == "FIXED_ORIGIN_IEX_REST"
        ):
            return _status(
                AMBER,
                "WORKING WITH BACKUP DATA",
                "The bot is monitoring through its verified REST fallback.",
                activity="Autonomous session worker is active",
                data="IEX REST backup is active",
                broker=broker,
                trade_status=trade_status,
                last_verified=observed_at,
                age_seconds=age,
                reason_code="ACTIVE_SESSION_REST_FALLBACK",
            )
        return _status(
            RED,
            "STOPPED OR STALE",
            "Current decision-grade market data is not verified.",
            activity="Session worker is present",
            data=feed_status.replace("_", " ").title(),
            broker=broker,
            trade_status="No new strategy order expected",
            last_verified=observed_at,
            age_seconds=age,
            reason_code="DECISION_DATA_NOT_VERIFIED",
        )

    if (
        control_plane == "ACTIVE"
        and latest_reason in _OFFICIAL_CLOSED_REASONS
        and official_session_phase == "CLOSED"
    ):
        return _status(
            GREEN,
            "READY",
            "Market closed - ready for the next official session.",
            activity="Windows scheduler and watchdog are active",
            data="Live session data is not expected while the market is closed",
            broker=broker,
            trade_status="No trade expected outside the official session",
            last_verified=refresh.get("observed_at_utc"),
            age_seconds=_age_seconds(refresh.get("observed_at_utc"), now),
            reason_code=latest_reason,
        )

    if (
        not worker_active
        and state == "READ_ONLY_PREFLIGHT"
        and control_plane == "ACTIVE"
        and watchdog_fresh
    ):
        if official_session_phase in _OFFICIAL_OPEN_STATES:
            return _status(
                RED,
                "SESSION WORKER INACTIVE",
                "The official market session is open, but the session worker is not active.",
                activity="Watchdog is healthy; session worker is inactive",
                data=feed_status.replace("_", " ").title(),
                broker=broker,
                trade_status="No new strategy order expected until recovery",
                last_verified=scheduler_heartbeat_at,
                age_seconds=scheduler_heartbeat_age,
                reason_code="OPEN_SESSION_WORKER_INACTIVE",
            )
        if official_session_phase in _OFFICIAL_CLOSED_STATES:
            return _status(
                GREEN,
                "MARKET CLOSED",
                "The watchdog is healthy and the next official session is pending.",
                activity="Windows scheduler and watchdog are active",
                data="Live session data is not expected while the market is closed",
                broker=broker,
                trade_status="No trade expected outside the official session",
                last_verified=scheduler_heartbeat_at,
                age_seconds=scheduler_heartbeat_age,
                reason_code="OFFICIAL_SESSION_CLOSED_READY",
            )
        if official_session_phase in _OFFICIAL_PREMARKET_STATES:
            return _status(
                GREEN,
                "READY FOR MARKET OPEN",
                "The watchdog is healthy and the official regular session is pending.",
                activity="Scheduler ready; session worker starts on schedule",
                data="Live regular-session data is not required before the open",
                broker=broker,
                trade_status="No strategy order expected before the regular session",
                last_verified=scheduler_heartbeat_at,
                age_seconds=scheduler_heartbeat_age,
                reason_code="PRESESSION_PREFLIGHT_READY",
            )
        return _status(
            AMBER,
            "SCHEDULER READY",
            "The watchdog is healthy, but the official session phase is not currently proven.",
            activity="Scheduler is ready; session worker is inactive",
            data=feed_status.replace("_", " ").title(),
            broker=broker,
            trade_status="No strategy order expected until the session phase is proven",
            last_verified=scheduler_heartbeat_at,
            age_seconds=scheduler_heartbeat_age,
            reason_code="OFFICIAL_SESSION_PHASE_UNVERIFIED",
        )

    expected_session = now.astimezone(_NEW_YORK).date().isoformat()
    completed_observed = _parse_timestamp(latest_receipt.get("observed_at_utc"))
    reconciliation_flat = bool(
        reconciliation_status == "RECONCILED_FLAT"
        and _count(reconciliation.get("owned_open_orders")) == 0
        and _count(reconciliation.get("owned_positions")) == 0
    )
    completed_session_flat = bool(
        not worker_active
        and control_plane == "ACTIVE"
        and full_autonomy == "LIFECYCLE_PROVEN"
        and latest_phase == "SESSION"
        and latest_phase_status == "TRUSTED_SESSION_COMPLETE"
        and latest_phase_reason in _HEALTHY_COMPLETED_SESSION_REASONS
        and latest_receipt.get("durable_lifecycle_proven") is True
        and market.get("session") == expected_session
        and completed_observed is not None
        and completed_observed.astimezone(_NEW_YORK).date().isoformat()
        == expected_session
        and reconciliation_flat
    )
    if completed_session_flat:
        completed_headline = (
            session_display
            if "ALL_SYMBOLS_EXHAUSTED_NO_TRADE" in session_reasons
            or "NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF" in session_reasons
            else "SESSION COMPLETE"
        )
        return _status(
            GREEN,
            completed_headline,
            "Today's owner-scoped paper lifecycle completed and reconciled flat.",
            activity="Autonomous session worker completed normally",
            data="Live session data is no longer required",
            broker=broker,
            trade_status="No additional trade is expected for this session",
            last_verified=latest_receipt.get("observed_at_utc") or observed_at,
            age_seconds=_age_seconds(
                latest_receipt.get("observed_at_utc") or observed_at, now
            ),
            reason_code=latest_phase_reason,
        )

    trusted_terminal_status = bool(
        latest_phase_status == "TRUSTED_SESSION_NO_TRADE"
        or (
            latest_phase_status == "TRUSTED_SESSION_COMPLETE"
            and latest_receipt.get("durable_lifecycle_proven") is True
        )
    )
    terminal_record_flat = bool(
        not worker_active
        and control_plane == "ACTIVE"
        and state == "DETERMINISTIC_CANARY_READY"
        and canary == "READY"
        and latest_phase in _SESSION_PHASES
        and trusted_terminal_status
        and latest_phase_reason in _HEALTHY_TERMINAL_RECORD_REASONS
        and autonomy.get("paper_order_authority") == "DISABLED"
        and market.get("session") == expected_session
        and completed_observed is not None
        and completed_observed.astimezone(_NEW_YORK).date().isoformat()
        == expected_session
        and reconciliation_flat
    )
    if terminal_record_flat:
        completed_trade = latest_phase_status == "TRUSTED_SESSION_COMPLETE"
        terminal_headline = (
            session_display
            if "ALL_SYMBOLS_EXHAUSTED_NO_TRADE" in session_reasons
            or "NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF" in session_reasons
            else "SESSION COMPLETE"
        )
        return _status(
            GREEN,
            terminal_headline,
            "Today's terminal session record is preserved and reconciled flat.",
            activity="Watchdog is active; no further session work is due",
            data="Live session data is no longer required",
            broker=broker,
            trade_status=(
                "Owner-scoped paper lifecycle complete; no additional order expected"
                if completed_trade
                else "No additional strategy order is expected today"
            ),
            last_verified=latest_receipt.get("observed_at_utc") or observed_at,
            age_seconds=_age_seconds(
                latest_receipt.get("observed_at_utc") or observed_at, now
            ),
            reason_code=latest_phase_reason,
        )

    return _status(
        RED,
        "STOPPED SAFELY",
        "The autonomous session worker is not active or ready.",
        activity=state.replace("_", " ").title(),
        data=feed_status.replace("_", " ").title(),
        broker=broker,
        trade_status="No new strategy order expected",
        last_verified=refresh.get("observed_at_utc"),
        age_seconds=_age_seconds(refresh.get("observed_at_utc"), now),
        reason_code="AUTONOMOUS_RUNTIME_NOT_READY",
    )


def refresh_failure_status(
    previous: CompactStatus | None,
    *,
    consecutive_failures: int,
) -> CompactStatus:
    """Retain one last-good view briefly, then fail visibly."""

    if previous is not None and consecutive_failures < 3:
        return replace(
            previous,
            lamp=AMBER,
            headline="STATUS REFRESH DELAYED",
            message="Showing the last verified result while the monitor retries.",
            reason_code="LOCAL_STATUS_REFRESH_RETRYING",
        )
    return CompactStatus(
        lamp=RED,
        headline="STATUS UNAVAILABLE",
        message="The monitor cannot verify current bot activity.",
        activity="Local status refresh failed",
        data="Unknown",
        broker="Unknown",
        trade_status="No new strategy order expected",
        safety="PAPER ONLY - live money locked",
        last_verified_at_utc=(
            None if previous is None else previous.last_verified_at_utc
        ),
        last_activity_age_seconds=(
            None if previous is None else previous.last_activity_age_seconds
        ),
        reason_code="LOCAL_STATUS_REFRESH_FAILED",
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="open the compact paper-bot monitor")
    parser.add_argument("--state-root", type=Path, default=Path("runtime"))
    parser.add_argument("--refresh-seconds", type=int, default=10)
    parser.add_argument("--start-minimized", action="store_true")
    parser.add_argument("--snapshot-only", action="store_true", help=argparse.SUPPRESS)
    return parser


class _StatusWindow:
    def __init__(
        self,
        source: Callable[[], Mapping[str, object]],
        *,
        details_url: str,
        refresh_seconds: int,
        start_minimized: bool,
        on_exit: Callable[[], None],
    ) -> None:
        import tkinter as tk

        self._tk = tk
        self._source = source
        self._details_url = details_url
        self._refresh_seconds = refresh_seconds
        self._on_exit = on_exit
        self._stop = threading.Event()
        self._refresh_now = threading.Event()
        self._updates: queue.Queue[CompactStatus | Exception] = queue.Queue()
        self._last_good: CompactStatus | None = None
        self._failures = 0

        root = tk.Tk()
        self.root = root
        root.title(WINDOW_TITLE)
        root.geometry(
            f"{_MINIMUM_WINDOW_WIDTH}x{_MINIMUM_WINDOW_HEIGHT}"
        )
        root.resizable(False, False)
        root.configure(bg="#101826")
        root.protocol("WM_DELETE_WINDOW", root.iconify)

        buttons = tk.Frame(root, bg="#101826", pady=12)
        buttons.pack(side="bottom", fill="x", padx=18)
        self._button_frame = buttons
        self._buttons: dict[str, object] = {}
        for text, command in (
            ("Refresh now", self.refresh),
            ("Detailed dashboard", self.open_details),
            ("Exit monitor", self.close),
        ):
            button = tk.Button(
                buttons,
                text=text,
                command=command,
                bg="#263753",
                fg="#edf3ff",
                activebackground="#345078",
                activeforeground="#ffffff",
                relief="flat",
                font=("Segoe UI", 9),
                padx=10,
                pady=5,
            )
            button.pack(side="left", padx=(0, 8))
            self._buttons[text] = button

        top = tk.Frame(root, bg="#101826", padx=18, pady=16)
        top.pack(fill="x")
        self._lamp = tk.Canvas(
            top, width=64, height=64, bg="#101826", highlightthickness=0
        )
        self._lamp.pack(side="left", padx=(0, 14))
        title = tk.Frame(top, bg="#101826")
        title.pack(side="left", fill="x", expand=True)
        self._headline = tk.StringVar(value="CHECKING")
        self._message = tk.StringVar(value="Reading verified local bot status...")
        tk.Label(
            title,
            textvariable=self._headline,
            bg="#101826",
            fg="#edf3ff",
            font=("Segoe UI", 17, "bold"),
            anchor="w",
        ).pack(fill="x")
        tk.Label(
            title,
            textvariable=self._message,
            bg="#101826",
            fg="#aebbd0",
            font=("Segoe UI", 10),
            anchor="w",
            justify="left",
            wraplength=305,
        ).pack(fill="x", pady=(3, 0))

        rows = tk.Frame(root, bg="#172235", padx=16, pady=10)
        rows.pack(fill="x", padx=18)
        self._row_values: dict[str, tk.StringVar] = {}
        for index, (key, label) in enumerate(
            (
                ("activity", "Activity"),
                ("data", "Market data"),
                ("trade", "Trade status"),
                ("broker", "Last reconciliation"),
                ("verified", "Last verified"),
            )
        ):
            tk.Label(
                rows,
                text=label,
                bg="#172235",
                fg="#8fa1bb",
                font=("Segoe UI", 9),
                anchor="w",
            ).grid(row=index, column=0, sticky="w", pady=4)
            variable = tk.StringVar(value="Checking...")
            self._row_values[key] = variable
            tk.Label(
                rows,
                textvariable=variable,
                bg="#172235",
                fg="#edf3ff",
                font=("Segoe UI", 9, "bold"),
                anchor="e",
                justify="right",
                wraplength=270,
            ).grid(row=index, column=1, sticky="e", padx=(14, 0), pady=4)
        rows.grid_columnconfigure(1, weight=1)

        self._safety = tk.StringVar(value="PAPER ONLY - live money locked")
        tk.Label(
            root,
            textvariable=self._safety,
            bg="#101826",
            fg="#6fe3b1",
            font=("Segoe UI", 10, "bold"),
        ).pack(pady=(13, 5))
        tk.Label(
            root,
            text="Green means healthy; it does not mean a trade was placed.",
            bg="#101826",
            fg="#8fa1bb",
            font=("Segoe UI", 8),
        ).pack()

        self._fit_window_to_contents()

        worker = threading.Thread(
            target=self._worker, name="alpaca-status-refresh", daemon=True
        )
        worker.start()
        root.after(100, self._drain_updates)
        if start_minimized:
            root.after(200, root.iconify)

    def _worker(self) -> None:
        while not self._stop.is_set():
            try:
                self._updates.put(project_compact_status(self._source()))
            except Exception as exc:  # never disclose local exception detail in the UI
                self._updates.put(exc)
            self._refresh_now.wait(self._refresh_seconds)
            self._refresh_now.clear()

    def _drain_updates(self) -> None:
        latest: CompactStatus | Exception | None = None
        try:
            while True:
                latest = self._updates.get_nowait()
        except queue.Empty:
            pass
        if isinstance(latest, CompactStatus):
            self._failures = 0
            self._last_good = latest
            self._render(latest)
        elif isinstance(latest, Exception):
            self._failures += 1
            self._render(
                refresh_failure_status(
                    self._last_good, consecutive_failures=self._failures
                )
            )
        if not self._stop.is_set():
            self.root.after(250, self._drain_updates)

    def _render(self, status: CompactStatus) -> None:
        colors = {GREEN: "#2fd49b", AMBER: "#ffc857", RED: "#ff6b75"}
        color = colors.get(status.lamp, colors[RED])
        self._lamp.delete("all")
        self._lamp.create_oval(5, 5, 59, 59, fill=color, outline="")
        self._headline.set(status.headline)
        self._message.set(status.message)
        self._row_values["activity"].set(status.activity)
        self._row_values["data"].set(status.data)
        self._row_values["trade"].set(status.trade_status)
        self._row_values["broker"].set(status.broker)
        age = status.last_activity_age_seconds
        self._row_values["verified"].set(
            "Unknown" if age is None else f"{age} second(s) ago"
        )
        self._safety.set(status.safety)
        icon = self._tk.PhotoImage(width=32, height=32)
        icon.put(color, to=(0, 0, 32, 32))
        self.root.iconphoto(True, icon)
        self._icon = icon
        self._fit_window_to_contents()

    def _fit_window_to_contents(self) -> None:
        """Grow the fixed monitor so wrapped text cannot hide its controls."""

        self.root.update_idletasks()
        width, height = _window_size(
            self.root.winfo_reqwidth(),
            self.root.winfo_reqheight(),
            self.root.winfo_width(),
            self.root.winfo_height(),
            self.root.winfo_screenwidth(),
            self.root.winfo_screenheight(),
        )
        self.root.minsize(_MINIMUM_WINDOW_WIDTH, _MINIMUM_WINDOW_HEIGHT)
        self.root.geometry(f"{width}x{height}")

    def refresh(self) -> None:
        self._refresh_now.set()

    def open_details(self) -> None:
        webbrowser.open(self._details_url, new=2)

    def close(self) -> None:
        self._stop.set()
        self._refresh_now.set()
        self._on_exit()
        self.root.destroy()

    def run(self) -> None:
        self.root.mainloop()


def _restore_existing_window() -> bool:
    if sys.platform != "win32":
        return False
    try:
        import ctypes

        hwnd = ctypes.windll.user32.FindWindowW(None, WINDOW_TITLE)
        if not hwnd:
            return False
        ctypes.windll.user32.ShowWindow(hwnd, 9)
        ctypes.windll.user32.SetForegroundWindow(hwnd)
        return True
    except (AttributeError, OSError):
        return False


def _single_instance_mutex() -> object | None:
    if sys.platform != "win32":
        return object()
    try:
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateMutexW.argtypes = (
            wintypes.LPVOID,
            wintypes.BOOL,
            wintypes.LPCWSTR,
        )
        kernel32.CreateMutexW.restype = wintypes.HANDLE
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        kernel32.CloseHandle.restype = wintypes.BOOL
        handle = kernel32.CreateMutexW(
            None, False, "Local\\AlpacaPaperBotStatusV1"
        )
        if not handle:
            return None
        if ctypes.get_last_error() == 183:
            kernel32.CloseHandle(handle)
            _restore_existing_window()
            return None
        return int(handle)
    except (AttributeError, OSError):
        return object()


def _release_mutex(handle: object | None) -> None:
    if sys.platform != "win32" or not isinstance(handle, int):
        return
    try:
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        kernel32.CloseHandle.restype = wintypes.BOOL
        kernel32.CloseHandle(handle)
    except (AttributeError, OSError):
        return


def build_status_state(state_root: Path) -> DashboardState:
    """Add UNKNOWN-honest clock-skew detail to the read-only monitor state."""

    state = build_live_state(state_root)
    original_snapshot = dict(state.snapshot)
    original_loader = state.snapshot_loader

    def load() -> dict[str, object]:
        base = (
            dict(original_loader())
            if original_loader is not None
            else dict(original_snapshot)
        )
        base["clock_skew"] = analyze_clock_skew(state_root).to_dict()
        base["scheduled_evolution"] = load_scheduled_evolution_status(
            state_root
        )
        brain = load_brain_snapshot(state_root)
        base["brain"] = {
            "status": brain.status,
            "failure_count": brain.failure_count,
            "performance_count": brain.performance_count,
            "lesson_count": brain.lesson_count,
            "wiki_markdown": brain.wiki_markdown,
        }
        return base

    state.snapshot = load()
    state.snapshot_loader = load
    return state


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if not 1 <= args.refresh_seconds <= 300:
        raise SystemExit("--refresh-seconds must be between 1 and 300")
    state = build_status_state(args.state_root)
    if args.snapshot_only:
        print(
            json.dumps(
                project_compact_status(state.sanitized()).as_dict(),
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        return 0

    mutex = _single_instance_mutex()
    if mutex is None:
        return 0
    server, _, _ = build_server(
        state, host="127.0.0.1", port=0, allow_controls=False
    )
    host, port = server.server_address[:2]
    server_thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.25},
        name="alpaca-status-details",
        daemon=True,
    )
    server_thread.start()
    shutdown_started = threading.Event()

    def shutdown() -> None:
        if shutdown_started.is_set():
            return
        shutdown_started.set()
        server.shutdown()
        server.server_close()
        _release_mutex(mutex)

    try:
        window = _StatusWindow(
            state.sanitized,
            details_url=f"http://{host}:{port}/",
            refresh_seconds=args.refresh_seconds,
            start_minimized=bool(args.start_minimized),
            on_exit=shutdown,
        )
        window.run()
    finally:
        shutdown()
    return 0


if __name__ == "__main__":  # pragma: no cover - exercised through main
    raise SystemExit(main())


__all__ = [
    "AMBER",
    "GREEN",
    "RED",
    "CompactStatus",
    "build_status_state",
    "main",
    "project_compact_status",
    "refresh_failure_status",
]
