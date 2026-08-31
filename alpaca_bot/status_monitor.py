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
import re
import stat
import sys
import threading
from typing import Callable, Mapping, Sequence
import webbrowser
from zoneinfo import ZoneInfo

from .cli import _read_only_scheduler_projection
from .clock_skew_monitor import analyze_clock_skew
from .dashboard import DashboardState
from .evolution.scheduled import load_scheduled_evolution_status
from .live_dashboard import build_live_state


WINDOW_TITLE = "Alpaca Bot Status"
GREEN = "GREEN"
AMBER = "AMBER"
RED = "RED"
_NEW_YORK = ZoneInfo("America/New_York")
_CHICAGO = ZoneInfo("America/Chicago")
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
_LINUX_SYSTEMD_INSTALLATION_KEYS = frozenset(
    {
        "status",
        "receipt_valid",
        "task_contract_valid",
        "private_acl_contract_valid",
        "private_acl_reason_code",
        "platform",
    }
)
_RENDER_INSTALLATION_KEYS = frozenset(
    {
        "status",
        "receipt_valid",
        "task_contract_valid",
        "private_acl_contract_valid",
        "private_acl_reason_code",
        "platform",
        "render_service_id_sha256",
        "render_git_commit",
        "render_cutover_epoch_sha256",
    }
)
_NIGHTLY_DUE_HOUR_CHICAGO = 19
_NIGHTLY_START_GRACE_SECONDS = 5 * 60
_NIGHTLY_PROVEN_SUCCESS_REASONS = frozenset(
    {
        "NIGHTLY_WORK_COMPLETED",
    }
)
_NIGHTLY_INCOMPLETE_INPUT_REASONS = frozenset(
    {
        "FOUR_SYMBOL_CAPTURE_INCOMPLETE",
        "HISTORICAL_CAPTURE_PAIR_INCOMPLETE",
        "LATEST_OFFICIAL_SESSION_NOT_CAPTURED",
        "NIGHTLY_FIXTURE_ACCOUNTING_INCOMPLETE",
        "NIGHTLY_VERIFIED_FIXTURES_MISSING",
        "RESEARCH_COMMAND_FIXTURE_BOUND_EXCEEDED",
        "RESEARCH_WINDOWS_COMMAND_BOUND_EXCEEDED",
    }
)
_RESEARCH_LEASE_MAX_AGE_SECONDS = 6 * 60 * 60
_OFFICIAL_PREMARKET_STATES = frozenset({"PRE_MARKET", "PREMARKET"})
_OFFICIAL_OPEN_STATES = frozenset({"OPEN"})
_OFFICIAL_CLOSED_STATES = frozenset(
    {"AFTER_HOURS", "CLOSED", "OFFICIAL_CLOSURE", "OFFICIAL_SESSION_CLOSED"}
)
_MINIMUM_WINDOW_WIDTH = 430
_MINIMUM_WINDOW_HEIGHT = 390
_SCREEN_WIDTH_MARGIN = 40
_SCREEN_HEIGHT_MARGIN = 80
# The compact monitor's ephemeral detail server deliberately has no approvals
# backend.  Open the watchdog-managed dashboard instead so its Dashboard and
# Approvals links resolve to the canonical loopback service.
_CANONICAL_DASHBOARD_URL = "http://127.0.0.1:8765/"


def _mapping(value: object) -> Mapping[str, object]:
    return value if isinstance(value, Mapping) else {}


def _label(value: object, default: str = "UNKNOWN") -> str:
    return value.strip().upper() if isinstance(value, str) and value.strip() else default


def _reason_code(value: object) -> str | None:
    """Accept only bounded machine reason codes, never provider diagnostics."""

    if not isinstance(value, str):
        return None
    reason = value.strip()
    if (
        not reason
        or reason == "UNKNOWN"
        or len(reason) > 160
        or reason != reason.upper()
        or not all(
            character.isascii()
            and (character.isupper() or character.isdigit() or character == "_")
            for character in reason
        )
    ):
        return None
    return reason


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


def _past_timestamp(value: object, now_utc: datetime) -> datetime | None:
    parsed = _parse_timestamp(value)
    if parsed is None or parsed > now_utc:
        return None
    return parsed


def _past_age_seconds(value: object, now_utc: datetime) -> float | None:
    parsed = _past_timestamp(value, now_utc)
    return None if parsed is None else (now_utc - parsed).total_seconds()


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


def _latest_nightly_job(payload: Mapping[str, object]) -> Mapping[str, object]:
    scheduler = _mapping(payload.get("scheduler"))
    jobs = scheduler.get("jobs")
    if not isinstance(jobs, (list, tuple)):
        return {}
    nightly = [
        item
        for item in jobs
        if isinstance(item, Mapping)
        and isinstance(item.get("job_name"), str)
        and str(item["job_name"]).startswith("autonomy_nightly_")
    ]
    return nightly[-1] if nightly else {}


def _nightly_projection(
    payload: Mapping[str, object], now_utc: datetime
) -> tuple[str, Mapping[str, object], object, float | None] | None:
    """Return today's after-hours research state without inferring trade health."""

    local_now = now_utc.astimezone(_CHICAGO)
    if local_now.hour < _NIGHTLY_DUE_HOUR_CHICAGO:
        return None
    job = _latest_nightly_job(payload)
    status = _label(job.get("status"), "UNKNOWN")
    scheduled_at = job.get("scheduled_for_utc")
    scheduled = _parse_timestamp(scheduled_at)
    if scheduled is None and status == "COMPLETED":
        observed_at = job.get("finished_at_utc") or job.get("started_at_utc")
        return (
            "INVALID_TIMELINE",
            job,
            observed_at,
            _age_seconds(observed_at, now_utc),
        )
    if scheduled is None or scheduled.astimezone(_CHICAGO).date() != local_now.date():
        due = local_now.replace(
            hour=_NIGHTLY_DUE_HOUR_CHICAGO,
            minute=0,
            second=0,
            microsecond=0,
        )
        if (local_now - due).total_seconds() <= _NIGHTLY_START_GRACE_SECONDS:
            return ("DUE", {}, due.astimezone(timezone.utc), None)
        return ("MISSED", {}, None, None)
    worker = _mapping(payload.get("night_research_worker"))
    observed_at = (
        worker.get("heartbeat_at_utc")
        or job.get("finished_at_utc")
        or job.get("started_at_utc")
        or scheduled_at
    )
    age = _age_seconds(observed_at, now_utc)
    if status == "RUNNING":
        if (
            worker.get("active") is True
            and _label(worker.get("status")) == "ACTIVE"
            and str(worker.get("job_name", "")).startswith("autonomy_nightly_")
        ):
            return ("ACTIVE", job, observed_at, age)
        return ("STALLED", job, observed_at, age)
    if status == "COMPLETED":
        started = _parse_timestamp(job.get("started_at_utc"))
        finished = _parse_timestamp(job.get("finished_at_utc"))
        if (
            started is None
            or finished is None
            or started < scheduled
            or finished < started
            or finished > now_utc
        ):
            return (
                "INVALID_TIMELINE",
                job,
                job.get("finished_at_utc") or job.get("started_at_utc"),
                age,
            )
        return ("COMPLETED", job, observed_at, age)
    if status == "FAILED":
        return ("FAILED", job, observed_at, age)
    return ("INVALID", job, observed_at, age)


def _is_link_or_reparse(path: Path) -> bool:
    try:
        metadata = path.lstat()
    except OSError:
        return False
    attributes = int(getattr(metadata, "st_file_attributes", 0))
    reparse_flag = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
    return path.is_symlink() or bool(attributes & reparse_flag)


def _read_research_worker_status(
    database: Path,
    *,
    state_root: Path | None = None,
    now_utc: datetime | None = None,
) -> Mapping[str, object]:
    """Read the research lease without migrations or scheduler writes."""

    selected = Path(database)
    if _is_link_or_reparse(selected):
        return {"status": "INVALID", "active": False, "lane": "research"}
    try:
        path = selected.resolve(strict=True)
    except OSError:
        return {"status": "INACTIVE", "active": False, "lane": "research"}
    if not path.is_file():
        return {"status": "INACTIVE", "active": False, "lane": "research"}
    if state_root is not None:
        unresolved_root = Path(state_root)
        if _is_link_or_reparse(unresolved_root):
            return {"status": "INVALID", "active": False, "lane": "research"}
        try:
            resolved_root = unresolved_root.resolve(strict=True)
        except OSError:
            return {"status": "INVALID", "active": False, "lane": "research"}
        if not path.is_relative_to(resolved_root):
            return {"status": "INVALID", "active": False, "lane": "research"}
    return _research_worker_from_scheduler_projection(
        _read_only_scheduler_projection(path), now_utc=now_utc
    )


def _research_worker_from_scheduler_projection(
    scheduler: Mapping[str, object], *, now_utc: datetime | None = None
) -> Mapping[str, object]:
    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    scheduler_status = _label(scheduler.get("status"))
    if scheduler_status == "NOT_RUN":
        return {"status": "INACTIVE", "active": False, "lane": "research"}
    if scheduler_status != "AVAILABLE":
        return {"status": "INVALID", "active": False, "lane": "research"}
    lease = _mapping(scheduler.get("research_lease"))
    job = _mapping(scheduler.get("research_running_job"))
    if not lease or not job:
        return {"status": "INACTIVE", "active": False, "lane": "research"}
    expires = _parse_timestamp(lease["expires_at_utc"])
    heartbeat = _parse_timestamp(lease["heartbeat_at_utc"])
    started = _parse_timestamp(job["started_at_utc"])
    if expires is None or heartbeat is None or started is None:
        return {"status": "INVALID", "active": False, "lane": "research"}
    valid = (
        started <= now
        and heartbeat <= now
        and heartbeat >= started
        and expires > now
        and (expires - heartbeat).total_seconds()
        <= _RESEARCH_LEASE_MAX_AGE_SECONDS
        and (now - heartbeat).total_seconds() <= _RESEARCH_LEASE_MAX_AGE_SECONDS
    )
    if not valid:
        return {
            "status": "STALE_OR_INVALID",
            "active": False,
            "lane": "research",
        }
    return {
        "status": "ACTIVE",
        "active": True,
        "lane": "research",
        "job_id": str(job["job_id"]),
        "job_name": str(job["job_name"]),
        "started_at_utc": started.isoformat(),
        "heartbeat_at_utc": heartbeat.isoformat(),
        "expires_at_utc": expires.isoformat(),
    }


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


def _task_contract_failure_reason(raw_autonomy: Mapping[str, object]) -> str | None:
    """Validate one platform's fixed installation proof without cross-trust."""

    task = _mapping(raw_autonomy.get("task_installation"))
    if task.get("platform") == "RENDER_BACKGROUND_WORKER":
        render_valid = bool(
            set(task) == _RENDER_INSTALLATION_KEYS
            and task.get("status") == "INSTALLED"
            and task.get("receipt_valid") is True
            and task.get("task_contract_valid") is True
            and task.get("private_acl_contract_valid") is True
            and task.get("private_acl_reason_code") == "RENDER_HOST_CONTRACT_VALID"
            and isinstance(task.get("render_service_id_sha256"), str)
            and re.fullmatch(r"[0-9a-f]{64}", str(task["render_service_id_sha256"]))
            is not None
            and isinstance(task.get("render_git_commit"), str)
            and re.fullmatch(r"[0-9a-f]{40}", str(task["render_git_commit"])) is not None
            and isinstance(task.get("render_cutover_epoch_sha256"), str)
            and re.fullmatch(r"[0-9a-f]{64}", str(task["render_cutover_epoch_sha256"]))
            is not None
        )
        return None if render_valid else "RENDER_HOST_CONTRACT_NOT_PROVEN"
    if task.get("platform") == "LINUX_SYSTEMD":
        linux_valid = (
            set(task) == _LINUX_SYSTEMD_INSTALLATION_KEYS
            and task.get("status") == "INSTALLED"
            and task.get("receipt_valid") is True
            and task.get("task_contract_valid") is True
            and task.get("private_acl_contract_valid") is True
            and task.get("private_acl_reason_code")
            == "LINUX_HOST_CONTRACT_VALID"
        )
        return None if linux_valid else "LINUX_SYSTEMD_CONTRACT_NOT_PROVEN"
    windows_valid = bool(
        task.get("status") == "INSTALLED"
        and task.get("receipt_valid") is True
        and task.get("task_contract_valid") is True
        and task.get("private_acl_contract_valid") is True
        and task.get("tasks_enabled") is True
        and task.get("task_count") == 6
    )
    return None if windows_valid else "WINDOWS_TASK_CONTRACT_NOT_PROVEN"


def _task_contract_valid(raw_autonomy: Mapping[str, object]) -> bool:
    return _task_contract_failure_reason(raw_autonomy) is None


def _broker_text(reconciliation: Mapping[str, object]) -> str:
    status = _label(reconciliation.get("status"), "NOT VERIFIED")
    orders = _count(reconciliation.get("owned_open_orders"))
    positions = _count(reconciliation.get("owned_positions"))
    if status == "RECONCILED_FLAT" and orders == 0 and positions == 0:
        return "Flat - no owned open orders"
    if orders is not None and positions is not None:
        return f"{positions} owned position(s), {orders} owned open order(s)"
    return status.replace("_", " ").title()


def _stopped_broker_text(
    payload: Mapping[str, object],
    reconciliation: Mapping[str, object],
    now_utc: datetime,
) -> str:
    """Describe historical flat proof without claiming current broker truth."""

    source = _mapping(payload.get("reconciliation"))
    observed_at = _past_timestamp(source.get("observed_at_utc"), now_utc)
    if (
        _label(reconciliation.get("status"), "NOT VERIFIED") == "RECONCILED_FLAT"
        and _count(reconciliation.get("owned_open_orders")) == 0
        and _count(reconciliation.get("owned_positions")) == 0
        and _label(source.get("status"), "NOT VERIFIED") == "RECONCILED_FLAT"
        and source.get("broker_truth_queried") is True
        and source.get("flat") is True
        and _count(source.get("local_owned_open_orders")) == 0
        and _count(source.get("local_owned_positions")) == 0
        and observed_at is not None
    ):
        return f"Not reverified — last flat proof at {observed_at.isoformat()}"
    return "UNKNOWN"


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
    session_failure_reason_code: str | None = None
    session_failure_at_utc: str | None = None
    watchdog_reason_code: str | None = None
    watchdog_activity_age_seconds: int | None = None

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
    session_failure_reason_code: str | None = None,
    session_failure_at: object = None,
    watchdog_reason_code: str | None = None,
    watchdog_age_seconds: float | None = None,
) -> CompactStatus:
    parsed = _parse_timestamp(last_verified)
    parsed_session_failure = _parse_timestamp(session_failure_at)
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
        reason_code=_reason_code(reason_code) or "STATUS_REASON_NOT_RECORDED",
        session_failure_reason_code=_reason_code(session_failure_reason_code),
        session_failure_at_utc=(
            None
            if parsed_session_failure is None
            else parsed_session_failure.isoformat()
        ),
        watchdog_reason_code=_reason_code(watchdog_reason_code),
        watchdog_activity_age_seconds=(
            None
            if watchdog_age_seconds is None
            else int(round(watchdog_age_seconds))
        ),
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
    latest_watchdog_receipt = _mapping(
        latest_receipts_by_phase.get("watchdog")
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
    stream_status = _label(market.get("stream_status"), "UNKNOWN")
    worker_active = executor_worker.get("active") is True
    scheduler_heartbeat = _mapping(raw_autonomy.get("scheduler_heartbeat"))
    scheduler_heartbeat_at = scheduler_heartbeat.get("observed_at_utc")
    scheduler_heartbeat_age = _past_age_seconds(scheduler_heartbeat_at, now)
    watchdog_fresh = bool(
        scheduler_heartbeat.get("fresh") is True
        and scheduler_heartbeat_age is not None
        and scheduler_heartbeat_age <= _WATCHDOG_FRESHNESS_SECONDS
    )
    watchdog_receipt_at = latest_watchdog_receipt.get("observed_at_utc")
    watchdog_receipt_age = _past_age_seconds(watchdog_receipt_at, now)
    watchdog_receipt_reason = _reason_code(
        latest_watchdog_receipt.get("reason_code")
    )
    watchdog_receipt_fresh = bool(
        _label(latest_watchdog_receipt.get("phase"), "") == "WATCHDOG"
        and watchdog_receipt_reason is not None
        and watchdog_receipt_age is not None
        and watchdog_receipt_age <= _WATCHDOG_FRESHNESS_SECONDS
    )
    if watchdog_receipt_fresh:
        stopped_watchdog_at = watchdog_receipt_at
        stopped_watchdog_age = watchdog_receipt_age
        stopped_watchdog_reason = watchdog_receipt_reason
    elif watchdog_fresh:
        stopped_watchdog_at = scheduler_heartbeat_at
        stopped_watchdog_age = scheduler_heartbeat_age
        stopped_watchdog_reason = "WATCHDOG_HEARTBEAT_FRESH"
    else:
        stopped_watchdog_at = None
        stopped_watchdog_age = None
        stopped_watchdog_reason = None
    latest_phase = _label(latest_receipt.get("phase"), "NOT RECORDED")
    latest_phase_status = _label(
        latest_receipt.get("status"), "NOT RECORDED"
    )
    latest_phase_reason = _label(
        latest_receipt.get("reason_code"), latest_reason
    )
    session_receipt_status = _label(
        latest_session_receipt.get("status"), "NOT RECORDED"
    )
    session_receipt_phase = _reason_code(
        _label(latest_session_receipt.get("phase"), "")
    )
    session_receipt_reason = _reason_code(
        latest_session_receipt.get("reason_code")
    )
    controller_reason = _reason_code(autonomy.get("controller_reason"))
    dangerous_state = any(part in state for part in _DANGEROUS_STATE_PARTS)
    # A Watchdog recovery can update the controller's latest reason after a
    # terminal session receipt was written.  The terminal receipt remains the
    # authoritative explanation of that session attempt; the newer Watchdog
    # fact is rendered separately below and never restores entry authority.
    session_failure_reason = (
        session_receipt_reason
        or controller_reason
        or "SESSION_ATTEMPT_FAILED"
    )
    session_observed_at = _past_timestamp(
        latest_session_receipt.get("observed_at_utc"), now
    )
    blocked_session_candidate = bool(
        not worker_active
        and session_receipt_status in _BLOCKED_PHASE_STATUSES
        and session_receipt_reason not in _HEALTHY_IDLE_REASONS
    )
    blocked_session_attempt = bool(
        blocked_session_candidate and session_receipt_phase == "SESSION"
    )
    same_day_blocked_session = bool(
        blocked_session_attempt
        and session_observed_at is not None
        and session_observed_at.astimezone(_NEW_YORK).date()
        == now.astimezone(_NEW_YORK).date()
    )
    reconciliation_status = _label(
        reconciliation.get("status"), "NOT VERIFIED"
    )
    official_session_phase = _official_session_phase(payload, now)
    nightly = _nightly_projection(payload, now)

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
    task_contract_failure = _task_contract_failure_reason(raw_autonomy)
    if task_contract_failure is not None:
        hard_failures.append(task_contract_failure)
    if blocked_session_candidate and (
        session_receipt_phase != "SESSION" or session_observed_at is None
    ):
        hard_failures.append("SESSION_ATTEMPT_EVIDENCE_INVALID")
    if any(part in state for part in _DANGEROUS_STATE_PARTS):
        hard_failures.append(f"RUNTIME_STATE_{state}")
    if any(part in reconciliation_status for part in _BAD_RECONCILIATION_PARTS):
        hard_failures.append(f"RECONCILIATION_{reconciliation_status}")
    if _label(raw_autonomy.get("status")) == "TAMPERED_FAIL_CLOSED":
        hard_failures.append("AUTONOMY_STATUS_INTEGRITY_FAILED")

    absolute_hard_failures = [
        reason for reason in hard_failures if not reason.startswith("RUNTIME_STATE_")
    ]
    blocked_session_disqualifiers = [
        reason
        for reason in hard_failures
        if reason != "WINDOWS_TASK_CONTRACT_NOT_PROVEN"
        and not reason.startswith("RUNTIME_STATE_")
    ]
    if same_day_blocked_session and not blocked_session_disqualifiers:
        return _status(
            RED,
            "STOPPED SAFELY",
            (
                "Today's session attempt stopped; a later Watchdog check does "
                "not restore entry authority."
            ),
            activity="Autonomous session worker is inactive",
            data="Current market phase is not inferred from stopped-session evidence",
            broker=_stopped_broker_text(payload, reconciliation, now),
            trade_status="No new entries; recovery state is not inferred",
            last_verified=stopped_watchdog_at,
            age_seconds=stopped_watchdog_age,
            reason_code=session_failure_reason,
            session_failure_reason_code=session_failure_reason,
            session_failure_at=(
                None
                if session_observed_at is None
                else session_observed_at.isoformat()
            ),
            watchdog_reason_code=stopped_watchdog_reason,
            watchdog_age_seconds=stopped_watchdog_age,
        )
    if absolute_hard_failures:
        reason = absolute_hard_failures[0]
        return _status(
            RED,
            "STOPPED SAFELY",
            "The bot needs attention before it can keep monitoring.",
            activity=state.replace("_", " ").title(),
            data=feed_status.replace("_", " ").title(),
            broker=(
                _stopped_broker_text(payload, reconciliation, now)
                if dangerous_state or blocked_session_candidate
                else broker
            ),
            trade_status="No new strategy order expected",
            last_verified=observed_at,
            age_seconds=age,
            reason_code=reason,
        )

    if nightly is not None:
        nightly_state, nightly_job, nightly_observed, nightly_age = nightly
        nightly_result = _mapping(nightly_job.get("result"))
        nightly_result_status = _label(
            nightly_result.get("status"), "NIGHTLY_RESULT_STATUS_NOT_RECORDED"
        )
        nightly_reason = _label(
            nightly_result.get("reason_code"), "NIGHTLY_RESULT_NOT_RECORDED"
        )
        daytime_stopped = any(
            reason.startswith("RUNTIME_STATE_") for reason in hard_failures
        ) or same_day_blocked_session
        if nightly_state == "ACTIVE":
            return _status(
                AMBER,
                "NIGHT WORK RUNNING",
                (
                    "After-hours research is active; today's trading lane remains stopped."
                    if daytime_stopped
                    else "The bounded after-hours research job is active."
                ),
                activity="Autonomous Nightly research worker is active",
                data="GET-only research; no broker or order authority",
                broker=broker,
                trade_status="No overnight strategy order is expected",
                last_verified=nightly_observed,
                age_seconds=nightly_age,
                reason_code=(
                    "NIGHTLY_RESEARCH_ACTIVE_DAY_LANE_STOPPED"
                    if daytime_stopped
                    else "NIGHTLY_RESEARCH_ACTIVE"
                ),
            )
        if nightly_state == "COMPLETED":
            complete = bool(
                nightly_result_status == "TRUSTED_WORKFLOW_COMPLETED"
                and nightly_reason in _NIGHTLY_PROVEN_SUCCESS_REASONS
            )
            incomplete = bool(
                nightly_result_status == "DUE_WORK_PERSISTED"
                and nightly_reason in _NIGHTLY_INCOMPLETE_INPUT_REASONS
            )
            if not complete and not incomplete:
                return _status(
                    RED,
                    "NIGHT WORK FAILED",
                    "The after-hours job finished without a proven-success result.",
                    activity="Autonomous Nightly research requires attention",
                    data="No verified successful research outcome",
                    broker=broker,
                    trade_status="No overnight strategy order is expected",
                    last_verified=nightly_observed,
                    age_seconds=nightly_age,
                    reason_code=nightly_reason,
                )
            return _status(
                GREEN if complete and not daytime_stopped else AMBER,
                "NIGHT WORK COMPLETE" if complete else "NIGHT WORK NEEDS DATA",
                (
                    "The after-hours job finished; today's trading lane remains stopped."
                    if daytime_stopped
                    else (
                        "The after-hours job finished, but its verified research inputs are incomplete."
                        if not complete
                        else "The bounded after-hours research job completed."
                    )
                ),
                activity=(
                    "Autonomous Nightly job finished; day lane stopped"
                    if daytime_stopped
                    else "Autonomous Nightly job finished"
                ),
                data=(
                    "Verified evidence inputs remain incomplete"
                    if not complete
                    else "After-hours evidence processing completed"
                ),
                broker=broker,
                trade_status="No overnight strategy order is expected",
                last_verified=nightly_observed,
                age_seconds=nightly_age,
                reason_code=(
                    f"{nightly_reason}_DAY_LANE_STOPPED"
                    if daytime_stopped
                    else nightly_reason
                ),
            )
        if nightly_state == "DUE":
            return _status(
                AMBER,
                "NIGHT WORK STARTING",
                "The scheduled after-hours research launch is within its start grace.",
                activity="Waiting for the autonomous Nightly task to acquire its lease",
                data="GET-only research; no broker or order authority",
                broker=broker,
                trade_status="No overnight strategy order is expected",
                last_verified=nightly_observed,
                age_seconds=nightly_age,
                reason_code="NIGHTLY_RESEARCH_DUE",
            )
        headline = {
            "MISSED": "NIGHT WORK MISSED",
            "STALLED": "NIGHT WORK STALLED",
            "FAILED": "NIGHT WORK FAILED",
            "INVALID_TIMELINE": "NIGHT WORK EVIDENCE INVALID",
        }.get(nightly_state, "NIGHT WORK STATUS INVALID")
        return _status(
            RED,
            headline,
            "The scheduled after-hours research job is not progressing safely.",
            activity="Autonomous Nightly research requires attention",
            data="No current verified research progress",
            broker=broker,
            trade_status="No overnight strategy order is expected",
            last_verified=nightly_observed,
            age_seconds=nightly_age,
            reason_code=f"NIGHTLY_RESEARCH_{nightly_state}",
        )

    if hard_failures:
        reason = hard_failures[0]
        return _status(
            RED,
            "STOPPED SAFELY",
            "The bot needs attention before it can keep monitoring.",
            activity=state.replace("_", " ").title(),
            data=feed_status.replace("_", " ").title(),
            broker=(
                _stopped_broker_text(payload, reconciliation, now)
                if dangerous_state or blocked_session_candidate
                else broker
            ),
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
        fresh_stream = bool(
            stream_status == "RUNNING"
            and feed_status == "STREAM_ASSISTED"
            and freshness == "STREAM_FRESH"
        )
        verified_rest_fallback = bool(
            feed_status == "REST_AUTHORITATIVE_FALLBACK"
            and freshness == "REST_AUTHORITATIVE_FALLBACK"
            and _label(market.get("decision_authority"))
            == "FIXED_ORIGIN_IEX_REST"
            and _label(market.get("quote_authority"))
            == "FIXED_ORIGIN_IEX_REST"
        )
        if not fresh_stream and not verified_rest_fallback:
            scanning = "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES" in session_reasons
            return _status(
                RED,
                session_display if scanning else "STOPPED OR STALE",
                (
                    "Current decision-grade market data is not verified; "
                    "the scanning detail is retained without entry authority."
                    if scanning
                    else "Current decision-grade market data is not verified."
                ),
                activity=(
                    "Autonomous session worker is scanning without verified decision data"
                    if scanning
                    else "Session worker is present"
                ),
                data=feed_status.replace("_", " ").title(),
                broker=broker,
                trade_status="No new strategy order expected",
                last_verified=observed_at,
                age_seconds=age,
                reason_code="DECISION_DATA_NOT_VERIFIED",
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
                GREEN if fresh_stream else AMBER,
                session_display,
                (
                    "The expired symbol is exhausted; remaining frozen symbols are scanning."
                    if fresh_stream
                    else "The expired symbol is exhausted; remaining frozen symbols are scanning through the verified REST fallback."
                ),
                activity="Autonomous session worker is scanning",
                data=(
                    "Live IEX stream is fresh"
                    if fresh_stream
                    else "IEX REST backup is active"
                ),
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
        if fresh_stream:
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
        if verified_rest_fallback:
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
        self._row_labels: dict[str, tk.StringVar] = {}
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
            label_variable = tk.StringVar(value=label)
            self._row_labels[key] = label_variable
            tk.Label(
                rows,
                textvariable=label_variable,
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
        if (
            status.session_failure_reason_code is not None
            and status.session_failure_at_utc is not None
        ):
            self._row_labels["activity"].set("Session failure")
            self._row_values["activity"].set(
                f"{status.session_failure_reason_code} at "
                f"{status.session_failure_at_utc}"
            )
        else:
            self._row_labels["activity"].set("Activity")
            self._row_values["activity"].set(status.activity)
        watchdog_age = status.watchdog_activity_age_seconds
        if status.watchdog_reason_code is not None and watchdog_age is not None:
            self._row_labels["data"].set("Watchdog replay / heartbeat")
            self._row_values["data"].set(
                f"Observed separately — {status.watchdog_reason_code} — "
                f"{watchdog_age} second(s) ago"
            )
        else:
            self._row_labels["data"].set("Market data")
            self._row_values["data"].set(status.data)
        self._row_values["trade"].set(status.trade_status)
        self._row_values["broker"].set(status.broker)
        age = status.last_activity_age_seconds
        self._row_labels["verified"].set(
            "Watchdog observed"
            if status.session_failure_reason_code is not None
            and status.watchdog_reason_code is not None
            else "Last verified"
        )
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
        unresolved_root = Path(state_root)
        if _is_link_or_reparse(unresolved_root):
            base["night_research_worker"] = {
                "status": "INVALID",
                "active": False,
                "lane": "research",
            }
        else:
            base["night_research_worker"] = (
                _research_worker_from_scheduler_projection(
                    _mapping(base.get("scheduler"))
                )
            )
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
    shutdown_started = threading.Event()

    def shutdown() -> None:
        if shutdown_started.is_set():
            return
        shutdown_started.set()
        _release_mutex(mutex)

    try:
        window = _StatusWindow(
            state.sanitized,
            details_url=_CANONICAL_DASHBOARD_URL,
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
