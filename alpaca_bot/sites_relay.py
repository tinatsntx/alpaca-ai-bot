"""One-way, sanitized relay from the Render paper worker to its private Site.

The relay is an optional observability companion.  It owns no broker, Git,
deployment, approval, or order authority, and every failure is isolated from
the trading worker.  The destination is fixed to prevent configuration from
turning this component into a generic network client.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import threading
from zoneinfo import ZoneInfo
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .autonomy import (
    GITHUB_RUNTIME_AUTHORITY,
    LIVE_MONEY_AUTHORITY,
    POLICY_HASH,
    STRATEGY_ID,
)
from .draft_approvals import DraftValidationError, list_queue, resolve_draft
from .live_dashboard import build_live_state
from .render_host_contract import RENDER_STATE_ROOT


SITES_RELAY_ENDPOINT = (
    "https://alpaca-operator-dashboard.tinatsntx.chatgpt.site/api/relay"
)
SITES_RELAY_TOKEN_ENV = "AAB4_SITES_RELAY_TOKEN"
SITES_BYPASS_TOKEN_ENV = "AAB4_SITES_BYPASS_TOKEN"
RELAY_SCHEMA = "alpaca-sites-relay-v1"
STATUS_SCHEMA = "alpaca-dashboard-status-v1"
STATUS_INTERVAL_SECONDS = 60.0
REQUEST_TIMEOUT_SECONDS = 12.0
MAX_STATUS_BYTES = 96 * 1024
MAX_DRAFT_BYTES = 512 * 1024
MAX_ENVELOPE_BYTES = 560 * 1024
_NEW_YORK = ZoneInfo("America/New_York")

_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{43,256}$")
_SENSITIVE_KEYS = frozenset(
    {
        "alpaca_api_key",
        "alpaca_api_secret",
        "api_key",
        "api_secret",
        "access_token",
        "authorization",
        "bearer",
        "client_secret",
        "credential",
        "credentials",
        "password",
        "private_key",
        "refresh_token",
        "relay_token",
        "secret",
        "secret_key",
        "token",
    }
)
_URL_CREDENTIAL_RE = re.compile(r"(?i)\b[a-z][a-z0-9+.-]*://[^\s/@:]+:[^\s/@]+@")
_BEARER_RE = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/-]{16,}")
_PRIVATE_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")
_CREDENTIAL_ASSIGNMENT_RE = re.compile(
    r"(?im)\b(?:APCA_API_KEY_ID|APCA_API_SECRET_KEY|ALPACA_API_KEY|"
    r"ALPACA_API_SECRET|RELAY_TOKEN|ACCESS_TOKEN|CLIENT_SECRET|PRIVATE_KEY|"
    r"PASSWORD|SECRET_KEY)\s*[:=]\s*[\"']?[^\s\"']{8,}"
)
_STATUS_TOKEN_RE = re.compile(r"^[A-Z][A-Z0-9_]{0,127}$")
_NIGHTLY_INPUT_REASON_MARKERS = (
    "INCOMPLETE",
    "INSUFFICIENT",
    "_MISSING",
    "NOT_CAPTURED",
    "NO_MATURE",
    "NO_DATASET",
    "INPUTS_UNAVAILABLE",
)

RelayEventSink = Callable[..., object]
RelayTransport = Callable[[bytes, str, str, float], tuple[int, bytes]]
RuntimeEvidenceLoader = Callable[[], Mapping[str, object]]


class SitesRelayError(RuntimeError):
    """A bounded dashboard-only relay failure."""


class SitesRelayResponseError(SitesRelayError):
    def __init__(self, status_code: int) -> None:
        super().__init__("Sites relay rejected a sanitized artifact")
        self.status_code = status_code


def _canonical_json(value: object) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def _phase_receipt_canonical_json(value: object) -> str:
    """Match the trusted phase-runtime receipt hash encoding exactly."""

    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )


def _utc_text(value: datetime) -> str:
    if value.tzinfo is None:
        raise SitesRelayError("relay timestamp must be timezone-aware")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _mapping(value: object) -> Mapping[str, object]:
    return value if isinstance(value, Mapping) else {}


def _display(value: object, fallback: str = "NOT_REPORTED") -> str:
    if value is None or value == "":
        return fallback
    return str(value).strip()[:500] or fallback


def _safe_projection(value: object, *, depth: int = 0) -> object:
    """Keep the normalized operator view bounded and reject credential shapes."""

    if depth > 10:
        return "DETAIL_DEPTH_LIMIT_REACHED"
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if value == value and abs(value) != float("inf") else None
    if isinstance(value, str):
        text = value[:4000]
        if (
            _URL_CREDENTIAL_RE.search(text)
            or _BEARER_RE.search(text)
            or _PRIVATE_KEY_RE.search(text)
            or _CREDENTIAL_ASSIGNMENT_RE.search(text)
        ):
            return "[REDACTED_UNSAFE_VALUE]"
        return text
    if isinstance(value, Mapping):
        projected: dict[str, object] = {}
        for raw_key, item in list(value.items())[:200]:
            key = str(raw_key)[:120]
            folded = key.casefold()
            if folded in _SENSITIVE_KEYS or re.search(
                r"(?:^|_)(?:token|secret|password|credential|private_key)$", folded
            ):
                continue
            projected[key] = _safe_projection(item, depth=depth + 1)
        return projected
    if isinstance(value, (list, tuple)):
        return [_safe_projection(item, depth=depth + 1) for item in value[:100]]
    return _display(value)


def _contains_unsafe_content(value: object) -> bool:
    """Reject, rather than alter, any inert draft that resembles credentials."""

    if isinstance(value, str):
        return bool(
            _URL_CREDENTIAL_RE.search(value)
            or _BEARER_RE.search(value)
            or _PRIVATE_KEY_RE.search(value)
            or _CREDENTIAL_ASSIGNMENT_RE.search(value)
        )
    if isinstance(value, Mapping):
        for raw_key, item in value.items():
            key = str(raw_key).casefold()
            if key in _SENSITIVE_KEYS or re.search(
                r"(?:^|_)(?:token|secret|password|credential|private_key)$", key
            ):
                return True
            if _contains_unsafe_content(item):
                return True
        return False
    if isinstance(value, (list, tuple)):
        return any(_contains_unsafe_content(item) for item in value)
    return False


def _today_hash_verified_session_receipt(
    payload: Mapping[str, object],
    *,
    now: datetime,
) -> tuple[Mapping[str, object], datetime] | None:
    """Return the latest hash-verified receipt for today's session, if any."""

    raw_autonomy = _mapping(payload.get("autonomy"))
    phase_work = _mapping(raw_autonomy.get("phase_work"))
    by_phase = _mapping(phase_work.get("latest_receipts_by_phase"))
    receipt = _mapping(by_phase.get("session"))
    observed_raw = receipt.get("observed_at_utc")
    observed: datetime | None = None
    if isinstance(observed_raw, str) and len(observed_raw) <= 64:
        try:
            observed = datetime.fromisoformat(observed_raw.replace("Z", "+00:00"))
        except ValueError:
            observed = None
    receipt_sha256 = receipt.get("receipt_sha256")
    receipt_status = receipt.get("status")
    reason_code = receipt.get("reason_code")
    receipt_material = dict(receipt)
    receipt_material.pop("receipt_sha256", None)
    try:
        receipt_integrity_ok = bool(
            isinstance(receipt_sha256, str)
            and re.fullmatch(r"[0-9a-f]{64}", receipt_sha256) is not None
            and hashlib.sha256(
                _phase_receipt_canonical_json(receipt_material).encode("utf-8")
            ).hexdigest()
            == receipt_sha256
        )
    except (TypeError, ValueError):
        receipt_integrity_ok = False
    current_date = now.astimezone(_NEW_YORK).date()
    valid = bool(
        phase_work.get("integrity_ok") is True
        and type(receipt.get("schema_version")) is int
        and receipt.get("schema_version") == 1
        and receipt.get("producer_id") == "AAB4_TRUSTED_PHASE_RUNTIME_V1"
        and receipt.get("policy_hash") == POLICY_HASH
        and receipt.get("strategy_id") == STRATEGY_ID
        and receipt.get("phase") == "session"
        and isinstance(receipt_status, str)
        and receipt_status
        in {"TRUSTED_SESSION_NO_TRADE", "TRUSTED_SESSION_COMPLETE"}
        and isinstance(reason_code, str)
        and _STATUS_TOKEN_RE.fullmatch(reason_code) is not None
        and receipt.get("github_runtime_authority") == GITHUB_RUNTIME_AUTHORITY
        and receipt.get("automatic_git_pull") is False
        and receipt.get("automatic_source_mutation") is False
        and receipt.get("automatic_pr_merge") is False
        and receipt.get("live_money_authority") == LIVE_MONEY_AUTHORITY
        and receipt.get("strategy_edge_claim") == "NO_EDGE_CLAIM"
        and receipt.get("automatic_strategy_promotion") is False
        and observed is not None
        and observed.tzinfo is not None
        and observed <= now.astimezone(UTC)
        and observed.astimezone(_NEW_YORK).date() == current_date
        and receipt_integrity_ok
    )
    return (receipt, observed) if valid and observed is not None else None


def _trusted_today_session_receipt(
    payload: Mapping[str, object],
    *,
    now: datetime,
) -> dict[str, object]:
    """Project only bounded facts from a verified terminal session receipt."""

    verified = _today_hash_verified_session_receipt(payload, now=now)
    if verified is None:
        return {
            "status": "NOT_VERIFIED",
            "terminal_status": None,
            "terminal_reason": None,
            "observed_at_utc": None,
            "receipt_sha256": None,
        }
    receipt, observed = verified
    terminal_status = receipt["status"]
    terminal_reason = receipt["reason_code"]
    return {
        "status": "TRUSTED_TODAY_SESSION_RECEIPT",
        "terminal_status": terminal_status,
        "terminal_reason": terminal_reason,
        "observed_at_utc": _utc_text(observed),
        "receipt_sha256": receipt["receipt_sha256"],
    }


def _terminal_session_display(status: str, reason: str) -> str:
    if status == "TRUSTED_SESSION_NO_TRADE":
        return f"SESSION COMPLETE — NO TRADE (HASH-VERIFIED) — {reason}"
    return f"SESSION COMPLETE (HASH-VERIFIED) — {reason}"


def _trusted_session_order_evidence(
    payload: Mapping[str, object],
    *,
    now: datetime,
) -> dict[str, object]:
    """Return only a hash-verified current-session receipt order count."""

    verified = _today_hash_verified_session_receipt(payload, now=now)
    current_date = now.astimezone(_NEW_YORK).date()
    if verified is None:
        return {
            "status": "NOT_VERIFIED",
            "orders_submitted": None,
            "session_date": current_date.isoformat(),
            "receipt_observed_at_utc": None,
            "receipt_sha256": None,
        }
    receipt, observed = verified
    count = receipt.get("orders_submitted")
    valid_count = (
        isinstance(count, int)
        and not isinstance(count, bool)
        and count >= 0
    )
    return {
        "status": "TRUSTED_TODAY_SESSION_RECEIPT" if valid_count else "NOT_VERIFIED",
        "orders_submitted": count if valid_count else None,
        "session_date": current_date.isoformat(),
        "receipt_observed_at_utc": _utc_text(observed) if valid_count else None,
        "receipt_sha256": receipt["receipt_sha256"] if valid_count else None,
    }


def _operator_detail_projection(
    operator: Mapping[str, object],
    *,
    reconciliation_text: str,
) -> object:
    """Retain detailed observability without relabelling static validation facts."""

    details = dict(operator)
    safety = dict(_mapping(details.get("safety")))
    safety.pop("orders_submitted", None)
    safety.pop("paper_fills_observed", None)
    safety["trading_counts"] = "SEE_TODAY_SESSION_ORDER_EVIDENCE"
    details["safety"] = safety
    details["reconciliation"] = {
        "status": reconciliation_text,
        "evidence_scope": "CURRENT_SESSION_CLAIM_NOT_INFERRED_FROM_STATIC_BASELINE",
    }
    return _safe_projection(details)


def _parse_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or len(value) > 64:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def _status_token(value: object) -> str | None:
    """Return a bounded, non-sensitive status/reason token when well formed."""

    if not isinstance(value, str):
        return None
    token = value.strip().upper()
    return token if _STATUS_TOKEN_RE.fullmatch(token) is not None else None


def _nonnegative_count(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 0 <= value <= 1_000_000 else None


def _nightly_input_reason(reason: str | None) -> bool:
    """Recognize only explicit evidence-input insufficiency reason families."""

    if reason is None:
        return False
    return any(marker in reason for marker in _NIGHTLY_INPUT_REASON_MARKERS)


def _nightly_scheduler_projection(
    payload: Mapping[str, object],
    operator: Mapping[str, object],
    *,
    now: datetime,
    active_phase: object,
) -> tuple[dict[str, object], Mapping[str, object] | None]:
    """Project scheduler lifecycle only; it is never research-success evidence."""

    raw_scheduler = _mapping(payload.get("scheduler"))
    operator_scheduler = _mapping(operator.get("scheduler"))
    scheduler = raw_scheduler if raw_scheduler else operator_scheduler
    scheduler_source = (
        "SCHEDULER_SNAPSHOT" if raw_scheduler else "OPERATOR_VIEW"
    )
    scheduler_status = _status_token(scheduler.get("status"))
    if scheduler_status not in {"AVAILABLE", "NOT_RUN"}:
        return (
            {
                "status": "FAILED_SAFE",
                "reason_code": "NIGHTLY_SCHEDULER_SNAPSHOT_UNAVAILABLE",
                "scheduled_for_utc": None,
                "started_at_utc": None,
                "finished_at_utc": None,
                "evidence_scope": "SCHEDULER_LIFECYCLE_ONLY",
                "source": scheduler_source,
            },
            None,
        )
    raw_jobs = scheduler.get("jobs")
    if raw_jobs is None:
        return (
            {
                "status": "NOT_REPORTED",
                "reason_code": "NO_NIGHTLY_SCHEDULER_JOB_REPORTED",
                "scheduled_for_utc": None,
                "started_at_utc": None,
                "finished_at_utc": None,
                "evidence_scope": "SCHEDULER_LIFECYCLE_ONLY",
                "source": scheduler_source,
            },
            None,
        )
    if not isinstance(raw_jobs, (list, tuple)):
        return (
            {
                "status": "FAILED_SAFE",
                "reason_code": "NIGHTLY_SCHEDULER_JOBS_MALFORMED",
                "scheduled_for_utc": None,
                "started_at_utc": None,
                "finished_at_utc": None,
                "evidence_scope": "SCHEDULER_LIFECYCLE_ONLY",
                "source": scheduler_source,
            },
            None,
        )
    nightly_jobs = [
        item
        for item in raw_jobs
        if isinstance(item, Mapping)
        and isinstance(item.get("job_name"), str)
        and "nightly" in item["job_name"].casefold()
    ]
    if not nightly_jobs:
        return (
            {
                "status": "NOT_REPORTED",
                "reason_code": "NO_NIGHTLY_SCHEDULER_JOB_REPORTED",
                "scheduled_for_utc": None,
                "started_at_utc": None,
                "finished_at_utc": None,
                "evidence_scope": "SCHEDULER_LIFECYCLE_ONLY",
                "source": scheduler_source,
            },
            None,
        )
    latest = max(
        nightly_jobs,
        key=lambda item: _parse_timestamp(item.get("scheduled_for_utc"))
        or datetime.min.replace(tzinfo=UTC),
    )
    scheduled = _parse_timestamp(latest.get("scheduled_for_utc"))
    started = _parse_timestamp(latest.get("started_at_utc"))
    finished = _parse_timestamp(latest.get("finished_at_utc"))
    job_status = _status_token(latest.get("status"))
    reason = _status_token(latest.get("reason_code"))
    common = {
        "scheduled_for_utc": _utc_text(scheduled) if scheduled else None,
        "started_at_utc": _utc_text(started) if started else None,
        "finished_at_utc": _utc_text(finished) if finished else None,
        "evidence_scope": "SCHEDULER_LIFECYCLE_ONLY",
        "source": scheduler_source,
    }
    if active_phase == "nightly":
        return (
            {
                "status": "RUNNING",
                "reason_code": "NIGHTLY_PHASE_PROCESS_ACTIVE",
                **common,
            },
            latest,
        )
    if job_status is None or scheduled is None:
        return (
            {
                "status": "FAILED_SAFE",
                "reason_code": "NIGHTLY_SCHEDULER_RECORD_MALFORMED",
                **common,
            },
            latest,
        )
    if job_status == "RUNNING":
        anchor = started or scheduled
        if now.astimezone(UTC) - anchor > timedelta(hours=6):
            return (
                {
                    "status": "INTERRUPTED_STALE",
                    "reason_code": "STALE_RUNNING_NIGHTLY_JOB",
                    **common,
                },
                latest,
            )
        return (
            {
                "status": "RUNNING",
                "reason_code": reason or "NIGHTLY_JOB_RUNNING",
                **common,
            },
            latest,
        )
    if job_status == "COMPLETED":
        if (
            started is None
            or finished is None
            or started < scheduled
            or finished < started
            or finished > now.astimezone(UTC)
        ):
            return (
                {
                    "status": "FAILED_SAFE",
                    "reason_code": "NIGHTLY_SCHEDULER_TIMELINE_INVALID",
                    **common,
                },
                latest,
            )
        return (
            {
                "status": "COMPLETED",
                "reason_code": reason or "NIGHTLY_JOB_COMPLETED",
                **common,
            },
            latest,
        )
    if job_status in {"FAILED", "BLOCKED_SAFE", "SAFE_DISABLED"}:
        return (
            {
                "status": "FAILED_SAFE",
                "reason_code": reason or "NIGHTLY_JOB_FAILED_SAFE",
                **common,
            },
            latest,
        )
    return (
        {
            "status": "FAILED_SAFE",
            "reason_code": "NIGHTLY_SCHEDULER_STATUS_UNRECOGNIZED",
            **common,
        },
        latest,
    )


def _research_outcome_projection(
    scheduler: Mapping[str, object],
    job: Mapping[str, object] | None,
) -> dict[str, object]:
    """Describe outcome evidence without promoting scheduler lifecycle to success."""

    base: dict[str, object] = {
        "status": "NOT_REPORTED",
        "reason_code": "NO_NIGHTLY_RESEARCH_OUTCOME_REPORTED",
        "trial_count": None,
        "failed_trial_count": None,
        "labels_finalized": None,
        "fixture_count": None,
        "evidence_scope": "INNER_SCHEDULER_RESULT_REQUIRED",
    }
    lifecycle = _status_token(scheduler.get("status"))
    if job is None:
        return base
    if lifecycle in {"FAILED_SAFE", "INTERRUPTED_STALE"}:
        return {**base, "status": "FAILED_SAFE", "reason_code": scheduler["reason_code"]}
    if lifecycle == "RUNNING":
        return {
            **base,
            "status": "RUNNING",
            "reason_code": "NIGHTLY_RESEARCH_OUTCOME_PENDING",
        }
    if lifecycle != "COMPLETED":
        return {**base, "status": "FAILED_SAFE", "reason_code": "NIGHTLY_SCHEDULER_LIFECYCLE_INVALID"}

    if "result" not in job:
        return base
    result = job.get("result")
    if not isinstance(result, Mapping):
        return {
            **base,
            "status": "FAILED_SAFE",
            "reason_code": "NIGHTLY_RESEARCH_RESULT_MALFORMED",
        }
    outcome_status = _status_token(result.get("status"))
    reason = _status_token(result.get("reason_code"))
    trials = _nonnegative_count(result.get("trial_count"))
    failed_trials = _nonnegative_count(result.get("failed_trial_count"))
    labels = _nonnegative_count(result.get("labels_finalized"))
    fixtures = _nonnegative_count(
        result.get("fixture_count", result.get("research_fixture_count"))
    )
    counts = {
        "trial_count": trials,
        "failed_trial_count": failed_trials,
        "labels_finalized": labels,
        "fixture_count": fixtures,
    }
    if outcome_status is None:
        return base
    if outcome_status == "DUE_WORK_PERSISTED" or (
        outcome_status in {"BLOCKED_SAFE", "SAFE_DISABLED"}
        and _nightly_input_reason(reason)
    ):
        return {
            **base,
            **counts,
            "status": "BLOCKED_INPUTS",
            "reason_code": reason or "NIGHTLY_EVIDENCE_INPUTS_UNAVAILABLE",
        }
    if outcome_status in {"BLOCKED_SAFE", "SAFE_DISABLED"}:
        return {
            **base,
            **counts,
            "status": "FAILED_SAFE",
            "reason_code": reason or "NIGHTLY_RESEARCH_BLOCKED_SAFE",
        }
    if outcome_status in {
        "NO_ELIGIBLE_CANDIDATES_NO_MODEL_MUTATION",
        "NIGHTLY_VERIFIED_NO_CANDIDATES_NO_MODEL_MUTATION",
    }:
        no_candidates = _nonnegative_count(result.get("no_candidate_session_count"))
        rejected = _nonnegative_count(result.get("rejected_fixture_count"))
        partition_complete = result.get("fixture_partition_complete") is True
        accounted = (
            fixtures is not None
            and fixtures > 0
            and labels == 0
            and no_candidates is not None
            and rejected is not None
            and no_candidates + rejected == fixtures
            and partition_complete
        )
        if accounted:
            return {
                **base,
                **counts,
                "status": "NO_ELIGIBLE_CANDIDATES",
                "reason_code": "NIGHTLY_NO_ELIGIBLE_CANDIDATES_VERIFIED",
                "evidence_scope": "VERIFIED_FIXTURE_PARTITION",
            }
        return {
            **base,
            **counts,
            "status": "FAILED_SAFE",
            "reason_code": "NIGHTLY_NO_CANDIDATE_EVIDENCE_INSUFFICIENT",
        }
    if outcome_status == "MATURE_MARKET_LABELS_FINALIZED_NO_MODEL_MUTATION":
        partition_complete = result.get("fixture_partition_complete") is True
        no_candidates = _nonnegative_count(result.get("no_candidate_session_count"))
        rejected = _nonnegative_count(result.get("rejected_fixture_count"))
        accounted = (
            labels is not None
            and labels > 0
            and fixtures is not None
            and no_candidates is not None
            and rejected is not None
            and labels + no_candidates + rejected == fixtures
            and partition_complete
        )
        if accounted:
            return {
                **base,
                **counts,
                "status": "LABELS_FINALIZED",
                "reason_code": "NIGHTLY_LABEL_EVIDENCE_VERIFIED",
                "evidence_scope": "VERIFIED_FIXTURE_PARTITION",
            }
        return {
            **base,
            **counts,
            "status": "FAILED_SAFE",
            "reason_code": "NIGHTLY_LABEL_EVIDENCE_INSUFFICIENT",
        }
    if (
        outcome_status == "TRUSTED_WORKFLOW_COMPLETED"
        and reason == "NIGHTLY_WORK_COMPLETED"
    ):
        return {
            **base,
            **counts,
            "status": "VERIFIED_COMPLETED",
            "reason_code": reason,
            "evidence_scope": "TRUSTED_WORKFLOW_RECEIPT_NO_LABEL_BREAKDOWN",
        }
    return {
        **base,
        **counts,
        "status": "FAILED_SAFE",
        "reason_code": reason or "NIGHTLY_RESEARCH_OUTCOME_UNRECOGNIZED",
    }


def _overnight_workflow_status(
    operator: Mapping[str, object],
    *,
    now: datetime,
    active_phase: object,
) -> dict[str, object]:
    """Project nightly execution separately from the findings queue scan."""

    scheduler = _mapping(operator.get("scheduler"))
    raw_jobs = scheduler.get("jobs")
    jobs = raw_jobs if isinstance(raw_jobs, (list, tuple)) else ()
    nightly_jobs = [
        item
        for item in jobs
        if isinstance(item, Mapping)
        and "nightly" in str(item.get("job_name", "")).casefold()
    ]
    latest = max(
        nightly_jobs,
        key=lambda item: _parse_timestamp(item.get("scheduled_for_utc"))
        or datetime.min.replace(tzinfo=UTC),
        default=None,
    )
    if active_phase == "nightly":
        return {
            "status": "RUNNING",
            "workflow_completed": False,
            "reason_code": "NIGHTLY_PHASE_PROCESS_ACTIVE",
            "scheduled_for_utc": latest.get("scheduled_for_utc") if latest else None,
            "started_at_utc": latest.get("started_at_utc") if latest else None,
            "finished_at_utc": None,
        }
    if latest is None:
        return {
            "status": "NOT_REPORTED",
            "workflow_completed": False,
            "reason_code": "NO_NIGHTLY_SCHEDULER_JOB_REPORTED",
            "scheduled_for_utc": None,
            "started_at_utc": None,
            "finished_at_utc": None,
        }

    raw_status = _display(latest.get("status"), "UNKNOWN").upper()
    started = _parse_timestamp(latest.get("started_at_utc"))
    scheduled = _parse_timestamp(latest.get("scheduled_for_utc"))
    anchor = started or scheduled
    stale_running = bool(
        raw_status == "RUNNING"
        and anchor is not None
        and now.astimezone(UTC) - anchor > timedelta(hours=6)
    )
    status = "INTERRUPTED_STALE" if stale_running else raw_status
    reason = latest.get("reason_code")
    if stale_running:
        reason = "STALE_RUNNING_NIGHTLY_JOB"
    elif not reason:
        reason = f"NIGHTLY_JOB_{status}"
    return {
        "status": status,
        "workflow_completed": status == "COMPLETED",
        "reason_code": _display(reason),
        "error_type": latest.get("error_type"),
        "scheduled_for_utc": latest.get("scheduled_for_utc"),
        "started_at_utc": latest.get("started_at_utc"),
        "finished_at_utc": latest.get("finished_at_utc"),
    }


def build_status_document(
    state_root: Path,
    *,
    now: datetime | None = None,
    queue_report: Mapping[str, object] | None = None,
    runtime_evidence: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Build the exact allowlisted Site status contract from local evidence."""

    observed = datetime.now(UTC) if now is None else now
    payload = build_live_state(state_root).sanitized()
    operator = _mapping(payload.get("operator_view"))
    autonomy = _mapping(operator.get("autonomy"))
    raw_autonomy = _mapping(payload.get("autonomy"))
    full_autonomy = _mapping(raw_autonomy.get("full_autonomy"))
    refresh = _mapping(payload.get("dashboard_refresh"))
    from .status_monitor import project_compact_status

    compact = project_compact_status(payload, now_utc=observed)

    process_evidence = runtime_evidence or {}
    active_phase = process_evidence.get("active_phase")
    overnight_workflow = _overnight_workflow_status(
        operator,
        now=observed,
        active_phase=active_phase,
    )
    nightly_scheduler, nightly_job = _nightly_scheduler_projection(
        payload,
        operator,
        now=observed,
        active_phase=active_phase,
    )
    research_outcome = _research_outcome_projection(
        nightly_scheduler,
        nightly_job,
    )
    watchdog_active = process_evidence.get("watchdog_active") is True
    watchdog_session_active = bool(
        watchdog_active and full_autonomy.get("current_session_active") is True
    )
    current_session_active = bool(
        active_phase == "session" or watchdog_session_active
    )
    session_phase = _display(autonomy.get("session_display"), "NOT_RUN")
    if active_phase == "session":
        session_phase = "SESSION ACTIVE — phase process running"
    elif watchdog_session_active:
        session_phase = "SESSION ACTIVE — watchdog recovery process running"
    refresh_status = _display(refresh.get("status"), "UNVERIFIED")
    authority = _display(autonomy.get("paper_order_authority"), "DISABLED")
    order_evidence = _trusted_session_order_evidence(payload, now=observed)
    today_session_receipt = _trusted_today_session_receipt(payload, now=observed)
    terminal_status = today_session_receipt["terminal_status"]
    terminal_reason = today_session_receipt["terminal_reason"]
    if (
        not current_session_active
        and isinstance(terminal_status, str)
        and isinstance(terminal_reason, str)
    ):
        session_phase = _terminal_session_display(terminal_status, terminal_reason)
    orders_submitted = order_evidence["orders_submitted"]
    last_reconciliation = (
        compact.broker
        if compact.broker == "UNKNOWN" or compact.broker.startswith("Not reverified")
        else "NOT VERIFIED FOR CURRENT SESSION"
    )
    document: dict[str, object] = {
        "schema_version": STATUS_SCHEMA,
        "headline": compact.headline,
        "activity": compact.activity,
        "market_data": compact.data,
        "trade_status": compact.trade_status,
        "last_reconciliation": last_reconciliation,
        "last_verified_at": compact.last_verified_at_utc or "NOT_VERIFIED",
        "worker_active": True,
        "current_session_active": current_session_active,
        "paper_order_authority": authority,
        "orders_submitted": orders_submitted,
        "orders_evidence": order_evidence,
        "today_session_receipt": today_session_receipt,
        "live_money": "STRUCTURALLY_FORBIDDEN",
        "overall_status": compact.lamp,
        "reason_code": compact.reason_code,
        "message": compact.message,
        "session_phase": session_phase,
        "runtime_snapshot_status": refresh_status,
        "runtime_snapshot_observed_at": refresh.get("observed_at_utc"),
        "runtime_process_evidence": {
            "active_phase": active_phase if isinstance(active_phase, str) else None,
            "watchdog_active": watchdog_active,
        },
        # These additive fields intentionally separate durable scheduler
        # lifecycle from research evidence.  In particular, a completed job
        # row or an empty operator draft queue never proves research success.
        "nightly_scheduler": nightly_scheduler,
        "research_outcome": research_outcome,
        "cloud_operator": {
            "status": "NOT_CONFIGURED",
            "model_run_status": "NOT_REPORTED",
            "model_ran": False,
            "reason_code": "NO_CLOUD_OPERATOR_CONFIGURATION_OR_RUN_EVIDENCE",
        },
        "overnight_workflow": overnight_workflow,
        "findings_queue": _safe_projection(
            queue_report
            or {
                "scan_status": "UNVERIFIED",
                "reviewable_count": None,
                "invalid_count": None,
                "scanned_at_utc": None,
            }
        ),
        "operator_view": _operator_detail_projection(
            operator,
            reconciliation_text=last_reconciliation,
        ),
        "relay_authority": {
            "approval": "NONE",
            "broker": "NONE",
            "deployment": "NONE",
            "git_write": "NONE",
            "orders": "NONE",
        },
    }
    encoded = _canonical_json(document).encode("utf-8")
    if len(encoded) > MAX_STATUS_BYTES:
        document["operator_view"] = {
            key: _safe_projection(operator.get(key))
            for key in (
                "safety",
                "market",
                "scheduler",
                "autonomy",
                "reconciliation",
                "premarket_watchlist",
            )
        }
        document["detail_status"] = "BOUNDED_TO_RELAY_SIZE_LIMIT"
        encoded = _canonical_json(document).encode("utf-8")
    if len(encoded) > MAX_STATUS_BYTES:
        document.pop("operator_view", None)
        document["detail_status"] = "SUMMARY_ONLY_SIZE_LIMIT"
    return document


def _default_transport(
    body: bytes,
    relay_token: str,
    bypass_token: str,
    timeout: float,
) -> tuple[int, bytes]:
    class _RejectRedirects(HTTPRedirectHandler):
        def redirect_request(
            self,
            req: Request,
            fp: object,
            code: int,
            msg: str,
            headers: object,
            newurl: str,
        ) -> None:
            return None

    request = Request(
        SITES_RELAY_ENDPOINT,
        data=body,
        method="POST",
        headers={
            "Accept": "application/json",
            # The Sites dispatcher authenticates this non-browser request with
            # its machine-only SIWC bypass token.  The application still
            # independently authenticates the payload with a separate secret.
            "Content-Type": "application/json",
            "OAI-Sites-Authorization": f"Bearer {bypass_token}",
            "User-Agent": "aab4-sites-relay/1",
            "X-Alpaca-Relay-Token": relay_token,
        },
    )
    try:
        opener = build_opener(_RejectRedirects())
        with opener.open(request, timeout=timeout) as response:  # fixed HTTPS URL
            return int(response.status), response.read(4096)
    except HTTPError as exc:
        return int(exc.code), exc.read(4096)


@dataclass(frozen=True, slots=True)
class SitesRelayClient:
    token: str
    bypass_token: str
    transport: RelayTransport = _default_transport
    timeout_seconds: float = REQUEST_TIMEOUT_SECONDS

    def __post_init__(self) -> None:
        if _TOKEN_RE.fullmatch(self.token) is None:
            raise SitesRelayError("Sites relay token is absent or invalid")
        if _TOKEN_RE.fullmatch(self.bypass_token) is None:
            raise SitesRelayError("Sites bypass token is absent or invalid")
        if not 1.0 <= self.timeout_seconds <= 30.0:
            raise SitesRelayError("Sites relay timeout is invalid")

    def post(self, *, kind: str, observed_at: str, content_json: str) -> str:
        if kind not in {"status", "draft"}:
            raise SitesRelayError("Sites relay kind is invalid")
        content_bytes = content_json.encode("utf-8")
        maximum = MAX_STATUS_BYTES if kind == "status" else MAX_DRAFT_BYTES
        if not content_bytes or len(content_bytes) > maximum:
            raise SitesRelayError("Sites relay content size is invalid")
        content_sha256 = hashlib.sha256(content_bytes).hexdigest()
        envelope = {
            "schema_version": RELAY_SCHEMA,
            "kind": kind,
            "observed_at": observed_at,
            "content_sha256": content_sha256,
            "content_json": content_json,
        }
        body = _canonical_json(envelope).encode("utf-8")
        if len(body) > MAX_ENVELOPE_BYTES:
            raise SitesRelayError("Sites relay envelope size is invalid")
        status_code, response = self.transport(
            body,
            self.token,
            self.bypass_token,
            self.timeout_seconds,
        )
        if status_code not in {200, 201}:
            raise SitesRelayResponseError(status_code)
        try:
            acknowledgement = json.loads(response.decode("utf-8"))
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise SitesRelayError("Sites relay acknowledgement is invalid") from exc
        if (
            not isinstance(acknowledgement, dict)
            or acknowledgement.get("content_sha256") != content_sha256
            or acknowledgement.get("disposition") not in {"inserted", "duplicate"}
            or (status_code, acknowledgement.get("disposition"))
            not in {(200, "duplicate"), (201, "inserted")}
        ):
            raise SitesRelayError("Sites relay acknowledgement differs")
        return content_sha256


def _safe_event(sink: RelayEventSink, event: str, **fields: object) -> None:
    try:
        sink(event, **fields)
    except Exception:
        return


@dataclass(slots=True)
class SitesRelaySupervisor:
    """Run a retrying status/draft relay without controlling the worker."""

    state_root: Path = RENDER_STATE_ROOT
    event_sink: RelayEventSink = print
    token: str | None = None
    bypass_token: str | None = None
    transport: RelayTransport = _default_transport
    interval_seconds: float = STATUS_INTERVAL_SECONDS
    runtime_evidence_loader: RuntimeEvidenceLoader = lambda: {}
    _stop: threading.Event = field(default_factory=threading.Event, init=False, repr=False)
    _thread: threading.Thread | None = field(default=None, init=False, repr=False)
    _client: SitesRelayClient | None = field(default=None, init=False, repr=False)
    _acknowledged_drafts: set[str] = field(default_factory=set, init=False, repr=False)

    @property
    def thread(self) -> threading.Thread | None:
        return self._thread

    def start(self) -> bool:
        selected_token = self.token or os.environ.get(SITES_RELAY_TOKEN_ENV)
        selected_bypass_token = self.bypass_token or os.environ.get(
            SITES_BYPASS_TOKEN_ENV
        )
        if (
            selected_token is None
            or _TOKEN_RE.fullmatch(selected_token) is None
            or selected_bypass_token is None
            or _TOKEN_RE.fullmatch(selected_bypass_token) is None
        ):
            _safe_event(
                self.event_sink,
                "AAB4_SITES_RELAY_DISABLED",
                status="DISABLED_DASHBOARD_ONLY",
                reason_code="TOKEN_ABSENT_OR_INVALID",
                trading_session_affected=False,
            )
            return False
        if not 1.0 <= self.interval_seconds <= 3600.0:
            raise SitesRelayError("Sites relay interval is invalid")
        if self._thread is not None and self._thread.is_alive():
            return False
        self._client = SitesRelayClient(
            token=selected_token,
            bypass_token=selected_bypass_token,
            transport=self.transport,
        )
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="aab4-sites-relay",
            daemon=True,
        )
        self._thread.start()
        _safe_event(
            self.event_sink,
            "AAB4_SITES_RELAY_STARTED",
            status="OBSERVABILITY_ONLY",
            trading_session_affected=False,
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )
        return True

    def _post_with_retry(self, *, kind: str, observed_at: str, content_json: str) -> bool:
        client = self._client
        if client is None:
            return False
        for attempt in range(3):
            try:
                client.post(kind=kind, observed_at=observed_at, content_json=content_json)
                return True
            except SitesRelayResponseError as exc:
                retryable = exc.status_code == 429 or exc.status_code >= 500
                if not retryable or attempt == 2:
                    _safe_event(
                        self.event_sink,
                        "AAB4_SITES_RELAY_DEGRADED",
                        status="DEGRADED_DASHBOARD_ONLY",
                        kind=kind.upper(),
                        reason_code="REMOTE_REJECTED",
                        response_status=exc.status_code,
                        trading_session_affected=False,
                    )
                    return False
            except Exception as exc:
                if attempt == 2:
                    _safe_event(
                        self.event_sink,
                        "AAB4_SITES_RELAY_DEGRADED",
                        status="DEGRADED_DASHBOARD_ONLY",
                        kind=kind.upper(),
                        reason_code="TRANSPORT_FAILED",
                        error_type=type(exc).__name__,
                        trading_session_affected=False,
                    )
                    return False
            if self._stop.wait(float(2**attempt)):
                return False
        return False

    def relay_once(self, *, now: datetime | None = None) -> tuple[bool, int]:
        observed = datetime.now(UTC) if now is None else now
        try:
            queue_entries = list_queue(self.state_root)
            queue_report: Mapping[str, object] = {
                "scan_status": "VERIFIED",
                "reviewable_count": sum(entry.error is None for entry in queue_entries),
                "invalid_count": sum(entry.error is not None for entry in queue_entries),
                "reviewable_sha256s": [
                    Path(entry.file).stem for entry in queue_entries if entry.error is None
                ],
                "scanned_at_utc": _utc_text(observed),
            }
        except Exception as exc:
            queue_entries = []
            queue_report = {
                "scan_status": "UNVERIFIED",
                "reviewable_count": None,
                "invalid_count": None,
                "reviewable_sha256s": [],
                "scanned_at_utc": _utc_text(observed),
            }
            _safe_event(
                self.event_sink,
                "AAB4_SITES_RELAY_DEGRADED",
                status="DEGRADED_DASHBOARD_ONLY",
                kind="DRAFT_QUEUE",
                reason_code="QUEUE_SCAN_FAILED",
                error_type=type(exc).__name__,
                trading_session_affected=False,
            )
        try:
            status_document = build_status_document(
                self.state_root,
                now=observed,
                queue_report=queue_report,
                runtime_evidence=self.runtime_evidence_loader(),
            )
            status_ok = self._post_with_retry(
                kind="status",
                observed_at=_utc_text(observed),
                content_json=_canonical_json(status_document),
            )
        except Exception as exc:
            status_ok = False
            _safe_event(
                self.event_sink,
                "AAB4_SITES_RELAY_DEGRADED",
                status="DEGRADED_DASHBOARD_ONLY",
                kind="STATUS",
                reason_code="STATUS_PROJECTION_FAILED",
                error_type=type(exc).__name__,
                trading_session_affected=False,
            )
        drafts_sent = 0
        for entry in queue_entries:
            if entry.error is not None:
                continue
            try:
                draft = resolve_draft(self.state_root, Path(entry.file).stem)
                if draft.file_sha256 in self._acknowledged_drafts:
                    continue
                raw = draft.path.read_bytes()
                if hashlib.sha256(raw).hexdigest() != draft.file_sha256:
                    raise DraftValidationError("draft changed after validation")
                content_json = raw.decode("utf-8")
                parsed = json.loads(content_json)
                if _contains_unsafe_content(parsed):
                    raise DraftValidationError("draft contains unsafe relay content")
                created_at = parsed.get("created_at_utc") if isinstance(parsed, dict) else None
                observed_at = created_at if isinstance(created_at, str) else _utc_text(observed)
            except (OSError, UnicodeError, ValueError, DraftValidationError):
                continue
            if self._post_with_retry(
                kind="draft",
                observed_at=observed_at,
                content_json=content_json,
            ):
                self._acknowledged_drafts.add(draft.file_sha256)
                drafts_sent += 1
        _safe_event(
            self.event_sink,
            "AAB4_SITES_RELAY_HEARTBEAT",
            status="CONNECTED" if status_ok else "DEGRADED_DASHBOARD_ONLY",
            reviewable_drafts_sent=drafts_sent,
            trading_session_affected=False,
            paper_only=True,
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )
        return status_ok, drafts_sent

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.relay_once()
            except Exception as exc:
                _safe_event(
                    self.event_sink,
                    "AAB4_SITES_RELAY_DEGRADED",
                    status="DEGRADED_DASHBOARD_ONLY",
                    reason_code="CYCLE_FAILED",
                    error_type=type(exc).__name__,
                    trading_session_affected=False,
                )
            self._stop.wait(self.interval_seconds)

    def stop(self) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=30)
