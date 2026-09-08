"""Continuously refreshed, loopback-only operator dashboard entry point.

This module intentionally lives outside the sealed command-line baseline.  It
reuses the existing read-only status projection and refreshes it for every
dashboard request.  It has no execution adapter, broker client, or order-entry
route.
"""

from __future__ import annotations

import argparse
from collections import Counter
import json
import os
import re
import stat
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Mapping, Sequence
from zoneinfo import ZoneInfo

from .advancement_evidence import load_advancement_evidence
from .autonomy_progression import load_autonomy_progression
from .brain import load_brain_snapshot
from .cli import _status_payload
from .dashboard import DashboardState, build_server, load_session_resilience_status
from .draft_approvals import DraftApprovalBackend
from .dynamic_cohort_capture import (
    CAPTURE_ATTEMPT_SCHEMA,
    CAPTURE_STAGES,
    DynamicCohortCaptureError,
    load_capture_attempt_status,
    load_latest_cohort_capture,
)
from .dynamic_provider_scanner import (
    DynamicProviderScanError,
    load_latest_provider_scan_audit,
)
from .dynamic_watchlist import DynamicWatchlistError, load_latest_watchlist
from .evaluation_runner import EvaluationRunnerError, load_latest_evaluation
from .path_identity import canonical_path, path_has_link_component
from .production_session_market_data import (
    HYBRID_MODE,
    ProductionSessionMarketDataError,
    load_verified_hybrid_health,
)
from .render_scanner_state import (
    SCHEMA as SCANNER_WORKER_SCHEMA,
    STATUSES as SCANNER_WORKER_STATUSES,
    load_scanner_worker_status,
)


_BRAIN_RECORD_DIRECTORIES = (
    "failure_ledger",
    "strategy_performance",
    "lessons",
)
_BRAIN_WIKI_PAGES = ("Brain.md", "Failures.md", "Performance.md", "Lessons.md")
_NEW_YORK = ZoneInfo("America/New_York")
_CAPTURE_ATTEMPT_STATUSES = frozenset(
    {
        "NOT_ATTEMPTED",
        "RUNNING",
        "CAPTURE_SUCCEEDED",
        "CAPTURE_EMPTY",
        "CAPTURE_FAILED",
        "REUSED_TERMINAL_FAILURE",
        "HOLIDAY_SKIPPED",
    }
)
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_REVISION_RE = re.compile(r"^[0-9a-f]{40}$")


def _absolute_without_resolution(path: Path) -> Path:
    return Path(os.path.abspath(os.fspath(path)))


def _path_has_link_component(path: Path) -> bool:
    return path_has_link_component(path)


def _invalid_brain_projection() -> dict[str, object]:
    return {
        "status": "INVALID_FAIL_CLOSED",
        "failure_count": 0,
        "performance_count": 0,
        "lesson_count": 0,
        "wiki_markdown": "# Brain\n\nMachine memory failed integrity verification.\n",
    }


def _not_initialized_brain_projection() -> dict[str, object]:
    return {
        "status": "NOT_INITIALIZED",
        "failure_count": 0,
        "performance_count": 0,
        "lesson_count": 0,
        "wiki_markdown": "# Brain\n\nMachine memory has not been initialized.\n",
    }


def _resolves_within_brain(path: Path, brain_root: Path) -> bool:
    try:
        selected = os.path.normcase(os.fspath(path.resolve(strict=True)))
        boundary = os.path.normcase(os.fspath(brain_root.resolve(strict=True)))
        return os.path.commonpath((selected, boundary)) == boundary
    except (FileNotFoundError, OSError, RuntimeError, ValueError):
        return False


def _safe_existing_brain_path(
    path: Path,
    brain_root: Path,
    *,
    directory: bool,
) -> bool:
    if _path_has_link_component(path):
        return False
    try:
        metadata = path.lstat()
    except (FileNotFoundError, OSError):
        return False
    expected_type = stat.S_ISDIR if directory else stat.S_ISREG
    return expected_type(metadata.st_mode) and _resolves_within_brain(path, brain_root)


def _brain_projection(state_root: Path) -> dict[str, object]:
    """Project machine memory only after fixed descendant containment checks."""

    brain_root = state_root / "brain"
    try:
        brain_root.lstat()
    except FileNotFoundError:
        return _not_initialized_brain_projection()
    except OSError:
        return _invalid_brain_projection()
    if not _safe_existing_brain_path(brain_root, brain_root, directory=True):
        return _invalid_brain_projection()

    for name in _BRAIN_RECORD_DIRECTORIES:
        directory = brain_root / name
        try:
            directory.lstat()
        except FileNotFoundError:
            continue
        except OSError:
            return _invalid_brain_projection()
        if not _safe_existing_brain_path(directory, brain_root, directory=True):
            return _invalid_brain_projection()
        try:
            record_paths = tuple(directory.glob("*.json"))
        except OSError:
            return _invalid_brain_projection()
        for record_path in record_paths:
            if not _safe_existing_brain_path(
                record_path,
                brain_root,
                directory=False,
            ):
                return _invalid_brain_projection()

    wiki_root = brain_root / "wiki"
    try:
        wiki_root.lstat()
    except FileNotFoundError:
        pass
    except OSError:
        return _invalid_brain_projection()
    else:
        if not _safe_existing_brain_path(wiki_root, brain_root, directory=True):
            return _invalid_brain_projection()
        for name in _BRAIN_WIKI_PAGES:
            wiki_path = wiki_root / name
            try:
                wiki_path.lstat()
            except FileNotFoundError:
                continue
            except OSError:
                return _invalid_brain_projection()
            if not _safe_existing_brain_path(
                wiki_path,
                brain_root,
                directory=False,
            ):
                return _invalid_brain_projection()

    brain = load_brain_snapshot(state_root)
    return {
        "status": brain.status,
        "failure_count": brain.failure_count,
        "performance_count": brain.performance_count,
        "lesson_count": brain.lesson_count,
        "wiki_markdown": brain.wiki_markdown,
    }


def _invalid_evaluation_projection() -> Mapping[str, object]:
    return {
        "status": "EVIDENCE_INVALID",
        "gate_result": "FAIL_TO_ADVANCE",
        "edge_claim": "NO_EDGE_CLAIM",
        "adaptive_model_authority": "SHADOW_ONLY",
        "automatic_promotion": False,
        "artifact_sha256": None,
        "bundle_sha256": None,
        "input_manifest_sha256": None,
        "evaluator_implementation_sha256": None,
    }


def _invalid_watchlist_projection() -> Mapping[str, object]:
    return {
        "status": "EVIDENCE_INVALID",
        "authority": "SHADOW_ONLY",
        "edge_claim": "NO_EDGE_CLAIM",
        "feed": "UNKNOWN",
        "artifact_sha256": None,
        "provider_scan_artifact_sha256": None,
        "provider_scan_reason_codes": [],
        "evidence_classification": "UNKNOWN",
        "capture_architecture": "UNKNOWN",
        "cutoff_capture_complete": False,
        "denominator_source": "EVIDENCE_INVALID",
        "session_date": None,
        "premarket_observation_start_utc": None,
        "watchlist_cutoff_utc": None,
        "watchlist_valid_from_utc": None,
        "watchlist_expires_at_utc": None,
        "base_universe_count": None,
        "observation_count": None,
        "eligible_count": None,
        "final_watchlist_count": None,
        "retained_eligible_count": None,
        "final_top_five_symbols": [],
        "capture_shortlist_count": None,
        "capture_shortlist_top_five_symbols": [],
        "capture_shortlist_classification": "UNKNOWN",
        "rejection_counts_by_reason": {},
        "entitlement": {
            "market_data_plan": "UNKNOWN",
            "real_time_equity_feed": "UNKNOWN",
            "scanner_data_status": "UNKNOWN",
            "promotion_eligibility": "INELIGIBLE_EVIDENCE_INVALID",
        },
        "candidates": [],
        "execution_authority": {
            "individual_stock_paper_orders": "DISABLED",
            "live_money": "STRUCTURALLY_FORBIDDEN",
        },
    }


def _cohort_capture_projection(
    document: Mapping[str, object], *, artifact_sha256: str
) -> Mapping[str, object]:
    """Project the narrow capture without presenting it as a V10 watchlist."""

    candidates = document.get("candidates", ())
    shortlist_symbols = document.get("capture_shortlist_top_five_symbols")
    reasons = document.get("reason_codes")
    execution = document.get("execution_authority")
    if (
        document.get("status") not in {"CAPTURE_FROZEN_SHADOW_ONLY", "NO_WATCHLIST"}
        or document.get("authority") != "SHADOW_ONLY"
        or document.get("edge_claim") != "NO_EDGE_CLAIM"
        or document.get("v10_watchlist_status") != "NO_WATCHLIST"
        or document.get("capture_shortlist_is_full_v10_watchlist") is not False
        or not isinstance(candidates, Sequence)
        or isinstance(candidates, (str, bytes, bytearray))
        or not isinstance(shortlist_symbols, Sequence)
        or isinstance(shortlist_symbols, (str, bytes, bytearray))
        or not all(isinstance(symbol, str) for symbol in shortlist_symbols)
        or len(shortlist_symbols) > 5
        or not isinstance(reasons, Sequence)
        or isinstance(reasons, (str, bytes, bytearray))
        or not all(isinstance(reason, str) for reason in reasons)
        or not isinstance(execution, Mapping)
    ):
        raise DynamicWatchlistError("cohort capture projection is invalid")

    projected_candidates: list[dict[str, object]] = []
    for value in candidates:
        if not isinstance(value, Mapping):
            raise DynamicWatchlistError("cohort capture candidate is invalid")
        rank = value.get("capture_shortlist_rank")
        if rank is None:
            continue
        if (
            isinstance(rank, bool)
            or not isinstance(rank, int)
            or not 1 <= rank <= 5
            or value.get("symbol") not in shortlist_symbols
        ):
            raise DynamicWatchlistError("cohort capture shortlist rank is invalid")
        rejection_reasons = value.get("capture_rejection_reasons", ())
        if not isinstance(rejection_reasons, Sequence) or isinstance(
            rejection_reasons, (str, bytes, bytearray)
        ):
            raise DynamicWatchlistError("cohort capture reasons are invalid")
        projected_candidates.append(
            {
                "symbol": value.get("symbol"),
                "rank": rank,
                "feed": "IEX",
                "price": value.get("premarket_reference_price"),
                "prior_official_close": None,
                "prior_iex_daily_close": value.get("prior_iex_daily_close"),
                "premarket_reference_price": value.get(
                    "premarket_reference_price"
                ),
                "premarket_gap_pct": value.get("premarket_gap_pct"),
                "premarket_share_volume": value.get(
                    "premarket_share_volume"
                ),
                "premarket_dollar_volume": value.get(
                    "premarket_dollar_volume"
                ),
                "same_time_premarket_rvol_20": None,
                "atr_pct_20": None,
                "spread_bps_at_cutoff": value.get(
                    "spread_bps_at_cutoff"
                ),
                "catalyst": {
                    "event_type": "NOT_EVALUATED",
                    "materiality": "NOT_EVALUATED",
                    "source_tier": "NOT_EVALUATED",
                    "first_available_at_utc": None,
                    "headline_hash": None,
                    "contradiction_status": "NOT_EVALUATED",
                    "manipulation_risk": "NOT_EVALUATED",
                },
                "sector": None,
                "concentration_cluster": None,
                "shadow_outcome": "NOT_SCORED",
                "no_trade_reason": "PRELIMINARY_CAPTURE_ONLY_NO_ORDER",
                "rejection_reasons": [
                    str(reason) for reason in rejection_reasons
                ],
            }
        )
    projected_candidates.sort(
        key=lambda item: (
            item["rank"] if isinstance(item["rank"], int) else 999999
        )
    )
    if [item["symbol"] for item in projected_candidates] != list(
        shortlist_symbols
    ):
        raise DynamicWatchlistError("cohort capture shortlist is inconsistent")

    shortlist_count = document.get("capture_shortlist_count")
    if (
        isinstance(shortlist_count, bool)
        or not isinstance(shortlist_count, int)
        or shortlist_count != len(projected_candidates)
    ):
        raise DynamicWatchlistError("cohort capture shortlist count is invalid")
    return {
        "status": document.get("status"),
        "authority": "SHADOW_ONLY",
        "edge_claim": "NO_EDGE_CLAIM",
        "feed": "IEX",
        "artifact_sha256": artifact_sha256,
        "provider_scan_artifact_sha256": None,
        "provider_scan_reason_codes": list(reasons),
        "evidence_classification": document.get("evidence_classification"),
        "capture_architecture": document.get("capture_architecture"),
        "cutoff_capture_complete": document.get("cutoff_capture_complete"),
        "denominator_source": "FROZEN_ESTABLISHED_COMMON_STOCK_COHORT_30",
        "session_date": document.get("session_date"),
        "premarket_observation_start_utc": document.get(
            "premarket_observation_start_utc"
        ),
        "watchlist_cutoff_utc": document.get("freeze_claim_at_utc"),
        "watchlist_valid_from_utc": document.get("freeze_claim_at_utc"),
        "watchlist_expires_at_utc": document.get("official_close_utc"),
        "base_universe_count": document.get("base_universe_count"),
        "observation_count": document.get("observation_count"),
        # These remain zero because this artifact is not a full V10 watchlist.
        "eligible_count": 0,
        "final_watchlist_count": 0,
        "retained_eligible_count": 0,
        "final_top_five_symbols": [],
        "capture_shortlist_count": shortlist_count,
        "capture_shortlist_top_five_symbols": list(shortlist_symbols),
        "capture_shortlist_classification": document.get(
            "capture_shortlist_classification"
        ),
        "rejection_counts_by_reason": {},
        "price_reference_basis": document.get("price_reference_basis"),
        "premarket_volume_basis": document.get("premarket_volume_basis"),
        "entitlement": {
            "market_data_plan": document.get("market_data_plan"),
            "real_time_equity_feed": "IEX",
            "websocket_symbol_limit": 30,
            "screener_access": "NOT_USED_FIXED_COHORT",
            "news_access": "NOT_USED",
            "historical_limitations": (
                "IEX_ONLY_NOT_CONSOLIDATED_FULL_MARKET_V10_COMPARABLE"
            ),
            "observed_at_utc": document.get("persisted_at_utc"),
            "scanner_data_status": (
                "PRELIMINARY_COHORT_CAPTURE_ONLY"
                if document.get("cutoff_capture_complete") is True
                else "NO_WATCHLIST"
            ),
            "promotion_eligibility": document.get("promotion_eligibility"),
        },
        "candidates": projected_candidates,
        "execution_authority": {
            "individual_stock_paper_orders": execution.get(
                "individual_stock_paper_orders"
            ),
            "live_money": execution.get("live_money"),
            "broker_clients": execution.get("broker_clients_created"),
            "order_intents": execution.get("order_intents_created"),
            "client_order_ids": execution.get("client_order_ids_created"),
            "submissions": execution.get("orders_submitted"),
            "cancellations": execution.get("orders_canceled"),
            "replacements": execution.get("orders_replaced"),
            "position_mutations": execution.get("position_mutations"),
        },
    }


def _exact_session_date(value: object, name: str) -> date:
    if not isinstance(value, str):
        raise DynamicWatchlistError(f"{name} is invalid")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise DynamicWatchlistError(f"{name} is invalid") from exc
    if parsed.isoformat() != value:
        raise DynamicWatchlistError(f"{name} is noncanonical")
    return parsed


def _capture_attempt_projection(
    value: Mapping[str, object],
) -> dict[str, object]:
    """Project only the validated, non-secret capture-attempt receipt fields."""

    session_date = _exact_session_date(
        value.get("session_date"), "capture attempt session"
    )
    status = value.get("status")
    stage = value.get("stage")
    failure_code = value.get("failure_code")
    source_revision = value.get("source_revision")
    receipt_sha256 = value.get("content_sha256")
    artifact_sha256 = value.get("capture_artifact_sha256")
    if (
        value.get("schema_version") != CAPTURE_ATTEMPT_SCHEMA
        or status not in _CAPTURE_ATTEMPT_STATUSES
        or stage not in CAPTURE_STAGES
        or value.get("authority") != "SHADOW_ONLY"
        or value.get("edge_claim") != "NO_EDGE_CLAIM"
        or value.get("credential_values_included") is not False
        or (
            value.get("raw_provider_payloads_included") is not None
            and value.get("raw_provider_payloads_included") is not False
        )
        or (
            failure_code is not None
            and (
                not isinstance(failure_code, str)
                or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", failure_code) is None
            )
        )
        or (
            source_revision != "UNKNOWN"
            and (
                not isinstance(source_revision, str)
                or _REVISION_RE.fullmatch(source_revision) is None
            )
        )
        or (
            receipt_sha256 is not None
            and (
                not isinstance(receipt_sha256, str)
                or _SHA256_RE.fullmatch(receipt_sha256) is None
            )
        )
        or (
            artifact_sha256 is not None
            and (
                not isinstance(artifact_sha256, str)
                or _SHA256_RE.fullmatch(artifact_sha256) is None
            )
        )
    ):
        raise DynamicWatchlistError("capture attempt projection is invalid")
    return {
        "schema_version": CAPTURE_ATTEMPT_SCHEMA,
        "session_date": session_date.isoformat(),
        "status": status,
        "stage": stage,
        "failure_code": failure_code,
        "observed_at_utc": value.get("observed_at_utc"),
        "source_revision": source_revision,
        "receipt_sha256": receipt_sha256,
        "capture_artifact_sha256": artifact_sha256,
        "reused_terminal_failure": status == "REUSED_TERMINAL_FAILURE",
        "verified_non_session_skip": status == "HOLIDAY_SKIPPED",
        "authority": "SHADOW_ONLY",
        "edge_claim": "NO_EDGE_CLAIM",
    }


def _scanner_worker_projection(value: Mapping[str, object]) -> dict[str, object]:
    """Project one verified scanner supervisor receipt or explicit absence."""

    expected_keys = {
        "schema_version",
        "phase",
        "session_date",
        "status",
        "reason_code",
        "observed_at_utc",
        "receipt_sha256",
    }
    status = value.get("status")
    reason_code = value.get("reason_code")
    observed_at = value.get("observed_at_utc")
    receipt_sha256 = value.get("receipt_sha256")
    session_date = _exact_session_date(
        value.get("session_date"), "scanner worker session"
    )
    missing = status == "NOT_REPORTED"
    if (
        set(value) != expected_keys
        or value.get("schema_version") != SCANNER_WORKER_SCHEMA
        or value.get("phase") != "scanner"
        or (not missing and status not in SCANNER_WORKER_STATUSES)
        or (
            not missing
            and (
                not isinstance(reason_code, str)
                or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", reason_code) is None
                or not isinstance(observed_at, str)
                or not isinstance(receipt_sha256, str)
                or _SHA256_RE.fullmatch(receipt_sha256) is None
            )
        )
        or (
            missing
            and any(
                item is not None
                for item in (reason_code, observed_at, receipt_sha256)
            )
        )
    ):
        raise DynamicWatchlistError("scanner worker projection is invalid")
    return {
        "schema_version": SCANNER_WORKER_SCHEMA,
        "phase": "scanner",
        "session_date": session_date.isoformat(),
        "status": status,
        "reason_code": reason_code,
        "observed_at_utc": observed_at,
        "receipt_sha256": receipt_sha256,
    }


def _attempt_only_watchlist_projection(
    attempt: Mapping[str, object],
    scanner_worker: Mapping[str, object],
) -> Mapping[str, object]:
    """Show a current attempt even when no frozen capture artifact exists."""

    projected_attempt = _capture_attempt_projection(attempt)
    projected_scanner = _scanner_worker_projection(scanner_worker)
    failure_code = projected_attempt["failure_code"]
    reason_codes = [failure_code] if isinstance(failure_code, str) else []
    scanner_reason = projected_scanner["reason_code"]
    if isinstance(scanner_reason, str) and scanner_reason not in reason_codes:
        reason_codes.append(scanner_reason)
    status = (
        projected_attempt["status"]
        if projected_attempt["status"] != "NOT_ATTEMPTED"
        else projected_scanner["status"]
    )
    projection = dict(_invalid_watchlist_projection())
    projection.update(
        {
            "status": status,
            "artifact_sha256": projected_attempt["capture_artifact_sha256"],
            "provider_scan_reason_codes": reason_codes,
            "evidence_classification": "CAPTURE_ATTEMPT_RECEIPT_ONLY",
            "capture_architecture": (
                "FROZEN_30_COHORT_REST_TO_WEBSOCKET_CUTOFF_CAPTURE"
            ),
            "denominator_source": "CAPTURE_ATTEMPT_RECEIPT_ONLY",
            "session_date": projected_attempt["session_date"],
            "capture_attempt": projected_attempt,
            "scanner_worker": projected_scanner,
        }
    )
    projection["entitlement"] = {
        "market_data_plan": "UNKNOWN",
        "real_time_equity_feed": "IEX",
        "scanner_data_status": status,
        "promotion_eligibility": "INELIGIBLE_ATTEMPT_ONLY",
    }
    return projection


def _with_capture_attempt(
    projection: Mapping[str, object],
    attempt: Mapping[str, object],
    scanner_worker: Mapping[str, object],
) -> Mapping[str, object]:
    selected = dict(projection)
    projected_attempt = _capture_attempt_projection(attempt)
    projected_scanner = _scanner_worker_projection(scanner_worker)
    selected["capture_attempt"] = projected_attempt
    selected["scanner_worker"] = projected_scanner
    raw_entitlement = selected.get("entitlement")
    entitlement = (
        dict(raw_entitlement) if isinstance(raw_entitlement, Mapping) else {}
    )
    display_status = None
    if projected_scanner["status"] != "NOT_REPORTED":
        display_status = projected_scanner["status"]
    elif projected_attempt["status"] != "NOT_ATTEMPTED":
        display_status = projected_attempt["status"]
    if display_status is not None:
        entitlement["scanner_data_status"] = display_status
    selected["entitlement"] = entitlement
    raw_reasons = selected.get("provider_scan_reason_codes")
    reasons = (
        [str(reason) for reason in raw_reasons]
        if isinstance(raw_reasons, Sequence)
        and not isinstance(raw_reasons, (str, bytes, bytearray))
        else []
    )
    for reason in (
        projected_attempt["failure_code"],
        projected_scanner["reason_code"],
    ):
        if isinstance(reason, str) and reason not in reasons:
            reasons.append(reason)
    selected["provider_scan_reason_codes"] = reasons
    return selected


def _provider_rejection_counts(audit: Mapping[str, object]) -> dict[str, int]:
    denominator = audit.get("full_denominator")
    if not isinstance(denominator, Mapping):
        raise DynamicWatchlistError("provider denominator is invalid")
    combined: Counter[str] = Counter()
    for field in (
        "scanner_rejection_counts_by_reason",
        "watchlist_rejection_counts_by_reason",
    ):
        values = denominator.get(field)
        if not isinstance(values, Mapping):
            raise DynamicWatchlistError("provider rejection counts are invalid")
        for reason, count in values.items():
            if (
                not isinstance(reason, str)
                or isinstance(count, bool)
                or not isinstance(count, int)
                or count < 0
            ):
                raise DynamicWatchlistError("provider rejection count is invalid")
            combined[reason] += count
    return dict(sorted(combined.items()))


def _blocked_provider_projection(
    audit: Mapping[str, object], *, artifact_sha256: str
) -> Mapping[str, object]:
    if audit.get("status") != "BLOCKED":
        raise DynamicWatchlistError("provider status is invalid")
    entitlement = audit.get("entitlement")
    denominator = audit.get("full_denominator")
    execution = audit.get("execution_authority")
    reasons = audit.get("reason_codes")
    if (
        not isinstance(entitlement, Mapping)
        or not isinstance(denominator, Mapping)
        or not isinstance(execution, Mapping)
        or not isinstance(reasons, Sequence)
        or isinstance(reasons, (str, bytes, bytearray))
        or not all(isinstance(reason, str) for reason in reasons)
    ):
        raise DynamicWatchlistError("blocked provider evidence is invalid")
    return {
        "status": "BLOCKED",
        "authority": "SHADOW_ONLY",
        "edge_claim": "NO_EDGE_CLAIM",
        "feed": entitlement.get("real_time_equity_feed"),
        "artifact_sha256": None,
        "provider_scan_artifact_sha256": artifact_sha256,
        "provider_scan_reason_codes": list(reasons),
        "evidence_classification": audit.get("evidence_classification"),
        "capture_architecture": audit.get("capture_architecture"),
        "cutoff_capture_complete": audit.get("cutoff_capture_complete"),
        "denominator_source": "PROVIDER_SCAN_FULL_ACTIVE_ASSET_DENOMINATOR",
        "session_date": audit.get("session_date"),
        "premarket_observation_start_utc": None,
        "watchlist_cutoff_utc": audit.get("watchlist_cutoff_utc"),
        "watchlist_valid_from_utc": None,
        "watchlist_expires_at_utc": None,
        "base_universe_count": denominator.get("base_universe_count"),
        "observation_count": denominator.get("observation_count"),
        "eligible_count": None,
        "final_watchlist_count": None,
        "retained_eligible_count": None,
        "final_top_five_symbols": [],
        "rejection_counts_by_reason": _provider_rejection_counts(audit),
        "entitlement": dict(entitlement),
        "candidates": [],
        "execution_authority": {
            "individual_stock_paper_orders": execution.get(
                "individual_stock_paper_orders"
            ),
            "live_money": execution.get("live_money"),
            "broker_clients": execution.get("broker_clients_created"),
            "order_intents": execution.get("order_intents_created"),
            "client_order_ids": execution.get("client_order_ids_created"),
            "submissions": execution.get("orders_submitted"),
            "cancellations": execution.get("orders_canceled"),
            "replacements": execution.get("orders_replaced"),
            "position_mutations": execution.get("position_mutations"),
        },
    }


def _watchlist_candidate_projection(value: object) -> dict[str, object] | None:
    if not isinstance(value, Mapping) or value.get("selected") is not True:
        return None
    rank = value.get("rank")
    if isinstance(rank, bool) or not isinstance(rank, int) or not 1 <= rank <= 5:
        raise DynamicWatchlistError("selected watchlist rank is invalid")
    catalyst = value.get("catalyst")
    if catalyst is not None and not isinstance(catalyst, Mapping):
        raise DynamicWatchlistError("selected watchlist catalyst is invalid")
    catalyst_source = catalyst if isinstance(catalyst, Mapping) else {}
    reasons = value.get("rejection_reasons", ())
    if not isinstance(reasons, Sequence) or isinstance(
        reasons, (str, bytes, bytearray)
    ):
        raise DynamicWatchlistError("selected watchlist reasons are invalid")
    return {
        "symbol": value.get("symbol"),
        "rank": rank,
        "feed": value.get("feed"),
        "price": value.get("premarket_reference_price"),
        "prior_official_close": value.get("prior_official_close"),
        "premarket_reference_price": value.get("premarket_reference_price"),
        "premarket_gap_pct": value.get("premarket_gap_pct"),
        "premarket_share_volume": value.get("premarket_share_volume"),
        "premarket_dollar_volume": value.get("premarket_dollar_volume"),
        "same_time_premarket_rvol_20": value.get(
            "same_time_premarket_rvol_20"
        ),
        "atr_pct_20": value.get("atr_pct_20"),
        "spread_bps_at_cutoff": value.get("spread_bps_at_cutoff"),
        "catalyst": {
            "event_type": catalyst_source.get("event_type"),
            "materiality": catalyst_source.get("materiality"),
            "source_tier": catalyst_source.get("source_tier"),
            "first_available_at_utc": catalyst_source.get(
                "first_available_at_utc"
            ),
            "headline_hash": catalyst_source.get("headline_hash"),
            "contradiction_status": catalyst_source.get(
                "contradiction_status"
            ),
            "manipulation_risk": catalyst_source.get("manipulation_risk"),
        },
        "sector": value.get("sector"),
        "concentration_cluster": value.get("concentration_cluster"),
        "shadow_outcome": value.get("shadow_outcome"),
        "no_trade_reason": value.get("no_trade_reason"),
        "rejection_reasons": [str(reason) for reason in reasons],
    }


def _premarket_watchlist_projection(
    state_root: Path,
    *,
    current_session_date: date | None = None,
) -> Mapping[str, object] | None:
    """Return the newest verified watchlist/provider-scan shadow evidence."""

    selected_session_date = current_session_date or datetime.now(UTC).astimezone(
        _NEW_YORK
    ).date()

    watchlist_pointer = (
        state_root / "research" / "dynamic_watchlists" / "latest.json"
    )
    provider_pointer = (
        state_root / "research" / "dynamic_provider_scans" / "latest.json"
    )
    cohort_pointer = (
        state_root / "research" / "dynamic_cohort_captures" / "latest.json"
    )

    def pointer_is_present(path: Path) -> bool:
        try:
            path.lstat()
        except FileNotFoundError:
            return False
        except OSError as exc:
            raise DynamicWatchlistError("latest evidence pointer is invalid") from exc
        if _path_has_link_component(path) or not path.is_file():
            raise DynamicWatchlistError("latest evidence pointer is invalid")
        return True

    try:
        current_attempt = load_capture_attempt_status(
            state_root, selected_session_date
        )
        current_attempt_status = current_attempt.get("status")
        if current_attempt_status not in _CAPTURE_ATTEMPT_STATUSES:
            raise DynamicWatchlistError("capture attempt status is invalid")
        current_scanner = load_scanner_worker_status(
            state_root, selected_session_date
        )
        current_scanner_status = current_scanner.get("status")
        if (
            current_scanner_status != "NOT_REPORTED"
            and current_scanner_status not in SCANNER_WORKER_STATUSES
        ):
            raise DynamicWatchlistError("scanner worker status is invalid")
        has_watchlist = pointer_is_present(watchlist_pointer)
        has_provider = pointer_is_present(provider_pointer)
        has_cohort = pointer_is_present(cohort_pointer)
        if not has_watchlist and not has_provider and not has_cohort:
            return (
                None
                if current_attempt_status == "NOT_ATTEMPTED"
                and current_scanner_status == "NOT_REPORTED"
                else _attempt_only_watchlist_projection(
                    current_attempt, current_scanner
                )
            )
        document = load_latest_watchlist(state_root) if has_watchlist else None
        provider = (
            load_latest_provider_scan_audit(state_root) if has_provider else None
        )
        cohort = (
            load_latest_cohort_capture(state_root) if has_cohort else None
        )
        provider_audit = None if provider is None else provider.audit
        cohort_document = None if cohort is None else cohort.document
        if (
            document is None
            and provider_audit is None
            and cohort_document is None
        ):
            return None

        watchlist_date = (
            None
            if document is None
            else _exact_session_date(
                document.get("session_date"), "latest watchlist session"
            )
        )
        provider_date = (
            None
            if provider_audit is None
            else _exact_session_date(
                provider_audit.get("session_date"), "latest provider session"
            )
        )
        cohort_date = (
            None
            if cohort_document is None
            else _exact_session_date(
                cohort_document.get("session_date"), "latest cohort session"
            )
        )
        evidence_dates = tuple(
            item
            for item in (watchlist_date, provider_date, cohort_date)
            if item is not None
        )
        if (
            (
                current_attempt_status != "NOT_ATTEMPTED"
                or current_scanner_status != "NOT_REPORTED"
            )
            and (
                not evidence_dates
                or selected_session_date > max(evidence_dates)
            )
        ):
            return _attempt_only_watchlist_projection(
                current_attempt, current_scanner
            )
        # Evidence is ordered first by session and then by completeness:
        # full V10 watchlist, fixed 30-symbol cohort capture, blocked provider
        # audit.  A same-session provider failure must not hide a valid cohort.
        cohort_is_current = cohort_date is not None and (
            watchlist_date is None or cohort_date > watchlist_date
        ) and (
            provider_date is None
            or cohort_date > provider_date
            or (
                cohort_date == provider_date
                and provider_audit is not None
                and provider_audit.get("status") == "BLOCKED"
            )
        )
        if cohort_is_current and cohort_document is not None and cohort is not None:
            if cohort_date is None:
                raise DynamicWatchlistError("cohort capture date is unavailable")
            cohort_attempt = (
                current_attempt
                if cohort_date == selected_session_date
                else load_capture_attempt_status(state_root, cohort_date)
            )
            cohort_scanner = (
                current_scanner
                if cohort_date == selected_session_date
                else load_scanner_worker_status(state_root, cohort_date)
            )
            return _with_capture_attempt(_cohort_capture_projection(
                cohort_document,
                artifact_sha256=cohort.artifact_sha256,
            ), cohort_attempt, cohort_scanner)
        provider_is_current = provider_date is not None and (
            watchlist_date is None or provider_date >= watchlist_date
        )
        if provider_is_current and provider_audit is not None:
            provider_status = provider_audit.get("status")
            if provider_status == "BLOCKED":
                if document is None or watchlist_date != provider_date:
                    if provider is None or provider_date is None:
                        raise DynamicWatchlistError(
                            "provider scan artifact is unavailable"
                        )
                    provider_attempt = (
                        current_attempt
                        if provider_date == selected_session_date
                        else load_capture_attempt_status(state_root, provider_date)
                    )
                    provider_scanner = (
                        current_scanner
                        if provider_date == selected_session_date
                        else load_scanner_worker_status(state_root, provider_date)
                    )
                    return _with_capture_attempt(
                        _blocked_provider_projection(
                            provider_audit,
                            artifact_sha256=provider.artifact_sha256,
                        ),
                        provider_attempt,
                        provider_scanner,
                    )
            elif provider_status != "COMPLETED":
                raise DynamicWatchlistError("latest provider status is invalid")
            else:
                if document is None or watchlist_date != provider_date:
                    raise DynamicWatchlistError(
                        "completed provider scan has no paired watchlist"
                    )
                if provider_audit.get("watchlist_artifact_sha256") != document.get(
                    "artifact_sha256"
                ):
                    raise DynamicWatchlistError(
                        "provider scan and watchlist hashes do not match"
                    )

        if document is None:
            raise DynamicWatchlistError("latest watchlist is unavailable")
        if document.get("schema_version") != "dynamic-catalyst-watchlist-v1":
            raise DynamicWatchlistError("latest watchlist schema is invalid")
        entitlement = document.get("entitlement")
        candidates = document.get("candidates")
        symbols = document.get("final_top_five_symbols")
        rejection_counts = document.get("rejection_counts_by_reason")
        if not isinstance(entitlement, Mapping):
            raise DynamicWatchlistError("latest watchlist entitlement is invalid")
        if not isinstance(candidates, Sequence) or isinstance(
            candidates, (str, bytes, bytearray)
        ):
            raise DynamicWatchlistError("latest watchlist candidates are invalid")
        if not isinstance(symbols, Sequence) or isinstance(
            symbols, (str, bytes, bytearray)
        ):
            raise DynamicWatchlistError("latest watchlist symbols are invalid")
        if not isinstance(rejection_counts, Mapping):
            raise DynamicWatchlistError("latest watchlist rejections are invalid")
        projected_candidates = [
            projected
            for candidate in candidates
            if (projected := _watchlist_candidate_projection(candidate)) is not None
        ]
        projected_candidates.sort(
            key=lambda item: (
                item["rank"] if isinstance(item["rank"], int) else 999999
            )
        )
        if len(projected_candidates) > 5:
            raise DynamicWatchlistError("latest watchlist exceeds five symbols")
        final_count = document.get("final_watchlist_count")
        eligible_count = document.get("eligible_count")
        retained_count = (
            eligible_count - final_count
            if isinstance(eligible_count, int)
            and not isinstance(eligible_count, bool)
            and isinstance(final_count, int)
            and not isinstance(final_count, bool)
            and eligible_count >= final_count
            else None
        )
        raw_execution_authority = document.get("execution_authority")
        execution_authority = (
            raw_execution_authority
            if isinstance(raw_execution_authority, Mapping)
            else {}
        )
        projection = {
            "status": document.get("status"),
            "authority": document.get("authority"),
            "edge_claim": document.get("edge_claim"),
            "feed": entitlement.get("real_time_equity_feed"),
            "artifact_sha256": document.get("artifact_sha256"),
            "provider_scan_artifact_sha256": None,
            "provider_scan_reason_codes": [],
            "evidence_classification": "WATCHLIST_INPUT_ONLY",
            "capture_architecture": "NOT_RECORDED_IN_WATCHLIST",
            "cutoff_capture_complete": None,
            "denominator_source": "WATCHLIST_OBSERVATIONS_ONLY",
            "session_date": document.get("session_date"),
            "premarket_observation_start_utc": document.get(
                "premarket_observation_start_utc"
            ),
            "watchlist_cutoff_utc": document.get("watchlist_cutoff_utc"),
            "watchlist_valid_from_utc": document.get(
                "watchlist_valid_from_utc"
            ),
            "watchlist_expires_at_utc": document.get(
                "watchlist_expires_at_utc"
            ),
            "base_universe_count": document.get("base_universe_count"),
            "observation_count": document.get("base_universe_count"),
            "eligible_count": eligible_count,
            "final_watchlist_count": final_count,
            "retained_eligible_count": retained_count,
            "final_top_five_symbols": [str(symbol) for symbol in symbols],
            "rejection_counts_by_reason": {
                str(reason): count for reason, count in rejection_counts.items()
            },
            "entitlement": {
                "market_data_plan": entitlement.get("market_data_plan"),
                "real_time_equity_feed": entitlement.get(
                    "real_time_equity_feed"
                ),
                "websocket_symbol_limit": entitlement.get(
                    "websocket_symbol_limit"
                ),
                "screener_access": entitlement.get("screener_access"),
                "news_access": entitlement.get("news_access"),
                "historical_limitations": entitlement.get(
                    "historical_limitations"
                ),
                "observed_at_utc": entitlement.get("observed_at_utc"),
                "scanner_data_status": entitlement.get("scanner_data_status"),
                "promotion_eligibility": entitlement.get(
                    "promotion_eligibility"
                ),
            },
            "candidates": projected_candidates,
            "execution_authority": {
                key: execution_authority.get(key)
                for key in (
                    "individual_stock_paper_orders",
                    "gap_down_execution",
                    "live_money",
                    "broker_clients",
                    "order_intents",
                    "client_order_ids",
                    "submissions",
                    "cancellations",
                    "replacements",
                    "position_mutations",
                )
                if isinstance(document.get("execution_authority"), Mapping)
            },
        }
        if (
            provider_is_current
            and provider_audit is not None
            and provider_audit.get("status") == "COMPLETED"
        ):
            if provider is None:
                raise DynamicWatchlistError(
                    "provider scan artifact is unavailable"
                )
            denominator = provider_audit.get("full_denominator")
            reasons = provider_audit.get("reason_codes")
            if (
                not isinstance(denominator, Mapping)
                or not isinstance(reasons, Sequence)
                or isinstance(reasons, (str, bytes, bytearray))
                or not all(isinstance(reason, str) for reason in reasons)
            ):
                raise DynamicWatchlistError("provider scan projection is invalid")
            projection.update(
                {
                    "provider_scan_artifact_sha256": provider.artifact_sha256,
                    "provider_scan_reason_codes": list(reasons),
                    "evidence_classification": provider_audit.get(
                        "evidence_classification"
                    ),
                    "capture_architecture": provider_audit.get(
                        "capture_architecture"
                    ),
                    "cutoff_capture_complete": provider_audit.get(
                        "cutoff_capture_complete"
                    ),
                    "denominator_source": (
                        "PROVIDER_SCAN_FULL_ACTIVE_ASSET_DENOMINATOR"
                    ),
                    "base_universe_count": denominator.get(
                        "base_universe_count"
                    ),
                    "observation_count": denominator.get("observation_count"),
                    "rejection_counts_by_reason": _provider_rejection_counts(
                        provider_audit
                    ),
                }
            )
        if watchlist_date is None:
            raise DynamicWatchlistError("watchlist date is unavailable")
        watchlist_attempt = (
            current_attempt
            if watchlist_date == selected_session_date
            else load_capture_attempt_status(state_root, watchlist_date)
        )
        watchlist_scanner = (
            current_scanner
            if watchlist_date == selected_session_date
            else load_scanner_worker_status(state_root, watchlist_date)
        )
        return _with_capture_attempt(
            projection,
            watchlist_attempt,
            watchlist_scanner,
        )
    except (
        DynamicCohortCaptureError,
        DynamicProviderScanError,
        DynamicWatchlistError,
        OSError,
        TypeError,
        ValueError,
    ):
        return _invalid_watchlist_projection()


def _hybrid_market_projection(state_root: Path) -> Mapping[str, object] | None:
    """Project verified local stream health into the dashboard schema."""

    health_path = state_root / "session_market_data" / "latest_health.json"
    try:
        health_path.lstat()
    except FileNotFoundError:
        return None
    except OSError:
        pass
    try:
        health = load_verified_hybrid_health(health_path)
    except ProductionSessionMarketDataError:
        return {
            "mode": HYBRID_MODE,
            "feed": "IEX",
            "feed_status": "HEALTH_EVIDENCE_INVALID",
            "session": "UNKNOWN",
            "stream_status": "UNKNOWN",
            "decision_authority": "UNKNOWN",
            "quote_authority": "FIXED_ORIGIN_IEX_REST",
            "connection_evidence_level": "UNKNOWN",
            "startup_bound": False,
            "degraded_reason": "HEALTH_EVIDENCE_INVALID",
            "data_freshness": {
                "status": "UNKNOWN",
                "age_seconds": None,
                "observed_at_utc": None,
            },
        }

    received = tuple(
        item.bar_last_received_at_utc
        for item in health.per_symbol_freshness
        if isinstance(item.bar_last_received_at_utc, datetime)
    )
    freshest = max(received) if received else None
    age_seconds = (
        None
        if freshest is None
        else max(0.0, (health.observed_at_utc - freshest).total_seconds())
    )
    return {
        "mode": health.mode,
        "feed": "IEX",
        "feed_status": (
            "STREAM_ASSISTED"
            if health.stream_ready
            else "REST_AUTHORITATIVE_FALLBACK"
        ),
        "session": (
            "UNBOUND" if health.session_date is None else health.session_date.isoformat()
        ),
        "stream_status": health.stream_status,
        "decision_authority": health.decision_authority,
        "quote_authority": health.quote_authority,
        "connection_evidence_level": health.connection_evidence_level,
        "startup_bound": health.startup_bound,
        "degraded_reason": health.degraded_reason,
        "data_freshness": {
            "status": (
                "STREAM_FRESH"
                if health.stream_ready
                else "REST_AUTHORITATIVE_FALLBACK"
            ),
            "age_seconds": age_seconds,
            "observed_at_utc": health.observed_at_utc.isoformat(),
        },
    }


def _evaluation_projection(state_root: Path) -> Mapping[str, object] | None:
    """Return only independently verified, execution-free evaluation status."""

    latest = state_root / "research" / "evaluations" / "latest.json"
    try:
        latest.lstat()
    except FileNotFoundError:
        return None
    except OSError:
        return _invalid_evaluation_projection()
    try:
        evaluation = load_latest_evaluation(state_root)
    except EvaluationRunnerError:
        return _invalid_evaluation_projection()
    return {
        "status": "AVAILABLE",
        "gate_result": evaluation.gate_result,
        "edge_claim": "NO_EDGE_CLAIM",
        "adaptive_model_authority": "SHADOW_ONLY",
        "automatic_promotion": False,
        "artifact_sha256": evaluation.artifact_sha256,
        "bundle_sha256": evaluation.bundle_sha256,
        "input_manifest_sha256": evaluation.input_manifest_sha256,
        "evaluator_implementation_sha256": (
            evaluation.evaluator_implementation_sha256
        ),
    }


def build_live_state(state_root: Path) -> DashboardState:
    """Build a last-known-good dashboard view backed by local runtime files."""

    selected_root = _absolute_without_resolution(state_root)
    if _path_has_link_component(selected_root):
        invalid = {
            "status": "EVIDENCE_INVALID",
            "reason_code": "STATE_ROOT_LINK_FORBIDDEN",
            "brain": _invalid_brain_projection(),
            "evaluation": dict(_invalid_evaluation_projection()),
            "premarket_watchlist": dict(_invalid_watchlist_projection()),
        }
        return DashboardState(snapshot=invalid, snapshot_loader=lambda: invalid)
    root = canonical_path(selected_root)

    def load() -> dict[str, object]:
        payload = _status_payload(root)
        payload["advancement_evidence"] = load_advancement_evidence(root)
        payload["autonomy_progression"] = load_autonomy_progression(root)
        payload["brain"] = _brain_projection(root)
        market = _hybrid_market_projection(root)
        if market is not None:
            payload["market"] = dict(market)
        evaluation = _evaluation_projection(root)
        if evaluation is not None:
            payload["evaluation"] = dict(evaluation)
        watchlist = _premarket_watchlist_projection(root)
        if watchlist is not None:
            payload["premarket_watchlist"] = dict(watchlist)
        session_resilience = load_session_resilience_status(root)
        if session_resilience:
            payload["session_resilience"] = dict(session_resilience)
        return payload

    return DashboardState(snapshot=load(), snapshot_loader=load)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="serve the live local dashboard")
    parser.add_argument("--state-root", type=Path, default=Path("runtime"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--snapshot-only", action="store_true", help=argparse.SUPPRESS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    state = build_live_state(args.state_root)
    if args.snapshot_only:
        print(json.dumps(state.sanitized(), sort_keys=True, separators=(",", ":")))
        return 0

    server, _, _ = build_server(
        state,
        host=args.host,
        port=args.port,
        allow_controls=False,
        approvals=DraftApprovalBackend(
            Path(__file__).resolve().parents[1],
            args.state_root,
        ),
    )
    host, port = server.server_address[:2]
    print(
        json.dumps(
            {
                "status": "SERVING_LIVE_DRAFT_QUEUE_READ_ONLY",
                "health_protocol": "AAB4_DASHBOARD_HEALTH_V1",
                "url": f"http://{host}:{port}/",
                "loopback_only": True,
                "order_entry": False,
                "controls_enabled": False,
                "draft_approval": "DISPLAY_ONLY_OPERATOR_TERMINAL_REQUIRED",
                "refresh_source": "LOCAL_RUNTIME_ARTIFACTS",
            },
            sort_keys=True,
            separators=(",", ":"),
        ),
        flush=True,
    )
    try:
        server.serve_forever(poll_interval=0.25)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":  # pragma: no cover - exercised through main
    raise SystemExit(main())
