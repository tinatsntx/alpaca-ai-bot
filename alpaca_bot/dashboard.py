"""Loopback-only operator dashboard.

The dashboard turns sanitized runtime and research artifacts into a compact
operator view.  It deliberately has no order-entry route.  The existing local
kill-switch endpoint remains opt-in for callers that explicitly enable it.
Draft-approval controls are likewise opt-in; the installed runtime keeps them
disabled so it cannot acquire source or Git authority.
"""

from __future__ import annotations

import hashlib
import html
import json
import os
import secrets
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore, RLock
from typing import Any, Callable, Iterable, Mapping, Sequence
from urllib.parse import parse_qs, quote, unquote, urlsplit

from .draft_approvals import (
    ApprovalJob,
    DraftApprovalBackend,
    DraftApprovalError,
    QueueEntry,
)


_DASHBOARD_HEALTH_PROTOCOL = "AAB4_DASHBOARD_HEALTH_V1"
_APPROVAL_BODY_READ_TIMEOUT_SECONDS = 2.0
_MAX_DRAFT_EXPORT_BYTES = 512 * 1024
_MAX_DRAFT_QUEUE_BYTES = 256 * 1024
_MAX_DRAFT_QUEUE_ITEMS = 128
_DRAFT_SELECTOR_LENGTH = 64
_DASHBOARD_REQUEST_THREAD_LIMIT = 8
_WINDOWS_SOL_SOCKET = 0xFFFF
_WINDOWS_SO_EXCLUSIVEADDRUSE = -5


class _ExclusiveThreadingHTTPServer(ThreadingHTTPServer):
    """Prevent multiple dashboard processes from sharing one Windows port."""

    allow_reuse_address = False
    allow_reuse_port = False
    daemon_threads = True
    request_thread_limit = _DASHBOARD_REQUEST_THREAD_LIMIT

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._request_slots = BoundedSemaphore(self.request_thread_limit)
        super().__init__(*args, **kwargs)

    def process_request(self, request: Any, client_address: Any) -> None:
        """Keep slow or bursty dashboard clients from consuming the worker.

        The dashboard is an operator convenience, so a bounded, fail-closed
        request pool is preferable to allowing unbounded request threads.  A
        client that arrives while all slots are occupied receives a minimal
        response directly on the accepted socket and is disconnected.
        """

        if not self._request_slots.acquire(blocking=False):
            try:
                request.sendall(  # type: ignore[attr-defined]
                    b"HTTP/1.1 503 Service Unavailable\r\n"
                    b"Content-Length: 0\r\n"
                    b"Connection: close\r\n"
                    b"\r\n"
                )
            except OSError:
                pass
            finally:
                request.close()  # type: ignore[attr-defined]
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._request_slots.release()
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._request_slots.release()

    def server_bind(self) -> None:
        if os.name == "nt":
            self.socket.setsockopt(
                _WINDOWS_SOL_SOCKET,
                _WINDOWS_SO_EXCLUSIVEADDRUSE,
                1,
            )
        super().server_bind()


_SENSITIVE_PARTS = ("secret", "token", "credential", "api_key", "account_id")
_SAFE_DISCLOSURE_FLAGS = frozenset(
    {
        "credential_values_included",
        "credentials_read",
        "private_credentials_present",
        "secret_values_included",
    }
)
_UNKNOWN = "UNKNOWN"
_NOT_RUN = "NOT_RUN"
_NOT_ACTIVE = "NOT_ACTIVE"
_RESEARCH_METRIC_ALIASES: Mapping[str, tuple[str, ...]] = {
    "sessions": ("sessions", "session_count", "oos_sessions"),
    "closed_trades": ("closed_trades", "closed_trade_count", "round_trips"),
    "unclosed_trades": ("unclosed_trades", "unclosed_trade_count", "open_trades"),
    "net_pnl": ("net_pnl", "net_profit", "pnl"),
    "return_proxy": ("return_proxy", "net_return", "return"),
    "win_rate": ("win_rate", "winning_trade_rate"),
    "max_drawdown": ("max_drawdown", "max_drawdown_pct"),
    "fill_rate": ("fill_rate", "simulated_fill_rate"),
    "sentiment_delta": (
        "sentiment_delta",
        "incremental_delta",
        "incremental_return_delta",
        "pnl_delta",
    ),
    "sentiment_coverage": ("sentiment_coverage", "coverage", "coverage_rate"),
}

_SESSION_DISPLAY_REASONS = frozenset(
    {
        "INFRASTRUCTURE_RETRY_IN_PROGRESS",
        "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
        "ALL_SYMBOLS_EXHAUSTED_NO_TRADE",
        "NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF",
    }
)
_DANGEROUS_AUTONOMY_STATE_PARTS = (
    "SAFE_DISABLED",
    "TAMPERED",
    "MISMATCH",
    "FROZEN",
    "NO_NEW_ENTRIES",
    "RECONCILE",
    "OWNER_SCOPED_CANCEL_OR_EXIT",
)
_SESSION_FAILURE_RECEIPT_STATUSES = frozenset(
    {"BLOCKED_SAFE", "BLOCKED_SAFELY", "FAILED", "SAFE_DISABLED"}
)


def _controller_reason(value: object) -> str:
    """Return an allowlisted controller reason code, never diagnostic text."""

    if not isinstance(value, str):
        return _UNKNOWN
    reason = value.strip()
    if (
        not reason
        or len(reason) > 160
        or reason != reason.upper()
        or not all(character.isascii() and (character.isupper() or character.isdigit() or character == "_") for character in reason)
    ):
        return _UNKNOWN
    return reason


def _is_dangerous_autonomy_state(value: object) -> bool:
    state = _status(value, _UNKNOWN)
    return any(part in state for part in _DANGEROUS_AUTONOMY_STATE_PARTS)


def _safe_utc_timestamp(value: object) -> str | None:
    """Return a normalized UTC timestamp, never arbitrary receipt text."""

    if not isinstance(value, str) or len(value) > 64:
        return None
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc).isoformat()


def _phase_receipt_projection(
    value: object, *, expected_phase: str
) -> Mapping[str, str]:
    """Project one trusted phase receipt using a bounded display schema."""

    receipt = _mapping(value)
    if _status(receipt.get("phase"), _UNKNOWN) != expected_phase:
        return {}
    reason = _controller_reason(receipt.get("reason_code"))
    observed_at = _safe_utc_timestamp(receipt.get("observed_at_utc"))
    status = _controller_reason(receipt.get("status"))
    if reason == _UNKNOWN or observed_at is None or status == _UNKNOWN:
        return {}
    return {
        "status": status,
        "reason_code": reason,
        "observed_at_utc": observed_at,
    }


def _later_watchdog_projection(
    value: object, *, after_utc: str | None
) -> Mapping[str, str]:
    """Return only a valid Watchdog receipt that followed the session receipt."""

    session_at = _safe_utc_timestamp(after_utc)
    watchdog = _phase_receipt_projection(value, expected_phase="WATCHDOG")
    watchdog_at = _safe_utc_timestamp(watchdog.get("observed_at_utc"))
    if session_at is None or watchdog_at is None or watchdog_at <= session_at:
        return {}
    return watchdog


def load_session_resilience_status(state_root: Path) -> Mapping[str, object]:
    """Load only sanitized display fields from the latest verified session receipt."""

    root = Path(state_root) / "autonomy" / "session_evidence"
    inbox = root / "nightly_inbox"
    if not inbox.is_dir() or inbox.is_symlink():
        return {}
    latest: tuple[tuple[str, int], dict[str, object]] | None = None
    pointers = tuple(inbox.glob("*.json"))
    if len(pointers) > 4096:
        return {"status": "EVIDENCE_INVALID"}
    for pointer in pointers:
        try:
            if pointer.is_symlink() or not pointer.is_file():
                continue
            pointer_bytes = pointer.read_bytes()
            if len(pointer_bytes) > 4096:
                continue
            pointer_payload = json.loads(pointer_bytes)
            if not isinstance(pointer_payload, Mapping):
                continue
            digest = pointer_payload.get("session_receipt_sha256")
            if (
                not isinstance(digest, str)
                or len(digest) != 64
                or any(character not in "0123456789abcdef" for character in digest)
            ):
                continue
            receipt_path = root / "session_receipt" / digest[:2] / f"{digest}.json"
            if receipt_path.is_symlink() or not receipt_path.is_file():
                continue
            encoded = receipt_path.read_bytes()
            if len(encoded) > 131_072 or hashlib.sha256(encoded).hexdigest() != digest:
                continue
            document = json.loads(encoded)
            if not isinstance(document, Mapping) or document.get("kind") != "session_receipt":
                continue
            payload = document.get("payload")
            if not isinstance(payload, Mapping):
                continue
            recorded_at = payload.get("recorded_at_utc")
            reasons = payload.get("reason_codes")
            if not isinstance(recorded_at, str) or not isinstance(reasons, list):
                continue
            safe_reasons = tuple(
                reason
                for reason in reasons[:16]
                if isinstance(reason, str)
                and len(reason) <= 160
                and all(character.isalnum() or character == "_" for character in reason)
            )
            if not _SESSION_DISPLAY_REASONS.intersection(safe_reasons):
                continue
            remaining = payload.get("symbols_remaining")
            selected_symbol = payload.get("selected_symbol")
            safe = {
                "status": payload.get("status"),
                "reason_codes": safe_reasons,
                "recorded_at_utc": recorded_at,
                "selected_symbol": (
                    selected_symbol
                    if selected_symbol in {"SPY", "QQQ", "IWM", "DIA"}
                    else None
                ),
                "symbols_remaining": (
                    remaining
                    if isinstance(remaining, int)
                    and not isinstance(remaining, bool)
                    and 0 <= remaining <= 4
                    else None
                ),
            }
            state_rank = (
                3
                if {
                    "ALL_SYMBOLS_EXHAUSTED_NO_TRADE",
                    "NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF",
                }.intersection(safe_reasons)
                else 2
                if "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES" in safe_reasons
                else 1
            )
            ordering_key = (recorded_at, state_rank)
            if latest is None or ordering_key > latest[0]:
                latest = (ordering_key, safe)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
    return {} if latest is None else latest[1]


def _session_display(source: Mapping[str, object]) -> str:
    reasons_value = source.get("reason_codes")
    reasons = (
        tuple(item for item in reasons_value if isinstance(item, str))
        if isinstance(reasons_value, (list, tuple))
        else ()
    )
    if "INFRASTRUCTURE_RETRY_IN_PROGRESS" in reasons:
        return "BLOCKED — infrastructure retry in progress"
    if "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES" in reasons:
        expired = next(
            (reason.removeprefix("EXPIRED_SYMBOL_") for reason in reasons if reason.startswith("EXPIRED_SYMBOL_")),
            "Symbol",
        )
        remaining = source.get("symbols_remaining")
        count = remaining if isinstance(remaining, int) else "?"
        return f"SCANNING — {expired} opportunity expired, {count} symbols remaining"
    if "ALL_SYMBOLS_EXHAUSTED_NO_TRADE" in reasons:
        return "SESSION COMPLETE — all symbols exhausted"
    if "NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF" in reasons:
        return "SESSION COMPLETE — entry cutoff reached"
    return _NOT_RUN


def redact(value: object, key: str = "") -> object:
    lowered = key.lower()
    if lowered in _SAFE_DISCLOSURE_FLAGS and isinstance(value, bool):
        return value
    if any(part in lowered for part in _SENSITIVE_PARTS):
        if value in (None, ""):
            return value
        digest = hashlib.sha256(str(value).encode("utf-8")).hexdigest()[:10]
        return f"[REDACTED:{digest}]"
    if isinstance(value, Mapping):
        return {str(k): redact(v, str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(item) for item in value]
    return value


def _mapping(value: object) -> Mapping[str, object]:
    return value if isinstance(value, Mapping) else {}


def _items(value: object) -> Sequence[object]:
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return value
    return ()


def _first(*values: object, default: object = None) -> object:
    for value in values:
        if value is not None and value != "":
            return value
    return default


def _count(*values: object) -> int | None:
    value = _first(*values)
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value >= 0:
        return value
    return None


def _status(value: object, fallback: str = _UNKNOWN) -> str:
    if value is None or value == "":
        return fallback
    return str(value).strip().upper().replace(" ", "_")


def _lookup(
    sources: Sequence[Mapping[str, object]],
    names: Sequence[str],
    *,
    missing: object = _UNKNOWN,
    explicit_none: object = _UNKNOWN,
) -> object:
    """Return the first explicitly recorded value without fabricating evidence."""

    for source in sources:
        for name in names:
            if name not in source:
                continue
            value = source[name]
            return explicit_none if value is None or value == "" else value
    return missing


def _decimal_product(left: object, right: object) -> object:
    """Derive a display-only dollar limit from two persisted numeric facts."""

    if left in (None, "", _UNKNOWN, _NOT_ACTIVE) or right in (
        None,
        "",
        _UNKNOWN,
        _NOT_ACTIVE,
    ):
        return _UNKNOWN if _UNKNOWN in (left, right) else _NOT_ACTIVE
    if isinstance(left, bool) or isinstance(right, bool):
        return _UNKNOWN
    try:
        product = Decimal(str(left)) * Decimal(str(right))
    except (InvalidOperation, ValueError):
        return _UNKNOWN
    if not product.is_finite():
        return _UNKNOWN
    return format(product, "f")


def _normalize_champion(snapshot: Mapping[str, object]) -> dict[str, object]:
    models = _mapping(snapshot.get("models"))
    champion = _first(snapshot.get("champion"), models.get("champion"))
    if isinstance(champion, Mapping):
        return {
            "artifact_id": _first(champion.get("artifact_id"), champion.get("id"), default=_UNKNOWN),
            "lifecycle_state": _status(
                _first(champion.get("lifecycle_state"), champion.get("state")),
                _UNKNOWN,
            ),
            "reason_code": _first(champion.get("reason_code"), champion.get("reason")),
            "artifact_sha256": champion.get("artifact_sha256"),
            "updated_at_utc": champion.get("updated_at_utc"),
            "source": _first(snapshot.get("champion_source"), champion.get("source"), default=_UNKNOWN),
        }
    label = _first(champion, default="NO_TRADE")
    return {
        "artifact_id": label,
        "lifecycle_state": _status(label, "NO_TRADE"),
        "reason_code": None,
        "artifact_sha256": None,
        "updated_at_utc": None,
        "source": _first(snapshot.get("champion_source"), default=_UNKNOWN),
    }


def _normalize_challengers(snapshot: Mapping[str, object]) -> list[dict[str, object]]:
    models = _mapping(snapshot.get("models"))
    raw = _first(snapshot.get("challengers"), models.get("challengers"), default=[])
    challengers: list[dict[str, object]] = []
    for item in _items(raw):
        if isinstance(item, Mapping):
            challengers.append(
                {
                    "artifact_id": _first(item.get("artifact_id"), item.get("id"), default=_UNKNOWN),
                    "lifecycle_state": _status(
                        _first(item.get("lifecycle_state"), item.get("state")),
                        _UNKNOWN,
                    ),
                    "score": _first(
                        item.get("score"), item.get("utility"), item.get("oos_utility")
                    ),
                    "reason_code": _first(item.get("reason_code"), item.get("reason")),
                }
            )
        else:
            challengers.append(
                {
                    "artifact_id": str(item),
                    "lifecycle_state": _UNKNOWN,
                    "score": None,
                    "reason_code": None,
                }
            )
    return challengers


def _failed_gates(snapshot: Mapping[str, object]) -> list[str]:
    models = _mapping(snapshot.get("models"))
    promotion = _mapping(snapshot.get("promotion"))
    raw = _first(
        snapshot.get("gates"),
        snapshot.get("gate_failures"),
        models.get("gates"),
        promotion.get("gates"),
        default=[],
    )
    failed: list[str] = []
    for gate in _items(raw):
        if isinstance(gate, Mapping):
            if gate.get("passed") is True:
                continue
            label = _first(
                gate.get("reason_code"), gate.get("gate"), gate.get("name"), gate.get("status")
            )
            if label is not None:
                failed.append(str(label))
        elif gate not in (None, ""):
            failed.append(str(gate))
    return list(dict.fromkeys(failed))


def _metric_result(value: object, *, sessions: object = None) -> dict[str, object]:
    canonical: dict[str, object] = {name: None for name in _RESEARCH_METRIC_ALIASES}
    if sessions is not None:
        canonical["sessions"] = sessions
    if value is None:
        return {"status": _NOT_RUN, "metrics": canonical}
    if isinstance(value, Mapping):
        explicit_metrics = _mapping(value.get("metrics"))
        summary = _mapping(value.get("summary"))
        combined = {**summary, **explicit_metrics, **value}
        for name, aliases in _RESEARCH_METRIC_ALIASES.items():
            canonical[name] = _first(*(combined.get(alias) for alias in aliases))
        if canonical["sessions"] is None and sessions is not None:
            canonical["sessions"] = sessions
        extras = {
            str(key): item
            for key, item in combined.items()
            if key not in {"status", "result", "reason_codes", "metrics", "summary"}
            and not any(key in aliases for aliases in _RESEARCH_METRIC_ALIASES.values())
            and not isinstance(item, (Mapping, list, tuple))
        }
        return {
            "status": _status(_first(value.get("status"), value.get("result")), "AVAILABLE"),
            "metrics": {**canonical, **extras},
            "reason_codes": list(_items(value.get("reason_codes"))),
        }
    return {"status": _status(value, "AVAILABLE"), "metrics": canonical}


def _normalize_scenarios(
    research: Mapping[str, object],
    comparison: Mapping[str, object],
    price_value: object,
    sentiment_value: object,
) -> list[dict[str, object]]:
    raw_direct = _first(
        research.get("scenarios"), comparison.get("scenarios"), default={}
    )
    if _items(raw_direct):
        rows: list[dict[str, object]] = []
        for item in _items(raw_direct):
            row = _mapping(item)
            name = row.get("scenario")
            if name is None:
                continue
            rows.append(
                {
                    "scenario": str(name),
                    "price_only": _metric_result(
                        _first(
                            row.get("price_only"),
                            row.get("aggregate"),
                            row.get("baseline"),
                        )
                    ),
                    "sentiment_incremental": _metric_result(
                        _first(
                            row.get("sentiment_incremental"),
                            row.get("sentiment"),
                        )
                    ),
                }
            )
        return rows
    direct = _mapping(raw_direct)
    price_scenarios = _mapping(_mapping(price_value).get("scenarios"))
    sentiment_scenarios = _mapping(_mapping(sentiment_value).get("scenarios"))
    names = list(dict.fromkeys([*direct.keys(), *price_scenarios.keys(), *sentiment_scenarios.keys()]))
    rows: list[dict[str, object]] = []
    for name in names:
        combined = _mapping(direct.get(name))
        price = _first(
            combined.get("price_only"), combined.get("baseline"), price_scenarios.get(name)
        )
        sentiment = _first(
            combined.get("sentiment_incremental"),
            combined.get("sentiment"),
            sentiment_scenarios.get(name),
        )
        rows.append(
            {
                "scenario": str(name),
                "price_only": _metric_result(price),
                "sentiment_incremental": _metric_result(sentiment),
            }
        )
    return rows


def _normalize_research(snapshot: Mapping[str, object]) -> dict[str, object]:
    research = _mapping(snapshot.get("research"))
    evidence = _mapping(research.get("evidence"))
    runtime_report_available = bool(
        research.get("report_sha256")
        or research.get("result_sha256")
        or research.get("trial_id")
    )
    experiments = _mapping(
        _first(snapshot.get("experiments"), research.get("experiments"), default={})
    )
    comparison = _mapping(
        _first(
            snapshot.get("price_vs_sentiment"),
            research.get("price_vs_sentiment"),
            research.get("comparison"),
            default={},
        )
    )
    trial_rows = _items(experiments.get("trials"))
    total = _count(
        research.get("trial_count"),
        1 if runtime_report_available and research.get("trial_id") else None,
        experiments.get("trial_count"),
        len(trial_rows) if trial_rows else None,
    )
    failures = _count(
        research.get("failed_trial_count"), experiments.get("failed_trial_count")
    )
    status = _status(
        _first(
            research.get("status") if runtime_report_available else None,
            comparison.get("status"),
            research.get("status"),
            experiments.get("result"),
        ),
        _NOT_RUN,
    )
    raw_sessions = _first(
        research.get("session_count"),
        research.get("sessions"),
        evidence.get("observed_sessions"),
        len(_items(research.get("fixtures"))) or None,
        comparison.get("session_count"),
        comparison.get("sessions"),
    )
    sessions = len(raw_sessions) if _items(raw_sessions) else raw_sessions
    base_aggregate: object = None
    for scenario in _items(research.get("scenarios")):
        row = _mapping(scenario)
        if str(row.get("scenario", "")).lower() == "base":
            base_aggregate = row.get("aggregate")
            break
    price_value = _first(
        research.get("price_only"),
        base_aggregate,
        comparison.get("price_only_result"),
        comparison.get("price_only"),
    )
    sentiment_value = _first(
        research.get("sentiment_incremental"),
        comparison.get("sentiment_incremental_result"),
        comparison.get("sentiment"),
    )
    generic_scalars = {
        str(key): value
        for key, value in research.items()
        if isinstance(value, (str, int, float, bool)) or value is None
    }
    return {
        "status": status,
        "report_status": _status(
            _first(
                research.get("report_status"),
                research.get("status") if runtime_report_available else None,
                comparison.get("report_status"),
                status,
            ),
            _NOT_RUN,
        ),
        "report_sha256": _first(
            research.get("report_sha256"),
            research.get("result_sha256"),
            comparison.get("report_sha256"),
            comparison.get("result_sha256"),
        ),
        "sessions": sessions,
        "trial_count": total,
        "failed_trial_count": failures,
        "price_only": _metric_result(price_value, sessions=sessions),
        "sentiment_incremental": _metric_result(sentiment_value, sessions=sessions),
        "scenarios": _normalize_scenarios(
            research, comparison, price_value, sentiment_value
        ),
        "scalar_metrics": generic_scalars,
        "edge_claim": _first(
            evidence.get("edge_claim"),
            research.get("edge_claim"),
            comparison.get("edge_claim"),
            default=_UNKNOWN,
        ),
        "paper_fills_used_as_alpha_labels": _first(
            research.get("paper_fills_used_as_alpha_labels"),
            comparison.get("paper_fills_used_as_alpha_labels"),
            default=_UNKNOWN,
        ),
        "reason_codes": list(
            _items(
                _first(
                    evidence.get("reason_codes") if runtime_report_available else None,
                    research.get("reason_codes"),
                    comparison.get("reason_codes"),
                    default=[],
                )
            )
        ),
    }


def _normalize_evaluation(snapshot: Mapping[str, object]) -> dict[str, object]:
    evaluation = _mapping(snapshot.get("evaluation"))
    return {
        "status": _status(evaluation.get("status"), _NOT_RUN),
        "gate_result": _status(evaluation.get("gate_result"), _NOT_RUN),
        "edge_claim": _first(
            evaluation.get("edge_claim"), default="NO_EDGE_CLAIM"
        ),
        "adaptive_model_authority": _first(
            evaluation.get("adaptive_model_authority"), default="SHADOW_ONLY"
        ),
        "automatic_promotion": _first(
            evaluation.get("automatic_promotion"), default=False
        ),
        "artifact_sha256": evaluation.get("artifact_sha256"),
        "bundle_sha256": evaluation.get("bundle_sha256"),
        "input_manifest_sha256": evaluation.get("input_manifest_sha256"),
        "evaluator_implementation_sha256": evaluation.get(
            "evaluator_implementation_sha256"
        ),
    }


def _normalize_meta_training(snapshot: Mapping[str, object]) -> dict[str, object]:
    source = _mapping(snapshot.get("meta_training"))
    dataset = _mapping(snapshot.get("meta_dataset"))
    evidence = _mapping(source.get("evidence"))
    test_metrics = _mapping(source.get("test_metrics"))
    test_overall = _mapping(test_metrics.get("overall"))
    baseline_metrics = _mapping(source.get("baseline_test_metrics"))
    baseline_overall = _mapping(baseline_metrics.get("overall"))
    return {
        "status": _status(source.get("status"), _NOT_RUN),
        "artifact_id": source.get("artifact_id"),
        "artifact_sha256": source.get("artifact_sha256"),
        "authority": _first(source.get("authority"), default=_UNKNOWN),
        "evidence_eligible": evidence.get("eligible"),
        "reason_codes": list(_items(evidence.get("reason_codes"))),
        "test_count": _count(test_overall.get("count")),
        "test_log_loss": test_overall.get("log_loss"),
        "test_utility": test_overall.get("utility"),
        "baseline_log_loss": baseline_overall.get("log_loss"),
        "baseline_utility": baseline_overall.get("utility"),
        "automatic_promotion": source.get("automatic_promotion"),
        "dataset_status": _status(dataset.get("status"), _NOT_RUN),
        "dataset_observations": _count(dataset.get("observation_count")),
        "dataset_no_candidate_sessions": _count(
            dataset.get("no_candidate_session_count")
        ),
        "dataset_sha256": dataset.get("dataset_sha256"),
        "label_source": dataset.get("label_source"),
        "paper_fills_used_as_labels": dataset.get("paper_fills_used_as_labels"),
    }


def _normalize_historical_capture(snapshot: Mapping[str, object]) -> dict[str, object]:
    source = _mapping(snapshot.get("historical_capture"))
    session = _mapping(source.get("session"))
    fixture = _mapping(source.get("fixture"))
    counts = _mapping(source.get("source_counts"))
    return {
        "status": _status(source.get("status"), _NOT_RUN),
        "classification": _first(source.get("classification"), default=_UNKNOWN),
        "session_date": _first(session.get("date"), source.get("session_date")),
        "symbol": source.get("symbol"),
        "feed": source.get("feed"),
        "is_early_close": session.get("is_early_close"),
        "bars": _count(counts.get("bars")),
        "quotes": _count(counts.get("quotes")),
        "selected_quotes": _count(counts.get("selected_quotes")),
        "fixture_events": _count(fixture.get("event_count")),
        "fixture_sha256": fixture.get("sha256"),
    }


def _normalize_pipeline(snapshot: Mapping[str, object]) -> dict[str, object]:
    pipeline = _mapping(snapshot.get("pipeline"))
    replay = _mapping(snapshot.get("replay"))
    source = pipeline or replay or snapshot
    counts = {
        "candidates": _count(source.get("candidate_count"), source.get("candidates")),
        "risk_decisions": _count(
            source.get("risk_decision_count"), source.get("risk_decisions")
        ),
        "intents": _count(source.get("intent_count"), source.get("intents")),
        "executions": _count(source.get("execution_count"), source.get("executions")),
    }
    available = any(value is not None for value in counts.values())
    return {
        "status": _status(source.get("status"), "AVAILABLE" if available else _NOT_RUN),
        **counts,
        "determinism_verified": source.get("determinism_verified"),
        "scenario": source.get("scenario"),
        "result_sha256": source.get("result_sha256"),
    }


def _normalize_market(snapshot: Mapping[str, object]) -> dict[str, object]:
    market = _mapping(snapshot.get("market"))
    clock = _mapping(_first(snapshot.get("market_clock"), market.get("clock"), default={}))
    freshness = _mapping(
        _first(snapshot.get("data_freshness"), market.get("data_freshness"), default={})
    )
    feed = _first(snapshot.get("feed"), market.get("feed"))
    if isinstance(feed, Mapping):
        feed_name = _first(feed.get("name"), feed.get("feed"), feed.get("provider"))
        feed_status = _status(feed.get("status"), _UNKNOWN)
    else:
        feed_name = feed
        feed_status = _status(market.get("feed_status"), _UNKNOWN)
    session_status: object = _first(clock.get("status"), market.get("session"))
    if session_status is None and isinstance(clock.get("is_open"), bool):
        session_status = "OPEN" if clock["is_open"] else "CLOSED"
    return {
        "feed": _first(feed_name, default=_UNKNOWN),
        "feed_status": feed_status,
        "mode": _first(market.get("mode"), default=_UNKNOWN),
        "decision_authority": _first(
            market.get("decision_authority"), default=_UNKNOWN
        ),
        "quote_authority": _first(
            market.get("quote_authority"), default=_UNKNOWN
        ),
        "stream_status": _status(market.get("stream_status"), _UNKNOWN),
        "connection_evidence_level": _first(
            market.get("connection_evidence_level"), default=_UNKNOWN
        ),
        "startup_bound": market.get("startup_bound"),
        "degraded_reason": market.get("degraded_reason"),
        "session": _status(session_status, _UNKNOWN),
        "next_open_utc": _first(clock.get("next_open_utc"), clock.get("next_open")),
        "next_close_utc": _first(clock.get("next_close_utc"), clock.get("next_close")),
        "freshness_status": _status(freshness.get("status"), _UNKNOWN),
        "age_seconds": _first(freshness.get("age_seconds"), freshness.get("lag_seconds")),
        "observed_at_utc": _first(
            freshness.get("observed_at_utc"), freshness.get("as_of_utc")
        ),
    }


def _normalize_scheduler(snapshot: Mapping[str, object]) -> dict[str, object]:
    scheduler = _mapping(snapshot.get("scheduler"))
    raw_jobs = _first(scheduler.get("jobs"), snapshot.get("scheduler_jobs"), default=[])
    jobs: list[dict[str, object]] = []
    for item in _items(raw_jobs):
        if not isinstance(item, Mapping):
            continue
        result = _mapping(item.get("result"))
        jobs.append(
            {
                "job_name": _first(item.get("job_name"), item.get("name"), default=_UNKNOWN),
                "status": _status(_first(item.get("status"), result.get("status")), _UNKNOWN),
                "scheduled_for_utc": _first(
                    item.get("scheduled_for_utc"), item.get("scheduled_for")
                ),
                "finished_at_utc": item.get("finished_at_utc"),
                "started_at_utc": item.get("started_at_utc"),
                "reused": item.get("reused"),
                "reason_code": _first(
                    result.get("reason_code"), item.get("reason_code")
                ),
                "error_type": _first(
                    result.get("error_type"), item.get("error_type")
                ),
                "trial_count": _count(result.get("trial_count")),
                "failed_trial_count": _count(result.get("failed_trial_count")),
                "labels_finalized": _count(result.get("labels_finalized")),
            }
        )
    explicit_status = _first(scheduler.get("status"), snapshot.get("scheduler_status"))
    latest_status = jobs[-1]["status"] if jobs else None
    return {
        "status": _status(_first(explicit_status, latest_status), _NOT_RUN),
        "job_count": len(jobs),
        "jobs": jobs,
    }


def _normalize_autonomy(snapshot: Mapping[str, object]) -> dict[str, object]:
    source = _mapping(snapshot.get("autonomy"))
    session_resilience = _mapping(snapshot.get("session_resilience"))
    control = _mapping(source.get("control_plane"))
    full = _mapping(source.get("full_autonomy"))
    installation = _mapping(source.get("task_installation"))
    work = _mapping(source.get("phase_work"))
    receipt = _mapping(work.get("latest_receipt"))
    by_phase = _mapping(work.get("latest_receipts_by_phase"))
    session_receipt = _phase_receipt_projection(
        by_phase.get("session"), expected_phase="SESSION"
    )
    terminal_session_failure = (
        session_receipt
        if session_receipt.get("status") in _SESSION_FAILURE_RECEIPT_STATUSES
        else {}
    )
    later_watchdog = _later_watchdog_projection(
        by_phase.get("watchdog"),
        after_utc=terminal_session_failure.get("observed_at_utc"),
    )
    state = _status(source.get("state"), "BOOTSTRAP_REQUIRED")
    return {
        "status": _status(source.get("status"), _NOT_RUN),
        "state": state,
        # The phase receipt describes work; the controller records the current
        # safety transition. Keep them distinct so a safety stop cannot appear
        # to be caused by an older phase receipt.
        "controller_reason": _controller_reason(source.get("last_reason_code")),
        "strategy_specification": _first(
            source.get("strategy_specification"), default="FROZEN_V1"
        ),
        "paper_execution_path": _status(
            source.get("paper_execution_path"), _UNKNOWN
        ),
        "deterministic_canary": _status(
            source.get("deterministic_canary"), "BOOTSTRAP_REQUIRED"
        ),
        "adaptive_shadow": _status(source.get("adaptive_shadow"), "NOT_ACTIVE"),
        "adaptive_champion": _status(
            source.get("adaptive_champion"), "NO_TRADE"
        ),
        "autonomous_scheduler": _status(
            source.get("autonomous_scheduler"), "NOT_INSTALLED"
        ),
        "paper_order_authority": _status(
            source.get("paper_order_authority"), "DISABLED"
        ),
        "live_money_authority": _status(
            source.get("live_money_authority"), "STRUCTURALLY_FORBIDDEN"
        ),
        "edge_claim": _status(source.get("edge_claim"), "NO_EDGE_CLAIM"),
        "control_plane": _status(control.get("status"), "NOT_ACTIVE"),
        "full_autonomy": _status(full.get("status"), "NOT_PROVEN"),
        "full_autonomy_reason": _first(full.get("reason_code")),
        "runtime_platform": _controller_reason(installation.get("platform")),
        "runtime_installation": _controller_reason(installation.get("status")),
        "runtime_host_contract": _controller_reason(
            installation.get("private_acl_reason_code")
        ),
        "runtime_installation_receipt_valid": (
            installation.get("receipt_valid")
            if installation.get("receipt_valid") in {True, False}
            else _UNKNOWN
        ),
        "due_job_count": _count(work.get("due_job_count")),
        "latest_phase": _first(receipt.get("phase")),
        "latest_reason": _first(receipt.get("reason_code")),
        # A session receipt and a later Watchdog receipt are distinct facts.
        # In particular, a recovery receipt never proves an active worker,
        # market stream, broker flatness, or restored paper-entry authority.
        "terminal_session_failure_status": terminal_session_failure.get(
            "status", _NOT_RUN
        ),
        "terminal_session_failure_reason": terminal_session_failure.get(
            "reason_code", _NOT_RUN
        ),
        "terminal_session_failure_at_utc": terminal_session_failure.get(
            "observed_at_utc", _NOT_RUN
        ),
        "later_watchdog_status": later_watchdog.get("status", _NOT_RUN),
        "later_watchdog_reason": later_watchdog.get("reason_code", _NOT_RUN),
        "later_watchdog_at_utc": later_watchdog.get(
            "observed_at_utc", _NOT_RUN
        ),
        "later_watchdog_authority": "NO_AUTHORITY_INFERENCE",
        "session_display": _session_display(session_resilience),
        "session_symbols_remaining": _first(
            session_resilience.get("symbols_remaining")
        ),
        "session_reason_codes": tuple(
            value
            for value in (
                session_resilience.get("reason_codes")
                if isinstance(session_resilience.get("reason_codes"), (list, tuple))
                else ()
            )
            if isinstance(value, str)
        ),
    }


def _normalize_reconciliation(snapshot: Mapping[str, object]) -> dict[str, object]:
    source = _mapping(snapshot.get("reconciliation"))
    exposure = _mapping(_first(snapshot.get("owned_exposure"), source.get("owned_exposure"), default={}))
    return {
        "status": _status(source.get("status"), _NOT_RUN),
        "runtime_ledger_created": source.get("runtime_ledger_created"),
        "broker_truth_queried": source.get("broker_truth_queried"),
        "owned_open_orders": _first(
            source.get("local_owned_open_orders"),
            source.get("owned_open_orders"),
            exposure.get("open_orders"),
        ),
        "owned_positions": _first(
            source.get("local_owned_positions"),
            source.get("owned_positions"),
            exposure.get("positions"),
        ),
        "owned_quantity": _first(source.get("owned_quantity"), exposure.get("quantity")),
        "owned_gross_exposure": _first(
            source.get("owned_gross_exposure"), exposure.get("gross_exposure")
        ),
        "cleanup_attempted": source.get("cleanup_attempted"),
        "reason_code": source.get("reason_code"),
    }


def _normalize_risk_budget(snapshot: Mapping[str, object]) -> dict[str, object]:
    """Build a sanitized, read-only V8 risk-budget evidence view.

    The view accepts the persisted ``RiskBudgetSnapshot`` and
    ``PercentEquityRiskDecision`` shapes, plus their common envelope names. It
    never exposes account identity and never treats configured policy as proof
    that a risk budget is active.
    """

    risk = _mapping(snapshot.get("risk"))

    budget: Mapping[str, object] = {}
    for candidate in (
        risk.get("risk_budget_snapshot"),
        risk.get("risk_budget"),
        snapshot.get("risk_budget_snapshot"),
        snapshot.get("risk_budget"),
    ):
        mapped = _mapping(candidate)
        if mapped:
            budget = mapped
            break
    if not budget and any(
        key in risk
        for key in (
            "start_of_day_equity",
            "current_equity",
            "risk_equity",
            "active_risk_stage",
            "total_account_open_risk",
        )
    ):
        budget = risk

    policy: Mapping[str, object] = {}
    for candidate in (
        budget.get("risk_policy"),
        risk.get("risk_policy"),
        risk.get("policy"),
        snapshot.get("risk_policy"),
    ):
        mapped = _mapping(candidate)
        if mapped:
            policy = mapped
            break

    decision: Mapping[str, object] = {}
    for candidate in (
        risk.get("percentage_risk_decision"),
        risk.get("risk_decision"),
        risk.get("decision"),
        snapshot.get("percentage_risk_decision"),
        snapshot.get("risk_decision"),
        budget.get("decision"),
    ):
        mapped = _mapping(candidate)
        if mapped:
            decision = mapped
            break

    has_budget_evidence = bool(budget)
    if has_budget_evidence:
        status = _status(
            _lookup((budget, risk), ("status", "risk_budget_status")),
            "AVAILABLE",
        )
        if status == _UNKNOWN:
            status = "AVAILABLE"
    else:
        status = _NOT_ACTIVE

    budget_sources = (budget, risk)
    policy_sources = (policy, budget, risk)
    decision_sources = (decision, risk)

    current_equity = _lookup(budget_sources, ("current_equity",))
    start_equity = _lookup(
        budget_sources,
        ("start_of_day_equity", "start_equity", "starting_equity"),
    )
    effective_equity = _lookup(
        budget_sources,
        ("risk_equity", "effective_risk_equity", "effective_equity"),
    )
    paper_ceiling = _lookup(
        budget_sources,
        ("paper_risk_capital_ceiling", "paper_capital_ceiling"),
        explicit_none=_NOT_ACTIVE,
    )
    risk_per_trade_pct = _lookup(
        policy_sources,
        ("risk_per_trade_pct",),
    )
    risk_per_trade_amount = _lookup(
        decision_sources,
        ("trade_risk_budget", "risk_per_trade_amount", "risk_per_trade_dollars"),
    )
    max_position_pct = _lookup(
        policy_sources,
        ("max_position_notional_pct", "max_position_pct"),
    )
    max_position_amount = _lookup(
        decision_sources + budget_sources,
        ("max_position_notional", "max_position_amount", "max_position_dollars"),
    )
    if max_position_amount == _UNKNOWN:
        max_position_amount = _decimal_product(effective_equity, max_position_pct)

    soft_daily_loss_pct = _lookup(
        policy_sources,
        ("soft_daily_loss_pct",),
        explicit_none=_NOT_ACTIVE,
    )
    hard_daily_loss_pct = _lookup(policy_sources, ("hard_daily_loss_pct",))
    soft_daily_loss_amount = _lookup(
        decision_sources + budget_sources,
        ("soft_daily_loss_amount", "soft_daily_loss_dollars"),
        explicit_none=_NOT_ACTIVE,
    )
    if soft_daily_loss_amount == _UNKNOWN and soft_daily_loss_pct != _UNKNOWN:
        soft_daily_loss_amount = _decimal_product(
            effective_equity, soft_daily_loss_pct
        )
    hard_daily_loss_amount = _lookup(
        decision_sources + budget_sources,
        ("hard_daily_loss_amount", "hard_daily_loss_dollars"),
    )
    if hard_daily_loss_amount == _UNKNOWN:
        hard_daily_loss_amount = _decimal_product(
            effective_equity, hard_daily_loss_pct
        )

    active_stage = _lookup(
        budget_sources,
        ("active_risk_stage", "active_stage", "risk_stage"),
        missing=_NOT_ACTIVE,
    )
    if active_stage == _NOT_ACTIVE and has_budget_evidence:
        active_stage = _lookup((policy,), ("stage",), missing=_UNKNOWN)
    if status in {_NOT_ACTIVE, "DISABLED"}:
        active_stage = _NOT_ACTIVE

    rejection_reasons = _lookup(
        decision_sources,
        ("reason_codes", "rejection_reasons", "risk_rejection_reasons"),
        missing=_UNKNOWN if has_budget_evidence else _NOT_ACTIVE,
    )
    binding_caps = _lookup(
        decision_sources,
        ("binding_caps", "binding_cap"),
        missing=_UNKNOWN if has_budget_evidence else _NOT_ACTIVE,
    )
    if isinstance(binding_caps, str) and binding_caps not in {
        _UNKNOWN,
        _NOT_ACTIVE,
    }:
        binding_cap: object = binding_caps
    elif _items(binding_caps):
        binding_cap = ", ".join(str(item) for item in _items(binding_caps))
    else:
        binding_cap = binding_caps

    return {
        "status": status,
        "observed_at_utc": _lookup(budget_sources, ("observed_at_utc", "as_of_utc")),
        "current_equity": current_equity,
        "start_of_day_equity": start_equity,
        "effective_risk_equity": effective_equity,
        "paper_risk_capital_ceiling": paper_ceiling,
        "buying_power": _lookup(budget_sources, ("buying_power",)),
        "buying_power_role": "FINAL_BROKER_AVAILABILITY_CONSTRAINT_ONLY_NOT_INTENDED_DEPLOYMENT",
        "active_risk_stage": active_stage,
        "risk_per_trade_pct": risk_per_trade_pct,
        "risk_per_trade_amount": risk_per_trade_amount,
        "max_position_notional_pct": max_position_pct,
        "max_position_notional_amount": max_position_amount,
        "symbol_gross_exposure": _lookup(
            budget_sources, ("symbol_gross_exposure",)
        ),
        "cluster_gross_exposure": _lookup(
            budget_sources, ("cluster_gross_exposure",)
        ),
        "total_gross_exposure": _lookup(
            budget_sources,
            ("total_account_gross_exposure", "total_gross_exposure"),
        ),
        "symbol_open_risk": _lookup(budget_sources, ("symbol_open_risk",)),
        "cluster_open_risk": _lookup(budget_sources, ("cluster_open_risk",)),
        "total_open_risk": _lookup(
            budget_sources,
            ("total_account_open_risk", "total_open_risk"),
        ),
        "pending_order_risk": _lookup(
            budget_sources, ("pending_order_risk", "pending_risk")
        ),
        "realized_session_pnl": _lookup(
            budget_sources, ("realized_session_pnl", "realized_daily_pnl")
        ),
        "unrealized_session_pnl": _lookup(
            budget_sources, ("unrealized_session_pnl", "unrealized_daily_pnl")
        ),
        "soft_daily_loss_pct": soft_daily_loss_pct,
        "soft_daily_loss_amount": soft_daily_loss_amount,
        "hard_daily_loss_pct": hard_daily_loss_pct,
        "hard_daily_loss_amount": hard_daily_loss_amount,
        "high_water_equity": _lookup(budget_sources, ("high_water_equity",)),
        "current_drawdown": _lookup(
            budget_sources, ("current_drawdown", "drawdown")
        ),
        "decision_action": _status(
            _lookup(
                decision_sources,
                ("action", "decision_action"),
                missing=_UNKNOWN if has_budget_evidence else _NOT_ACTIVE,
            ),
            _UNKNOWN if has_budget_evidence else _NOT_ACTIVE,
        ),
        "rejection_reasons": rejection_reasons,
        "binding_caps": binding_caps,
        "binding_cap": binding_cap,
    }


def _normalize_premarket_watchlist(
    snapshot: Mapping[str, object],
) -> dict[str, object]:
    """Normalize the separate dynamic-stock shadow lane for display only."""

    source = _mapping(snapshot.get("premarket_watchlist"))
    if not source:
        return {
            "status": _NOT_RUN,
            "authority": "SHADOW_ONLY",
            "edge_claim": "NO_EDGE_CLAIM",
            "feed": _UNKNOWN,
            "market_data_plan": _UNKNOWN,
            "scanner_data_status": _UNKNOWN,
            "promotion_eligibility": _UNKNOWN,
            "observation_start_utc": None,
            "freeze_timestamp_utc": None,
            "valid_from_utc": None,
            "expires_at_utc": None,
            "session_date": None,
            "base_universe_count": None,
            "eligible_count": None,
            "final_watchlist_count": None,
            "retained_eligible_count": None,
            "final_top_five_symbols": [],
            "capture_shortlist_count": None,
            "capture_shortlist_top_five_symbols": [],
            "capture_shortlist_classification": _UNKNOWN,
            "rejection_counts": [],
            "provider_scan_reason_codes": [],
            "candidates": [],
            "artifact_sha256": None,
            "provider_scan_artifact_sha256": None,
            "evidence_classification": _UNKNOWN,
            "capture_architecture": _UNKNOWN,
            "cutoff_capture_complete": None,
            "denominator_source": _UNKNOWN,
            "observation_count": None,
            "individual_stock_paper_orders": "DISABLED",
            "live_money": "STRUCTURALLY_FORBIDDEN",
        }

    entitlement = _mapping(source.get("entitlement"))
    execution_authority = _mapping(source.get("execution_authority"))
    candidates: list[dict[str, object]] = []
    for raw_candidate in _items(source.get("candidates")):
        candidate = _mapping(raw_candidate)
        catalyst = _mapping(candidate.get("catalyst"))
        rejection_reasons = [
            str(reason) for reason in _items(candidate.get("rejection_reasons"))
        ]
        warning_parts = [
            str(value)
            for value in (
                catalyst.get("contradiction_status"),
                catalyst.get("manipulation_risk"),
            )
            if value not in (None, "")
        ]
        no_trade_reason = _first(candidate.get("no_trade_reason"))
        candidates.append(
            {
                "rank": _count(candidate.get("rank")),
                "symbol": _first(candidate.get("symbol"), default=_UNKNOWN),
                "feed": _first(candidate.get("feed"), source.get("feed"), default=_UNKNOWN),
                "price": _first(
                    candidate.get("price"),
                    candidate.get("premarket_reference_price"),
                    default=_UNKNOWN,
                ),
                "prior_official_close": _first(
                    candidate.get("prior_official_close"), default=_UNKNOWN
                ),
                "prior_iex_daily_close": _first(
                    candidate.get("prior_iex_daily_close"), default=_UNKNOWN
                ),
                "premarket_reference_price": _first(
                    candidate.get("premarket_reference_price"), default=_UNKNOWN
                ),
                "premarket_gap_pct": _first(
                    candidate.get("premarket_gap_pct"), default=_UNKNOWN
                ),
                "premarket_share_volume": _first(
                    candidate.get("premarket_share_volume"), default=_UNKNOWN
                ),
                "premarket_dollar_volume": _first(
                    candidate.get("premarket_dollar_volume"), default=_UNKNOWN
                ),
                "same_time_premarket_rvol_20": _first(
                    candidate.get("same_time_premarket_rvol_20"), default=_UNKNOWN
                ),
                "atr_pct_20": _first(candidate.get("atr_pct_20"), default=_UNKNOWN),
                "spread_bps_at_cutoff": _first(
                    candidate.get("spread_bps_at_cutoff"), default=_UNKNOWN
                ),
                "catalyst_event_type": _first(
                    catalyst.get("event_type"), default=_UNKNOWN
                ),
                "catalyst_materiality": _first(
                    catalyst.get("materiality"), default=_UNKNOWN
                ),
                "catalyst_source_tier": _first(
                    catalyst.get("source_tier"), default=_UNKNOWN
                ),
                "catalyst_first_available_at_utc": _first(
                    catalyst.get("first_available_at_utc"), default=_UNKNOWN
                ),
                "catalyst_headline_hash": catalyst.get("headline_hash"),
                "catalyst_warning": (
                    " / ".join(warning_parts) if warning_parts else _UNKNOWN
                ),
                "sector_cluster": " / ".join(
                    str(value)
                    for value in (
                        candidate.get("sector"),
                        candidate.get("concentration_cluster"),
                    )
                    if value not in (None, "")
                )
                or _UNKNOWN,
                "shadow_outcome": _first(
                    candidate.get("shadow_outcome"), default=_UNKNOWN
                ),
                "no_trade_or_risk_reason": (
                    str(no_trade_reason)
                    if no_trade_reason is not None
                    else "; ".join(rejection_reasons) or "NONE_RECORDED"
                ),
            }
        )
    candidates.sort(
        key=lambda item: (
            item["rank"] if isinstance(item["rank"], int) else 999999,
            str(item["symbol"]),
        )
    )

    rejection_counts = [
        {"reason": str(reason), "count": _count(count)}
        for reason, count in sorted(
            _mapping(source.get("rejection_counts_by_reason")).items(),
            key=lambda item: str(item[0]),
        )
    ]
    return {
        "status": _status(source.get("status"), _UNKNOWN),
        "authority": _status(source.get("authority"), "SHADOW_ONLY"),
        "edge_claim": _status(source.get("edge_claim"), "NO_EDGE_CLAIM"),
        "feed": _status(
            _first(source.get("feed"), entitlement.get("real_time_equity_feed")),
            _UNKNOWN,
        ),
        "market_data_plan": _status(
            entitlement.get("market_data_plan"), _UNKNOWN
        ),
        "scanner_data_status": _status(
            entitlement.get("scanner_data_status"), _UNKNOWN
        ),
        "promotion_eligibility": _status(
            entitlement.get("promotion_eligibility"), _UNKNOWN
        ),
        "observation_start_utc": source.get("premarket_observation_start_utc"),
        "freeze_timestamp_utc": source.get("watchlist_cutoff_utc"),
        "valid_from_utc": source.get("watchlist_valid_from_utc"),
        "expires_at_utc": source.get("watchlist_expires_at_utc"),
        "session_date": source.get("session_date"),
        "base_universe_count": _count(source.get("base_universe_count")),
        "eligible_count": _count(source.get("eligible_count")),
        "final_watchlist_count": _count(source.get("final_watchlist_count")),
        "retained_eligible_count": _count(source.get("retained_eligible_count")),
        "final_top_five_symbols": [
            str(symbol) for symbol in _items(source.get("final_top_five_symbols"))
        ],
        "capture_shortlist_count": _count(
            source.get("capture_shortlist_count")
        ),
        "capture_shortlist_top_five_symbols": [
            str(symbol)
            for symbol in _items(
                source.get("capture_shortlist_top_five_symbols")
            )
        ],
        "capture_shortlist_classification": _status(
            source.get("capture_shortlist_classification"), _UNKNOWN
        ),
        "rejection_counts": rejection_counts,
        "provider_scan_reason_codes": [
            str(reason)
            for reason in _items(source.get("provider_scan_reason_codes"))
        ],
        "candidates": candidates[:5],
        "artifact_sha256": source.get("artifact_sha256"),
        "provider_scan_artifact_sha256": source.get(
            "provider_scan_artifact_sha256"
        ),
        "evidence_classification": _status(
            source.get("evidence_classification"), _UNKNOWN
        ),
        "capture_architecture": _status(
            source.get("capture_architecture"), _UNKNOWN
        ),
        "cutoff_capture_complete": source.get("cutoff_capture_complete"),
        "denominator_source": _status(
            source.get("denominator_source"), _UNKNOWN
        ),
        "observation_count": _count(source.get("observation_count")),
        "individual_stock_paper_orders": _status(
            execution_authority.get("individual_stock_paper_orders"), "DISABLED"
        ),
        "live_money": _status(
            execution_authority.get("live_money"), "STRUCTURALLY_FORBIDDEN"
        ),
    }


def _normalize_advancement_evidence(snapshot: Mapping[str, object]) -> dict[str, object]:
    """Keep advancement artifacts informational and explicit when absent."""

    source = _mapping(snapshot.get("advancement_evidence"))
    ladder = _mapping(source.get("ladder_evaluation"))
    clock_skew = _mapping(source.get("clock_skew"))
    soak = _mapping(source.get("soak_evidence"))
    return {
        "ladder_evaluation": {
            "status": _status(ladder.get("status"), _NOT_RUN),
            "decision": _status(ladder.get("decision"), _NOT_RUN),
            "age_seconds": _lookup((ladder,), ("age_seconds",), missing=_UNKNOWN),
            "receipt_hash_prefix": _lookup(
                (ladder,), ("receipt_hash_prefix",), missing=_UNKNOWN
            ),
        },
        "clock_skew": {
            "status": _status(clock_skew.get("status"), _UNKNOWN),
            "last_observation_age_seconds": _lookup(
                (clock_skew,), ("last_observation_age_seconds",), missing=_UNKNOWN
            ),
            "breach_count": _lookup(
                (clock_skew,), ("breach_count",), missing=_UNKNOWN
            ),
        },
        "soak_evidence": {
            "status": _status(soak.get("status"), _NOT_RUN),
            "report_date_utc": _lookup(
                (soak,), ("report_date_utc",), missing=_NOT_RUN
            ),
        },
    }


def build_operator_view(snapshot: Mapping[str, object], *, killed: bool) -> dict[str, object]:
    """Normalize heterogeneous persisted artifacts into one stable UI contract."""

    paper = _mapping(
        _first(snapshot.get("paper_validation"), snapshot.get("paper_safety"), default={})
    )
    risk = _mapping(snapshot.get("risk"))
    blockers = list(_items(paper.get("blocked_preconditions")))
    safety = {
        "status": _status(
            _first(snapshot.get("completion_label"), paper.get("status")), _UNKNOWN
        ),
        "mode": _first(snapshot.get("mode"), default="OFFLINE_BACKTEST"),
        "paper_only": _first(snapshot.get("paper_only"), default=True),
        "live_order_routing": _first(snapshot.get("live_order_routing"), default=False),
        "kill_switch": killed,
        "orders_submitted": _count(paper.get("orders_submitted")),
        "paper_fills_observed": _count(paper.get("paper_fills_observed")),
        "blocked_preconditions": blockers,
        "risk_status": _status(risk.get("status"), _UNKNOWN),
    }
    failed_gates = _failed_gates(snapshot)
    models = {
        "champion": _normalize_champion(snapshot),
        "challengers": _normalize_challengers(snapshot),
        "gate_status": "FAILED" if failed_gates else _NOT_RUN,
        "failed_gates": failed_gates,
    }
    return {
        "safety": safety,
        "models": models,
        "research": _normalize_research(snapshot),
        "evaluation": _normalize_evaluation(snapshot),
        "historical_capture": _normalize_historical_capture(snapshot),
        "meta_training": _normalize_meta_training(snapshot),
        "pipeline": _normalize_pipeline(snapshot),
        "market": _normalize_market(snapshot),
        "scheduler": _normalize_scheduler(snapshot),
        "autonomy": _normalize_autonomy(snapshot),
        "reconciliation": _normalize_reconciliation(snapshot),
        "risk_budget": _normalize_risk_budget(snapshot),
        "premarket_watchlist": _normalize_premarket_watchlist(snapshot),
        "advancement_evidence": _normalize_advancement_evidence(snapshot),
    }


@dataclass(slots=True)
class DashboardState:
    snapshot: dict[str, object] = field(default_factory=dict)
    killed: bool = False
    snapshot_loader: Callable[[], Mapping[str, object]] | None = field(
        default=None, repr=False
    )
    _snapshot_lock: RLock = field(default_factory=RLock, init=False, repr=False)
    _last_refresh_at_utc: str | None = field(default=None, init=False, repr=False)
    _last_refresh_error: str | None = field(default=None, init=False, repr=False)

    def _refresh_snapshot(self) -> None:
        """Reload the verified local snapshot without making the UI brittle.

        The loader is deliberately caller-owned and local-only.  A failed
        refresh never replaces the last complete snapshot, and only the
        exception type is disclosed so paths/provider text cannot leak into
        the operator response.
        """

        if self.snapshot_loader is None:
            return
        observed_at = datetime.now(timezone.utc).isoformat()
        try:
            loaded = self.snapshot_loader()
            if not isinstance(loaded, Mapping):
                raise TypeError("dashboard snapshot loader must return a mapping")
            replacement = dict(loaded)
        except Exception as exc:  # local status refresh must retain last good view
            with self._snapshot_lock:
                self._last_refresh_at_utc = observed_at
                self._last_refresh_error = type(exc).__name__
            return
        with self._snapshot_lock:
            self.snapshot = replacement
            self._last_refresh_at_utc = observed_at
            self._last_refresh_error = None

    def sanitized(self) -> dict[str, object]:
        self._refresh_snapshot()
        # Keep the supplied sanitized artifacts at the top level for existing
        # machine consumers, and add a stable normalized operator view for the
        # UI and newer clients.
        with self._snapshot_lock:
            source = dict(self.snapshot)
            refreshed_at = self._last_refresh_at_utc
            refresh_error = self._last_refresh_error
        payload = redact(source)
        if not isinstance(payload, dict):  # pragma: no cover - defensive typing guard
            payload = {}
        payload.setdefault("schema_version", 1)
        payload.setdefault("cleanup", {"scope": "owner_only", "status": "not_required"})
        if self.snapshot_loader is not None:
            payload["dashboard_refresh"] = {
                "status": (
                    "LIVE_LOCAL_SNAPSHOT"
                    if refresh_error is None
                    else "DEGRADED_LAST_COMPLETE_SNAPSHOT"
                ),
                "observed_at_utc": refreshed_at,
                "error_type": refresh_error,
            }
        payload["operator_view"] = build_operator_view(payload, killed=self.killed)
        risk = dict(_mapping(payload.get("risk")))
        risk["kill_switch"] = self.killed
        payload["risk"] = risk
        return payload


def validate_bind(host: str) -> str:
    if host not in {"127.0.0.1", "localhost"}:
        raise ValueError("dashboard must bind to loopback")
    return "127.0.0.1"


DraftExportCallback = Callable[
    [str], bytes | bytearray | str | Mapping[str, object] | None
]
DraftQueueCallback = Callable[[], Sequence[QueueEntry]]


def _valid_loopback_host_header(value: str) -> bool:
    """Accept only an exact loopback host with an optional numeric port."""

    if not isinstance(value, str) or not value or len(value) > 256:
        return False
    # Host is a host[:port] authority, not a URL.  Reject whitespace, userinfo,
    # paths, and bracketed IPv6 forms before consulting ``hostname``.
    if value != value.strip() or any(character.isspace() for character in value):
        return False
    if value.startswith("["):
        return False
    try:
        parsed = urlsplit("//" + value)
        hostname = parsed.hostname
        port = parsed.port
    except ValueError:
        return False
    if (
        hostname not in {"127.0.0.1", "localhost"}
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path not in {"", None}
        or parsed.query
        or parsed.fragment
    ):
        return False
    # A present port must be numeric and in range.  ``urlsplit`` performs the
    # range check when ``.port`` is accessed above.
    if ":" in value and port is None:
        return False
    return True


def _draft_selector_from_path(path: str) -> str | None:
    """Extract one exact content-address selector from the export route."""

    prefix = "/api/drafts/"
    if not path.startswith(prefix):
        return None
    encoded = path[len(prefix) :]
    if not encoded or "/" in encoded:
        return None
    try:
        selector = unquote(encoded)
    except (TypeError, ValueError):
        return None
    if selector.endswith(".json"):
        selector = selector[: -len(".json")]
    if (
        len(selector) != _DRAFT_SELECTOR_LENGTH
        or any(character not in "0123456789abcdef" for character in selector)
    ):
        return None
    return selector


def _coerce_exported_draft(value: object, selector: str) -> bytes | None:
    """Return bounded, valid JSON whose bytes match the requested SHA-256."""

    if isinstance(value, bytes):
        raw = value
    elif isinstance(value, bytearray):
        raw = bytes(value)
    elif isinstance(value, str):
        raw = value.encode("utf-8")
    elif isinstance(value, Mapping):
        try:
            raw = (
                json.dumps(
                    value,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                )
                + "\n"
            ).encode("utf-8")
        except (TypeError, ValueError, UnicodeError):
            return None
    else:
        return None
    if not raw or len(raw) > _MAX_DRAFT_EXPORT_BYTES:
        return None
    if hashlib.sha256(raw).hexdigest() != selector:
        return None
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(document, Mapping):
        return None
    return raw


def _safe_queue_text(value: object, *, maximum: int) -> str | None:
    if not isinstance(value, str) or not value or len(value) > maximum:
        return None
    if any(character in value for character in ("\x00", "\r", "\n")):
        return None
    return value


def _draft_queue_entry_payload(entry: QueueEntry) -> dict[str, object]:
    """Project queue metadata without exposing local state-root paths."""

    file_name = _safe_queue_text(entry.file, maximum=128)
    if file_name is None or "/" in file_name or "\\" in file_name:
        file_name = "invalid.json"
    draft_id = _safe_queue_text(entry.draft_id, maximum=256)
    if draft_id is not None and any(
        not (character.isalnum() or character in "._-") for character in draft_id
    ):
        draft_id = None
    verdict = entry.verdict if entry.verdict in {"ROUTINE", "SAFETY_CRITICAL"} else "UNKNOWN"
    summary = _safe_queue_text(entry.summary, maximum=512) or ""
    critical = tuple(
        path
        for path in entry.safety_critical_files[:32]
        if isinstance(path, str)
        and 0 < len(path) <= 256
        and "\x00" not in path
        and not Path(path).is_absolute()
        and ".." not in Path(path).parts
        and "/" not in path[:1]
        and "\\" not in path[:1]
    )
    error = _safe_queue_text(entry.error, maximum=256)
    if error is not None and ("/" in error or "\\" in error or ":" in error):
        error = "invalid draft"
    file_count = (
        entry.file_count
        if isinstance(entry.file_count, int)
        and not isinstance(entry.file_count, bool)
        and 0 <= entry.file_count <= 4096
        else 0
    )
    return {
        "file": file_name,
        "draft_id": draft_id,
        "summary": summary,
        "verdict": verdict,
        "requires_reseal": bool(entry.requires_reseal),
        "file_count": file_count,
        "safety_critical_files": critical,
        "error": error,
    }


def _display(value: object, *, unknown: str = "Unknown") -> str:
    if value is None or value == _UNKNOWN:
        return unknown
    if value == _NOT_RUN:
        return "Not run"
    if isinstance(value, bool):
        return "Yes" if value else "No"
    return str(value)


def _safe(value: object, *, unknown: str = "Unknown") -> str:
    return html.escape(_display(value, unknown=unknown), quote=True)


def _status_class(value: object) -> str:
    label = _status(value)
    if any(part in label for part in ("PASS", "ACTIVE", "OPEN", "CLEAR", "AVAILABLE")):
        return "good"
    if any(
        part in label
        for part in ("BLOCK", "FAIL", "ERROR", "FROZEN", "REJECT", "INVALID")
    ):
        return "bad"
    if any(part in label for part in ("NO_TRADE", "NOT_RUN", "UNKNOWN", "OFFLINE")):
        return "neutral"
    return "warn"


def _pill(value: object) -> str:
    return f"<span class='pill {_status_class(value)}'>{_safe(value)}</span>"


def _kv(label: str, value: object) -> str:
    return f"<div class='kv'><span>{html.escape(label)}</span><strong>{_safe(value)}</strong></div>"


def _list(values: Iterable[object], *, empty: str) -> str:
    rendered = [f"<li>{_safe(item)}</li>" for item in values]
    return "<ul>" + "".join(rendered) + "</ul>" if rendered else f"<p class='muted'>{html.escape(empty)}</p>"


def _risk_value(value: object, *, kind: str = "plain") -> str:
    if value is None or value == _UNKNOWN:
        return _UNKNOWN
    if value == _NOT_ACTIVE:
        return _NOT_ACTIVE
    if kind == "percent":
        if isinstance(value, bool):
            return _UNKNOWN
        try:
            numeric = Decimal(str(value)) * Decimal("100")
        except (InvalidOperation, ValueError):
            return str(value)
        if not numeric.is_finite():
            return _UNKNOWN
        return f"{format(numeric, 'f')}%"
    if kind == "money":
        if isinstance(value, bool):
            return _UNKNOWN
        try:
            numeric = Decimal(str(value))
        except (InvalidOperation, ValueError):
            return str(value)
        if not numeric.is_finite():
            return _UNKNOWN
        rendered = format(numeric, "f")
        return f"-${rendered[1:]}" if rendered.startswith("-") else f"${rendered}"
    return str(value)


def _risk_kv(label: str, value: object, *, kind: str = "plain") -> str:
    rendered = html.escape(_risk_value(value, kind=kind), quote=True)
    return (
        f"<div class='kv'><span>{html.escape(label)}</span>"
        f"<strong>{rendered}</strong></div>"
    )


def _risk_evidence_list(value: object, *, empty: str) -> str:
    if value in (_UNKNOWN, _NOT_ACTIVE, None):
        return f"<p class='muted'>{html.escape(_risk_value(value))}</p>"
    items = _items(value)
    if not items:
        return f"<p class='muted'>{html.escape(empty)}</p>"
    return "<ul>" + "".join(f"<li>{_safe(item)}</li>" for item in items) + "</ul>"


def _metrics_table(left: Mapping[str, object], right: Mapping[str, object]) -> str:
    # Only documented trading summaries are rendered. Unknown research fields
    # remain available in sanitized JSON without becoming arbitrary HTML.
    keys = tuple(_RESEARCH_METRIC_ALIASES)
    rows = "".join(
        "<tr><th>" + html.escape(str(key)) + "</th><td>" + _safe(left.get(key))
        + "</td><td>" + _safe(right.get(key)) + "</td></tr>"
        for key in keys
    )
    return (
        "<div class='scroll'><table><thead><tr><th>Metric</th><th>Price only</th>"
        "<th>Sentiment incremental</th></tr></thead><tbody>" + rows + "</tbody></table></div>"
    )


def _scenario_table(rows: Sequence[object]) -> str:
    if not rows:
        return "<p class='muted'>No cost or execution scenarios have been recorded.</p>"
    rendered: list[str] = []
    for row in rows:
        item = _mapping(row)
        for strategy_key, strategy_label in (
            ("price_only", "Price only"),
            ("sentiment_incremental", "Sentiment incremental"),
        ):
            result = _mapping(item.get(strategy_key))
            metrics = _mapping(result.get("metrics"))
            rendered.append(
                "<tr><td>" + _safe(item.get("scenario")) + "</td><td>" + strategy_label
                + "</td><td>" + _safe(result.get("status")) + "</td><td>"
                + _safe(metrics.get("net_pnl")) + "</td><td>"
                + _safe(metrics.get("return_proxy")) + "</td><td>"
                + _safe(metrics.get("max_drawdown")) + "</td><td>"
                + _safe(metrics.get("fill_rate")) + "</td></tr>"
            )
    return (
        "<div class='scroll'><table><thead><tr><th>Scenario</th><th>Strategy</th>"
        "<th>Status</th><th>Net P&amp;L</th><th>Return proxy</th>"
        "<th>Max drawdown</th><th>Fill rate</th></tr></thead><tbody>"
        + "".join(rendered) + "</tbody></table></div>"
    )


def _premarket_candidate_table(rows: Sequence[object]) -> str:
    if not rows:
        return "<p class='muted'>No final watchlist symbols were recorded.</p>"
    rendered = "".join(
        "<tr><td>" + _safe(_mapping(row).get("rank"))
        + "</td><td>" + _safe(_mapping(row).get("symbol"))
        + "</td><td>" + _safe(_mapping(row).get("price"))
        + "</td><td>" + _safe(
            _first(
                _mapping(row).get("prior_official_close"),
                _mapping(row).get("prior_iex_daily_close"),
                default=_UNKNOWN,
            )
        )
        + "</td><td>" + _safe(_mapping(row).get("premarket_reference_price"))
        + "</td><td>" + _safe(_mapping(row).get("premarket_gap_pct"))
        + "</td><td>" + _safe(_mapping(row).get("premarket_share_volume"))
        + "</td><td>" + _safe(_mapping(row).get("premarket_dollar_volume"))
        + "</td><td>" + _safe(_mapping(row).get("same_time_premarket_rvol_20"))
        + "</td><td>" + _safe(_mapping(row).get("atr_pct_20"))
        + "</td><td>" + _safe(_mapping(row).get("spread_bps_at_cutoff"))
        + "</td><td>" + _safe(_mapping(row).get("catalyst_event_type"))
        + "</td><td>" + _safe(_mapping(row).get("catalyst_materiality"))
        + "</td><td>" + _safe(_mapping(row).get("catalyst_source_tier"))
        + "</td><td>" + _safe(_mapping(row).get("catalyst_first_available_at_utc"))
        + "</td><td>" + _safe(_mapping(row).get("catalyst_warning"))
        + "</td><td>" + _safe(_mapping(row).get("sector_cluster"))
        + "</td><td>" + _safe(_mapping(row).get("shadow_outcome"))
        + "</td><td>" + _safe(_mapping(row).get("no_trade_or_risk_reason"))
        + "</td></tr>"
        for row in rows
    )
    return (
        "<div class='scroll'><table><thead><tr><th>Rank</th><th>Symbol</th>"
        "<th>Price</th><th>Prior close / reference</th><th>Premarket reference</th>"
        "<th>Gap %</th><th>Premarket shares</th><th>Premarket dollars</th>"
        "<th>Same-time RVOL</th><th>ATR %</th><th>Spread (bps)</th>"
        "<th>Catalyst</th><th>Materiality</th><th>Source tier</th>"
        "<th>First available</th><th>Contradiction / manipulation</th>"
        "<th>Sector / cluster</th><th>Shadow outcome</th>"
        "<th>Exact no-trade / risk reason</th></tr></thead><tbody>"
        + rendered
        + "</tbody></table></div>"
    )


def _premarket_rejection_table(rows: Sequence[object]) -> str:
    if not rows:
        return "<p class='muted'>No rejection counts were recorded.</p>"
    rendered = "".join(
        "<tr><td>" + _safe(_mapping(row).get("reason")) + "</td><td>"
        + _safe(_mapping(row).get("count")) + "</td></tr>"
        for row in rows
    )
    return (
        "<div class='scroll'><table><thead><tr><th>Reason</th><th>Count</th>"
        "</tr></thead><tbody>" + rendered + "</tbody></table></div>"
    )


def render_brain_page(payload: Mapping[str, object]) -> bytes:
    """Render the verified generated wiki without interpreting embedded HTML."""

    brain = _mapping(payload.get("brain"))
    markdown = brain.get("wiki_markdown")
    if not isinstance(markdown, str):
        markdown = "# Brain\n\nMachine memory has not been initialized.\n"
    body = f"""<!doctype html>
<html lang='en'><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>
<title>Alpaca Brain</title><style>
:root{{--bg:#0a1020;--panel:#121b2f;--line:#263451;--text:#edf3ff;--muted:#9eacc6;--accent:#6da8ff}}
*{{box-sizing:border-box}}body{{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 system-ui,-apple-system,Segoe UI,sans-serif}}
main{{max-width:1100px;margin:auto;padding:26px 18px 50px}}a{{color:var(--accent)}}header{{display:flex;justify-content:space-between;gap:18px;align-items:start;margin-bottom:18px}}
.card{{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:16px}}.counts{{color:var(--muted)}}pre{{white-space:pre-wrap;overflow-wrap:anywhere;margin:0;font:13px/1.55 ui-monospace,SFMono-Regular,Consolas,monospace}}
</style></head><body><main><header><div><h1>Brain</h1><p class='counts'>Verified machine memory · generated wiki mirror · read-only</p></div><div><a href='/'>Dashboard</a> · <a href='/approvals'>Draft approvals</a></div></header>
<section class='card'><p class='counts'>Status {_safe(brain.get('status'))} · failures {_safe(brain.get('failure_count'))} · performance {_safe(brain.get('performance_count'))} · lessons {_safe(brain.get('lesson_count'))}</p><pre>{_safe(markdown)}</pre></section>
</main></body></html>"""
    return body.encode("utf-8")


_APPROVAL_ERROR_TEXT: Mapping[str, str] = {
    "forbidden": "The approval token did not match this dashboard session.",
    "confirm": "The confirmation word was not entered exactly.",
    "busy": "Another approval is already running.",
    "invalid": "The draft could not be approved; review the queue entry.",
}


def _approvals_styles() -> str:
    return (
        ":root{--bg:#0a1020;--panel:#121b2f;--line:#263451;--text:#edf3ff;"
        "--muted:#9eacc6;--accent:#6da8ff;--bad:#ff7b7b;--ok:#7be3a8}"
        "*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);"
        "font:14px/1.5 system-ui,-apple-system,Segoe UI,sans-serif}"
        "main{max-width:1100px;margin:auto;padding:26px 18px 50px}a{color:var(--accent)}"
        "header{display:flex;justify-content:space-between;gap:18px;align-items:start;margin-bottom:18px}"
        ".card{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:16px;margin-bottom:14px}"
        ".counts,.muted{color:var(--muted)}.error{color:var(--bad)}.critical{color:var(--bad);font-weight:700}"
        ".routine{color:var(--ok);font-weight:700}"
        "pre{white-space:pre-wrap;overflow-wrap:anywhere;margin:0;font:13px/1.55 ui-monospace,Consolas,monospace}"
        "table{border-collapse:collapse;width:100%}td,th{border-bottom:1px solid var(--line);padding:6px 8px;text-align:left}"
        ".approve{display:flex;gap:10px;align-items:center;margin-top:10px}"
        ".approve input{padding:6px 8px;background:var(--bg);color:var(--text);border:1px solid var(--line);border-radius:8px}"
        ".approve button{padding:7px 14px;background:var(--accent);color:#06101f;border:0;border-radius:8px;font-weight:700;cursor:pointer}"
    )


def render_approvals_page(
    payload: Mapping[str, object],
    *,
    queue: Sequence[QueueEntry] | None,
    jobs: Sequence[ApprovalJob],
    csrf_token: str,
    controls_enabled: bool,
    error: str | None,
    draft_detail_route: str | None = None,
    confirmation_word: str = "apply",
) -> bytes:
    """Render the pending-drafts queue with human-gated approval forms."""
    if confirmation_word not in {"apply", "approve"}:
        raise ValueError("approval confirmation word is invalid")
    cards: list[str] = []
    if queue is not None:
        for entry in queue:
            title = _safe(entry.draft_id or entry.file)
            verdict = (
                "<span class='critical'>SAFETY_CRITICAL</span>"
                if entry.verdict == "SAFETY_CRITICAL"
                else "<span class='routine'>ROUTINE</span>"
            )
            reseal = " &middot; reseal" if entry.requires_reseal else ""
            if entry.error is not None:
                action = "<p class='error'>INVALID: " + _safe(entry.error) + "</p>"
            elif controls_enabled:
                action = (
                    "<form method='post' action='/api/draft-approvals' class='approve'>"
                    + "<input type='hidden' name='csrf' value='"
                    + _safe(csrf_token)
                    + "'><input type='hidden' name='draft_id' value='"
                    + _safe(entry.draft_id or "")
                    + "'><label>type <code>"
                    + _safe(confirmation_word)
                    + "</code> to approve "
                    + "<input name='confirm' autocomplete='off' required></label>"
                    + "<button type='submit'>Approve</button></form>"
                )
            else:
                action = "<p class='muted'>approvals unavailable in this read-only view</p>"
            critical = ""
            if entry.safety_critical_files:
                critical = (
                    "<p class='muted'>critical paths: "
                    + _safe(", ".join(entry.safety_critical_files))
                    + "</p>"
                )
            detail = ""
            if draft_detail_route is not None and entry.draft_id is not None:
                detail = (
                    "<p><a href='"
                    + _safe(draft_detail_route + quote(entry.draft_id, safe=""))
                    + "'>Review complete verified draft JSON</a></p>"
                )
            cards.append(
                "<section class='card'><h2>"
                + title
                + " "
                + verdict
                + reseal
                + "</h2><p>"
                + _safe(entry.summary)
                + "</p>"
                + critical
                + detail
                + action
                + "</section>"
            )
    if queue is None:
        queue_html = "<p class='muted'>The approvals backend is unavailable.</p>"
    elif not cards:
        queue_html = "<p class='muted'>No pending framework drafts.</p>"
    else:
        queue_html = "".join(cards)
    notice = ""
    if error is not None:
        notice = (
            "<p class='error'>"
            + _safe(_APPROVAL_ERROR_TEXT.get(error, _APPROVAL_ERROR_TEXT["invalid"]))
            + "</p>"
        )
    job_rows = "".join(
        "<tr><td><a href='/approvals/job?id="
        + _safe(job.job_id)
        + "'>"
        + _safe(job.job_id)
        + "</a></td><td>"
        + _safe(job.draft_id)
        + "</td><td>"
        + _safe(job.state)
        + "</td><td>"
        + _safe(job.started_at_utc)
        + "</td></tr>"
        for job in jobs
    )
    jobs_html = (
        "<table><thead><tr><th>Job</th><th>Draft</th><th>State</th><th>Started</th>"
        "</tr></thead><tbody>" + job_rows + "</tbody></table>"
        if job_rows
        else "<p class='muted'>No approval jobs yet.</p>"
    )
    skeleton = """<!doctype html>
<html lang='en'><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>
<title>Draft approvals</title><style>__STYLES__</style></head><body><main>
<header><div><h1>Framework draft approvals</h1><p class='counts'>human-gated &middot; typed confirmation &middot; scratch battery before any live change</p></div><div><a href='/'>Dashboard</a> &middot; <a href='/brain'>Brain</a></div></header>
__NOTICE__
__QUEUE__
<h2>Approval jobs</h2>
<section class='card'>__JOBS__</section>
</main></body></html>"""
    page = (
        skeleton.replace("__STYLES__", _approvals_styles())
        .replace("__NOTICE__", notice)
        .replace("__QUEUE__", queue_html)
        .replace("__JOBS__", jobs_html)
    )
    return page.encode("utf-8")


def render_approval_job_page(job: ApprovalJob | None, *, job_id: str) -> bytes:
    """Render one approval job; refreshes while the applier is running."""
    if job is None:
        refresh = ""
        content = (
            "<section class='card'><p class='muted'>Unknown or invalid approval job: "
            + _safe(job_id)
            + "</p></section>"
        )
    else:
        refresh = (
            "<meta http-equiv='refresh' content='5'>" if job.state == "RUNNING" else ""
        )
        content = (
            "<section class='card'><h2>Job "
            + _safe(job.job_id)
            + "</h2><p>draft "
            + _safe(job.draft_id)
            + " &middot; state <strong>"
            + _safe(job.state)
            + "</strong></p><p class='muted'>started "
            + _safe(job.started_at_utc)
            + " &middot; finished "
            + _safe(job.finished_at_utc)
            + " &middot; exit "
            + _safe(job.exit_code)
            + "</p><pre>"
            + _safe(job.detail)
            + "</pre></section>"
        )
    skeleton = """<!doctype html>
<html lang='en'><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>__REFRESH__
<title>Approval job</title><style>__STYLES__</style></head><body><main>
<header><div><h1>Approval job</h1></div><div><a href='/approvals'>Approvals</a> &middot; <a href='/'>Dashboard</a></div></header>
__CONTENT__
</main></body></html>"""
    page = (
        skeleton.replace("__REFRESH__", refresh)
        .replace("__STYLES__", _approvals_styles())
        .replace("__CONTENT__", content)
    )
    return page.encode("utf-8")


def render_dashboard(payload: Mapping[str, object]) -> bytes:
    view = _mapping(payload.get("operator_view"))
    refresh = _mapping(payload.get("dashboard_refresh"))
    safety = _mapping(view.get("safety"))
    models = _mapping(view.get("models"))
    champion = _mapping(models.get("champion"))
    research = _mapping(view.get("research"))
    evaluation = _mapping(view.get("evaluation"))
    historical_capture = _mapping(view.get("historical_capture"))
    meta_training = _mapping(view.get("meta_training"))
    price = _mapping(research.get("price_only"))
    sentiment = _mapping(research.get("sentiment_incremental"))
    pipeline = _mapping(view.get("pipeline"))
    market = _mapping(view.get("market"))
    scheduler = _mapping(view.get("scheduler"))
    autonomy = _mapping(view.get("autonomy"))
    reconciliation = _mapping(view.get("reconciliation"))
    risk_budget = _mapping(view.get("risk_budget"))
    premarket_watchlist = _mapping(view.get("premarket_watchlist"))
    advancement_evidence = _mapping(view.get("advancement_evidence"))
    ladder_evaluation = _mapping(advancement_evidence.get("ladder_evaluation"))
    clock_skew = _mapping(advancement_evidence.get("clock_skew"))
    soak_evidence = _mapping(advancement_evidence.get("soak_evidence"))
    terminal_session_rows = (
        _kv(
            "Terminal session receipt status",
            autonomy.get("terminal_session_failure_status"),
        )
        + _kv(
            "Terminal session receipt reason",
            autonomy.get("terminal_session_failure_reason"),
        )
        + _kv(
            "Terminal session receipt at",
            autonomy.get("terminal_session_failure_at_utc"),
        )
    )
    later_watchdog_rows = (
        _kv("Later Watchdog recovery status", autonomy.get("later_watchdog_status"))
        + _kv("Later Watchdog recovery reason", autonomy.get("later_watchdog_reason"))
        + _kv("Later Watchdog recovery at", autonomy.get("later_watchdog_at_utc"))
        + _kv(
            "Watchdog recovery authority",
            autonomy.get("later_watchdog_authority"),
        )
    )

    challenger_rows = "".join(
        "<tr><td>" + _safe(_mapping(row).get("artifact_id")) + "</td><td>"
        + _pill(_mapping(row).get("lifecycle_state")) + "</td><td>"
        + _safe(_mapping(row).get("score")) + "</td><td>"
        + _safe(_mapping(row).get("reason_code")) + "</td></tr>"
        for row in _items(models.get("challengers"))
    )
    challengers = (
        "<div class='scroll'><table><thead><tr><th>Challenger</th><th>State</th>"
        "<th>Score</th><th>Reason</th></tr></thead><tbody>" + challenger_rows
        + "</tbody></table></div>"
        if challenger_rows
        else "<p class='muted'>No challengers registered.</p>"
    )

    job_rows = "".join(
        "<tr><td>" + _safe(_mapping(job).get("job_name")) + "</td><td>"
        + _pill(_mapping(job).get("status")) + "</td><td>"
        + _safe(_mapping(job).get("scheduled_for_utc")) + "</td><td>"
        + _safe(_mapping(job).get("trial_count")) + "</td><td>"
        + _safe(_mapping(job).get("labels_finalized")) + "</td></tr>"
        for job in _items(scheduler.get("jobs"))
    )
    jobs = (
        "<div class='scroll'><table><thead><tr><th>Job</th><th>Status</th>"
        "<th>Scheduled</th><th>Trials</th><th>Labels</th></tr></thead><tbody>"
        + job_rows + "</tbody></table></div>"
        if job_rows
        else "<p class='muted'>No scheduler run has been recorded.</p>"
    )
    premarket_candidates = _premarket_candidate_table(
        _items(premarket_watchlist.get("candidates"))
    )
    premarket_rejections = _premarket_rejection_table(
        _items(premarket_watchlist.get("rejection_counts"))
    )
    ladder_empty = (
        "<p class='muted'>No ladder evaluation has been recorded.</p>"
        if ladder_evaluation.get("status") == _NOT_RUN
        else ""
    )

    body = f"""<!doctype html>
<html lang='en'><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'><meta http-equiv='refresh' content='5'>
<title>Alpaca Adaptive V4</title>
<style>
:root{{--bg:#0a1020;--panel:#121b2f;--line:#263451;--text:#edf3ff;--muted:#9eacc6;--accent:#6da8ff;--good:#2fd49b;--warn:#ffc857;--bad:#ff6b75}}
*{{box-sizing:border-box}}body{{margin:0;background:var(--bg);color:var(--text);font:14px/1.45 system-ui,-apple-system,Segoe UI,sans-serif}}
main{{max-width:1180px;margin:auto;padding:26px 18px 50px}}header{{display:flex;gap:18px;align-items:flex-start;justify-content:space-between;margin-bottom:20px}}
h1{{font-size:24px;margin:0 0 4px}}h2{{font-size:16px;margin:0 0 13px}}h3{{font-size:13px;color:var(--muted);text-transform:uppercase;letter-spacing:.08em;margin:18px 0 8px}}
p{{margin:5px 0}}.muted{{color:var(--muted)}}.grid{{display:grid;grid-template-columns:repeat(12,1fr);gap:14px}}.card{{grid-column:span 6;background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:16px;min-width:0}}.wide{{grid-column:span 12}}.third{{grid-column:span 4}}
.pill{{display:inline-block;border:1px solid var(--line);border-radius:999px;padding:3px 9px;font-size:12px;font-weight:700}}.pill.good{{color:var(--good)}}.pill.warn{{color:var(--warn)}}.pill.bad{{color:var(--bad)}}.pill.neutral{{color:var(--muted)}}
.kv{{display:flex;justify-content:space-between;gap:12px;border-bottom:1px solid var(--line);padding:7px 0}}.kv span{{color:var(--muted)}}.kv strong{{text-align:right;overflow-wrap:anywhere}}ul{{margin:7px 0 0;padding-left:20px}}li{{margin:3px 0}}
.funnel{{display:grid;grid-template-columns:repeat(4,1fr);gap:8px}}.number{{background:#0d1628;border:1px solid var(--line);border-radius:9px;padding:12px;text-align:center}}.number strong{{display:block;font-size:23px;color:var(--accent)}}
.scroll{{overflow-x:auto}}table{{width:100%;border-collapse:collapse}}th,td{{text-align:left;border-bottom:1px solid var(--line);padding:8px;white-space:nowrap}}th{{color:var(--muted);font-size:12px}}details{{margin-top:14px}}pre{{white-space:pre-wrap;overflow-wrap:anywhere;background:#070c16;padding:14px;border-radius:8px;color:#b9c7df}}
@media(max-width:760px){{.card,.third{{grid-column:span 12}}header{{display:block}}.funnel{{grid-template-columns:repeat(2,1fr)}}}}
</style></head><body><main>
<header><div><h1>Alpaca Adaptive V4</h1><p class='muted'>Local operator view · read-only · no manual order entry · <a href='/brain' style='color:var(--accent)'>Brain</a> · <a href='/approvals' style='color:var(--accent)'>Approvals</a></p><p class='muted'>Snapshot {_safe(refresh.get('status'))} · {_safe(refresh.get('observed_at_utc'))}</p></div>{_pill(safety.get('status'))}</header>
<div class='grid'>
<section class='card'><h2>Safety &amp; runtime</h2>
{_kv('Mode', safety.get('mode'))}{_kv('Paper only', safety.get('paper_only'))}{_kv('Live routing', safety.get('live_order_routing'))}{_kv('Kill switch', safety.get('kill_switch'))}
{_kv('Orders submitted', safety.get('orders_submitted'))}{_kv('Paper fills', safety.get('paper_fills_observed'))}
<h3>Blocking conditions</h3>{_list(_items(safety.get('blocked_preconditions')), empty='No blocking condition was supplied.')}</section>
<section class='card'><h2>Model registry</h2>
{_kv('Champion', champion.get('artifact_id'))}{_kv('Lifecycle', champion.get('lifecycle_state'))}{_kv('Source', champion.get('source'))}{_kv('Reason', champion.get('reason_code'))}
<h3>Failed promotion gates</h3>{_list(_items(models.get('failed_gates')), empty='Gate evaluation not run or no failures supplied.')}
<h3>Challengers</h3>{challengers}</section>
<section class='card wide'><h2>Premarket Watchlist</h2>
<p class='muted'>Separate dynamic-stock shadow lane · read-only · results are not combined with ETF P&amp;L</p>
<div class='grid'><div class='third'>
{_kv('Scanner status', premarket_watchlist.get('status'))}{_kv('Feed', premarket_watchlist.get('feed'))}{_kv('Authority', premarket_watchlist.get('authority'))}{_kv('Edge claim', premarket_watchlist.get('edge_claim'))}
{_kv('Evidence classification', premarket_watchlist.get('evidence_classification'))}{_kv('Capture architecture', premarket_watchlist.get('capture_architecture'))}{_kv('Cutoff capture complete', premarket_watchlist.get('cutoff_capture_complete'))}
{_kv('Stock paper orders', premarket_watchlist.get('individual_stock_paper_orders'))}{_kv('Live money', premarket_watchlist.get('live_money'))}</div>
<div class='third'>{_kv('Market-data plan', premarket_watchlist.get('market_data_plan'))}{_kv('Scanner data', premarket_watchlist.get('scanner_data_status'))}{_kv('Promotion eligibility', premarket_watchlist.get('promotion_eligibility'))}
{_kv('Session', premarket_watchlist.get('session_date'))}{_kv('Observation start', premarket_watchlist.get('observation_start_utc'))}{_kv('Freeze timestamp', premarket_watchlist.get('freeze_timestamp_utc'))}</div>
<div class='third'>{_kv('Denominator source', premarket_watchlist.get('denominator_source'))}{_kv('Base universe', premarket_watchlist.get('base_universe_count'))}{_kv('Causal observations', premarket_watchlist.get('observation_count'))}{_kv('Eligible', premarket_watchlist.get('eligible_count'))}{_kv('Final watchlist', premarket_watchlist.get('final_watchlist_count'))}{_kv('Eligible retained beyond top five', premarket_watchlist.get('retained_eligible_count'))}{_kv('Preliminary cohort shortlist', premarket_watchlist.get('capture_shortlist_count'))}{_kv('Shortlist classification', premarket_watchlist.get('capture_shortlist_classification'))}
{_kv('Valid from', premarket_watchlist.get('valid_from_utc'))}{_kv('Expires', premarket_watchlist.get('expires_at_utc'))}{_kv('Watchlist hash', premarket_watchlist.get('artifact_sha256'))}{_kv('Provider audit hash', premarket_watchlist.get('provider_scan_artifact_sha256'))}</div></div>
<h3>Current scanner reasons</h3>{_list(_items(premarket_watchlist.get('provider_scan_reason_codes')), empty='No provider-scan reason was recorded.')}
<h3>Final top-five symbols</h3>{_list(_items(premarket_watchlist.get('final_top_five_symbols')), empty='No final symbols were recorded.')}
<h3>Cohort cutoff shortlist (preliminary, not full V10)</h3>{_list(_items(premarket_watchlist.get('capture_shortlist_top_five_symbols')), empty='No preliminary cohort symbols were recorded.')}
{premarket_candidates}
<h3>Rejection counts by reason</h3>{premarket_rejections}</section>
<section class='card wide'><h2>V8 percentage-equity risk budget</h2>
<p class='muted'>Read-only causal evidence. Buying power is a final broker-availability constraint, not intended deployment.</p>
<div class='grid'><div class='third'>
{_risk_kv('Budget status', risk_budget.get('status'))}{_risk_kv('Observed at', risk_budget.get('observed_at_utc'))}{_risk_kv('Active risk stage', risk_budget.get('active_risk_stage'))}
{_risk_kv('Current equity', risk_budget.get('current_equity'), kind='money')}{_risk_kv('Start-of-day equity', risk_budget.get('start_of_day_equity'), kind='money')}{_risk_kv('Effective risk equity', risk_budget.get('effective_risk_equity'), kind='money')}{_risk_kv('Paper risk-capital ceiling', risk_budget.get('paper_risk_capital_ceiling'), kind='money')}
{_risk_kv('High-water equity', risk_budget.get('high_water_equity'), kind='money')}{_risk_kv('Current drawdown', risk_budget.get('current_drawdown'), kind='percent')}</div>
<div class='third'>
{_risk_kv('Risk per trade', risk_budget.get('risk_per_trade_pct'), kind='percent')}{_risk_kv('Risk per trade ($)', risk_budget.get('risk_per_trade_amount'), kind='money')}
{_risk_kv('Max position notional', risk_budget.get('max_position_notional_pct'), kind='percent')}{_risk_kv('Max position notional ($)', risk_budget.get('max_position_notional_amount'), kind='money')}
{_risk_kv('Buying power (final constraint only)', risk_budget.get('buying_power'), kind='money')}
{_risk_kv('Soft daily-loss threshold', risk_budget.get('soft_daily_loss_pct'), kind='percent')}{_risk_kv('Soft daily-loss threshold ($)', risk_budget.get('soft_daily_loss_amount'), kind='money')}
{_risk_kv('Hard daily-loss threshold', risk_budget.get('hard_daily_loss_pct'), kind='percent')}{_risk_kv('Hard daily-loss threshold ($)', risk_budget.get('hard_daily_loss_amount'), kind='money')}</div>
<div class='third'>
{_risk_kv('Symbol gross exposure', risk_budget.get('symbol_gross_exposure'), kind='money')}{_risk_kv('Cluster gross exposure', risk_budget.get('cluster_gross_exposure'), kind='money')}{_risk_kv('Total gross exposure', risk_budget.get('total_gross_exposure'), kind='money')}
{_risk_kv('Symbol open risk', risk_budget.get('symbol_open_risk'), kind='money')}{_risk_kv('Cluster open risk', risk_budget.get('cluster_open_risk'), kind='money')}{_risk_kv('Total open risk', risk_budget.get('total_open_risk'), kind='money')}
{_risk_kv('Pending-order risk', risk_budget.get('pending_order_risk'), kind='money')}{_risk_kv('Realized daily P&L', risk_budget.get('realized_session_pnl'), kind='money')}{_risk_kv('Unrealized daily P&L', risk_budget.get('unrealized_session_pnl'), kind='money')}{_risk_kv('Latest risk decision', risk_budget.get('decision_action'))}</div></div>
<div class='grid'><div class='card third'><h3>Risk rejection reasons</h3>{_risk_evidence_list(risk_budget.get('rejection_reasons'), empty='No rejection reason was recorded.')}</div>
<div class='card third'><h3>Binding cap</h3>{_risk_evidence_list(risk_budget.get('binding_caps'), empty='No binding cap was recorded.')}</div>
<div class='card third'><h3>Buying-power role</h3><p>{_safe(risk_budget.get('buying_power_role'))}</p></div></div></section>
<section class='card wide'><h2>Research: price-only vs sentiment</h2>
<div class='grid'><div class='third'>{_kv('Research state', research.get('status'))}{_kv('Report state', research.get('report_status'))}{_kv('Report hash', research.get('report_sha256'))}</div>
<div class='third'>{_kv('Price-only', price.get('status'))}{_kv('Sentiment incremental', sentiment.get('status'))}</div>
<div class='third'>{_kv('Sessions', research.get('sessions'))}{_kv('Trials', research.get('trial_count'))}{_kv('Failed trials', research.get('failed_trial_count'))}{_kv('Edge claim', research.get('edge_claim'))}{_kv('Paper fills used as labels', research.get('paper_fills_used_as_alpha_labels'))}</div></div>
{_metrics_table(_mapping(price.get('metrics')), _mapping(sentiment.get('metrics')))}
<h3>Cost &amp; execution scenarios</h3>{_scenario_table(_items(research.get('scenarios')))}
<h3>Frozen strategy evaluation bundle</h3><div class='grid'>
<div class='third'>{_kv('Evaluation state', evaluation.get('status'))}{_kv('Gate result', evaluation.get('gate_result'))}{_kv('Edge claim', evaluation.get('edge_claim'))}</div>
<div class='third'>{_kv('Adaptive authority', evaluation.get('adaptive_model_authority'))}{_kv('Automatic promotion', evaluation.get('automatic_promotion'))}</div>
<div class='third'>{_kv('Bundle hash', evaluation.get('bundle_sha256'))}{_kv('Artifact hash', evaluation.get('artifact_sha256'))}{_kv('Input hash', evaluation.get('input_manifest_sha256'))}{_kv('Evaluator source hash', evaluation.get('evaluator_implementation_sha256'))}</div></div>
<h3>Research blockers</h3>{_list(_items(research.get('reason_codes')), empty='No research blocker was supplied.')}</section>
<section class='card'><h2>Historical research capture</h2>
{_kv('Status', historical_capture.get('status'))}{_kv('Classification', historical_capture.get('classification'))}{_kv('Session', historical_capture.get('session_date'))}{_kv('Symbol', historical_capture.get('symbol'))}{_kv('Feed', historical_capture.get('feed'))}{_kv('Early close', historical_capture.get('is_early_close'))}
{_kv('One-minute bars', historical_capture.get('bars'))}{_kv('Source quotes', historical_capture.get('quotes'))}{_kv('Selected quotes', historical_capture.get('selected_quotes'))}{_kv('Fixture events', historical_capture.get('fixture_events'))}{_kv('Fixture hash', historical_capture.get('fixture_sha256'))}</section>
<section class='card'><h2>Adaptive meta-labeler</h2>
{_kv('Dataset state', meta_training.get('dataset_status'))}{_kv('Mature observations', meta_training.get('dataset_observations'))}{_kv('No-candidate sessions', meta_training.get('dataset_no_candidate_sessions'))}{_kv('Label source', meta_training.get('label_source'))}{_kv('Paper fills used as labels', meta_training.get('paper_fills_used_as_labels'))}
{_kv('Training state', meta_training.get('status'))}{_kv('Artifact', meta_training.get('artifact_id'))}{_kv('Authority', meta_training.get('authority'))}{_kv('Evidence eligible', meta_training.get('evidence_eligible'))}{_kv('Automatic promotion', meta_training.get('automatic_promotion'))}
{_kv('Sealed-test rows', meta_training.get('test_count'))}{_kv('Test log loss', meta_training.get('test_log_loss'))}{_kv('Baseline log loss', meta_training.get('baseline_log_loss'))}{_kv('Test utility', meta_training.get('test_utility'))}{_kv('Baseline utility', meta_training.get('baseline_utility'))}
<h3>Training gates</h3>{_list(_items(meta_training.get('reason_codes')), empty='No meta-training blocker was supplied.')}</section>
<section class='card'><h2>Decision funnel</h2><p class='muted'>{_safe(pipeline.get('status'))}</p>
<div class='funnel'><div class='number'><strong>{_safe(pipeline.get('candidates'))}</strong>Candidates</div><div class='number'><strong>{_safe(pipeline.get('risk_decisions'))}</strong>Risk decisions</div><div class='number'><strong>{_safe(pipeline.get('intents'))}</strong>Intents</div><div class='number'><strong>{_safe(pipeline.get('executions'))}</strong>Executions</div></div>
{_kv('Scenario', pipeline.get('scenario'))}{_kv('Deterministic replay', pipeline.get('determinism_verified'))}</section>
  <section class='card'><h2>Market &amp; data</h2>
  {_kv('Mode', market.get('mode'))}{_kv('Feed', market.get('feed'))}{_kv('Feed health', market.get('feed_status'))}{_kv('Session binding', market.get('session'))}{_kv('Stream', market.get('stream_status'))}{_kv('Bar authority', market.get('decision_authority'))}{_kv('Quote authority', market.get('quote_authority'))}{_kv('Startup bound', market.get('startup_bound'))}{_kv('Freshness', market.get('freshness_status'))}{_kv('Data age (seconds)', market.get('age_seconds'))}{_kv('Connection evidence', market.get('connection_evidence_level'))}{_kv('Fallback reason', market.get('degraded_reason'))}{_kv('Observed at', market.get('observed_at_utc'))}</section>
  <section class='card wide'><h2>Autonomous paper operation</h2><div class='grid'>
  <div class='third'>{_kv('Strategy specification', autonomy.get('strategy_specification'))}{_kv('Durable state', autonomy.get('state'))}{_kv('Paper execution path', autonomy.get('paper_execution_path'))}{_kv('Deterministic canary', autonomy.get('deterministic_canary'))}</div>
  <div class='third'>{_kv('Adaptive shadow', autonomy.get('adaptive_shadow'))}{_kv('Adaptive champion', autonomy.get('adaptive_champion'))}{_kv('Scheduler', autonomy.get('autonomous_scheduler'))}{_kv('Control plane', autonomy.get('control_plane'))}</div>
  <div class='third'>{_kv('Paper order authority', autonomy.get('paper_order_authority'))}{_kv('Live-money authority', autonomy.get('live_money_authority'))}{_kv('Edge claim', autonomy.get('edge_claim'))}{_kv('Full autonomy proof', autonomy.get('full_autonomy'))}</div></div>
  {_kv('Current session', autonomy.get('session_display'))}{_kv('Symbols remaining', autonomy.get('session_symbols_remaining'))}{_kv('Full-autonomy reason', autonomy.get('full_autonomy_reason'))}{_kv('Controller safety reason' if _is_dangerous_autonomy_state(autonomy.get('state')) else 'Controller reason', autonomy.get('controller_reason'))}{_kv('Runtime platform', autonomy.get('runtime_platform'))}{_kv('Runtime installation', autonomy.get('runtime_installation'))}{_kv('Runtime host contract', autonomy.get('runtime_host_contract'))}{_kv('Installation receipt valid', autonomy.get('runtime_installation_receipt_valid'))}{_kv('Due machine jobs', autonomy.get('due_job_count'))}{_kv('Latest trusted phase', autonomy.get('latest_phase'))}{_kv('Latest trusted reason', autonomy.get('latest_reason'))}{terminal_session_rows}{later_watchdog_rows}</section>
  <section class='card'><h2>Advancement evidence</h2>
  {_kv('Ladder evaluation', ladder_evaluation.get('status'))}{_kv('Decision', ladder_evaluation.get('decision'))}{_kv('Receipt age (seconds)', ladder_evaluation.get('age_seconds'))}{_kv('Receipt hash prefix', ladder_evaluation.get('receipt_hash_prefix'))}
  {_kv('Clock-skew status', clock_skew.get('status'))}{_kv('Last observation age (seconds)', clock_skew.get('last_observation_age_seconds'))}{_kv('Last-ten breach count', clock_skew.get('breach_count'))}
  {_kv('Soak evidence', soak_evidence.get('status'))}{_kv('Last soak report date (UTC)', soak_evidence.get('report_date_utc'))}
  {ladder_empty}</section>
  <section class='card'><h2>Scheduler</h2>{_kv('Status', scheduler.get('status'))}{_kv('Recorded jobs', scheduler.get('job_count'))}{jobs}</section>
<section class='card'><h2>Reconciliation &amp; owned exposure</h2>
{_kv('Status', reconciliation.get('status'))}{_kv('Runtime ledger', reconciliation.get('runtime_ledger_created'))}{_kv('Broker truth queried', reconciliation.get('broker_truth_queried'))}{_kv('Owned open orders', reconciliation.get('owned_open_orders'))}{_kv('Owned positions', reconciliation.get('owned_positions'))}{_kv('Owned quantity', reconciliation.get('owned_quantity'))}{_kv('Owned gross exposure', reconciliation.get('owned_gross_exposure'))}{_kv('Reason', reconciliation.get('reason_code'))}</section>
</div></main></body></html>"""
    return body.encode("utf-8")


def build_server(
    state: DashboardState,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    allow_controls: bool = False,
    allow_draft_application: bool | None = None,
    allow_kill_switch: bool | None = None,
    auth_token: str | None = None,
    csrf_token: str | None = None,
    on_kill: Callable[[], None] | None = None,
    approvals: DraftApprovalBackend | None = None,
    draft_exporter: DraftExportCallback | None = None,
    draft_loader: DraftExportCallback | None = None,
    draft_queue_loader: DraftQueueCallback | None = None,
) -> tuple[ThreadingHTTPServer, str, str]:
    bind_host = validate_bind(host)
    if not 0 <= port <= 65535:
        raise ValueError("invalid dashboard port")
    if draft_exporter is not None and draft_loader is not None:
        raise ValueError("supply only one draft export callback")
    if allow_draft_application is None:
        allow_draft_application = bool(allow_controls)
    if allow_kill_switch is None:
        allow_kill_switch = bool(allow_controls)
    export_callback = draft_exporter or draft_loader
    queue_callback = draft_queue_loader
    if queue_callback is None and export_callback is not None and approvals is not None:
        queue_callback = approvals.queue
    auth = auth_token or secrets.token_urlsafe(32)
    csrf = csrf_token or secrets.token_urlsafe(32)

    class Handler(BaseHTTPRequestHandler):
        server_version = "AAB4Dashboard/3"

        def log_message(self, format: str, *args: object) -> None:
            # Avoid request headers, tokens, and untrusted content in logs.
            return

        def _send_json(self, status: HTTPStatus, payload: Mapping[str, object]) -> None:
            body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def _send_draft_export(self, selector: str) -> None:
            if export_callback is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                return
            try:
                exported = export_callback(selector)
            except Exception:
                # The callback is operator-owned local state.  Never disclose
                # its exception text, source paths, or provider details.
                exported = None
            body = _coerce_exported_draft(exported, selector)
            if body is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "draft_not_found"})
                return
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header(
                "Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'"
            )
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def _send_draft_queue(self) -> None:
            if queue_callback is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                return
            try:
                projected: list[dict[str, object]] = []
                for entry in queue_callback():
                    if len(projected) >= _MAX_DRAFT_QUEUE_ITEMS:
                        break
                    if isinstance(entry, QueueEntry):
                        projected.append(_draft_queue_entry_payload(entry))
            except Exception:
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"error": "draft_queue_unavailable"},
                )
                return
            while True:
                body = json.dumps(
                    {"drafts": projected},
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ).encode("utf-8")
                if len(body) <= _MAX_DRAFT_QUEUE_BYTES or not projected:
                    break
                projected.pop()
            if len(body) > _MAX_DRAFT_QUEUE_BYTES:
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"error": "draft_queue_too_large"},
                )
                return
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header(
                "Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'"
            )
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def do_OPTIONS(self) -> None:
            self.send_response(HTTPStatus.METHOD_NOT_ALLOWED)
            self.end_headers()

        def do_GET(self) -> None:
            if not _valid_loopback_host_header(self.headers.get("Host", "")):
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "host_rejected"})
                return
            path = urlsplit(self.path).path
            if path in {"/api/drafts", "/api/drafts/"}:
                self._send_draft_queue()
                return
            if path.startswith("/api/drafts/"):
                selector = _draft_selector_from_path(path)
                if export_callback is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                elif selector is None:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST, {"error": "invalid_selector"}
                    )
                else:
                    self._send_draft_export(selector)
                return
            if path == "/api/health":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "approvals_route": approvals is not None,
                        "controls_enabled": bool(
                            allow_draft_application or allow_kill_switch
                        ),
                        "draft_application_enabled": bool(allow_draft_application),
                        "kill_switch_enabled": bool(allow_kill_switch),
                        "protocol": _DASHBOARD_HEALTH_PROTOCOL,
                        "read_only": not (
                            allow_draft_application or allow_kill_switch
                        ),
                        "status": "ok",
                    },
                )
                return
            if path == "/api/status":
                self._send_json(HTTPStatus.OK, state.sanitized())
                return
            if path not in {"/", "/brain", "/approvals", "/approvals/job"}:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                return
            snapshot = state.sanitized()
            if path == "/approvals":
                query = parse_qs(urlsplit(self.path).query)
                error = query.get("error", [None])[0]
                if error is not None and error not in _APPROVAL_ERROR_TEXT:
                    error = "invalid"
                page = render_approvals_page(
                    snapshot,
                    queue=None if approvals is None else approvals.queue(),
                    jobs=() if approvals is None else tuple(approvals.list_jobs()),
                    csrf_token=csrf,
                    controls_enabled=bool(
                        allow_draft_application and approvals is not None
                    ),
                    error=error,
                )
            elif path == "/approvals/job":
                query = parse_qs(urlsplit(self.path).query)
                job_id = query.get("id", [""])[0]
                job = None if approvals is None else approvals.get(job_id)
                page = render_approval_job_page(job, job_id=job_id)
            elif path == "/brain":
                page = render_brain_page(snapshot)
            else:
                page = render_dashboard(snapshot)
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(page)))
            self.send_header("Cache-Control", "no-store")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'",
            )
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(page)

        def _redirect(self, location: str) -> None:
            self.send_response(HTTPStatus.SEE_OTHER)
            self.send_header("Location", location)
            self.send_header("Content-Length", "0")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()

        def _handle_draft_approval(self) -> None:
            if not allow_draft_application or approvals is None:
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "read_only"})
                return
            host_header = self.headers.get("Host", "")
            if not _valid_loopback_host_header(host_header):
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "host_rejected"})
                return
            try:
                length = int(self.headers.get("Content-Length", ""))
            except ValueError:
                length = -1
            if not 0 < length <= 16384:
                self._send_json(
                    HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "body_size"}
                )
                return
            previous_timeout = self.connection.gettimeout()
            try:
                self.connection.settimeout(_APPROVAL_BODY_READ_TIMEOUT_SECONDS)
                body_bytes = self.rfile.read(length)
            except OSError:
                body_bytes = b""
            finally:
                self.connection.settimeout(previous_timeout)
            if len(body_bytes) != length:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "body_incomplete"})
                return
            content_type = self.headers.get("Content-Type", "")
            media_type = content_type.partition(";")[0].strip().lower()
            if media_type != "application/x-www-form-urlencoded":
                self._send_json(
                    HTTPStatus.UNSUPPORTED_MEDIA_TYPE, {"error": "content_type"}
                )
                return
            body = body_bytes.decode("utf-8", errors="replace")
            try:
                fields = parse_qs(body, keep_blank_values=True, max_num_fields=8)
            except ValueError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "form_invalid"})
                return
            draft_id = fields.get("draft_id", [""])[0]
            token = fields.get("csrf", [""])[0]
            confirm = fields.get("confirm", [""])[0]
            if not token or not secrets.compare_digest(token, csrf):
                self._redirect("/approvals?error=forbidden")
                return
            try:
                job = approvals.start(draft_id, confirm)
            except DraftApprovalError as exc:
                message = str(exc)
                if "confirmation" in message:
                    code = "confirm"
                elif "another approval" in message:
                    code = "busy"
                else:
                    code = "invalid"
                self._redirect(f"/approvals?error={code}")
                return
            self._redirect(f"/approvals/job?id={job.job_id}")

        def do_POST(self) -> None:
            path = urlsplit(self.path).path
            if path == "/api/draft-approvals":
                self._handle_draft_approval()
                return
            if path != "/api/kill-switch":
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                return
            if not allow_kill_switch:
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "read_only"})
                return
            if not _valid_loopback_host_header(self.headers.get("Host", "")):
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "host_rejected"})
                return
            supplied_auth = self.headers.get("Authorization", "")
            supplied_csrf = self.headers.get("X-CSRF-Token", "")
            auth_ok = secrets.compare_digest(supplied_auth, f"Bearer {auth}")
            csrf_ok = secrets.compare_digest(supplied_csrf, csrf)
            if not auth_ok or not csrf_ok:
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "unauthorized"})
                return
            state.killed = True
            if on_kill is not None:
                on_kill()
            self._send_json(HTTPStatus.OK, {"status": "kill_switch_engaged"})

    return _ExclusiveThreadingHTTPServer((bind_host, port), Handler), auth, csrf
