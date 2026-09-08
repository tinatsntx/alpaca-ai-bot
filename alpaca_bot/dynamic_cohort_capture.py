"""Causal Basic/IEX cutoff capture for one frozen 30-stock shadow cohort.

This module is deliberately broker-neutral.  It imports only read-only market
data types and has no account, order, intent, executor, position, or paper/live
routing capability.  The frozen ETF production lane is not changed.

The provider path connects one IEX websocket before a minute-boundary handoff,
backfills 04:00 New York through that handoff with fixed-origin GET requests,
and retains streamed trades and quotes through the exact 09:25 New York
cutoff.  A disconnect, incomplete subscription, late start, incomplete
backfill, clock regression, or stale cutoff quote fails the whole cohort to
``NO_WATCHLIST``.  A successful result is still only a capture shortlist: the
strict full-market V10 trial and all of its security, catalyst, RVOL, ATR, and
promotion gates remain separate and blocked.
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Callable, Mapping, Sequence
from zoneinfo import ZoneInfo

from .data import Feed
from .domain import canonical_json, finite_decimal, require_symbol, require_utc
from .dynamic_market_data_adapter import (
    AlpacaDynamicMarketDataRest,
    BoundStockBar,
    DynamicMarketDataAdapterError,
    bind_official_calendar,
    bind_stock_bars,
    bind_stock_snapshots,
    build_official_calendar_request,
    build_stock_bars_request,
    build_stock_snapshots_request,
)


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
CAPTURE_SCHEMA = "dynamic-cohort-cutoff-capture-v1"
CAPTURE_POINTER_SCHEMA = "dynamic-cohort-cutoff-capture-pointer-v1"
CAPTURE_SESSION_CLAIM_SCHEMA = "dynamic-cohort-cutoff-capture-session-claim-v1"
CAPTURE_TRIAL_ID = "BASIC_IEX_ESTABLISHED_30_CUTOFF_CAPTURE_V1"
CAPTURE_POLICY_ID = "FROZEN_ESTABLISHED_COMMON_STOCK_COHORT_30_V1"
CAPTURE_AUTHORITY = "SHADOW_ONLY"
CAPTURE_CLASSIFICATION = "OBSERVED_PROVIDER_READ_ONLY"
MARKET_DATA_PLAN_LABEL = "BASIC_COMPATIBLE_IEX_UNVERIFIED_PLAN"
MAX_PRIVATE_ENV_BYTES = 64 * 1024
MAX_WEBSOCKET_MESSAGE_BYTES = 1024 * 1024
MAX_STREAM_EVENTS = 2_000_000
MAXIMUM_SHORTLIST_SYMBOLS = 5
PREMARKET_START = time(4, 0)
CUTOFF_TIME = time(9, 25)
MINIMUM_HANDOFF_LEAD = timedelta(minutes=2)
QUOTE_MAXIMUM_AGE = timedelta(seconds=5)
MAXIMUM_SPREAD_BPS = Decimal("20")
MINIMUM_PRICE = Decimal("10")
MINIMUM_GAP_PCT = Decimal("2")
MAXIMUM_GAP_PCT = Decimal("15")
MINIMUM_PREMARKET_SHARES = Decimal("100000")
MINIMUM_PREMARKET_DOLLARS = Decimal("5000000")
_ENV_KEY = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")

# Frozen before observing any result from this trial.  It is intentionally not
# a performance-selected universe and contains no ETFs.
FROZEN_COHORT: tuple[str, ...] = (
    "AAPL",
    "ABBV",
    "AMD",
    "AMZN",
    "AVGO",
    "BAC",
    "CAT",
    "COST",
    "CRM",
    "CSCO",
    "CVX",
    "DIS",
    "GOOGL",
    "HD",
    "IBM",
    "JNJ",
    "JPM",
    "KO",
    "LLY",
    "MA",
    "META",
    "MSFT",
    "NFLX",
    "NVDA",
    "ORCL",
    "PEP",
    "PG",
    "TSLA",
    "UNH",
    "WMT",
)
REQUESTED_STREAM_CHANNELS: tuple[str, ...] = (
    "trades",
    "quotes",
    "statuses",
    "lulds",
)
# Alpaca adds these two channels automatically with a trade subscription.  They
# are verified in the acknowledgement but are not sent as subscription keys.
ACKNOWLEDGED_STREAM_CHANNELS: tuple[str, ...] = (
    *REQUESTED_STREAM_CHANNELS,
    "corrections",
    "cancelErrors",
)
_ZERO_AUTHORITY: Mapping[str, object] = {
    "authority": CAPTURE_AUTHORITY,
    "individual_stock_paper_orders": "DISABLED",
    "dynamic_stock_sizing_authority": "NONE",
    "broker_clients_created": 0,
    "order_intents_created": 0,
    "client_order_ids_created": 0,
    "orders_submitted": 0,
    "orders_canceled": 0,
    "orders_replaced": 0,
    "position_mutations": 0,
    "live_money": "STRUCTURALLY_FORBIDDEN",
}


class DynamicCohortCaptureError(RuntimeError):
    """The cohort cutoff capture failed closed."""


CAPTURE_ATTEMPT_SCHEMA = "dynamic-cohort-capture-attempt-v1"
CAPTURE_STAGES = frozenset({
    "credentials", "calendar", "connection", "authentication", "subscription",
    "handoff", "backfill", "cutoff", "persistence", "unexpected",
})
_ATTEMPT_STATUSES = frozenset({
    "NOT_ATTEMPTED", "RUNNING", "CAPTURE_SUCCEEDED", "CAPTURE_EMPTY",
    "CAPTURE_FAILED", "REUSED_TERMINAL_FAILURE", "HOLIDAY_SKIPPED",
})
_INTERRUPTION_CODES = frozenset({
    "CAPTURE_DEADLINE_EXCEEDED", "CAPTURE_PROCESS_INTERRUPTED",
})
_ATTEMPT_FAILURE_CODES = frozenset(
    {f"CAPTURE_{stage.upper()}_FAILED" for stage in CAPTURE_STAGES}
) | _INTERRUPTION_CODES


class _CaptureStageError(DynamicCohortCaptureError):
    def __init__(self, stage: str) -> None:
        self.stage = stage if stage in CAPTURE_STAGES else "unexpected"
        super().__init__(f"CAPTURE_{self.stage.upper()}_FAILED")


@dataclass(slots=True)
class _CaptureProgress:
    stage: str = "credentials"


@dataclass(frozen=True, slots=True)
class CohortBackfillRow:
    symbol: str
    prior_iex_daily_close: Decimal | None
    share_volume: Decimal
    dollar_volume: Decimal | None
    bar_count: int
    source_record_sha256s: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        prior = self.prior_iex_daily_close
        if prior is not None:
            prior = finite_decimal(prior, "prior_iex_daily_close", positive=True)
        object.__setattr__(self, "prior_iex_daily_close", prior)
        object.__setattr__(
            self,
            "share_volume",
            finite_decimal(self.share_volume, "share_volume", nonnegative=True),
        )
        dollars = self.dollar_volume
        if dollars is not None:
            dollars = finite_decimal(dollars, "dollar_volume", nonnegative=True)
        object.__setattr__(self, "dollar_volume", dollars)
        if (
            isinstance(self.bar_count, bool)
            or not isinstance(self.bar_count, int)
            or self.bar_count < 0
        ):
            raise ValueError("bar_count must be a nonnegative integer")
        hashes = tuple(self.source_record_sha256s)
        if len(hashes) != len(set(hashes)) or any(
            not isinstance(value, str) or _SHA256.fullmatch(value) is None
            for value in hashes
        ):
            raise ValueError("source_record_sha256s must be unique SHA-256 values")
        object.__setattr__(self, "source_record_sha256s", hashes)

    def to_dict(self) -> dict[str, object]:
        return {
            "symbol": self.symbol,
            "prior_iex_daily_close": _decimal_text(self.prior_iex_daily_close),
            "share_volume": _decimal_text(self.share_volume),
            "dollar_volume": _decimal_text(self.dollar_volume),
            "bar_count": self.bar_count,
            "source_record_sha256s": list(self.source_record_sha256s),
        }


@dataclass(frozen=True, slots=True)
class CohortBackfillEvidence:
    coverage_start_utc: datetime
    coverage_end_utc: datetime
    received_at_utc: datetime
    complete: bool
    request_sha256s: tuple[str, ...]
    payload_sha256s: tuple[str, ...]
    rows: tuple[CohortBackfillRow, ...]

    def __post_init__(self) -> None:
        started = require_utc(self.coverage_start_utc, "coverage_start_utc")
        ended = require_utc(self.coverage_end_utc, "coverage_end_utc")
        received = require_utc(self.received_at_utc, "received_at_utc")
        if not started < ended <= received:
            raise ValueError("backfill coverage or availability is invalid")
        if not isinstance(self.complete, bool):
            raise TypeError("complete must be boolean")
        rows = tuple(self.rows)
        symbols = tuple(row.symbol for row in rows)
        if symbols != FROZEN_COHORT:
            raise ValueError("backfill rows must match the exact frozen cohort")
        for name in ("request_sha256s", "payload_sha256s"):
            values = tuple(getattr(self, name))
            if not values or len(values) != len(set(values)) or any(
                not isinstance(value, str) or _SHA256.fullmatch(value) is None
                for value in values
            ):
                raise ValueError(f"{name} must contain unique SHA-256 values")
            object.__setattr__(self, name, values)
        object.__setattr__(self, "coverage_start_utc", started)
        object.__setattr__(self, "coverage_end_utc", ended)
        object.__setattr__(self, "received_at_utc", received)
        object.__setattr__(self, "rows", rows)

    def to_dict(self) -> dict[str, object]:
        return {
            "coverage_start_utc": _utc_text(self.coverage_start_utc),
            "coverage_end_utc": _utc_text(self.coverage_end_utc),
            "received_at_utc": _utc_text(self.received_at_utc),
            "complete": self.complete,
            "request_sha256s": list(self.request_sha256s),
            "payload_sha256s": list(self.payload_sha256s),
            "rows": [row.to_dict() for row in self.rows],
        }


@dataclass(frozen=True, slots=True)
class CohortStreamRow:
    symbol: str
    latest_quote_event_at_utc: datetime | None
    latest_quote_available_at_utc: datetime | None
    bid_price: Decimal | None
    ask_price: Decimal | None
    share_volume: Decimal
    dollar_volume: Decimal
    trade_count: int
    first_event_at_utc: datetime | None
    last_event_at_utc: datetime | None
    first_available_at_utc: datetime | None
    last_available_at_utc: datetime | None
    event_lineage_sha256: str
    correction_or_cancel_seen: bool = False
    halt_or_pause_status_seen: bool = False
    duplicate_trade_seen: bool = False
    conflicting_trade_identity_seen: bool = False
    luld_band_update_count: int = 0
    sequence_continuity: str = "NOT_PROVIDED_BY_FEED"

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        timestamp_names = (
            "latest_quote_event_at_utc",
            "latest_quote_available_at_utc",
            "first_event_at_utc",
            "last_event_at_utc",
            "first_available_at_utc",
            "last_available_at_utc",
        )
        for name in timestamp_names:
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, require_utc(value, name))
        bid = self.bid_price
        ask = self.ask_price
        if (bid is None) != (ask is None):
            raise ValueError("bid and ask must both be present or absent")
        if bid is not None and ask is not None:
            bid = finite_decimal(bid, "bid_price", positive=True)
            ask = finite_decimal(ask, "ask_price", positive=True)
        object.__setattr__(self, "bid_price", bid)
        object.__setattr__(self, "ask_price", ask)
        object.__setattr__(
            self,
            "share_volume",
            finite_decimal(self.share_volume, "share_volume", nonnegative=True),
        )
        object.__setattr__(
            self,
            "dollar_volume",
            finite_decimal(self.dollar_volume, "dollar_volume", nonnegative=True),
        )
        if (
            isinstance(self.trade_count, bool)
            or not isinstance(self.trade_count, int)
            or self.trade_count < 0
        ):
            raise ValueError("trade_count must be a nonnegative integer")
        if _SHA256.fullmatch(self.event_lineage_sha256) is None:
            raise ValueError("event_lineage_sha256 must be SHA-256")
        if (
            isinstance(self.luld_band_update_count, bool)
            or not isinstance(self.luld_band_update_count, int)
            or self.luld_band_update_count < 0
        ):
            raise ValueError("luld_band_update_count must be nonnegative")
        if self.sequence_continuity != "NOT_PROVIDED_BY_FEED":
            raise ValueError("stream sequence continuity cannot be overstated")

    def to_dict(self) -> dict[str, object]:
        return {
            "symbol": self.symbol,
            "latest_quote_event_at_utc": _optional_utc_text(
                self.latest_quote_event_at_utc
            ),
            "latest_quote_available_at_utc": _optional_utc_text(
                self.latest_quote_available_at_utc
            ),
            "bid_price": _decimal_text(self.bid_price),
            "ask_price": _decimal_text(self.ask_price),
            "share_volume": _decimal_text(self.share_volume),
            "dollar_volume": _decimal_text(self.dollar_volume),
            "trade_count": self.trade_count,
            "first_event_at_utc": _optional_utc_text(self.first_event_at_utc),
            "last_event_at_utc": _optional_utc_text(self.last_event_at_utc),
            "first_available_at_utc": _optional_utc_text(
                self.first_available_at_utc
            ),
            "last_available_at_utc": _optional_utc_text(
                self.last_available_at_utc
            ),
            "event_lineage_sha256": self.event_lineage_sha256,
            "correction_or_cancel_seen": self.correction_or_cancel_seen,
            "halt_or_pause_status_seen": self.halt_or_pause_status_seen,
            "duplicate_trade_seen": self.duplicate_trade_seen,
            "conflicting_trade_identity_seen": (
                self.conflicting_trade_identity_seen
            ),
            "luld_band_update_count": self.luld_band_update_count,
            "sequence_continuity": self.sequence_continuity,
        }


@dataclass(frozen=True, slots=True)
class CohortStreamEvidence:
    websocket_origin: str
    subscribed_at_utc: datetime
    handoff_utc: datetime
    stopped_at_utc: datetime
    subscribed_channels: tuple[str, ...]
    subscribed_symbols: tuple[str, ...]
    disconnect_count: int
    clock_regression_seen: bool
    event_limit_exceeded: bool
    provider_control_anomaly_seen: bool
    rows: tuple[CohortStreamRow, ...]

    def __post_init__(self) -> None:
        if self.websocket_origin != "wss://stream.data.alpaca.markets/v2/iex":
            raise ValueError("websocket origin must be the fixed IEX origin")
        subscribed = require_utc(self.subscribed_at_utc, "subscribed_at_utc")
        handoff = require_utc(self.handoff_utc, "handoff_utc")
        stopped = require_utc(self.stopped_at_utc, "stopped_at_utc")
        if not subscribed < handoff <= stopped:
            raise ValueError("stream handoff timeline is invalid")
        if tuple(self.subscribed_channels) != ACKNOWLEDGED_STREAM_CHANNELS:
            raise ValueError("stream channels are incomplete")
        if tuple(self.subscribed_symbols) != FROZEN_COHORT:
            raise ValueError("stream symbols differ from the frozen cohort")
        if (
            isinstance(self.disconnect_count, bool)
            or not isinstance(self.disconnect_count, int)
            or self.disconnect_count < 0
        ):
            raise ValueError("disconnect_count must be nonnegative")
        rows = tuple(self.rows)
        if tuple(row.symbol for row in rows) != FROZEN_COHORT:
            raise ValueError("stream rows must match the frozen cohort")
        object.__setattr__(self, "subscribed_at_utc", subscribed)
        object.__setattr__(self, "handoff_utc", handoff)
        object.__setattr__(self, "stopped_at_utc", stopped)
        object.__setattr__(self, "subscribed_channels", tuple(self.subscribed_channels))
        object.__setattr__(self, "subscribed_symbols", tuple(self.subscribed_symbols))
        object.__setattr__(self, "rows", rows)

    def to_dict(self) -> dict[str, object]:
        return {
            "websocket_origin": self.websocket_origin,
            "subscribed_at_utc": _utc_text(self.subscribed_at_utc),
            "handoff_utc": _utc_text(self.handoff_utc),
            "stopped_at_utc": _utc_text(self.stopped_at_utc),
            "subscribed_channels": list(self.subscribed_channels),
            "subscribed_symbols": list(self.subscribed_symbols),
            "disconnect_count": self.disconnect_count,
            "clock_regression_seen": self.clock_regression_seen,
            "event_limit_exceeded": self.event_limit_exceeded,
            "provider_control_anomaly_seen": self.provider_control_anomaly_seen,
            "rows": [row.to_dict() for row in self.rows],
        }


@dataclass(frozen=True, slots=True)
class CohortCaptureInput:
    session_date: date
    official_open_utc: datetime
    official_close_utc: datetime
    calendar_sha256: str
    calendar_source: str
    calendar_version: str
    backfill: CohortBackfillEvidence
    stream: CohortStreamEvidence
    evidence_classification: str = CAPTURE_CLASSIFICATION

    def __post_init__(self) -> None:
        if not isinstance(self.session_date, date) or isinstance(
            self.session_date, datetime
        ):
            raise TypeError("session_date must be a date")
        opened = require_utc(self.official_open_utc, "official_open_utc")
        closed = require_utc(self.official_close_utc, "official_close_utc")
        local_open = opened.astimezone(NEW_YORK)
        local_close = closed.astimezone(NEW_YORK)
        if (
            local_open.date() != self.session_date
            or local_open.time().replace(tzinfo=None) != time(9, 30)
            or local_close.date() != self.session_date
            or not opened < closed
        ):
            raise ValueError("official session bounds are invalid")
        if self.calendar_source != "alpaca_paper_v2_calendar":
            raise ValueError("calendar source is not approved")
        if not self.calendar_version.startswith("alpaca_v2_"):
            raise ValueError("calendar version is not provider-bound")
        if _SHA256.fullmatch(self.calendar_sha256) is None:
            raise ValueError("calendar_sha256 must be SHA-256")
        if self.evidence_classification not in {
            CAPTURE_CLASSIFICATION,
            "CONTRACT_ONLY_INJECTED",
        }:
            raise ValueError("evidence classification is invalid")
        object.__setattr__(self, "official_open_utc", opened)
        object.__setattr__(self, "official_close_utc", closed)


@dataclass(frozen=True, slots=True)
class PublishedCohortCapture:
    artifact_path: Path
    latest_pointer_path: Path
    artifact_sha256: str
    artifact_bytes: int
    document: Mapping[str, object]


def _utc_text(value: datetime) -> str:
    return require_utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _optional_utc_text(value: datetime | None) -> str | None:
    return None if value is None else _utc_text(value)


def _decimal_text(value: Decimal | None) -> str | None:
    return None if value is None else format(value, "f")


def _provider_decimal(
    value: object,
    name: str,
    *,
    positive: bool = False,
) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (Decimal, int, str)):
        raise TypeError(f"{name} is not numeric")
    return finite_decimal(value, name, positive=positive)


def _parse_utc(value: object, name: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise DynamicCohortCaptureError(f"{name} is invalid")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise DynamicCohortCaptureError(f"{name} is invalid") from exc
    try:
        return require_utc(parsed, name)
    except (TypeError, ValueError) as exc:
        raise DynamicCohortCaptureError(f"{name} must be UTC") from exc


def cutoff_utc(session_date: date) -> datetime:
    if not isinstance(session_date, date) or isinstance(session_date, datetime):
        raise TypeError("session_date must be a date")
    return datetime.combine(
        session_date, CUTOFF_TIME, tzinfo=NEW_YORK
    ).astimezone(UTC)


def premarket_start_utc(session_date: date) -> datetime:
    if not isinstance(session_date, date) or isinstance(session_date, datetime):
        raise TypeError("session_date must be a date")
    return datetime.combine(
        session_date, PREMARKET_START, tzinfo=NEW_YORK
    ).astimezone(UTC)


def read_private_env(path: Path) -> dict[str, str]:
    """Parse only the explicit file; never consult or merge ambient variables."""

    unresolved = Path(os.path.abspath(Path(path)))
    if any(
        component.is_symlink()
        or (os.name == "nt" and component.is_junction())
        for component in (unresolved, *unresolved.parents)
    ):
        raise DynamicCohortCaptureError(
            "the fixed local credential file cannot contain linked components"
        )
    selected = unresolved.resolve()
    if not selected.is_file():
        raise DynamicCohortCaptureError("the fixed local credential file is unavailable")
    return _parse_private_env_bytes(selected.read_bytes())


def _parse_private_env_bytes(raw: bytes) -> dict[str, str]:
    if not 1 <= len(raw) <= MAX_PRIVATE_ENV_BYTES:
        raise DynamicCohortCaptureError("the fixed local credential file is invalid")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DynamicCohortCaptureError(
            "the fixed local credential file is not UTF-8"
        ) from exc
    values: dict[str, str] = {}
    for line_number, raw_line in enumerate(text.splitlines(), 1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.lower().startswith("export ") or "=" not in line:
            raise DynamicCohortCaptureError(
                f"the fixed local credential file has invalid syntax at line {line_number}"
            )
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if _ENV_KEY.fullmatch(key) is None or key in values:
            raise DynamicCohortCaptureError(
                "the fixed local credential file has an invalid or duplicate key"
            )
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key] = value
    return values


def require_rotated_market_data_credentials(path: Path) -> tuple[str, str]:
    return _market_data_credentials(read_private_env(path))


def _market_data_credentials(values: Mapping[str, str]) -> tuple[str, str]:
    if values.get("AAB4_CREDENTIALS_ROTATED") != "true":
        raise DynamicCohortCaptureError("credential rotation is not confirmed")
    api_key = values.get("ALPACA_API_KEY", "")
    secret_key = values.get("ALPACA_SECRET_KEY", "")
    if (
        not api_key
        or not secret_key
        or api_key.startswith("<")
        or secret_key.startswith("<")
    ):
        raise DynamicCohortCaptureError(
            "rotated Alpaca market-data credentials are unavailable"
        )
    return api_key, secret_key


def _quote_fields(
    row: CohortStreamRow, cutoff: datetime
) -> tuple[Decimal | None, Decimal | None, datetime | None, tuple[str, ...]]:
    reasons: list[str] = []
    event_at = row.latest_quote_event_at_utc
    available_at = row.latest_quote_available_at_utc
    bid = row.bid_price
    ask = row.ask_price
    if event_at is None or available_at is None or bid is None or ask is None:
        return None, None, None, ("MISSING_DECISION_GRADE_CUTOFF_QUOTE",)
    if event_at < cutoff - QUOTE_MAXIMUM_AGE or event_at > cutoff:
        reasons.append("STALE_DECISION_GRADE_CUTOFF_QUOTE")
    if available_at > cutoff or available_at < event_at:
        reasons.append("LATE_OR_NONCAUSAL_CUTOFF_QUOTE")
    if bid > ask:
        reasons.append("CROSSED_CUTOFF_QUOTE")
    midpoint = (bid + ask) / Decimal("2")
    spread = (
        None
        if midpoint <= 0
        else (ask - bid) / midpoint * Decimal("10000")
    )
    if spread is None or spread > MAXIMUM_SPREAD_BPS:
        reasons.append("CUTOFF_SPREAD_EXCEEDS_20_BPS")
    return midpoint, spread, event_at, tuple(reasons)


def freeze_cohort_capture(
    evidence: CohortCaptureInput,
    *,
    persisted_at_utc: datetime,
) -> dict[str, object]:
    """Validate and freeze one causal shadow capture with zero execution authority."""

    persisted = require_utc(persisted_at_utc, "persisted_at_utc")
    cutoff = cutoff_utc(evidence.session_date)
    start = premarket_start_utc(evidence.session_date)
    global_reasons: list[str] = []
    if persisted < cutoff:
        global_reasons.append("FREEZE_ATTEMPTED_BEFORE_EXACT_CUTOFF")
    if evidence.backfill.coverage_start_utc != start:
        global_reasons.append("PREMARKET_BACKFILL_DID_NOT_START_AT_0400_ET")
    if evidence.backfill.coverage_end_utc != evidence.stream.handoff_utc:
        global_reasons.append("REST_STREAM_HANDOFF_GAP")
    if evidence.backfill.received_at_utc > cutoff:
        global_reasons.append("BACKFILL_AVAILABLE_AFTER_CUTOFF")
    if not evidence.backfill.complete:
        global_reasons.append("BACKFILL_INCOMPLETE")
    if not evidence.stream.subscribed_at_utc < evidence.stream.handoff_utc:
        global_reasons.append("STREAM_NOT_SUBSCRIBED_BEFORE_HANDOFF")
    if evidence.stream.handoff_utc > cutoff - MINIMUM_HANDOFF_LEAD:
        global_reasons.append("REST_STREAM_HANDOFF_TOO_LATE")
    if evidence.stream.stopped_at_utc < cutoff:
        global_reasons.append("STREAM_STOPPED_BEFORE_CUTOFF")
    if evidence.stream.disconnect_count:
        global_reasons.append("STREAM_DISCONNECT_OR_RECONNECT_SEEN")
    if evidence.stream.clock_regression_seen:
        global_reasons.append("CAPTURE_CLOCK_REGRESSION")
    if evidence.stream.event_limit_exceeded:
        global_reasons.append("STREAM_EVENT_BOUND_EXCEEDED")
    if evidence.stream.provider_control_anomaly_seen:
        global_reasons.append("PROVIDER_STREAM_CONTROL_ANOMALY")

    backfill_by_symbol = {row.symbol: row for row in evidence.backfill.rows}
    stream_by_symbol = {row.symbol: row for row in evidence.stream.rows}
    candidate_rows: list[dict[str, object]] = []
    cohort_quote_failure = False
    crossed_quote_seen = False
    for symbol in FROZEN_COHORT:
        backfill = backfill_by_symbol[symbol]
        stream = stream_by_symbol[symbol]
        reasons: list[str] = []
        midpoint, spread, quote_event, quote_reasons = _quote_fields(stream, cutoff)
        reasons.extend(quote_reasons)
        if any(
            reason
            in {
                "MISSING_DECISION_GRADE_CUTOFF_QUOTE",
                "STALE_DECISION_GRADE_CUTOFF_QUOTE",
                "LATE_OR_NONCAUSAL_CUTOFF_QUOTE",
                "CROSSED_CUTOFF_QUOTE",
            }
            for reason in quote_reasons
        ):
            cohort_quote_failure = True
        if "CROSSED_CUTOFF_QUOTE" in quote_reasons:
            crossed_quote_seen = True
        if stream.correction_or_cancel_seen:
            reasons.append("TRADE_CORRECTION_OR_CANCEL_SEEN")
        if stream.halt_or_pause_status_seen:
            reasons.append("HALT_OR_PAUSE_STATUS_SEEN")
        if stream.duplicate_trade_seen:
            reasons.append("DUPLICATE_STREAM_TRADE_SEEN_DEDUPLICATED")
        if stream.conflicting_trade_identity_seen:
            reasons.append("CONFLICTING_STREAM_TRADE_IDENTITY_SEEN")
        prior_close = backfill.prior_iex_daily_close
        if prior_close is None:
            reasons.append("PRIOR_IEX_DAILY_CLOSE_MISSING")
        if backfill.dollar_volume is None:
            reasons.append("PREMARKET_DOLLAR_VOLUME_LINEAGE_INCOMPLETE")
        shares = backfill.share_volume + stream.share_volume
        dollars = (
            None
            if backfill.dollar_volume is None
            else backfill.dollar_volume + stream.dollar_volume
        )
        gap = (
            None
            if midpoint is None or prior_close is None
            else (midpoint / prior_close - Decimal("1")) * Decimal("100")
        )
        if midpoint is not None and midpoint < MINIMUM_PRICE:
            reasons.append("PRICE_BELOW_10_USD")
        if gap is None or not MINIMUM_GAP_PCT <= gap <= MAXIMUM_GAP_PCT:
            reasons.append("GAP_OUTSIDE_2_TO_15_PCT")
        if shares < MINIMUM_PREMARKET_SHARES:
            reasons.append("PREMARKET_SHARES_BELOW_100000")
        if dollars is None or dollars < MINIMUM_PREMARKET_DOLLARS:
            reasons.append("PREMARKET_DOLLARS_BELOW_5000000")
        preliminary_eligible = not reasons and not global_reasons
        candidate_rows.append(
            {
                "symbol": symbol,
                "prior_iex_daily_close": _decimal_text(prior_close),
                "premarket_reference_price": _decimal_text(midpoint),
                "premarket_gap_pct": _decimal_text(gap),
                "premarket_share_volume": _decimal_text(shares),
                "premarket_dollar_volume": _decimal_text(dollars),
                "spread_bps_at_cutoff": _decimal_text(spread),
                "latest_quote_event_at_utc": _optional_utc_text(quote_event),
                "latest_quote_available_at_utc": _optional_utc_text(
                    stream.latest_quote_available_at_utc
                ),
                "stream_trade_count": stream.trade_count,
                "event_lineage_sha256": stream.event_lineage_sha256,
                "preliminary_capture_eligible": preliminary_eligible,
                "capture_rejection_reasons": sorted(set(reasons)),
                "full_v10_eligible": False,
                "full_v10_reason": (
                    "SECURITY_CATALYST_RVOL_ATR_AND_PROVIDER_VALIDATION_GATES_NOT_EVALUATED"
                ),
            }
        )
    if crossed_quote_seen:
        global_reasons.append("CROSSED_CUTOFF_QUOTE")
    if cohort_quote_failure:
        global_reasons.append("COHORT_QUOTE_COVERAGE_INCOMPLETE_AT_CUTOFF")
    cutoff_complete = not global_reasons
    if not cutoff_complete:
        for row in candidate_rows:
            row["preliminary_capture_eligible"] = False

    ranked = sorted(
        (
            row
            for row in candidate_rows
            if row["preliminary_capture_eligible"] is True
        ),
        key=lambda row: (
            -Decimal(str(row["premarket_dollar_volume"])),
            -Decimal(str(row["premarket_gap_pct"])),
            Decimal(str(row["spread_bps_at_cutoff"])),
            str(row["symbol"]),
        ),
    )
    shortlist = ranked[:MAXIMUM_SHORTLIST_SYMBOLS] if cutoff_complete else []
    shortlist_symbols = [str(row["symbol"]) for row in shortlist]
    for rank, row in enumerate(shortlist, 1):
        row["capture_shortlist_rank"] = rank

    status = (
        "CAPTURE_FROZEN_SHADOW_ONLY"
        if cutoff_complete
        else "NO_WATCHLIST"
    )
    reasons = list(dict.fromkeys(global_reasons))
    if cutoff_complete:
        reasons.append("CAUSAL_COHORT_CUTOFF_CAPTURE_COMPLETE")
    reasons.append("FULL_MARKET_V10_TRIAL_REMAINS_BLOCKED")
    reasons.append("FULL_V10_SELECTION_GATES_NOT_EVALUATED")
    document: dict[str, object] = {
        "schema_version": CAPTURE_SCHEMA,
        "trial_id": CAPTURE_TRIAL_ID,
        "selection_policy_id": CAPTURE_POLICY_ID,
        "status": status,
        "reason_codes": reasons,
        "session_date": evidence.session_date.isoformat(),
        "premarket_observation_start_utc": _utc_text(start),
        "freeze_claim_at_utc": _utc_text(cutoff),
        "persisted_at_utc": _utc_text(persisted),
        "official_open_utc": _utc_text(evidence.official_open_utc),
        "official_close_utc": _utc_text(evidence.official_close_utc),
        "official_calendar": {
            "calendar_source": evidence.calendar_source,
            "calendar_version": evidence.calendar_version,
            "calendar_sha256": evidence.calendar_sha256,
        },
        "authority": CAPTURE_AUTHORITY,
        "edge_claim": "NO_EDGE_CLAIM",
        "feed": "IEX",
        "market_data_plan": MARKET_DATA_PLAN_LABEL,
        "promotion_eligibility": "INELIGIBLE_DATA_COVERAGE",
        "evidence_classification": evidence.evidence_classification,
        "capture_architecture": (
            "FROZEN_30_COHORT_REST_TO_WEBSOCKET_CUTOFF_CAPTURE"
        ),
        "cutoff_capture_complete": cutoff_complete,
        "cohort_frozen_before_results": True,
        "cohort_performance_selected": False,
        "cohort_symbols": list(FROZEN_COHORT),
        "base_universe_count": len(FROZEN_COHORT),
        "observation_count": len(FROZEN_COHORT),
        "capture_shortlist_count": len(shortlist_symbols),
        "capture_shortlist_top_five_symbols": shortlist_symbols,
        "maximum_capture_shortlist_symbols": MAXIMUM_SHORTLIST_SYMBOLS,
        "capture_shortlist_is_full_v10_watchlist": False,
        "capture_shortlist_classification": "PRELIMINARY_CAPTURE_ONLY",
        "v10_watchlist_status": "NO_WATCHLIST",
        "full_market_v10_trial_status": "BLOCKED_SEPARATE_TRIAL",
        "price_reference_basis": "IEX_PREVIOUS_DAILY_BAR_CLOSE_NOT_OFFICIAL_CONSOLIDATED_CLOSE",
        "premarket_volume_basis": (
            "MIXED_IEX_PROVIDER_MINUTE_BARS_AND_RAW_STREAM_TRADES_PRELIMINARY_ONLY"
        ),
        "full_v10_comparable": False,
        "individual_stock_paper_authority": "DISABLED",
        "backfill": evidence.backfill.to_dict(),
        "stream": evidence.stream.to_dict(),
        "candidates": candidate_rows,
        "execution_authority": dict(_ZERO_AUTHORITY),
        "credential_values_included": False,
        "raw_provider_payloads_included": False,
    }
    document["content_sha256"] = hashlib.sha256(
        canonical_json(document).encode("utf-8")
    ).hexdigest()
    return document


def build_blocked_capture(
    *,
    session_date: date,
    observed_at_utc: datetime,
    reason_code: str,
) -> dict[str, object]:
    observed = require_utc(observed_at_utc, "observed_at_utc")
    document: dict[str, object] = {
        "schema_version": CAPTURE_SCHEMA,
        "trial_id": CAPTURE_TRIAL_ID,
        "selection_policy_id": CAPTURE_POLICY_ID,
        "status": "NO_WATCHLIST",
        "reason_codes": [reason_code, "FULL_MARKET_V10_TRIAL_REMAINS_BLOCKED"],
        "session_date": session_date.isoformat(),
        "premarket_observation_start_utc": _utc_text(
            premarket_start_utc(session_date)
        ),
        "freeze_claim_at_utc": _utc_text(cutoff_utc(session_date)),
        "persisted_at_utc": _utc_text(observed),
        "authority": CAPTURE_AUTHORITY,
        "edge_claim": "NO_EDGE_CLAIM",
        "feed": "IEX",
        "market_data_plan": MARKET_DATA_PLAN_LABEL,
        "promotion_eligibility": "INELIGIBLE_DATA_COVERAGE",
        "evidence_classification": CAPTURE_CLASSIFICATION,
        "capture_architecture": (
            "FROZEN_30_COHORT_REST_TO_WEBSOCKET_CUTOFF_CAPTURE"
        ),
        "cutoff_capture_complete": False,
        "cohort_symbols": list(FROZEN_COHORT),
        "base_universe_count": len(FROZEN_COHORT),
        "observation_count": 0,
        "capture_shortlist_count": 0,
        "capture_shortlist_top_five_symbols": [],
        "capture_shortlist_is_full_v10_watchlist": False,
        "capture_shortlist_classification": "PRELIMINARY_CAPTURE_ONLY",
        "v10_watchlist_status": "NO_WATCHLIST",
        "full_market_v10_trial_status": "BLOCKED_SEPARATE_TRIAL",
        "price_reference_basis": "IEX_PREVIOUS_DAILY_BAR_CLOSE_NOT_OFFICIAL_CONSOLIDATED_CLOSE",
        "premarket_volume_basis": (
            "MIXED_IEX_PROVIDER_MINUTE_BARS_AND_RAW_STREAM_TRADES_PRELIMINARY_ONLY"
        ),
        "full_v10_comparable": False,
        "individual_stock_paper_authority": "DISABLED",
        "execution_authority": dict(_ZERO_AUTHORITY),
        "credential_values_included": False,
        "raw_provider_payloads_included": False,
    }
    document["content_sha256"] = hashlib.sha256(
        canonical_json(document).encode("utf-8")
    ).hexdigest()
    return document


def _validated_state_root(state_root: Path) -> Path:
    unresolved = Path(os.path.abspath(Path(state_root)))
    if any(value.is_symlink() for value in (unresolved, *unresolved.parents)):
        raise DynamicCohortCaptureError("state_root cannot contain linked components")
    root = unresolved.resolve()
    if root.exists() and not root.is_dir():
        raise DynamicCohortCaptureError("state_root must be a directory")
    return root


def _atomic_write(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if any(value.is_symlink() for value in (path.parent, *path.parent.parents)):
        raise DynamicCohortCaptureError("capture output cannot contain linked components")
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("xb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def _pid_is_alive(pid: int) -> bool:
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _recover_exact_stale_freeze_lock(
    *,
    lock: Path,
    session_root: Path,
    session_date: str,
) -> bool:
    """Clear only a proven dead-owner lock with no committed session artifact."""

    try:
        payload = json.loads(lock.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return False
    if (
        not isinstance(payload, dict)
        or payload.get("schema_version") != "dynamic-cohort-freeze-lock-v1"
        or payload.get("session_date") != session_date
        or not isinstance(payload.get("owner_pid"), int)
        or isinstance(payload.get("owner_pid"), bool)
    ):
        return False
    if _pid_is_alive(int(payload["owner_pid"])):
        return False
    if any(session_root.rglob("capture-*.json")) or (
        session_root / "frozen.json"
    ).exists():
        return False
    try:
        lock.unlink()
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return True


def _validate_capture_document(document: Mapping[str, object]) -> str:
    selected = dict(document)
    session_value = selected.get("session_date")
    if not isinstance(session_value, str):
        raise DynamicCohortCaptureError("capture session_date is invalid")
    try:
        parsed_session = date.fromisoformat(session_value)
    except ValueError as exc:
        raise DynamicCohortCaptureError("capture session_date is invalid") from exc
    if parsed_session.isoformat() != session_value:
        raise DynamicCohortCaptureError("capture session_date is invalid")
    execution = selected.get("execution_authority")
    shortlist = selected.get("capture_shortlist_top_five_symbols")
    if (
        selected.get("schema_version") != CAPTURE_SCHEMA
        or selected.get("trial_id") != CAPTURE_TRIAL_ID
        or selected.get("selection_policy_id") != CAPTURE_POLICY_ID
        or selected.get("authority") != CAPTURE_AUTHORITY
        or selected.get("edge_claim") != "NO_EDGE_CLAIM"
        or selected.get("feed") != "IEX"
        or selected.get("market_data_plan") != MARKET_DATA_PLAN_LABEL
        or selected.get("status")
        not in {"CAPTURE_FROZEN_SHADOW_ONLY", "NO_WATCHLIST"}
        or selected.get("cohort_symbols") != list(FROZEN_COHORT)
        or selected.get("base_universe_count") != len(FROZEN_COHORT)
        or selected.get("capture_shortlist_is_full_v10_watchlist") is not False
        or selected.get("capture_shortlist_classification")
        != "PRELIMINARY_CAPTURE_ONLY"
        or selected.get("v10_watchlist_status") != "NO_WATCHLIST"
        or selected.get("full_market_v10_trial_status")
        != "BLOCKED_SEPARATE_TRIAL"
        or selected.get("full_v10_comparable") is not False
        or selected.get("individual_stock_paper_authority") != "DISABLED"
        or selected.get("credential_values_included") is not False
        or selected.get("raw_provider_payloads_included") is not False
        or not isinstance(shortlist, list)
        or len(shortlist) > MAXIMUM_SHORTLIST_SYMBOLS
        or not all(isinstance(symbol, str) for symbol in shortlist)
        or len(shortlist) != len(set(shortlist))
        or any(symbol not in FROZEN_COHORT for symbol in shortlist)
        or selected.get("capture_shortlist_count") != len(shortlist)
        or not isinstance(execution, Mapping)
        or any(execution.get(key) != value for key, value in _ZERO_AUTHORITY.items())
    ):
        raise DynamicCohortCaptureError("capture document authority or schema is invalid")
    if (
        selected.get("status") == "CAPTURE_FROZEN_SHADOW_ONLY"
        and selected.get("cutoff_capture_complete") is not True
    ) or (
        selected.get("status") == "NO_WATCHLIST"
        and selected.get("cutoff_capture_complete") is not False
    ):
        raise DynamicCohortCaptureError("capture completion state is invalid")
    embedded_digest = selected.pop("content_sha256", None)
    if (
        not isinstance(embedded_digest, str)
        or _SHA256.fullmatch(embedded_digest) is None
        or hashlib.sha256(canonical_json(selected).encode("utf-8")).hexdigest()
        != embedded_digest
    ):
        raise DynamicCohortCaptureError("capture embedded integrity is invalid")
    return session_value


def publish_cohort_capture(
    document: Mapping[str, object], state_root: Path
) -> PublishedCohortCapture:
    root = _validated_state_root(state_root)
    selected = dict(document)
    session_date = _validate_capture_document(selected)
    raw = (canonical_json(selected) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    artifact = (
        root
        / "research"
        / "dynamic_cohort_captures"
        / session_date
        / digest[:2]
        / f"capture-{digest}.json"
    )
    session_root = root / "research" / "dynamic_cohort_captures" / session_date
    claim = session_root / "frozen.json"
    lock = session_root / ".freeze.lock"
    pointer = (
        root
        / "research"
        / "dynamic_cohort_captures"
        / "latest.json"
    )
    pointer_document = {
        "schema_version": CAPTURE_POINTER_SCHEMA,
        "artifact_path": artifact.relative_to(root).as_posix(),
        "artifact_sha256": digest,
        "session_date": session_date,
        "status": selected.get("status"),
        "authority": CAPTURE_AUTHORITY,
        "orders_submitted": 0,
    }
    claim_document = {
        "schema_version": CAPTURE_SESSION_CLAIM_SCHEMA,
        "session_date": session_date,
        "artifact_path": artifact.relative_to(root).as_posix(),
        "artifact_sha256": digest,
        "authority": CAPTURE_AUTHORITY,
        "orders_submitted": 0,
    }
    session_root.mkdir(parents=True, exist_ok=True)
    if claim.exists():
        existing = _load_session_cohort_capture(root, session_date)
        if existing.artifact_sha256 != digest or existing.document != selected:
            raise DynamicCohortCaptureError(
                "a distinct cohort capture is already frozen for this session"
            )
        _atomic_write(
            pointer,
            (canonical_json(pointer_document) + "\n").encode("utf-8"),
        )
        return PublishedCohortCapture(
            artifact_path=existing.artifact_path,
            latest_pointer_path=pointer,
            artifact_sha256=existing.artifact_sha256,
            artifact_bytes=existing.artifact_bytes,
            document=existing.document,
        )
    lock_document = {
        "schema_version": "dynamic-cohort-freeze-lock-v1",
        "session_date": session_date,
        "owner_pid": os.getpid(),
        "created_at_utc": _utc_text(datetime.now(UTC)),
    }
    lock_raw = (canonical_json(lock_document) + "\n").encode("utf-8")
    lock_handle = None
    for attempt in range(2):
        try:
            lock_handle = lock.open("xb")
            lock_handle.write(lock_raw)
            lock_handle.flush()
            os.fsync(lock_handle.fileno())
            break
        except FileExistsError as exc:
            if attempt == 0 and _recover_exact_stale_freeze_lock(
                lock=lock,
                session_root=session_root,
                session_date=session_date,
            ):
                continue
            raise DynamicCohortCaptureError(
                "cohort capture session freeze is already in progress"
            ) from exc
    if lock_handle is None:
        raise DynamicCohortCaptureError(
            "cohort capture session freeze could not be acquired"
        )
    try:
        lock_handle.close()
        if artifact.exists():
            if artifact.read_bytes() != raw:
                raise DynamicCohortCaptureError("capture content collision")
        else:
            _atomic_write(artifact, raw)
        _atomic_write(
            claim, (canonical_json(claim_document) + "\n").encode("utf-8")
        )
        _atomic_write(
            pointer, (canonical_json(pointer_document) + "\n").encode("utf-8")
        )
    finally:
        try:
            lock.unlink()
        except FileNotFoundError:
            pass
    return PublishedCohortCapture(
        artifact_path=artifact,
        latest_pointer_path=pointer,
        artifact_sha256=digest,
        artifact_bytes=len(raw),
        document=selected,
    )


def _verified_capture_from_pointer(
    root: Path,
    pointer: Path,
    *,
    expected_schema: str,
    expected_session_date: str | None = None,
) -> PublishedCohortCapture:
    try:
        raw_pointer = pointer.read_bytes()
        pointer_document = json.loads(raw_pointer)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise DynamicCohortCaptureError("latest cohort capture pointer is invalid") from exc
    if (
        not isinstance(pointer_document, dict)
        or pointer_document.get("schema_version") != expected_schema
        or pointer_document.get("authority") != CAPTURE_AUTHORITY
        or pointer_document.get("orders_submitted") != 0
    ):
        raise DynamicCohortCaptureError("latest cohort capture pointer is invalid")
    pointer_session = pointer_document.get("session_date")
    if (
        not isinstance(pointer_session, str)
        or (
            expected_session_date is not None
            and pointer_session != expected_session_date
        )
    ):
        raise DynamicCohortCaptureError("latest cohort capture pointer is invalid")
    relative = pointer_document.get("artifact_path")
    digest = pointer_document.get("artifact_sha256")
    if not isinstance(relative, str) or _SHA256.fullmatch(str(digest)) is None:
        raise DynamicCohortCaptureError("latest cohort capture pointer is invalid")
    unresolved_artifact = root / Path(relative)
    current = unresolved_artifact
    while current != root:
        if current.is_symlink():
            raise DynamicCohortCaptureError(
                "cohort capture artifact path contains a link"
            )
        parent = current.parent
        if parent == current:
            break
        current = parent
    artifact = unresolved_artifact.resolve()
    try:
        artifact.relative_to(root)
    except ValueError as exc:
        raise DynamicCohortCaptureError("cohort capture pointer escaped state_root") from exc
    try:
        raw = artifact.read_bytes()
        document = json.loads(raw)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise DynamicCohortCaptureError("cohort capture artifact is invalid") from exc
    if hashlib.sha256(raw).hexdigest() != digest or not isinstance(document, dict):
        raise DynamicCohortCaptureError("cohort capture artifact hash is invalid")
    expected_artifact = (
        root
        / "research"
        / "dynamic_cohort_captures"
        / pointer_session
        / str(digest)[:2]
        / f"capture-{digest}.json"
    ).resolve()
    if artifact != expected_artifact:
        raise DynamicCohortCaptureError("cohort capture artifact path is invalid")
    _validate_capture_document(document)
    execution = document.get("execution_authority")
    if (
        document.get("session_date") != pointer_session
        or document.get("authority") != CAPTURE_AUTHORITY
        or document.get("schema_version") != CAPTURE_SCHEMA
        or document.get("trial_id") != CAPTURE_TRIAL_ID
        or document.get("selection_policy_id") != CAPTURE_POLICY_ID
        or document.get("feed") != "IEX"
        or document.get("cohort_symbols") != list(FROZEN_COHORT)
        or document.get("status")
        not in {"CAPTURE_FROZEN_SHADOW_ONLY", "NO_WATCHLIST"}
        or not isinstance(execution, Mapping)
        or execution.get("broker_clients_created") != 0
        or execution.get("order_intents_created") != 0
        or execution.get("client_order_ids_created") != 0
        or execution.get("orders_submitted") != 0
        or execution.get("orders_canceled") != 0
        or execution.get("orders_replaced") != 0
        or execution.get("position_mutations") != 0
        or execution.get("live_money") != "STRUCTURALLY_FORBIDDEN"
    ):
        raise DynamicCohortCaptureError("cohort capture embedded integrity is invalid")
    return PublishedCohortCapture(
        artifact_path=artifact,
        latest_pointer_path=pointer,
        artifact_sha256=str(digest),
        artifact_bytes=len(raw),
        document=document,
    )


def _load_session_cohort_capture(
    root: Path, session_date: str
) -> PublishedCohortCapture:
    pointer = (
        root
        / "research"
        / "dynamic_cohort_captures"
        / session_date
        / "frozen.json"
    )
    return _verified_capture_from_pointer(
        root,
        pointer,
        expected_schema=CAPTURE_SESSION_CLAIM_SCHEMA,
        expected_session_date=session_date,
    )


def load_session_cohort_capture(
    state_root: Path, session_date: date
) -> PublishedCohortCapture:
    root = _validated_state_root(state_root)
    if not isinstance(session_date, date) or isinstance(session_date, datetime):
        raise TypeError("session_date must be a date")
    return _load_session_cohort_capture(root, session_date.isoformat())


def load_latest_cohort_capture(state_root: Path) -> PublishedCohortCapture:
    root = _validated_state_root(state_root)
    pointer = root / "research" / "dynamic_cohort_captures" / "latest.json"
    return _verified_capture_from_pointer(
        root,
        pointer,
        expected_schema=CAPTURE_POINTER_SCHEMA,
    )


@dataclass(slots=True)
class _MutableStreamRow:
    latest_quote_event_at_utc: datetime | None = None
    latest_quote_available_at_utc: datetime | None = None
    bid_price: Decimal | None = None
    ask_price: Decimal | None = None
    share_volume: Decimal = Decimal("0")
    dollar_volume: Decimal = Decimal("0")
    trade_count: int = 0
    first_event_at_utc: datetime | None = None
    last_event_at_utc: datetime | None = None
    first_available_at_utc: datetime | None = None
    last_available_at_utc: datetime | None = None
    event_lineage_sha256: str = hashlib.sha256(b"").hexdigest()
    correction_or_cancel_seen: bool = False
    halt_or_pause_status_seen: bool = False
    duplicate_trade_seen: bool = False
    conflicting_trade_identity_seen: bool = False
    luld_band_update_count: int = 0


class _StreamCollector:
    def __init__(
        self,
        *,
        handoff_utc: datetime,
        cutoff_at_utc: datetime,
        clock: Callable[[], datetime],
    ) -> None:
        self.handoff_utc = require_utc(handoff_utc, "handoff_utc")
        self.cutoff_at_utc = require_utc(cutoff_at_utc, "cutoff_at_utc")
        self.clock = clock
        self.rows = {symbol: _MutableStreamRow() for symbol in FROZEN_COHORT}
        self.event_count = 0
        self.event_limit_exceeded = False
        self.clock_regression_seen = False
        self.provider_control_anomaly_seen = False
        self._last_available: datetime | None = None
        self._trade_identities: dict[tuple[str, str], str] = {}

    def ingest(self, value: Mapping[str, object]) -> None:
        available = require_utc(self.clock(), "stream event availability")
        if self._last_available is not None and available < self._last_available:
            self.clock_regression_seen = True
        self._last_available = available
        self.event_count += 1
        if self.event_count > MAX_STREAM_EVENTS:
            self.event_limit_exceeded = True
            return
        event_type = value.get("T")
        if event_type in {"error", "success", "subscription"}:
            self.provider_control_anomaly_seen = True
            return
        if not isinstance(event_type, str) or event_type not in {
            "t",
            "q",
            "c",
            "x",
            "l",
            "s",
        }:
            self.provider_control_anomaly_seen = True
            return
        symbol_value = value.get("S")
        if not isinstance(symbol_value, str):
            self.provider_control_anomaly_seen = True
            return
        try:
            symbol = require_symbol(symbol_value)
        except (TypeError, ValueError):
            self.provider_control_anomaly_seen = True
            return
        if symbol not in self.rows:
            self.provider_control_anomaly_seen = True
            return
        timestamp = value.get("t")
        if timestamp is None:
            self.provider_control_anomaly_seen = True
            return
        try:
            event_at = _parse_utc(timestamp, "stream event timestamp")
        except DynamicCohortCaptureError:
            self.clock_regression_seen = True
            return
        if event_at > available:
            self.clock_regression_seen = True
            return
        if available > self.cutoff_at_utc or event_at >= self.cutoff_at_utc:
            return
        row = self.rows[symbol]
        row.first_event_at_utc = min(
            (item for item in (row.first_event_at_utc, event_at) if item is not None),
            default=event_at,
        )
        row.last_event_at_utc = max(
            (item for item in (row.last_event_at_utc, event_at) if item is not None),
            default=event_at,
        )
        row.first_available_at_utc = min(
            (
                item
                for item in (row.first_available_at_utc, available)
                if item is not None
            ),
            default=available,
        )
        row.last_available_at_utc = max(
            (
                item
                for item in (row.last_available_at_utc, available)
                if item is not None
            ),
            default=available,
        )
        event_material = {
            "type": event_type,
            "symbol": symbol,
            "event_at_utc": _utc_text(event_at),
            "available_at_utc": _utc_text(available),
            "provider_event_sha256": hashlib.sha256(
                canonical_json(dict(value)).encode("utf-8")
            ).hexdigest(),
        }
        row.event_lineage_sha256 = hashlib.sha256(
            (
                row.event_lineage_sha256
                + canonical_json(event_material)
            ).encode("utf-8")
        ).hexdigest()
        if event_type == "t" and event_at >= self.handoff_utc:
            fingerprint = hashlib.sha256(
                canonical_json(dict(value)).encode("utf-8")
            ).hexdigest()
            provider_identity = value.get("i")
            if isinstance(provider_identity, Decimal):
                provider_id = format(provider_identity, "f")
            elif isinstance(provider_identity, int) and not isinstance(
                provider_identity, bool
            ):
                provider_id = str(provider_identity)
            elif isinstance(provider_identity, str) and provider_identity:
                provider_id = provider_identity
            else:
                provider_id = ""
            if provider_id:
                exchange = str(value.get("x") or "")
                tape = str(value.get("z") or "")
                identity = (
                    "provider:"
                    + exchange
                    + ":"
                    + tape
                    + ":"
                    + provider_id
                )
            else:
                identity = "fingerprint:" + fingerprint
            key = (symbol, identity)
            previous = self._trade_identities.get(key)
            if previous is not None:
                if previous == fingerprint:
                    row.duplicate_trade_seen = True
                else:
                    row.conflicting_trade_identity_seen = True
                return
            self._trade_identities[key] = fingerprint
            try:
                price = _provider_decimal(
                    value.get("p"), "trade price", positive=True
                )
                size = _provider_decimal(
                    value.get("s"), "trade size", positive=True
                )
            except (TypeError, ValueError):
                self.clock_regression_seen = True
                return
            row.share_volume += size
            row.dollar_volume += price * size
            row.trade_count += 1
        elif event_type == "q":
            try:
                bid = _provider_decimal(
                    value.get("bp"), "bid price", positive=True
                )
                ask = _provider_decimal(
                    value.get("ap"), "ask price", positive=True
                )
            except (TypeError, ValueError):
                self.clock_regression_seen = True
                return
            current = row.latest_quote_event_at_utc
            if current is None or (event_at, available) >= (
                current,
                row.latest_quote_available_at_utc or available,
            ):
                row.latest_quote_event_at_utc = event_at
                row.latest_quote_available_at_utc = available
                row.bid_price = bid
                row.ask_price = ask
        elif event_type in {"c", "x"}:
            row.correction_or_cancel_seen = True
        elif event_type == "l":
            row.luld_band_update_count += 1
        elif event_type == "s":
            status_code = value.get("sc")
            if isinstance(status_code, str) and status_code.upper() in {
                "2",
                "F",
                "H",
                "P",
            }:
                row.halt_or_pause_status_seen = True

    def frozen_rows(self) -> tuple[CohortStreamRow, ...]:
        return tuple(
            CohortStreamRow(
                symbol=symbol,
                latest_quote_event_at_utc=row.latest_quote_event_at_utc,
                latest_quote_available_at_utc=row.latest_quote_available_at_utc,
                bid_price=row.bid_price,
                ask_price=row.ask_price,
                share_volume=row.share_volume,
                dollar_volume=row.dollar_volume,
                trade_count=row.trade_count,
                first_event_at_utc=row.first_event_at_utc,
                last_event_at_utc=row.last_event_at_utc,
                first_available_at_utc=row.first_available_at_utc,
                last_available_at_utc=row.last_available_at_utc,
                event_lineage_sha256=row.event_lineage_sha256,
                correction_or_cancel_seen=row.correction_or_cancel_seen,
                halt_or_pause_status_seen=row.halt_or_pause_status_seen,
                duplicate_trade_seen=row.duplicate_trade_seen,
                conflicting_trade_identity_seen=(
                    row.conflicting_trade_identity_seen
                ),
                luld_band_update_count=row.luld_band_update_count,
                sequence_continuity="NOT_PROVIDED_BY_FEED",
            )
            for symbol, row in self.rows.items()
        )


def _ceil_minute(value: datetime) -> datetime:
    selected = require_utc(value, "timestamp")
    floored = selected.replace(second=0, microsecond=0)
    return floored if selected == floored else floored + timedelta(minutes=1)


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON number {value!r} is forbidden")


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def _strict_ws_json(value: object) -> list[Mapping[str, object]]:
    if isinstance(value, bytes):
        if len(value) > MAX_WEBSOCKET_MESSAGE_BYTES:
            raise DynamicCohortCaptureError("websocket message exceeded its bound")
        raw = value.decode("utf-8")
    elif isinstance(value, str):
        if len(value.encode("utf-8")) > MAX_WEBSOCKET_MESSAGE_BYTES:
            raise DynamicCohortCaptureError("websocket message exceeded its bound")
        raw = value
    else:
        raise DynamicCohortCaptureError("websocket message type is invalid")
    try:
        document = json.loads(
            raw,
            parse_float=Decimal,
            parse_int=Decimal,
            parse_constant=_reject_json_constant,
            object_pairs_hook=_unique_json_object,
        )
    except (UnicodeError, json.JSONDecodeError, ValueError) as exc:
        raise DynamicCohortCaptureError("websocket message is invalid JSON") from exc
    if not isinstance(document, list) or not all(
        isinstance(item, dict) for item in document
    ):
        raise DynamicCohortCaptureError("websocket message envelope is invalid")
    return document


def _backfill_rows(
    bars: Sequence[BoundStockBar],
    prior_iex_daily_closes: Mapping[str, Decimal | None],
) -> tuple[CohortBackfillRow, ...]:
    rows: list[CohortBackfillRow] = []
    for symbol in FROZEN_COHORT:
        selected = tuple(item for item in bars if item.symbol == symbol)
        share_volume = sum((item.volume for item in selected), Decimal("0"))
        if any(item.volume_weighted_price is None for item in selected):
            dollar_volume = None
        else:
            dollar_volume = sum(
                (
                    item.volume * item.volume_weighted_price
                    for item in selected
                    if item.volume_weighted_price is not None
                ),
                Decimal("0"),
            )
        rows.append(
            CohortBackfillRow(
                symbol=symbol,
                prior_iex_daily_close=prior_iex_daily_closes.get(symbol),
                share_volume=share_volume,
                dollar_volume=dollar_volume,
                bar_count=len(selected),
                source_record_sha256s=tuple(
                    sorted(item.record_sha256 for item in selected)
                ),
            )
        )
    return tuple(rows)


def _fetch_backfill(
    *,
    adapter: AlpacaDynamicMarketDataRest,
    session_date: date,
    handoff_utc: datetime,
    cutoff_at_utc: datetime,
    clock: Callable[[], datetime],
) -> CohortBackfillEvidence:
    request_hashes: list[str] = []
    payload_hashes: list[str] = []
    bars_request = build_stock_bars_request(
        symbols=FROZEN_COHORT,
        feed=Feed.IEX,
        start_utc=premarket_start_utc(session_date),
        end_utc=handoff_utc - timedelta(microseconds=1),
        limit=10_000,
    )
    response = adapter.fetch(bars_request)
    bars_received = require_utc(clock(), "bar backfill availability")
    page = bind_stock_bars(
        request=bars_request,
        response=response,
        received_at_utc=bars_received,
        cutoff_utc=cutoff_at_utc,
    )
    request_hashes.append(bars_request.request_sha256)
    payload_hashes.append(str(response.payload_sha256))
    if page.next_page_token is not None:
        raise DynamicCohortCaptureError("backfill pagination was incomplete")
    if any(
        item.closed_at_utc is None or item.closed_at_utc > handoff_utc
        for item in page.records
    ):
        raise DynamicCohortCaptureError("backfill crossed the stream handoff")

    snapshot_request = build_stock_snapshots_request(
        symbols=FROZEN_COHORT,
        feed=Feed.IEX,
    )
    snapshot_response = adapter.fetch(snapshot_request)
    snapshot_received = require_utc(clock(), "snapshot availability")
    snapshots = bind_stock_snapshots(
        request=snapshot_request,
        response=snapshot_response,
        received_at_utc=snapshot_received,
        cutoff_utc=cutoff_at_utc,
    )
    request_hashes.append(snapshot_request.request_sha256)
    payload_hashes.append(str(snapshot_response.payload_sha256))
    prior_iex_daily_closes: dict[str, Decimal | None] = {}
    for snapshot in snapshots.records:
        previous = snapshot.previous_daily_bar
        prior_iex_daily_closes[snapshot.symbol] = (
            None if previous is None else previous.close_price
        )
    return CohortBackfillEvidence(
        coverage_start_utc=premarket_start_utc(session_date),
        coverage_end_utc=handoff_utc,
        received_at_utc=max(bars_received, snapshot_received),
        complete=True,
        request_sha256s=tuple(request_hashes),
        payload_sha256s=tuple(payload_hashes),
        rows=_backfill_rows(page.records, prior_iex_daily_closes),
    )


async def _receive_until(
    websocket: object,
    *,
    cutoff_at_utc: datetime,
    backfill_task: asyncio.Task[CohortBackfillEvidence],
    collector: _StreamCollector,
    clock: Callable[[], datetime],
) -> tuple[CohortBackfillEvidence, int]:
    disconnects = 0
    while require_utc(clock(), "capture clock") < cutoff_at_utc:
        remaining = (
            cutoff_at_utc - require_utc(clock(), "capture clock")
        ).total_seconds()
        try:
            raw = await asyncio.wait_for(
                websocket.recv(),  # type: ignore[attr-defined]
                timeout=max(0.01, min(1.0, remaining)),
            )
        except asyncio.TimeoutError:
            continue
        except Exception:
            disconnects += 1
            break
        for item in _strict_ws_json(raw):
            collector.ingest(item)
    if not backfill_task.done():
        backfill_task.cancel()
        raise _CaptureStageError("connection" if disconnects else "backfill")
    try:
        return backfill_task.result(), disconnects
    except Exception as exc:
        raise _CaptureStageError("backfill") from exc


async def _run_provider_capture_impl(
    *,
    api_key: str,
    secret_key: str,
    session_date: date,
    state_root: Path,
    clock: Callable[[], datetime],
    progress: _CaptureProgress,
) -> PublishedCohortCapture:
    import websockets

    progress.stage = "cutoff"
    now = require_utc(clock(), "capture start")
    cutoff_at = cutoff_utc(session_date)
    if now >= cutoff_at - MINIMUM_HANDOFF_LEAD:
        document = build_blocked_capture(
            session_date=session_date,
            observed_at_utc=now,
            reason_code="CAPTURE_STARTED_AFTER_SAFE_CUTOFF_BOUNDARY",
        )
        progress.stage = "persistence"
        return publish_cohort_capture(document, state_root)
    progress.stage = "calendar"
    adapter = AlpacaDynamicMarketDataRest(
        api_key=api_key,
        secret_key=secret_key,
    )
    calendar_request = build_official_calendar_request(
        start_date=session_date,
        end_date=session_date,
    )
    calendar_response = await asyncio.to_thread(adapter.fetch, calendar_request)
    calendar_received = require_utc(clock(), "calendar availability")
    calendar = bind_official_calendar(
        request=calendar_request,
        response=calendar_response,
        received_at_utc=calendar_received,
        cutoff_utc=cutoff_at,
    )
    official_session = calendar.calendar.session_on(session_date)
    if official_session is None:
        document = build_blocked_capture(
            session_date=session_date,
            observed_at_utc=calendar_received,
            reason_code="OFFICIAL_CALENDAR_NON_SESSION",
        )
        document["official_calendar"] = {
            "calendar_source": calendar.calendar.source,
            "calendar_version": calendar.calendar.calendar_version,
            "calendar_sha256": calendar.calendar.checksum,
        }
        document.pop("content_sha256")
        document["content_sha256"] = hashlib.sha256(
            canonical_json(document).encode("utf-8")
        ).hexdigest()
        progress.stage = "persistence"
        return publish_cohort_capture(document, state_root)
    progress.stage = "connection"
    origin = "wss://stream.data.alpaca.markets/v2/iex"
    try:
        async with websockets.connect(
            origin,
            proxy=None,
            open_timeout=10,
            close_timeout=5,
            max_size=MAX_WEBSOCKET_MESSAGE_BYTES,
            ping_interval=20,
            ping_timeout=10,
        ) as websocket:
            connected = _strict_ws_json(await asyncio.wait_for(websocket.recv(), 10))
            if connected != [{"T": "success", "msg": "connected"}]:
                raise DynamicCohortCaptureError("IEX websocket connection was not acknowledged")
            progress.stage = "authentication"
            await websocket.send(
                canonical_json(
                    {"action": "auth", "key": api_key, "secret": secret_key}
                )
            )
            authenticated = _strict_ws_json(
                await asyncio.wait_for(websocket.recv(), 10)
            )
            if authenticated != [{"T": "success", "msg": "authenticated"}]:
                raise DynamicCohortCaptureError("IEX websocket authentication failed")
            progress.stage = "subscription"
            subscription: dict[str, object] = {"action": "subscribe"}
            for channel in REQUESTED_STREAM_CHANNELS:
                subscription[channel] = list(FROZEN_COHORT)
            await websocket.send(canonical_json(subscription))
            acknowledgement = _strict_ws_json(
                await asyncio.wait_for(websocket.recv(), 10)
            )
            if len(acknowledgement) != 1 or acknowledgement[0].get("T") != "subscription":
                raise DynamicCohortCaptureError("IEX websocket subscription was not acknowledged")
            acknowledged = acknowledgement[0]
            for channel in ACKNOWLEDGED_STREAM_CHANNELS:
                symbols = acknowledged.get(channel)
                if not isinstance(symbols, list) or tuple(sorted(symbols)) != tuple(
                    sorted(FROZEN_COHORT)
                ):
                    raise DynamicCohortCaptureError(
                        "IEX websocket subscription coverage is incomplete"
                    )
            progress.stage = "handoff"
            subscribed_at = require_utc(clock(), "subscription availability")
            handoff = _ceil_minute(subscribed_at) + timedelta(minutes=1)
            if handoff > cutoff_at - MINIMUM_HANDOFF_LEAD:
                raise DynamicCohortCaptureError("stream handoff cannot complete before cutoff")
            collector = _StreamCollector(
                handoff_utc=handoff,
                cutoff_at_utc=cutoff_at,
                clock=clock,
            )
            while require_utc(clock(), "capture clock") < handoff:
                remaining = (
                    handoff - require_utc(clock(), "capture clock")
                ).total_seconds()
                try:
                    raw = await asyncio.wait_for(
                        websocket.recv(), timeout=max(0.01, min(1.0, remaining))
                    )
                except asyncio.TimeoutError:
                    continue
                for item in _strict_ws_json(raw):
                    collector.ingest(item)
            progress.stage = "cutoff"
            backfill_task = asyncio.create_task(
                asyncio.to_thread(
                    _fetch_backfill,
                    adapter=adapter,
                    session_date=session_date,
                    handoff_utc=handoff,
                    cutoff_at_utc=cutoff_at,
                    clock=clock,
                )
            )
            backfill, disconnects = await _receive_until(
                websocket,
                cutoff_at_utc=cutoff_at,
                backfill_task=backfill_task,
                collector=collector,
                clock=clock,
            )
            stopped = require_utc(clock(), "stream stopped_at_utc")
    except DynamicCohortCaptureError:
        raise
    except (TypeError, ValueError, AttributeError, AssertionError) as exc:
        raise _CaptureStageError("unexpected") from exc
    except Exception as exc:
        raise _CaptureStageError(progress.stage) from exc
    stream = CohortStreamEvidence(
        websocket_origin=origin,
        subscribed_at_utc=subscribed_at,
        handoff_utc=handoff,
        stopped_at_utc=stopped,
        subscribed_channels=ACKNOWLEDGED_STREAM_CHANNELS,
        subscribed_symbols=FROZEN_COHORT,
        disconnect_count=disconnects,
        clock_regression_seen=collector.clock_regression_seen,
        event_limit_exceeded=collector.event_limit_exceeded,
        provider_control_anomaly_seen=collector.provider_control_anomaly_seen,
        rows=collector.frozen_rows(),
    )
    capture_input = CohortCaptureInput(
        session_date=session_date,
        official_open_utc=official_session.open_utc,
        official_close_utc=official_session.close_utc,
        calendar_sha256=calendar.calendar.checksum,
        calendar_source=calendar.calendar.source,
        calendar_version=calendar.calendar.calendar_version,
        backfill=backfill,
        stream=stream,
    )
    document = freeze_cohort_capture(
        capture_input,
        persisted_at_utc=require_utc(clock(), "capture persisted_at_utc"),
    )
    progress.stage = "persistence"
    return publish_cohort_capture(document, state_root)


async def _run_provider_capture_async(
    *,
    api_key: str,
    secret_key: str,
    session_date: date,
    state_root: Path,
    clock: Callable[[], datetime],
) -> PublishedCohortCapture:
    progress = _CaptureProgress()
    try:
        return await _run_provider_capture_impl(
            api_key=api_key, secret_key=secret_key, session_date=session_date,
            state_root=state_root, clock=clock, progress=progress,
        )
    except _CaptureStageError:
        raise
    except (DynamicCohortCaptureError, DynamicMarketDataAdapterError, OSError) as exc:
        raise _CaptureStageError(progress.stage) from exc
    except Exception as exc:
        raise _CaptureStageError("unexpected") from exc


def _attempt_root(state_root: Path, session_date: date) -> Path:
    root = _validated_state_root(state_root)
    path = root / "research" / "dynamic_cohort_captures" / session_date.isoformat()
    path = path / "attempt-v1"
    # Reject links before creating or reading any receipt, including dangling links.
    if any(
        item.is_symlink() or (os.name == "nt" and item.is_junction())
        for item in (path, *path.parents)
    ):
        raise DynamicCohortCaptureError("capture attempt path is linked")
    return path


def _attempt_document(
    session_date: date, status: str, stage: str, observed_at: datetime,
    artifact_sha256: str | None = None,
    failure_code: str | None = None,
    source_revision: str = "UNKNOWN",
) -> dict[str, object]:
    if status not in _ATTEMPT_STATUSES or stage not in CAPTURE_STAGES:
        raise DynamicCohortCaptureError("capture attempt classification differs")
    failed = status in {"CAPTURE_FAILED", "REUSED_TERMINAL_FAILURE"}
    if failed and failure_code is None:
        failure_code = f"CAPTURE_{stage.upper()}_FAILED"
    if (failed and failure_code not in _ATTEMPT_FAILURE_CODES) or (
        not failed and failure_code is not None
    ):
        raise DynamicCohortCaptureError("capture attempt failure code differs")
    if source_revision != "UNKNOWN" and re.fullmatch(r"[0-9a-f]{40}", source_revision) is None:
        raise DynamicCohortCaptureError("capture attempt source revision differs")
    document: dict[str, object] = {
        "schema_version": CAPTURE_ATTEMPT_SCHEMA,
        "session_date": session_date.isoformat(),
        "status": status,
        "stage": stage,
        "observed_at_utc": _utc_text(require_utc(observed_at, "attempt time")),
        "capture_artifact_sha256": artifact_sha256,
        "failure_code": failure_code,
        "source_revision": source_revision,
        "authority": CAPTURE_AUTHORITY,
        "edge_claim": "NO_EDGE_CLAIM",
        "execution_authority": dict(_ZERO_AUTHORITY),
        "credential_values_included": False,
        "raw_provider_payloads_included": False,
    }
    document["content_sha256"] = hashlib.sha256(
        canonical_json(document).encode("utf-8")
    ).hexdigest()
    return document


def _write_attempt(path: Path, document: Mapping[str, object]) -> None:
    if path.is_symlink() or (os.name == "nt" and path.is_junction()):
        raise DynamicCohortCaptureError("capture attempt receipt is linked")
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = (canonical_json(document) + "\n").encode("utf-8")
    # Exclusive creation is the daily attempt claim. Never recover or replace it.
    with path.open("xb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())


def _read_attempt(path: Path, session_date: date) -> dict[str, object]:
    if path.is_symlink() or (os.name == "nt" and path.is_junction()):
        raise DynamicCohortCaptureError("capture attempt receipt is linked")
    try:
        if path.stat().st_size > 16384 or path.stat().st_nlink != 1:
            raise DynamicCohortCaptureError("capture attempt receipt bounds differ")
        document = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(document, dict):
            raise DynamicCohortCaptureError("capture attempt receipt shape differs")
        expected = _attempt_document(
            session_date, document["status"], document["stage"],
            _parse_utc(document["observed_at_utc"], "attempt time"),
            document["capture_artifact_sha256"],
            document["failure_code"],
            document["source_revision"],
        )
        digest = document["capture_artifact_sha256"]
        if document != expected or (
            digest is not None and (not isinstance(digest, str) or not _SHA256.fullmatch(digest))
        ):
            raise DynamicCohortCaptureError("capture attempt receipt integrity differs")
        return document
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise DynamicCohortCaptureError("capture attempt receipt is unavailable") from exc


def _capture_outcome(result: PublishedCohortCapture) -> tuple[str, str]:
    document = result.document
    if document.get("cutoff_capture_complete") is True:
        return (
            "CAPTURE_SUCCEEDED" if document.get("capture_shortlist_count") else "CAPTURE_EMPTY",
            "persistence",
        )
    reasons = document.get("reason_codes", [])
    if not isinstance(reasons, list):
        raise DynamicCohortCaptureError("capture outcome reasons differ")
    if "OFFICIAL_CALENDAR_NON_SESSION" in reasons and document.get("official_calendar"):
        return "HOLIDAY_SKIPPED", "calendar"
    if "PRIVATE_ENV_REJECTED" in reasons:
        return "CAPTURE_FAILED", "credentials"
    if "STREAM_DISCONNECT_OR_RECONNECT_SEEN" in reasons:
        return "CAPTURE_FAILED", "connection"
    return "CAPTURE_FAILED", "cutoff"


def load_capture_attempt_status(state_root: Path, session_date: date) -> dict[str, object]:
    """Read the immutable outcome; missing evidence never implies a capture ran."""
    path = _attempt_root(state_root, session_date)
    for name in ("reused-terminal-failure.json", "outcome.json", "started.json"):
        receipt = path / name
        if receipt.exists() or receipt.is_symlink():
            document = _read_attempt(receipt, session_date)
            if name == "reused-terminal-failure.json":
                original = _read_attempt(path / "outcome.json", session_date)
                if original["status"] != "CAPTURE_FAILED" or document["status"] != "REUSED_TERMINAL_FAILURE" or any(
                    document[key] != original[key]
                    for key in ("capture_artifact_sha256", "stage", "failure_code", "source_revision")
                ):
                    raise DynamicCohortCaptureError("capture reused failure differs from original")
            digest = document["capture_artifact_sha256"]
            if digest is not None:
                capture = load_session_cohort_capture(state_root, session_date)
                status, _stage = _capture_outcome(capture)
                claimed_status = document["status"]
                if claimed_status == "REUSED_TERMINAL_FAILURE":
                    claimed_status = "CAPTURE_FAILED"
                if capture.artifact_sha256 != digest or status != claimed_status:
                    raise DynamicCohortCaptureError("capture attempt outcome differs")
            elif document["status"] not in {"RUNNING", "CAPTURE_FAILED", "REUSED_TERMINAL_FAILURE"}:
                raise DynamicCohortCaptureError("capture attempt artifact is absent")
            return document
    return {
        "schema_version": CAPTURE_ATTEMPT_SCHEMA,
        "session_date": session_date.isoformat(), "status": "NOT_ATTEMPTED",
        "stage": "credentials", "authority": CAPTURE_AUTHORITY,
        "edge_claim": "NO_EDGE_CLAIM", "credential_values_included": False,
        "failure_code": None,
        "source_revision": "UNKNOWN",
    }


def finalize_interrupted_capture_attempt(
    state_root: Path,
    session_date: date,
    *,
    observed_at_utc: datetime,
    reason_code: str,
) -> dict[str, object]:
    """Supervisor-only finalization AFTER every child descendant is proven gone.

    This records termination, never proves cleanup or retries provider work.
    Callers must retain their safety blocker when cleanup cannot be proven.
    """
    if reason_code not in _INTERRUPTION_CODES:
        raise DynamicCohortCaptureError("capture interruption code differs")
    path = _attempt_root(state_root, session_date)
    outcome = path / "outcome.json"
    if outcome.exists() or outcome.is_symlink():
        return load_capture_attempt_status(state_root, session_date)
    started = path / "started.json"
    frozen = path.parent / "frozen.json"
    if not (started.exists() or started.is_symlink() or frozen.exists() or frozen.is_symlink()):
        # A rejected host/launcher never entered capture orchestration. The
        # supervisor retains its terminal scheduling failure independently.
        return load_capture_attempt_status(state_root, session_date)
    source_revision = "UNKNOWN"
    if started.exists() or started.is_symlink():
        source_revision = str(_read_attempt(started, session_date)["source_revision"])
    stage = "cutoff" if reason_code == "CAPTURE_DEADLINE_EXCEEDED" else "unexpected"
    status = "CAPTURE_FAILED"
    digest = None
    if frozen.exists() or frozen.is_symlink():
        result = load_session_cohort_capture(state_root, session_date)
        status, artifact_stage = _capture_outcome(result)
        digest = result.artifact_sha256
        if status != "CAPTURE_FAILED":
            stage = artifact_stage
    document = _attempt_document(
        session_date, status, stage, observed_at_utc, digest,
        failure_code=reason_code if status == "CAPTURE_FAILED" else None,
        source_revision=source_revision,
    )
    try:
        _write_attempt(outcome, document)
    except FileExistsError:
        pass
    return load_capture_attempt_status(state_root, session_date)


def _run_capture_attempt(
    *,
    credentials_loader: Callable[[], tuple[str, str]],
    session_date: date,
    state_root: Path,
    clock: Callable[[], datetime] | None = None,
    source_revision: str = "UNKNOWN",
) -> PublishedCohortCapture:
    """Credential-location-independent orchestration; one immutable daily attempt."""
    selected_clock = clock or (lambda: datetime.now(UTC))
    now = require_utc(selected_clock(), "capture observed_at_utc")
    root = _validated_state_root(state_root)
    path = _attempt_root(root, session_date)
    session_claim = path.parent / "frozen.json"
    if session_claim.exists() or session_claim.is_symlink():
        result = load_session_cohort_capture(root, session_date)
        status, stage = _capture_outcome(result)
        failure_code: str | None = None
        original_source = "UNKNOWN"
        outcome_path = path / "outcome.json"
        if outcome_path.exists():
            prior = _read_attempt(outcome_path, session_date)
            if prior["capture_artifact_sha256"] != result.artifact_sha256:
                raise DynamicCohortCaptureError("capture attempt artifact differs")
            status, stage = str(prior["status"]), str(prior["stage"])
            failure_code = str(prior["failure_code"]) if prior["failure_code"] is not None else None
            original_source = str(prior["source_revision"])
        else:
            if (path / "started.json").exists():
                raise DynamicCohortCaptureError("capture outcome receipt is pending")
            try:
                _write_attempt(outcome_path, _attempt_document(
                    session_date, status, stage, now, result.artifact_sha256,
                ))
            except FileExistsError:
                _read_attempt(outcome_path, session_date)
        if status == "CAPTURE_FAILED":
            try:
                _write_attempt(path / "reused-terminal-failure.json", _attempt_document(
                    session_date, "REUSED_TERMINAL_FAILURE", stage, now, result.artifact_sha256,
                    failure_code=failure_code,
                    source_revision=original_source,
                ))
            except FileExistsError:
                _read_attempt(path / "reused-terminal-failure.json", session_date)
        return result
    if (path / "outcome.json").exists():
        prior = _read_attempt(path / "outcome.json", session_date)
        if prior["status"] != "CAPTURE_FAILED" or prior["capture_artifact_sha256"] is not None:
            raise DynamicCohortCaptureError("capture terminal attempt artifact is missing")
        try:
            _write_attempt(path / "reused-terminal-failure.json", _attempt_document(
                session_date, "REUSED_TERMINAL_FAILURE", str(prior["stage"]), now,
                failure_code=str(prior["failure_code"]),
                source_revision=str(prior["source_revision"]),
            ))
        except FileExistsError:
            _read_attempt(path / "reused-terminal-failure.json", session_date)
        raise _CaptureStageError(str(prior["stage"]))
    _write_attempt(path / "started.json", _attempt_document(
        session_date, "RUNNING", "credentials", now,
        source_revision=source_revision,
    ))
    stage = "credentials"
    try:
        api_key, secret_key = credentials_loader()
        stage = "unexpected"
        result = asyncio.run(_run_provider_capture_async(
            api_key=api_key, secret_key=secret_key, session_date=session_date,
            state_root=root, clock=selected_clock,
        ))
        status, stage = _capture_outcome(result)
    except Exception as exc:
        if isinstance(exc, _CaptureStageError):
            stage = exc.stage
        try:
            result = publish_cohort_capture(build_blocked_capture(
                session_date=session_date,
                observed_at_utc=require_utc(selected_clock(), "capture failed_at_utc"),
                reason_code="PRIVATE_ENV_REJECTED" if stage == "credentials" else "CAUSAL_COHORT_CAPTURE_FAILED",
            ), root)
        except Exception as persistence_exc:
            _write_attempt(path / "outcome.json", _attempt_document(
                session_date, "CAPTURE_FAILED", "persistence", selected_clock(),
                source_revision=source_revision,
            ))
            raise _CaptureStageError("persistence") from persistence_exc
        status = "CAPTURE_FAILED"
    _write_attempt(path / "outcome.json", _attempt_document(
        session_date, status, stage, selected_clock(), result.artifact_sha256,
        source_revision=source_revision,
    ))
    return result


def run_provider_capture(
    *,
    env_file: Path,
    session_date: date,
    state_root: Path,
    clock: Callable[[], datetime] | None = None,
) -> PublishedCohortCapture:
    return _run_capture_attempt(
        credentials_loader=lambda: require_rotated_market_data_credentials(env_file),
        session_date=session_date, state_root=state_root, clock=clock,
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="capture the frozen 30-stock Basic/IEX shadow cohort"
    )
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--session-date", type=date.fromisoformat)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    now = datetime.now(UTC)
    session_date = arguments.session_date or now.astimezone(NEW_YORK).date()
    try:
        result = run_provider_capture(
            env_file=arguments.env_file,
            session_date=session_date,
            state_root=arguments.state_root,
        )
    except (DynamicCohortCaptureError, OSError, TypeError, ValueError):
        print(
            canonical_json(
                {
                    "status": "CAPTURE_INFRASTRUCTURE_FAILED",
                    "reason_codes": ["CAPTURE_EVIDENCE_COULD_NOT_BE_PERSISTED_OR_VERIFIED"],
                    "session_date": session_date.isoformat(),
                    "authority": CAPTURE_AUTHORITY,
                    "individual_stock_paper_authority": "DISABLED",
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                    "credentials_in_output": False,
                }
            ),
            flush=True,
        )
        return 3
    output = {
        "status": result.document.get("status"),
        "reason_codes": result.document.get("reason_codes"),
        "session_date": result.document.get("session_date"),
        "base_universe_count": result.document.get("base_universe_count"),
        "capture_shortlist_top_five_symbols": result.document.get(
            "capture_shortlist_top_five_symbols"
        ),
        "v10_watchlist_status": "NO_WATCHLIST",
        "authority": CAPTURE_AUTHORITY,
        "individual_stock_paper_authority": "DISABLED",
        "broker_clients_created": 0,
        "orders_submitted": 0,
        "live_money": "STRUCTURALLY_FORBIDDEN",
        "credentials_in_output": False,
        "capture_artifact_sha256": result.artifact_sha256,
    }
    print(canonical_json(output), flush=True)
    return (
        0
        if output["status"] in {"CAPTURE_FROZEN_SHADOW_ONLY", "NO_WATCHLIST"}
        else 3
    )


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "CAPTURE_ATTEMPT_SCHEMA",
    "CAPTURE_AUTHORITY",
    "CAPTURE_CLASSIFICATION",
    "CAPTURE_POLICY_ID",
    "CAPTURE_SCHEMA",
    "CAPTURE_TRIAL_ID",
    "CohortBackfillEvidence",
    "CohortBackfillRow",
    "CohortCaptureInput",
    "CohortStreamEvidence",
    "CohortStreamRow",
    "DynamicCohortCaptureError",
    "FROZEN_COHORT",
    "PublishedCohortCapture",
    "build_blocked_capture",
    "cutoff_utc",
    "freeze_cohort_capture",
    "finalize_interrupted_capture_attempt",
    "load_capture_attempt_status",
    "load_latest_cohort_capture",
    "load_session_cohort_capture",
    "main",
    "premarket_start_utc",
    "publish_cohort_capture",
    "read_private_env",
    "require_rotated_market_data_credentials",
    "run_provider_capture",
]
