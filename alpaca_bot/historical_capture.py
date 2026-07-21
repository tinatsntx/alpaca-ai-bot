"""Deterministic Alpaca historical-session capture for offline replay.

The capture path composes the existing GET-only Alpaca calendar and market-data
adapters.  It does not expose a broker client and cannot submit, cancel, or
inspect orders.  Provider response receive times describe the later retrieval,
not historical point-in-time availability, so this module reconstructs event
availability under one explicit, immutable assumption version.

Every output is content addressed and published without replacing an existing
path.  The strict replay fixture and its sidecar manifest are therefore stable
research inputs rather than mutable snapshots.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
import tempfile
from typing import Any, Mapping, Protocol
from zoneinfo import ZoneInfo

from .data import (
    EventEnvelope,
    Feed,
    MarketBar,
    MarketQuote,
    canonical_sha256,
    require_feed,
    require_utc,
)
from .fixture_io import MAX_FIXTURE_BYTES
from .live_shadow import (
    REGIME_FEATURE_VERSION,
    RELATIVE_VOLUME_FEATURE_VERSION,
    derive_causal_features,
)
from .market_calendar import MarketSession, OfficialSessionCalendar
from .market_data_adapter import (
    DATA_ORIGIN,
    PAPER_ORIGIN,
    AlpacaEventContext,
    EventBatch,
)
from .replay import SCENARIOS
from .strategy import RESEARCH_UNIVERSE


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")

CAPTURE_SCHEMA_VERSION = "alpaca-historical-capture-v3"
AVAILABILITY_ASSUMPTION_VERSION = "historical-reconstruction-fixed-latency-v3"
FEATURE_DERIVATION_VERSION = "shared-live-shadow-feature-parity-v2"
MODEL_ID = "CONTEXT_GATED_ORB_FROZEN_V1"
STRATEGY_ID = "ORB_30M_EXPIRY_5M_V1"
BAR_ADJUSTMENT = "raw"

# These are evidence bounds, not tuning parameters.  A provider page token left
# after either bound is exhausted rejects the capture instead of silently
# publishing a partial session.
PAGE_SIZE = 10_000
MAX_PAGES = 100
MAX_SOURCE_EVENTS = 1_000_000
QUOTE_BUCKET_SECONDS = 5
MAX_SELECTED_QUOTES = 5_000

BAR_AVAILABILITY_DELAY = timedelta(milliseconds=250)
QUOTE_AVAILABILITY_DELAY = timedelta(milliseconds=100)
OPENING_RANGE_DURATION = timedelta(minutes=30)
BAR_INTERVAL = timedelta(minutes=1)
SIGNAL_EXPIRY = timedelta(minutes=5)
MAX_QUOTE_AGE = timedelta(seconds=5)

CALENDAR_ENDPOINT = f"{PAPER_ORIGIN}/v2/calendar"
BARS_ENDPOINT = f"{DATA_ORIGIN}/v2/stocks/{{symbol}}/bars"
QUOTES_ENDPOINT = f"{DATA_ORIGIN}/v2/stocks/{{symbol}}/quotes"


class HistoricalCaptureError(RuntimeError):
    """Historical evidence was incomplete, inconsistent, or not publishable."""


class _CalendarAdapter(Protocol):
    def calendar(
        self,
        start_date: date,
        end_date: date,
        *,
        deadline_at_utc: datetime | None = None,
    ) -> OfficialSessionCalendar: ...


class _MarketDataAdapter(Protocol):
    def historical_bar_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int = 1000,
        max_pages: int = 20,
        max_events: int = 20_000,
        deadline_at_utc: datetime | None = None,
    ) -> EventBatch: ...

    def historical_quote_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int = 1000,
        max_pages: int = 20,
        max_events: int = 20_000,
        deadline_at_utc: datetime | None = None,
    ) -> EventBatch: ...


@dataclass(frozen=True, slots=True)
class HistoricalCaptureRequest:
    """One official session, one symbol, and one exact decision-grade feed."""

    session_date: date
    symbol: str
    feed: Feed | str
    output_directory: Path
    seed: int = 17
    scenario: str = "base"
    deadline_at_utc: datetime | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.session_date, date):
            raise TypeError("session_date must be a date")
        symbol = str(self.symbol).strip().upper()
        if symbol not in RESEARCH_UNIVERSE:
            raise ValueError("symbol is outside the fixed V4 research universe")
        object.__setattr__(self, "symbol", symbol)
        selected_feed = require_feed(self.feed)
        if selected_feed is not Feed.IEX:
            raise ValueError(
                "historical capture is limited to IEX decision-window quotes"
            )
        object.__setattr__(self, "feed", selected_feed)
        output = Path(self.output_directory)
        if not str(output):
            raise ValueError("output_directory cannot be blank")
        object.__setattr__(self, "output_directory", output)
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise TypeError("seed must be an integer")
        if self.scenario not in SCENARIOS:
            raise ValueError("scenario is not one of the fixed replay scenarios")
        if self.deadline_at_utc is not None:
            object.__setattr__(
                self,
                "deadline_at_utc",
                require_utc(self.deadline_at_utc, "deadline_at_utc"),
            )


@dataclass(frozen=True, slots=True)
class HistoricalCaptureResult:
    fixture_path: Path
    fixture_sha256: str
    manifest_path: Path
    manifest_sha256: str
    calendar_checksum: str
    session: MarketSession
    source_bar_count: int
    source_quote_count: int
    selected_quote_count: int
    fixture_event_count: int


@dataclass(frozen=True, slots=True)
class _SourceBar:
    value: MarketBar
    record_sha256: str


@dataclass(frozen=True, slots=True)
class _SourceQuote:
    value: MarketQuote
    record_sha256: str


def _utc_text(value: datetime) -> str:
    return require_utc(value).isoformat().replace("+00:00", "Z")


def _decimal_text(value: Decimal) -> str:
    if not value.is_finite():
        raise HistoricalCaptureError("non-finite decimal cannot enter a fixture")
    return format(value, "f")


def _payload_datetime(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        return require_utc(value, name)
    if not isinstance(value, str):
        raise HistoricalCaptureError(f"{name} must be a UTC timestamp")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        return require_utc(datetime.fromisoformat(normalized), name)
    except ValueError as exc:
        raise HistoricalCaptureError(f"{name} is not an ISO-8601 timestamp") from exc


def _payload_decimal(value: object, name: str, *, nonnegative: bool = False) -> Decimal:
    if isinstance(value, (bool, float)):
        raise HistoricalCaptureError(f"{name} must be an exact decimal")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise HistoricalCaptureError(f"{name} is not a decimal") from exc
    if not result.is_finite() or (result < 0 if nonnegative else result <= 0):
        raise HistoricalCaptureError(f"{name} is outside its allowed range")
    return result


def _canonical_bytes(value: object) -> bytes:
    return (
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _publish_content_addressed(
    directory: Path,
    *,
    stem: str,
    suffix: str,
    content: bytes,
) -> tuple[Path, str]:
    """Atomically link a completed temp file into a never-replaced hash path."""

    digest = _sha256_bytes(content)
    directory = directory.resolve()
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{stem}_{digest}{suffix}"
    if target.exists():
        if not target.is_file() or target.read_bytes() != content:
            raise HistoricalCaptureError("content-addressed target is inconsistent")
        return target, digest

    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{stem}_", suffix=".tmp", dir=directory
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            # A hard-link publication is atomic and fails if another writer won
            # the same content-addressed name.  It never replaces target bytes.
            os.link(temporary, target)
        except FileExistsError:
            if not target.is_file() or target.read_bytes() != content:
                raise HistoricalCaptureError(
                    "content-addressed publication raced with different bytes"
                ) from None
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    return target, digest


def _strategy_document(symbol: str) -> dict[str, object]:
    return {
        "strategy_id": STRATEGY_ID,
        "universe": [symbol],
        "opening_range_minutes": int(OPENING_RANGE_DURATION.total_seconds() // 60),
        "bar_interval_minutes": int(BAR_INTERVAL.total_seconds() // 60),
        "signal_expiry_minutes": int(SIGNAL_EXPIRY.total_seconds() // 60),
        "breakout_buffer_bps": "2",
        "max_quote_age_seconds": int(MAX_QUOTE_AGE.total_seconds()),
        "max_feature_age_seconds": 300,
        "max_spread_bps": "20",
        "min_relative_volume": "1.25",
        "relative_volume_lookback_bars": 5,
        "regime_lookback_bars": 5,
        "regime_trend_threshold_bps": "5",
        "allowed_regimes": ["risk_on"],
        "stop_loss_bps": "40",
        "take_profit_bps": "80",
        "maximum_holding_minutes": 60,
        "base_notional": "100",
        "strategy_version": "FROZEN_V1",
    }


def _source_bar(event: EventEnvelope, *, symbol: str, feed: Feed) -> _SourceBar:
    if event.event_type != "bar" or event.symbol != symbol or event.feed is not feed:
        raise HistoricalCaptureError("historical bar batch is not bound to its request")
    payload = event.payload
    start = _payload_datetime(payload.get("start_at"), "bar.start_at")
    end = _payload_datetime(payload.get("end_at"), "bar.end_at")
    record = {
        "symbol": symbol,
        "feed": feed.value,
        "start_at": start,
        "end_at": end,
        "open": _payload_decimal(payload.get("open"), "bar.open"),
        "high": _payload_decimal(payload.get("high"), "bar.high"),
        "low": _payload_decimal(payload.get("low"), "bar.low"),
        "close": _payload_decimal(payload.get("close"), "bar.close"),
        "volume": _payload_decimal(
            payload.get("volume", "0"), "bar.volume", nonnegative=True
        ),
    }
    digest = canonical_sha256(record)
    value = MarketBar(
        event_id="hist_bar_" + digest[:32],
        symbol=symbol,
        start_at=start,
        end_at=end,
        available_at=end + BAR_AVAILABILITY_DELAY,
        open=record["open"],  # type: ignore[arg-type]
        high=record["high"],  # type: ignore[arg-type]
        low=record["low"],  # type: ignore[arg-type]
        close=record["close"],  # type: ignore[arg-type]
        volume=record["volume"],  # type: ignore[arg-type]
        feed=feed,
    )
    if value.end_at - value.start_at != timedelta(minutes=1):
        raise HistoricalCaptureError("capture accepts only closed one-minute bars")
    return _SourceBar(value, digest)


def _source_quote(event: EventEnvelope, *, symbol: str, feed: Feed) -> _SourceQuote:
    if event.event_type != "quote" or event.symbol != symbol or event.feed is not feed:
        raise HistoricalCaptureError("historical quote batch is not bound to its request")
    payload = event.payload
    event_at = _payload_datetime(payload.get("event_at"), "quote.event_at")
    record = {
        "symbol": symbol,
        "feed": feed.value,
        "event_at": event_at,
        "bid": _payload_decimal(payload.get("bid"), "quote.bid"),
        "ask": _payload_decimal(payload.get("ask"), "quote.ask"),
        "bid_size": _payload_decimal(
            payload.get("bid_size", "0"), "quote.bid_size", nonnegative=True
        ),
        "ask_size": _payload_decimal(
            payload.get("ask_size", "0"), "quote.ask_size", nonnegative=True
        ),
    }
    digest = canonical_sha256(record)
    value = MarketQuote(
        event_id="hist_quote_" + digest[:32],
        symbol=symbol,
        event_at=event_at,
        available_at=event_at + QUOTE_AVAILABILITY_DELAY,
        bid=record["bid"],  # type: ignore[arg-type]
        ask=record["ask"],  # type: ignore[arg-type]
        bid_size=record["bid_size"],  # type: ignore[arg-type]
        ask_size=record["ask_size"],  # type: ignore[arg-type]
        feed=feed,
    )
    return _SourceQuote(value, digest)


def _validated_bars(
    events: tuple[EventEnvelope, ...],
    *,
    session: MarketSession,
    symbol: str,
    feed: Feed,
) -> tuple[_SourceBar, ...]:
    bars = tuple(_source_bar(item, symbol=symbol, feed=feed) for item in events)
    expected_count = int((session.close_utc - session.open_utc) / timedelta(minutes=1))
    if len(bars) != expected_count:
        raise HistoricalCaptureError(
            "historical bars do not cover every minute of the official session"
        )
    for index, item in enumerate(bars):
        expected_start = session.open_utc + timedelta(minutes=index)
        if item.value.start_at != expected_start:
            raise HistoricalCaptureError(
                "historical bars are not a contiguous official-session stream"
            )
        if item.value.end_at > session.close_utc:
            raise HistoricalCaptureError("historical bar extends past official close")
    return bars


def _validated_quotes(
    events: tuple[EventEnvelope, ...],
    *,
    session: MarketSession,
    capture_end_utc: datetime,
    symbol: str,
    feed: Feed,
) -> tuple[_SourceQuote, ...]:
    quotes = tuple(_source_quote(item, symbol=symbol, feed=feed) for item in events)
    prior: datetime | None = None
    for item in quotes:
        timestamp = item.value.event_at
        if not session.open_utc <= timestamp <= capture_end_utc:
            raise HistoricalCaptureError(
                "historical quote is outside the bounded decision window"
            )
        if prior is not None and timestamp < prior:
            raise HistoricalCaptureError("historical quotes are out of order")
        prior = timestamp
    regular_hours = tuple(
        item for item in quotes if item.value.event_at < session.close_utc
    )
    if not regular_hours:
        raise HistoricalCaptureError("official session contains no historical quotes")
    return regular_hours


def _downsample_quotes(
    quotes: tuple[_SourceQuote, ...], session: MarketSession
) -> tuple[_SourceQuote, ...]:
    """Keep the first observable quote in each fixed bucket, then apply a cap."""

    selected: list[_SourceQuote] = []
    last_bucket: int | None = None
    for quote in quotes:
        elapsed = (quote.value.event_at - session.open_utc).total_seconds()
        bucket = math.floor(elapsed / QUOTE_BUCKET_SECONDS)
        if bucket != last_bucket:
            selected.append(quote)
            last_bucket = bucket
        if len(selected) >= MAX_SELECTED_QUOTES:
            break
    if not selected:
        raise HistoricalCaptureError("quote downsampling produced an empty stream")
    return tuple(selected)


def _fixture_event(
    *,
    event_id: str,
    event_type: str,
    symbol: str | None,
    available_at: datetime,
    sequence: int,
    payload: Mapping[str, object],
) -> dict[str, object]:
    return {
        "event_id": event_id,
        "event_type": event_type,
        "symbol": symbol,
        "available_at": _utc_text(available_at),
        "sequence": sequence,
        "payload": dict(payload),
    }


def _bar_fixture_event(source: _SourceBar, sequence: int) -> dict[str, object]:
    bar = source.value
    return _fixture_event(
        event_id=bar.event_id,
        event_type="bar",
        symbol=bar.symbol,
        available_at=bar.available_at,
        sequence=sequence,
        payload={
            "start_at": _utc_text(bar.start_at),
            "end_at": _utc_text(bar.end_at),
            "open": _decimal_text(bar.open),
            "high": _decimal_text(bar.high),
            "low": _decimal_text(bar.low),
            "close": _decimal_text(bar.close),
            "volume": _decimal_text(bar.volume),
            "source_record_sha256": source.record_sha256,
            "availability_assumption_version": AVAILABILITY_ASSUMPTION_VERSION,
        },
    )


def _quote_fixture_event(source: _SourceQuote, sequence: int) -> dict[str, object]:
    quote = source.value
    return _fixture_event(
        event_id=quote.event_id,
        event_type="quote",
        symbol=quote.symbol,
        available_at=quote.available_at,
        sequence=sequence,
        payload={
            "event_at": _utc_text(quote.event_at),
            "bid": _decimal_text(quote.bid),
            "ask": _decimal_text(quote.ask),
            "bid_size": _decimal_text(quote.bid_size),
            "ask_size": _decimal_text(quote.ask_size),
            "source_record_sha256": source.record_sha256,
            "availability_assumption_version": AVAILABILITY_ASSUMPTION_VERSION,
        },
    )


def _feature_events(bars: tuple[_SourceBar, ...]) -> tuple[dict[str, object], ...]:
    """Run the exact live-shadow feature function over each causal bar prefix."""

    result: list[dict[str, object]] = []
    record_hash_by_event = {
        source.value.event_id: source.record_sha256 for source in bars
    }
    closed_bars: list[MarketBar] = []
    for sequence, source in enumerate(bars):
        bar = source.value
        closed_bars.append(bar)
        snapshot = derive_causal_features(
            tuple(closed_bars),
            as_of_utc=bar.available_at,
        )
        for event_type, feature in (
            ("relative_volume", snapshot.relative_volume),
            ("regime", snapshot.regime),
        ):
            if feature is None:
                continue
            source_hashes = tuple(
                record_hash_by_event[event_id]
                for event_id in feature.source_event_ids
            )
            value = (
                _decimal_text(feature.value)
                if isinstance(feature.value, Decimal)
                else feature.value.value
            )
            result.append(
                _fixture_event(
                    event_id=feature.feature_id,
                    event_type=event_type,
                    symbol=bar.symbol,
                    available_at=feature.available_at_utc,
                    sequence=sequence,
                    payload={
                        "feature_id": feature.feature_id,
                        "value": value,
                        "observed_at": _utc_text(feature.observed_at_utc),
                        "version": feature.version,
                        "source_event_ids": list(feature.source_event_ids),
                        "source_record_sha256s": list(source_hashes),
                        "derivation_contract": FEATURE_DERIVATION_VERSION,
                    },
                )
            )
    return tuple(result)


def _heartbeat_events(session: MarketSession) -> tuple[dict[str, object], ...]:
    return tuple(
        _fixture_event(
            event_id=f"hist_terminal_heartbeat_{index}",
            event_type="heartbeat",
            symbol=None,
            available_at=session.close_utc + timedelta(seconds=index + 1),
            sequence=index,
            payload={
                "purpose": "drain_offline_replay_latency",
                "availability_assumption_version": AVAILABILITY_ASSUMPTION_VERSION,
            },
        )
        for index in range(3)
    )


def _event_sort_key(event: Mapping[str, object]) -> tuple[datetime, int, str]:
    order = {"bar": 0, "relative_volume": 1, "regime": 2, "quote": 3, "heartbeat": 4}
    event_type = str(event["event_type"])
    # Compare timestamps as instants, not text.  RFC-3339 strings without a
    # fractional component otherwise sort after a later fractional timestamp
    # in the same second (``...01Z`` versus ``...01.250000Z``).
    return (
        _payload_datetime(event["available_at"], "event.available_at"),
        order[event_type],
        str(event["event_id"]),
    )


class HistoricalFixtureCapture:
    """Capture one bounded official session into immutable replay evidence."""

    def __init__(
        self,
        *,
        calendar_rest: _CalendarAdapter,
        market_data_rest: _MarketDataAdapter,
    ) -> None:
        self._calendar_rest = calendar_rest
        self._market_data_rest = market_data_rest

    def capture(self, request: HistoricalCaptureRequest) -> HistoricalCaptureResult:
        calendar = self._calendar_rest.calendar(
            request.session_date,
            request.session_date,
            deadline_at_utc=request.deadline_at_utc,
        )
        session = calendar.require_session(request.session_date)
        strategy = _strategy_document(request.symbol)
        context_material = {
            "capture_schema_version": CAPTURE_SCHEMA_VERSION,
            "availability_assumption_version": AVAILABILITY_ASSUMPTION_VERSION,
            "session_date": request.session_date.isoformat(),
            "symbol": request.symbol,
            "feed": request.feed.value,
            "calendar_checksum": calendar.checksum,
            "strategy": strategy,
        }
        context_hash = canonical_sha256(context_material)
        run_id = "run_hist_" + context_hash[:24]
        context = AlpacaEventContext(
            run_id=run_id,
            session_id=request.session_date.isoformat(),
            code_version=CAPTURE_SCHEMA_VERSION,
            config_hash=canonical_sha256(strategy),
            risk_policy_hash=canonical_sha256("offline_replay_policy_v4"),
            strategy_id=STRATEGY_ID,
            model_id=MODEL_ID,
        )

        common_batch_arguments: dict[str, object] = {
            "feed": request.feed,
            "start_at_utc": session.open_utc,
            "context": context,
            "page_size": PAGE_SIZE,
            "max_pages": MAX_PAGES,
            "max_events": MAX_SOURCE_EVENTS,
            "deadline_at_utc": request.deadline_at_utc,
        }
        # A qualifying first post-range bar may occur anywhere in the remaining
        # regular session.  Capture the entire official session so replay never
        # converts absent later quotes into a false no-candidate result.
        quote_capture_end = session.close_utc
        bar_batch = self._market_data_rest.historical_bar_batch(
            request.symbol,
            end_at_utc=session.close_utc,
            **common_batch_arguments,  # type: ignore[arg-type]
        )
        try:
            raw_bars = bar_batch.require_complete()
        except RuntimeError as exc:
            raise HistoricalCaptureError("historical bar pagination was incomplete") from exc
        quote_batch = self._market_data_rest.historical_quote_batch(
            request.symbol,
            end_at_utc=quote_capture_end,
            **common_batch_arguments,  # type: ignore[arg-type]
        )
        try:
            raw_quotes = quote_batch.require_complete()
        except RuntimeError as exc:
            raise HistoricalCaptureError("historical quote pagination was incomplete") from exc

        bars = _validated_bars(
            raw_bars,
            session=session,
            symbol=request.symbol,
            feed=request.feed,
        )
        quotes = _validated_quotes(
            raw_quotes,
            session=session,
            capture_end_utc=quote_capture_end,
            symbol=request.symbol,
            feed=request.feed,
        )
        selected_quotes = _downsample_quotes(quotes, session)

        events: list[dict[str, object]] = [
            _bar_fixture_event(source, index) for index, source in enumerate(bars)
        ]
        events.extend(_feature_events(bars))
        events.extend(
            _quote_fixture_event(source, index)
            for index, source in enumerate(selected_quotes)
        )
        events.extend(_heartbeat_events(session))
        events.sort(key=_event_sort_key)

        local_open = session.open_utc.astimezone(NEW_YORK).timetz().replace(tzinfo=None)
        local_close = session.close_utc.astimezone(NEW_YORK).timetz().replace(tzinfo=None)
        fixture: dict[str, object] = {
            "schema_version": 2,
            "run_id": run_id,
            "correlation_id": "corr_hist_" + context_hash[:24],
            "model_id": MODEL_ID,
            "feed": request.feed.value,
            "seed": request.seed,
            "scenario": request.scenario,
            "session": {
                "date": request.session_date.isoformat(),
                "open": local_open.isoformat(),
                "close": local_close.isoformat(),
                "is_early_close": session.is_early_close,
                "calendar_name": session.calendar_name,
                "calendar_version": session.calendar_version,
                "source": session.source,
            },
            "strategy": strategy,
            "events": events,
        }
        fixture_bytes = _canonical_bytes(fixture)
        if len(fixture_bytes) > MAX_FIXTURE_BYTES:
            raise HistoricalCaptureError(
                "captured fixture exceeds the strict replay loader size bound"
            )
        artifact_stem = (
            f"alpaca_hist_{request.session_date.isoformat()}_"
            f"{request.symbol}_{request.feed.value}"
        )
        fixture_path, fixture_sha256 = _publish_content_addressed(
            request.output_directory,
            stem=artifact_stem,
            suffix=".replay.json",
            content=fixture_bytes,
        )

        bar_hashes = [item.record_sha256 for item in bars]
        all_quote_hashes = [item.record_sha256 for item in quotes]
        selected_quote_hashes = [item.record_sha256 for item in selected_quotes]
        manifest: dict[str, Any] = {
            "schema_version": 1,
            "capture_schema_version": CAPTURE_SCHEMA_VERSION,
            "artifact_type": "alpaca_historical_replay_fixture_manifest",
            "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
            "claims": {
                "historical_reconstruction": True,
                "live_observation": False,
                "paper_session_observation": False,
                "paper_orders": False,
                "paper_fills": False,
                "provider_order_mutation": False,
            },
            "fixture": {
                "filename": fixture_path.name,
                "sha256": fixture_sha256,
                "schema_version": 2,
                "event_count": len(events),
                "model_id": MODEL_ID,
            },
            "request": {
                "session_date": request.session_date.isoformat(),
                "symbol": request.symbol,
                "feed": request.feed.value,
                "bars_start_at_utc": _utc_text(session.open_utc),
                "bars_end_at_utc": _utc_text(session.close_utc),
                "quotes_start_at_utc": _utc_text(session.open_utc),
                "quotes_end_at_utc": _utc_text(quote_capture_end),
            },
            "provider": {
                "name": "Alpaca",
                "endpoints": {
                    "official_calendar": CALENDAR_ENDPOINT,
                    "historical_bars": BARS_ENDPOINT.format(symbol=request.symbol),
                    "historical_quotes": QUOTES_ENDPOINT.format(symbol=request.symbol),
                },
                "http_methods": ["GET"],
                "bar_adjustment": BAR_ADJUSTMENT,
            },
            "calendar": {
                "calendar_name": session.calendar_name,
                "calendar_version": session.calendar_version,
                "source": session.source,
                "checksum": calendar.checksum,
                "session_checksum": session.checksum,
                "open_at_utc": _utc_text(session.open_utc),
                "close_at_utc": _utc_text(session.close_utc),
                "is_early_close": session.is_early_close,
            },
            "fixed_bounds": {
                "page_size": PAGE_SIZE,
                "max_pages_per_resource": MAX_PAGES,
                "max_source_events_per_resource": MAX_SOURCE_EVENTS,
                "bars_pages_read": bar_batch.pages_read,
                "bars_pagination_complete": bar_batch.complete,
                "quotes_pages_read": quote_batch.pages_read,
                "quotes_pagination_complete": quote_batch.complete,
                "quote_bucket_seconds": QUOTE_BUCKET_SECONDS,
                "max_selected_quotes": MAX_SELECTED_QUOTES,
                "quote_capture_scope": "full_official_regular_session",
                "opening_range_seconds": int(OPENING_RANGE_DURATION.total_seconds()),
                "bar_interval_seconds": int(BAR_INTERVAL.total_seconds()),
                "signal_expiry_seconds": int(SIGNAL_EXPIRY.total_seconds()),
                "quote_age_grace_seconds": int(MAX_QUOTE_AGE.total_seconds()),
            },
            "availability_assumption": {
                "version": AVAILABILITY_ASSUMPTION_VERSION,
                "historical_reconstruction": True,
                "retrieval_timestamps_used_as_historical_availability": False,
                "bar_available_after_close_milliseconds": 250,
                "quote_available_after_exchange_milliseconds": 100,
                "feature_available_with_target_closed_bar_milliseconds": 250,
                "quote_selection": "first_quote_in_each_fixed_5_second_bucket",
                "quote_cap_policy": "chronological_prefix_after_fixed_bucket_selection",
            },
            "feature_derivation": {
                "version": FEATURE_DERIVATION_VERSION,
                "causal_closed_inputs_only": True,
                "shared_function": "alpaca_bot.live_shadow.derive_causal_features",
                "relative_volume_version": RELATIVE_VOLUME_FEATURE_VERSION,
                "regime_version": REGIME_FEATURE_VERSION,
                "relative_volume": "current_closed_bar_volume_over_mean_prior_5_closed_bars",
                "regime": "close_to_close_move_over_5_bar_window_at_5_bps",
            },
            "source_events": {
                "bars": {
                    "count": len(bars),
                    "record_sha256": bar_hashes,
                    "record_hashes_sha256": canonical_sha256(bar_hashes),
                },
                "quotes": {
                    "returned_regular_hours_count": len(quotes),
                    "selected_count": len(selected_quotes),
                    "discarded_by_downsampling_or_cap": len(quotes) - len(selected_quotes),
                    "all_record_hashes_sha256": canonical_sha256(all_quote_hashes),
                    "selected_record_sha256": selected_quote_hashes,
                    "selected_record_hashes_sha256": canonical_sha256(
                        selected_quote_hashes
                    ),
                },
            },
        }
        manifest_bytes = _canonical_bytes(manifest)
        manifest_path, manifest_sha256 = _publish_content_addressed(
            request.output_directory,
            stem=artifact_stem,
            suffix=".manifest.json",
            content=manifest_bytes,
        )
        return HistoricalCaptureResult(
            fixture_path=fixture_path,
            fixture_sha256=fixture_sha256,
            manifest_path=manifest_path,
            manifest_sha256=manifest_sha256,
            calendar_checksum=calendar.checksum,
            session=session,
            source_bar_count=len(bars),
            source_quote_count=len(quotes),
            selected_quote_count=len(selected_quotes),
            fixture_event_count=len(events),
        )


__all__ = [
    "AVAILABILITY_ASSUMPTION_VERSION",
    "BAR_ADJUSTMENT",
    "CAPTURE_SCHEMA_VERSION",
    "BAR_INTERVAL",
    "FEATURE_DERIVATION_VERSION",
    "HistoricalCaptureError",
    "HistoricalCaptureRequest",
    "HistoricalCaptureResult",
    "HistoricalFixtureCapture",
    "OPENING_RANGE_DURATION",
    "SIGNAL_EXPIRY",
    "STRATEGY_ID",
]
