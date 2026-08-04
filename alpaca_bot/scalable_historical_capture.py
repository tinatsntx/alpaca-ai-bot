"""Scalable GET-only transport for frozen V1 historical replay capture.

The frozen ``historical_capture`` module remains byte-for-byte unchanged.  This
module supplies it with a bounded, incrementally downsampled quote adapter so a
liquid ETF can exceed one million raw quotes without exhausting memory or
silently truncating the official session.  The resulting fixture still uses
the frozen v3 availability, feature, strategy, and five-second quote-selection
semantics; an extended sidecar records the real raw-page and source lineage.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import stat
import tempfile
from typing import Mapping, Protocol, Sequence
from zoneinfo import ZoneInfo

from .bar_gap_policy import (
    BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS,
    BAR_GAP_FILL_CONTRACT,
    BAR_GAP_FILL_REFERENCE,
    BAR_GAP_STRATEGY_POLICY_CONTRACT,
    BAR_ORIGIN_IMPUTED,
    BAR_ORIGIN_OBSERVED,
    MAX_CONSECUTIVE_IMPUTED_BARS,
    MAX_IMPUTED_FRACTION_BPS,
    MAX_TOTAL_IMPUTED_BARS,
)
from .data import EventEnvelope, Feed, canonical_sha256, require_feed, require_utc
from .historical_capture import (
    MAX_PAGES,
    MAX_FIXTURE_BYTES,
    MAX_SELECTED_QUOTES,
    MAX_SOURCE_EVENTS,
    PAGE_SIZE,
    QUOTE_BUCKET_SECONDS,
    HistoricalCaptureError,
    HistoricalCaptureRequest,
    HistoricalCaptureResult,
    HistoricalFixtureCapture,
    _canonical_bytes,
    _publish_content_addressed,
    _source_bar,
    _source_quote,
)
from .market_calendar import MarketClosed, OfficialSessionCalendar
from .market_data_adapter import (
    AlpacaEventContext,
    AlpacaMarketDataRest,
    AlpacaOfficialCalendarRest,
    EventBatch,
    MarketDataUnavailableError,
)


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
QUOTE_CHUNK_SECONDS = 30 * 60
TRANSPORT_MODE = "CHUNKED_INCREMENTAL_IEX_QUOTES_V1"
RAW_HASH_CONTRACT = "sha256_fixed_32_byte_record_hash_sequence_v1"
IMPLEMENTATION_HASH_CONTRACT = "semantic_python_file_sha256_map_v1"
CHUNK_COVERAGE_CONTRACT = "inclusive_requests_global_event_id_boundary_dedup_v1"
MAX_QUOTE_CHUNKS = 24
MAX_TOTAL_QUOTE_PAGES = MAX_QUOTE_CHUNKS * MAX_PAGES
MAX_TOTAL_QUOTE_SOURCE_EVENTS = MAX_QUOTE_CHUNKS * MAX_SOURCE_EVENTS
CAPTURE_IMPLEMENTATION_FILES = (
    "data.py",
    "fixture_io.py",
    "historical_capture.py",
    "live_shadow.py",
    "market_calendar.py",
    "market_data_adapter.py",
    "replay.py",
    "scalable_historical_capture.py",
    "strategy.py",
)
CAPTURE_FAILURE_REASON_CODES = frozenset(
    {
        "CAPTURE_BAR_PAGINATION_INCOMPLETE",
        "CAPTURE_CLOSE_BOUNDARY_BAR_INVALID",
        "CAPTURE_DEADLINE_EXHAUSTED",
        "CAPTURE_FIXTURE_SIZE_BOUND_EXCEEDED",
        "CAPTURE_FULL_SESSION_QUOTES_INCOMPLETE",
        "CAPTURE_IMPLEMENTATION_CHANGED",
        "CAPTURE_MARKET_CLOSED",
        "CAPTURE_NORMALIZATION_CONSECUTIVE_BOUND_EXCEEDED",
        "CAPTURE_NORMALIZATION_FRACTION_BOUND_EXCEEDED",
        "CAPTURE_NORMALIZATION_OPEN_BAR_ABSENT",
        "CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED",
        "CAPTURE_OFFICIAL_SESSION_NOT_COMPLETE",
        "CAPTURE_PROVIDER_READ_UNAVAILABLE",
        "CAPTURE_QUOTE_PAGINATION_INCOMPLETE",
        "CAPTURE_SCALABLE_FAILED_CLOSED",
        "CREDENTIAL_ROTATION_REQUIRED",
        "LOCAL_SECRET_FILE_INVALID",
        "LOCAL_SECRET_FILE_MISSING",
        "PAPER_RISK_CAPITAL_CEILING_INVALID",
        "ROTATED_ALPACA_CREDENTIALS_MISSING",
    }
)


class ScalableHistoricalCaptureError(RuntimeError):
    """The scalable read-only capture lost completeness or lineage."""


class _CalendarRest(Protocol):
    def calendar(
        self,
        start_date: date,
        end_date: date,
        *,
        deadline_at_utc: datetime | None = None,
    ) -> OfficialSessionCalendar: ...


class _CompletedSessionCalendarAdapter:
    """Allow provider reads only after the requested official close."""

    def __init__(
        self,
        delegate: _CalendarRest,
        *,
        session_date: date,
        completed_at_utc: datetime,
    ) -> None:
        self._delegate = delegate
        self._session_date = session_date
        self._completed_at_utc = require_utc(
            completed_at_utc,
            "capture completion cutoff",
        )

    def calendar(
        self,
        start_date: date,
        end_date: date,
        *,
        deadline_at_utc: datetime | None = None,
    ) -> OfficialSessionCalendar:
        if start_date != self._session_date or end_date != self._session_date:
            raise ScalableHistoricalCaptureError(
                "completed-session calendar request changed date"
            )
        calendar = self._delegate.calendar(
            start_date,
            end_date,
            deadline_at_utc=deadline_at_utc,
        )
        session = calendar.require_session(self._session_date)
        if session.close_utc > self._completed_at_utc:
            raise ScalableHistoricalCaptureError(
                "official session is not complete"
            )
        return calendar


def _capture_failure_reason_code(exc: BaseException) -> str:
    """Collapse failures to reviewed literals without provider text."""

    message = str(exc)
    if isinstance(exc, MarketClosed):
        return "CAPTURE_MARKET_CLOSED"
    if isinstance(exc, (TimeoutError, MarketDataUnavailableError)):
        if "deadline" in message.lower() or isinstance(exc, TimeoutError):
            return "CAPTURE_DEADLINE_EXHAUSTED"
        return "CAPTURE_PROVIDER_READ_UNAVAILABLE"
    if isinstance(exc, (ScalableHistoricalCaptureError, HistoricalCaptureError)):
        exact = {
            "historical bar pagination did not complete": (
                "CAPTURE_BAR_PAGINATION_INCOMPLETE"
            ),
            "historical bar pagination was incomplete": (
                "CAPTURE_BAR_PAGINATION_INCOMPLETE"
            ),
            "a bounded quote chunk did not paginate completely": (
                "CAPTURE_QUOTE_PAGINATION_INCOMPLETE"
            ),
            "historical quote pagination was incomplete": (
                "CAPTURE_QUOTE_PAGINATION_INCOMPLETE"
            ),
            "full-session quote evidence is incomplete": (
                "CAPTURE_FULL_SESSION_QUOTES_INCOMPLETE"
            ),
            "the first official-session bar is absent and cannot be filled causally": (
                "CAPTURE_NORMALIZATION_OPEN_BAR_ABSENT"
            ),
            "provider bar absences exceed the fixed total bound": (
                "CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED"
            ),
            "provider bar absences exceed the fixed consecutive bound": (
                "CAPTURE_NORMALIZATION_CONSECUTIVE_BOUND_EXCEEDED"
            ),
            "provider bar absences exceed the fixed session fraction bound": (
                "CAPTURE_NORMALIZATION_FRACTION_BOUND_EXCEEDED"
            ),
            "provider close-boundary bar evidence is inconsistent": (
                "CAPTURE_CLOSE_BOUNDARY_BAR_INVALID"
            ),
            "provider bars are duplicated or outside the official session": (
                "CAPTURE_CLOSE_BOUNDARY_BAR_INVALID"
            ),
            "capture implementation changed before provider reads began": (
                "CAPTURE_IMPLEMENTATION_CHANGED"
            ),
            "capture implementation changed during provider reads": (
                "CAPTURE_IMPLEMENTATION_CHANGED"
            ),
            "normalized fixture exceeds the strict replay size bound": (
                "CAPTURE_FIXTURE_SIZE_BOUND_EXCEEDED"
            ),
            "official session is not complete": (
                "CAPTURE_OFFICIAL_SESSION_NOT_COMPLETE"
            ),
        }
        return exact.get(message, "CAPTURE_SCALABLE_FAILED_CLOSED")
    if isinstance(exc, ValueError) and message == (
        "capture requires an official session that has completed"
    ):
        return "CAPTURE_OFFICIAL_SESSION_NOT_COMPLETE"
    return "CAPTURE_SCALABLE_FAILED_CLOSED"


@dataclass(frozen=True, slots=True)
class BarGapFillInterval:
    start_at_utc: datetime
    end_at_utc: datetime
    immediate_prior_record_sha256: str
    root_observed_prior_record_sha256: str
    imputed_record_sha256: str
    synthetic_event_id: str
    absence_confirmation_at_utc: datetime
    consecutive_index: int
    trailing_session_gap: bool


@dataclass(frozen=True, slots=True)
class ExcludedBarReceipt:
    start_at_utc: datetime
    end_at_utc: datetime
    record_sha256: str


@dataclass(frozen=True, slots=True)
class BarGapFillEvidence:
    provider_response_bar_count: int
    provider_bar_count: int
    normalized_bar_count: int
    provider_record_sha256: tuple[str, ...]
    normalized_record_sha256: tuple[str, ...]
    intervals: tuple[BarGapFillInterval, ...]
    maximum_consecutive_imputed_bars: int
    observed_imputed_fraction_bps: int
    excluded_at_global_end: tuple[ExcludedBarReceipt, ...]


@dataclass(frozen=True, slots=True)
class CaptureImplementationEvidence:
    aggregate_sha256: str
    files_sha256: tuple[tuple[str, str], ...]

    def as_mapping(self) -> dict[str, str]:
        return dict(self.files_sha256)


@dataclass(frozen=True, slots=True)
class QuoteChunkReceipt:
    index: int
    request_start_at_utc: datetime
    request_end_at_utc: datetime
    pages_read: int
    provider_event_count: int
    accepted_regular_hours_quote_count: int
    boundary_duplicates_discarded: int
    excluded_at_global_end: int
    selected_quote_count: int
    accepted_record_hashes_sha256: str


@dataclass(frozen=True, slots=True)
class ChunkedQuoteEvidence:
    chunk_count: int
    provider_pages_read: int
    raw_regular_hours_quote_count: int
    raw_record_hashes_sha256: str
    selected_quote_count: int
    chunk_receipts: tuple[QuoteChunkReceipt, ...]


def capture_implementation_evidence() -> CaptureImplementationEvidence:
    package = Path(__file__).resolve().parent
    files: list[tuple[str, str]] = []
    for filename in CAPTURE_IMPLEMENTATION_FILES:
        path = package / filename
        metadata = path.lstat()
        if path.is_symlink() or not stat.S_ISREG(metadata.st_mode):
            raise ScalableHistoricalCaptureError(
                "capture implementation source is not a direct regular file"
            )
        files.append((filename, hashlib.sha256(path.read_bytes()).hexdigest()))
    material = {
        "contract": IMPLEMENTATION_HASH_CONTRACT,
        "files_sha256": dict(files),
    }
    return CaptureImplementationEvidence(
        aggregate_sha256=hashlib.sha256(_canonical_bytes(material)).hexdigest(),
        files_sha256=tuple(files),
    )


def _module_sha256(filename: str) -> str:
    path = Path(__file__).resolve().parent / filename
    metadata = path.lstat()
    if path.is_symlink() or not stat.S_ISREG(metadata.st_mode):
        raise ScalableHistoricalCaptureError(
            "capture dependency source is not a direct regular file"
        )
    return hashlib.sha256(path.read_bytes()).hexdigest()


class ChunkedQuoteMarketDataAdapter:
    """Delegate bars while reducing raw quotes to the frozen five-second stream."""

    def __init__(self, base: AlpacaMarketDataRest) -> None:
        self._base = base
        self.bar_evidence: BarGapFillEvidence | None = None
        self.evidence: ChunkedQuoteEvidence | None = None

    def historical_bar_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int = PAGE_SIZE,
        max_pages: int = MAX_PAGES,
        max_events: int = MAX_SOURCE_EVENTS,
        deadline_at_utc: datetime | None = None,
    ) -> EventBatch:
        if self.bar_evidence is not None:
            raise ScalableHistoricalCaptureError(
                "one capture may request the bar stream only once"
            )
        selected_feed = require_feed(feed)
        start = require_utc(start_at_utc, "bar start")
        end = require_utc(end_at_utc, "bar end")
        if end <= start or (end - start).total_seconds() % 60 != 0:
            raise ScalableHistoricalCaptureError("bar interval is not minute aligned")
        batch = self._base.historical_bar_batch(
            symbol,
            feed=selected_feed,
            start_at_utc=start,
            end_at_utc=end,
            context=context,
            page_size=page_size,
            max_pages=max_pages,
            max_events=max_events,
            deadline_at_utc=deadline_at_utc,
        )
        try:
            provider_events = batch.require_complete()
        except RuntimeError as exc:
            raise ScalableHistoricalCaptureError(
                "historical bar pagination did not complete"
            ) from exc
        expected_count = int((end - start) / timedelta(minutes=1))
        by_start: dict[datetime, EventEnvelope] = {}
        provider_record_sha256: list[str] = []
        excluded_at_global_end: list[ExcludedBarReceipt] = []
        for event in provider_events:
            source = _source_bar(
                event,
                symbol=str(symbol).strip().upper(),
                feed=selected_feed,
            )
            event_start = source.value.start_at
            if event_start == end:
                if (
                    source.value.end_at != end + timedelta(minutes=1)
                    or excluded_at_global_end
                ):
                    raise ScalableHistoricalCaptureError(
                        "provider close-boundary bar evidence is inconsistent"
                    )
                excluded_at_global_end.append(
                    ExcludedBarReceipt(
                        start_at_utc=source.value.start_at,
                        end_at_utc=source.value.end_at,
                        record_sha256=source.record_sha256,
                    )
                )
                continue
            if not start <= event_start < end or event_start in by_start:
                raise ScalableHistoricalCaptureError(
                    "provider bars are duplicated or outside the official session"
                )
            by_start[event_start] = event
            provider_record_sha256.append(source.record_sha256)

        completed: list[EventEnvelope] = []
        normalized_record_sha256: list[str] = []
        intervals: list[BarGapFillInterval] = []
        prior_event: EventEnvelope | None = None
        prior_record_sha256: str | None = None
        root_observed_record_sha256: str | None = None
        consecutive_imputed = 0
        maximum_consecutive_imputed = 0
        last_provider_start = max(by_start) if by_start else None
        for index in range(expected_count):
            expected_start = start + timedelta(minutes=index)
            event = by_start.get(expected_start)
            if event is None:
                if (
                    prior_event is None
                    or prior_record_sha256 is None
                    or root_observed_record_sha256 is None
                ):
                    raise ScalableHistoricalCaptureError(
                        "the first official-session bar is absent and cannot be filled causally"
                    )
                if len(intervals) >= MAX_TOTAL_IMPUTED_BARS:
                    raise ScalableHistoricalCaptureError(
                        "provider bar absences exceed the fixed total bound"
                    )
                consecutive_imputed += 1
                if consecutive_imputed > MAX_CONSECUTIVE_IMPUTED_BARS:
                    raise ScalableHistoricalCaptureError(
                        "provider bar absences exceed the fixed consecutive bound"
                    )
                maximum_consecutive_imputed = max(
                    maximum_consecutive_imputed,
                    consecutive_imputed,
                )
                prior_close = prior_event.payload.get("close")
                payload = {
                    "symbol": str(symbol).strip().upper(),
                    "start_at": expected_start,
                    "end_at": expected_start + timedelta(minutes=1),
                    "open": prior_close,
                    "high": prior_close,
                    "low": prior_close,
                    "close": prior_close,
                    "volume": "0",
                    "feed": selected_feed.value,
                    "source_endpoint": "derived_from_absent_alpaca_minute_bar",
                    "provider_request_id": None,
                    "derivation_contract": BAR_GAP_FILL_CONTRACT,
                    "immediate_prior_source_record_sha256": prior_record_sha256,
                    "root_observed_source_record_sha256": (
                        root_observed_record_sha256
                    ),
                }
                event_id = (
                    "bar_gap_"
                    + canonical_sha256(
                        {
                            "contract": BAR_GAP_FILL_CONTRACT,
                            "symbol": str(symbol).strip().upper(),
                            "feed": selected_feed.value,
                            "start_at": expected_start,
                            "immediate_prior_source_record_sha256": (
                                prior_record_sha256
                            ),
                            "root_observed_source_record_sha256": (
                                root_observed_record_sha256
                            ),
                        }
                    )[:24]
                )
                event = EventEnvelope(
                    event_id=event_id,
                    event_type="bar",
                    schema_version=prior_event.schema_version,
                    provider=prior_event.provider,
                    feed=selected_feed,
                    exchange_timestamp=expected_start,
                    provider_received_at=prior_event.provider_received_at,
                    ingested_at=prior_event.ingested_at,
                    available_at=prior_event.available_at,
                    run_id=prior_event.run_id,
                    session_id=prior_event.session_id,
                    code_version=prior_event.code_version,
                    config_hash=prior_event.config_hash,
                    risk_policy_hash=prior_event.risk_policy_hash,
                    payload=payload,
                    symbol=str(symbol).strip().upper(),
                    sequence=index,
                    deduplication_key=event_id,
                    strategy_id=prior_event.strategy_id,
                    model_id=prior_event.model_id,
                    prompt_id=prior_event.prompt_id,
                    redaction_class=prior_event.redaction_class,
                    retention_class="derived",
                )
                imputed = _source_bar(
                    event,
                    symbol=str(symbol).strip().upper(),
                    feed=selected_feed,
                )
                synthetic_event_id = "hist_bar_" + imputed.record_sha256[:32]
                confirmation_at = expected_start + timedelta(
                    minutes=1,
                    seconds=BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS,
                )
                intervals.append(
                    BarGapFillInterval(
                        start_at_utc=expected_start,
                        end_at_utc=expected_start + timedelta(minutes=1),
                        immediate_prior_record_sha256=prior_record_sha256,
                        root_observed_prior_record_sha256=(
                            root_observed_record_sha256
                        ),
                        imputed_record_sha256=imputed.record_sha256,
                        synthetic_event_id=synthetic_event_id,
                        absence_confirmation_at_utc=confirmation_at,
                        consecutive_index=consecutive_imputed,
                        trailing_session_gap=(
                            last_provider_start is not None
                            and expected_start > last_provider_start
                        ),
                    )
                )
                prior_record_sha256 = imputed.record_sha256
            else:
                consecutive_imputed = 0
                prior_record_sha256 = _source_bar(
                    event,
                    symbol=str(symbol).strip().upper(),
                    feed=selected_feed,
                ).record_sha256
                root_observed_record_sha256 = prior_record_sha256
            completed.append(event)
            assert prior_record_sha256 is not None
            normalized_record_sha256.append(prior_record_sha256)
            prior_event = event

        if (
            len(by_start) + len(excluded_at_global_end) != len(provider_events)
            or len(completed) != expected_count
        ):
            raise ScalableHistoricalCaptureError(
                "bar completion evidence is inconsistent"
            )
        observed_fraction_bps = len(intervals) * 10_000 // expected_count
        if observed_fraction_bps > MAX_IMPUTED_FRACTION_BPS:
            raise ScalableHistoricalCaptureError(
                "provider bar absences exceed the fixed session fraction bound"
            )
        self.bar_evidence = BarGapFillEvidence(
            provider_response_bar_count=len(provider_events),
            provider_bar_count=len(by_start),
            normalized_bar_count=len(completed),
            provider_record_sha256=tuple(provider_record_sha256),
            normalized_record_sha256=tuple(normalized_record_sha256),
            intervals=tuple(intervals),
            maximum_consecutive_imputed_bars=maximum_consecutive_imputed,
            observed_imputed_fraction_bps=observed_fraction_bps,
            excluded_at_global_end=tuple(excluded_at_global_end),
        )
        return EventBatch(
            events=tuple(completed),
            pages_read=batch.pages_read,
            complete=True,
            next_page_token=None,
            endpoint=batch.endpoint,
        )

    def historical_quote_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int = PAGE_SIZE,
        max_pages: int = MAX_PAGES,
        max_events: int = MAX_SOURCE_EVENTS,
        deadline_at_utc: datetime | None = None,
    ) -> EventBatch:
        if self.evidence is not None:
            raise ScalableHistoricalCaptureError(
                "one capture may request the quote stream only once"
            )
        selected_feed = require_feed(feed)
        if selected_feed is not Feed.IEX:
            raise ScalableHistoricalCaptureError("scalable capture is IEX-only")
        start = require_utc(start_at_utc, "quote start")
        end = require_utc(end_at_utc, "quote end")
        if end <= start:
            raise ScalableHistoricalCaptureError("quote interval is invalid")
        expected_chunks = math.ceil((end - start).total_seconds() / QUOTE_CHUNK_SECONDS)
        if not 1 <= expected_chunks <= MAX_QUOTE_CHUNKS:
            raise ScalableHistoricalCaptureError(
                "quote chunk count is outside its bound"
            )

        selected: list[EventEnvelope] = []
        receipts: list[QuoteChunkReceipt] = []
        source_count = 0
        pages_read = 0
        chunk_count = 0
        last_bucket: int | None = None
        prior_timestamp: datetime | None = None
        prior_boundary_ids: set[str] = set()
        endpoint: str | None = None
        digest = hashlib.sha256()
        digest.update(RAW_HASH_CONTRACT.encode("ascii"))
        digest.update(b"\0")
        cursor = start
        chunk_delta = timedelta(seconds=QUOTE_CHUNK_SECONDS)

        while cursor < end:
            chunk_end = min(cursor + chunk_delta, end)
            batch = self._base.historical_quote_batch(
                symbol,
                feed=selected_feed,
                start_at_utc=cursor,
                end_at_utc=chunk_end,
                context=context,
                page_size=page_size,
                max_pages=max_pages,
                max_events=max_events,
                deadline_at_utc=deadline_at_utc,
            )
            try:
                events = batch.require_complete()
            except RuntimeError as exc:
                raise ScalableHistoricalCaptureError(
                    "a bounded quote chunk did not paginate completely"
                ) from exc
            if endpoint is None:
                endpoint = batch.endpoint
            elif endpoint != batch.endpoint:
                raise ScalableHistoricalCaptureError(
                    "quote endpoint changed between chunks"
                )
            pages_read += batch.pages_read
            chunk_count += 1
            if pages_read > MAX_TOTAL_QUOTE_PAGES:
                raise ScalableHistoricalCaptureError(
                    "aggregate quote pagination exceeded its fixed bound"
                )
            chunk_source_count = 0
            chunk_boundary_duplicates = 0
            chunk_excluded_at_global_end = 0
            selected_before = len(selected)
            chunk_digest = hashlib.sha256()
            chunk_digest.update(RAW_HASH_CONTRACT.encode("ascii"))
            chunk_digest.update(b"\0")
            current_boundary_ids: set[str] = set()
            for event in events:
                source = _source_quote(
                    event,
                    symbol=str(symbol).strip().upper(),
                    feed=selected_feed,
                )
                timestamp = source.value.event_at
                if not cursor <= timestamp <= chunk_end:
                    raise ScalableHistoricalCaptureError(
                        "quote escaped its requested chunk"
                    )
                if timestamp == cursor and event.event_id in prior_boundary_ids:
                    chunk_boundary_duplicates += 1
                    continue
                if prior_timestamp is not None and timestamp < prior_timestamp:
                    raise ScalableHistoricalCaptureError(
                        "quote chunks are not globally ordered"
                    )
                prior_timestamp = timestamp
                if timestamp == chunk_end:
                    current_boundary_ids.add(event.event_id)
                if timestamp >= end:
                    chunk_excluded_at_global_end += 1
                    continue
                source_count += 1
                chunk_source_count += 1
                digest.update(bytes.fromhex(source.record_sha256))
                chunk_digest.update(bytes.fromhex(source.record_sha256))
                bucket = math.floor(
                    (timestamp - start).total_seconds() / QUOTE_BUCKET_SECONDS
                )
                if bucket != last_bucket:
                    if len(selected) >= MAX_SELECTED_QUOTES:
                        raise ScalableHistoricalCaptureError(
                            "fixed quote bucket output cap was exceeded"
                        )
                    selected.append(event)
                    last_bucket = bucket
            receipts.append(
                QuoteChunkReceipt(
                    index=chunk_count - 1,
                    request_start_at_utc=cursor,
                    request_end_at_utc=chunk_end,
                    pages_read=batch.pages_read,
                    provider_event_count=len(events),
                    accepted_regular_hours_quote_count=chunk_source_count,
                    boundary_duplicates_discarded=chunk_boundary_duplicates,
                    excluded_at_global_end=chunk_excluded_at_global_end,
                    selected_quote_count=len(selected) - selected_before,
                    accepted_record_hashes_sha256=chunk_digest.hexdigest(),
                )
            )
            prior_boundary_ids = current_boundary_ids
            cursor = chunk_end

        if chunk_count != expected_chunks or source_count == 0 or not selected:
            raise ScalableHistoricalCaptureError(
                "full-session quote evidence is incomplete"
            )
        if endpoint is None:
            raise ScalableHistoricalCaptureError("quote endpoint evidence is missing")
        self.evidence = ChunkedQuoteEvidence(
            chunk_count=chunk_count,
            provider_pages_read=pages_read,
            raw_regular_hours_quote_count=source_count,
            raw_record_hashes_sha256=digest.hexdigest(),
            selected_quote_count=len(selected),
            chunk_receipts=tuple(receipts),
        )
        return EventBatch(
            events=tuple(selected),
            pages_read=pages_read,
            complete=True,
            next_page_token=None,
            endpoint=endpoint,
        )


def _utc_text(value: datetime) -> str:
    return require_utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _parse_utc_text(value: object, name: str) -> datetime:
    if not isinstance(value, str):
        raise ScalableHistoricalCaptureError(f"{name} must be a UTC timestamp")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        return require_utc(datetime.fromisoformat(normalized), name)
    except ValueError as exc:
        raise ScalableHistoricalCaptureError(
            f"{name} must be an ISO-8601 timestamp"
        ) from exc


def _strategy_data_quality_policy() -> dict[str, object]:
    return {
        "contract": BAR_GAP_STRATEGY_POLICY_CONTRACT,
        "opening_range_imputation": "NO_TRADE",
        "candidate_anchor_imputation": "NO_TRADE",
        "target_plus_prior_5_feature_window_imputation": "NO_TRADE",
        "imputed_bar_as_executable_mark": "FORBIDDEN",
        "trailing_imputation_as_exit_mark": "FORBIDDEN",
        "automatic_strategy_promotion": False,
    }


def _bar_gap_policy_material() -> dict[str, object]:
    return {
        "contract": BAR_GAP_FILL_CONTRACT,
        "bar_origin_values": [BAR_ORIGIN_OBSERVED, BAR_ORIGIN_IMPUTED],
        "absence_confirmation_delay_seconds": (
            BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
        ),
        "maximum_total_imputed_bars": MAX_TOTAL_IMPUTED_BARS,
        "maximum_consecutive_imputed_bars": MAX_CONSECUTIVE_IMPUTED_BARS,
        "maximum_imputed_fraction_bps": MAX_IMPUTED_FRACTION_BPS,
        "first_interval_gap_policy": "FAIL_CLOSED",
        "strategy_data_quality_policy": _strategy_data_quality_policy(),
    }


def _receipt_document(receipt: QuoteChunkReceipt) -> dict[str, object]:
    return {
        "index": receipt.index,
        "request_start_at_utc": _utc_text(receipt.request_start_at_utc),
        "request_end_at_utc": _utc_text(receipt.request_end_at_utc),
        "pages_read": receipt.pages_read,
        "pagination_complete": True,
        "provider_event_count": receipt.provider_event_count,
        "accepted_regular_hours_quote_count": (
            receipt.accepted_regular_hours_quote_count
        ),
        "boundary_duplicates_discarded": receipt.boundary_duplicates_discarded,
        "excluded_at_global_end": receipt.excluded_at_global_end,
        "selected_quote_count": receipt.selected_quote_count,
        "accepted_record_hashes_sha256": receipt.accepted_record_hashes_sha256,
        "accepted_record_hashes_digest_contract": RAW_HASH_CONTRACT,
    }


def _bar_gap_fill_document(evidence: BarGapFillEvidence) -> dict[str, object]:
    intervals = [
        {
            "start_at_utc": _utc_text(interval.start_at_utc),
            "end_at_utc": _utc_text(interval.end_at_utc),
            "immediate_prior_record_sha256": (
                interval.immediate_prior_record_sha256
            ),
            "root_observed_prior_record_sha256": (
                interval.root_observed_prior_record_sha256
            ),
            "imputed_record_sha256": interval.imputed_record_sha256,
            "synthetic_event_id": interval.synthetic_event_id,
            "absence_confirmation_at_utc": _utc_text(
                interval.absence_confirmation_at_utc
            ),
            "consecutive_index": interval.consecutive_index,
            "trailing_session_gap": interval.trailing_session_gap,
        }
        for interval in evidence.intervals
    ]
    excluded_at_global_end = [
        {
            "start_at_utc": _utc_text(receipt.start_at_utc),
            "end_at_utc": _utc_text(receipt.end_at_utc),
            "record_sha256": receipt.record_sha256,
        }
        for receipt in evidence.excluded_at_global_end
    ]
    policy = _bar_gap_policy_material()
    strategy_policy = _strategy_data_quality_policy()
    return {
        "contract": BAR_GAP_FILL_CONTRACT,
        "policy_sha256": canonical_sha256(policy),
        "official_provider_semantics_reference": BAR_GAP_FILL_REFERENCE,
        "provider_semantics": "no_provider_bar_emitted_for_zero_eligible_ohlcv",
        "method": "prior_observed_close_ohlc_zero_volume_continuity_record",
        "causal_prior_only": True,
        "bar_origin_values": [BAR_ORIGIN_OBSERVED, BAR_ORIGIN_IMPUTED],
        "absence_confirmation_delay_seconds": (
            BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
        ),
        "first_interval_gap_policy": "FAIL_CLOSED",
        "maximum_total_imputed_bars": MAX_TOTAL_IMPUTED_BARS,
        "maximum_consecutive_imputed_bars": MAX_CONSECUTIVE_IMPUTED_BARS,
        "maximum_imputed_fraction_bps": MAX_IMPUTED_FRACTION_BPS,
        "provider_response_bar_count": evidence.provider_response_bar_count,
        "provider_bar_count": evidence.provider_bar_count,
        "normalized_bar_count": evidence.normalized_bar_count,
        "imputed_bar_count": len(intervals),
        "maximum_observed_consecutive_imputed_bars": (
            evidence.maximum_consecutive_imputed_bars
        ),
        "observed_imputed_fraction_bps": evidence.observed_imputed_fraction_bps,
        "excluded_at_global_end_bar_count": len(excluded_at_global_end),
        "excluded_at_global_end_bars": excluded_at_global_end,
        "excluded_at_global_end_bars_sha256": hashlib.sha256(
            _canonical_bytes(excluded_at_global_end)
        ).hexdigest(),
        "provider_record_sha256": list(evidence.provider_record_sha256),
        "provider_record_hashes_sha256": canonical_sha256(
            evidence.provider_record_sha256
        ),
        "normalized_record_sha256": list(evidence.normalized_record_sha256),
        "normalized_record_hashes_sha256": canonical_sha256(
            evidence.normalized_record_sha256
        ),
        "imputed_intervals": intervals,
        "imputed_intervals_sha256": hashlib.sha256(
            _canonical_bytes(intervals)
        ).hexdigest(),
        "strategy_data_quality_policy": strategy_policy,
        "strategy_data_quality_policy_sha256": canonical_sha256(strategy_policy),
        "known_limitation": (
            "historical provider absence is reconstructed only after a fixed "
            "confirmation delay and is never evidence of no market trades"
        ),
    }


def _normalized_fixture_bytes(
    fixture_bytes: bytes,
    *,
    evidence: BarGapFillEvidence,
    session_close_utc: datetime,
) -> tuple[bytes, int]:
    """Annotate provider versus continuity bars and remove tainted features."""

    try:
        document = json.loads(fixture_bytes.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ScalableHistoricalCaptureError("base fixture is invalid") from exc
    if not isinstance(document, dict) or not isinstance(document.get("events"), list):
        raise ScalableHistoricalCaptureError("base fixture event stream is invalid")
    events = document["events"]
    assert isinstance(events, list)
    interval_by_start = {item.start_at_utc: item for item in evidence.intervals}
    imputed_event_ids = {item.synthetic_event_id for item in evidence.intervals}
    seen_bar_starts: set[datetime] = set()
    normalized: list[dict[str, object]] = []

    for raw_event in events:
        if not isinstance(raw_event, dict) or not isinstance(
            raw_event.get("payload"), dict
        ):
            raise ScalableHistoricalCaptureError("base fixture event is invalid")
        event = dict(raw_event)
        payload = dict(raw_event["payload"])
        event["payload"] = payload
        event_type = event.get("event_type")
        if event_type == "bar":
            start = _parse_utc_text(payload.get("start_at"), "fixture bar start")
            if start in seen_bar_starts:
                raise ScalableHistoricalCaptureError(
                    "base fixture contains a duplicate bar interval"
                )
            seen_bar_starts.add(start)
            interval = interval_by_start.get(start)
            if interval is None:
                payload["bar_origin"] = BAR_ORIGIN_OBSERVED
            else:
                if (
                    event.get("event_id") != interval.synthetic_event_id
                    or payload.get("source_record_sha256")
                    != interval.imputed_record_sha256
                ):
                    raise ScalableHistoricalCaptureError(
                        "base fixture imputed bar identity is inconsistent"
                    )
                payload.update(
                    {
                        "bar_origin": BAR_ORIGIN_IMPUTED,
                        "bar_gap_fill_contract": BAR_GAP_FILL_CONTRACT,
                        "absence_confirmation_at": _utc_text(
                            interval.absence_confirmation_at_utc
                        ),
                        "immediate_prior_record_sha256": (
                            interval.immediate_prior_record_sha256
                        ),
                        "root_observed_prior_record_sha256": (
                            interval.root_observed_prior_record_sha256
                        ),
                        "consecutive_index": interval.consecutive_index,
                        "trailing_session_gap": interval.trailing_session_gap,
                    }
                )
                event["available_at"] = _utc_text(
                    interval.absence_confirmation_at_utc
                )
        elif event_type in {"relative_volume", "regime"}:
            source_ids = payload.get("source_event_ids")
            if not isinstance(source_ids, list) or any(
                not isinstance(value, str) for value in source_ids
            ):
                raise ScalableHistoricalCaptureError(
                    "base fixture feature lineage is invalid"
                )
            if imputed_event_ids.intersection(source_ids):
                continue
        normalized.append(event)

    if len(seen_bar_starts) != evidence.normalized_bar_count:
        raise ScalableHistoricalCaptureError(
            "base fixture bar count differs from normalization evidence"
        )
    normalized_imputed_ids: set[str] = set()
    for event in normalized:
        event_payload = event.get("payload")
        if (
            event.get("event_type") == "bar"
            and isinstance(event_payload, dict)
            and event_payload.get("bar_origin") == BAR_ORIGIN_IMPUTED
        ):
            normalized_imputed_ids.add(str(event.get("event_id")))
    if imputed_event_ids != normalized_imputed_ids:
        raise ScalableHistoricalCaptureError(
            "not every imputed bar was preserved and annotated"
        )

    nonterminal_times = [
        _parse_utc_text(event.get("available_at"), "fixture event availability")
        for event in normalized
        if event.get("event_type") != "heartbeat"
    ]
    terminal_start = max([require_utc(session_close_utc), *nonterminal_times])
    heartbeat_index = 0
    for event in normalized:
        if event.get("event_type") == "heartbeat":
            heartbeat_index += 1
            event["available_at"] = _utc_text(
                terminal_start + timedelta(seconds=heartbeat_index)
            )

    event_type_order = {
        "bar": 0,
        "relative_volume": 1,
        "regime": 2,
        "quote": 3,
        "heartbeat": 4,
    }
    try:
        normalized.sort(
            key=lambda event: (
                _parse_utc_text(event.get("available_at"), "event availability"),
                event_type_order[str(event.get("event_type"))],
                str(event.get("event_id")),
            )
        )
    except KeyError as exc:
        raise ScalableHistoricalCaptureError(
            "base fixture contains an unsupported event type"
        ) from exc

    sequence_by_stream: dict[tuple[object, object], int] = {}
    for event in normalized:
        key = (event.get("symbol"), event.get("event_type"))
        sequence = sequence_by_stream.get(key, 0)
        event["sequence"] = sequence
        sequence_by_stream[key] = sequence + 1
    document["events"] = normalized
    result = _canonical_bytes(document)
    if len(result) > MAX_FIXTURE_BYTES:
        raise ScalableHistoricalCaptureError(
            "normalized fixture exceeds the strict replay size bound"
        )
    return result, len(normalized)


def capture_scalable_fixture(
    *,
    request: HistoricalCaptureRequest,
    calendar_rest: _CalendarRest,
    market_data_rest: AlpacaMarketDataRest,
    implementation: CaptureImplementationEvidence | None = None,
) -> HistoricalCaptureResult:
    """Publish a frozen-semantics fixture plus truthful scalable transport lineage."""

    selected_feed = require_feed(request.feed)
    current_implementation = capture_implementation_evidence()
    if implementation is not None and implementation != current_implementation:
        raise ScalableHistoricalCaptureError(
            "capture implementation changed before provider reads began"
        )
    implementation = current_implementation
    output_directory = Path(request.output_directory).resolve()
    wrapper = ChunkedQuoteMarketDataAdapter(market_data_rest)
    with tempfile.TemporaryDirectory(prefix="aab4-scalable-capture-") as temporary:
        temporary_root = Path(temporary)
        base_result = HistoricalFixtureCapture(
            calendar_rest=calendar_rest,
            market_data_rest=wrapper,
        ).capture(replace(request, output_directory=temporary_root))
        evidence = wrapper.evidence
        bar_evidence = wrapper.bar_evidence
        if evidence is None or bar_evidence is None:
            raise ScalableHistoricalCaptureError(
                "capture transport evidence is missing"
            )
        if capture_implementation_evidence() != implementation:
            raise ScalableHistoricalCaptureError(
                "capture implementation changed during provider reads"
            )
        fixture_bytes, fixture_event_count = _normalized_fixture_bytes(
            base_result.fixture_path.read_bytes(),
            evidence=bar_evidence,
            session_close_utc=base_result.session.close_utc,
        )
        base_manifest_bytes = base_result.manifest_path.read_bytes()
        try:
            manifest = json.loads(base_manifest_bytes.decode("utf-8"))
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise ScalableHistoricalCaptureError(
                "base capture manifest is invalid"
            ) from exc
        if not isinstance(manifest, dict):
            raise ScalableHistoricalCaptureError(
                "base capture manifest root is invalid"
            )

        stem = (
            f"alpaca_hist_{request.session_date.isoformat()}_"
            f"{request.symbol}_{selected_feed.value}"
        )
        fixture_path, fixture_sha256 = _publish_content_addressed(
            output_directory,
            stem=stem,
            suffix=".replay.json",
            content=fixture_bytes,
        )
        fixture = manifest.get("fixture")
        fixed_bounds = manifest.get("fixed_bounds")
        source_events = manifest.get("source_events")
        if not isinstance(fixture, dict) or not isinstance(fixed_bounds, dict):
            raise ScalableHistoricalCaptureError("base capture binding is invalid")
        if not isinstance(source_events, dict) or not isinstance(
            source_events.get("quotes"), dict
        ):
            raise ScalableHistoricalCaptureError("base quote lineage is invalid")
        quotes = source_events["quotes"]
        assert isinstance(quotes, dict)
        fixture["filename"] = fixture_path.name
        fixture["sha256"] = fixture_sha256
        fixture["event_count"] = fixture_event_count
        fixed_bounds.update(
            {
                "max_pages_per_resource": MAX_TOTAL_QUOTE_PAGES,
                "max_source_events_per_resource": MAX_TOTAL_QUOTE_SOURCE_EVENTS,
                "max_bar_pages": MAX_PAGES,
                "max_bar_source_events": MAX_SOURCE_EVENTS,
                "quote_chunk_seconds": QUOTE_CHUNK_SECONDS,
                "quote_chunk_count": evidence.chunk_count,
                "max_pages_per_quote_chunk": MAX_PAGES,
                "max_source_events_per_quote_chunk": MAX_SOURCE_EVENTS,
                "max_total_quote_pages": MAX_TOTAL_QUOTE_PAGES,
                "max_total_quote_source_events": MAX_TOTAL_QUOTE_SOURCE_EVENTS,
                "quotes_pages_read": evidence.provider_pages_read,
            }
        )
        quotes.update(
            {
                "returned_regular_hours_count": (
                    evidence.raw_regular_hours_quote_count
                ),
                "selected_count": evidence.selected_quote_count,
                "discarded_by_downsampling_or_cap": (
                    evidence.raw_regular_hours_quote_count
                    - evidence.selected_quote_count
                ),
                "all_record_hashes_sha256": evidence.raw_record_hashes_sha256,
                "all_record_hashes_digest_contract": RAW_HASH_CONTRACT,
            }
        )
        bars = source_events.get("bars")
        if not isinstance(bars, dict):
            raise ScalableHistoricalCaptureError("base bar lineage is invalid")
        bars.update(
            {
                "count": bar_evidence.normalized_bar_count,
                "record_sha256": list(bar_evidence.normalized_record_sha256),
                "record_hashes_sha256": canonical_sha256(
                    bar_evidence.normalized_record_sha256
                ),
            }
        )
        availability = manifest.get("availability_assumption")
        derivation = manifest.get("feature_derivation")
        if not isinstance(availability, dict) or not isinstance(derivation, dict):
            raise ScalableHistoricalCaptureError(
                "base availability or feature evidence is invalid"
            )
        availability.update(
            {
                "imputed_bar_available_after_close_seconds": (
                    BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
                ),
                "imputed_bar_availability_contract": BAR_GAP_FILL_CONTRACT,
            }
        )
        derivation.update(
            {
                "imputed_input_policy": (
                    "omit_features_whose_source_window_contains_an_imputed_bar"
                ),
                "imputed_input_policy_contract": (
                    BAR_GAP_STRATEGY_POLICY_CONTRACT
                ),
            }
        )
        receipt_documents = [
            _receipt_document(receipt) for receipt in evidence.chunk_receipts
        ]
        manifest["capture_transport"] = {
            "mode": TRANSPORT_MODE,
            "implementation_sha256": implementation.aggregate_sha256,
            "implementation_hash_contract": IMPLEMENTATION_HASH_CONTRACT,
            "implementation_files_sha256": implementation.as_mapping(),
            "base_capture_module_sha256": _module_sha256("historical_capture.py"),
            "market_data_adapter_sha256": _module_sha256("market_data_adapter.py"),
            "bar_gap_fill": _bar_gap_fill_document(bar_evidence),
            "quote_chunk_seconds": QUOTE_CHUNK_SECONDS,
            "quote_chunk_count": evidence.chunk_count,
            "quote_chunk_coverage_contract": CHUNK_COVERAGE_CONTRACT,
            "quote_chunks": receipt_documents,
            "quote_chunks_sha256": hashlib.sha256(
                _canonical_bytes(receipt_documents)
            ).hexdigest(),
            "raw_provider_pages_read": evidence.provider_pages_read,
            "raw_regular_hours_quote_count": (evidence.raw_regular_hours_quote_count),
            "raw_record_hashes_sha256": evidence.raw_record_hashes_sha256,
            "raw_record_hashes_digest_contract": RAW_HASH_CONTRACT,
            "http_methods": ["GET"],
            "broker_clients_constructed": 0,
            "provider_writes": 0,
            "orders_submitted": 0,
        }
        manifest_bytes = _canonical_bytes(manifest)
        manifest_path, manifest_sha256 = _publish_content_addressed(
            output_directory,
            stem=stem,
            suffix=".manifest.json",
            content=manifest_bytes,
        )
        return HistoricalCaptureResult(
            fixture_path=fixture_path,
            fixture_sha256=fixture_sha256,
            manifest_path=manifest_path,
            manifest_sha256=manifest_sha256,
            calendar_checksum=base_result.calendar_checksum,
            session=base_result.session,
            source_bar_count=bar_evidence.provider_bar_count,
            source_quote_count=evidence.raw_regular_hours_quote_count,
            selected_quote_count=evidence.selected_quote_count,
            fixture_event_count=fixture_event_count,
        )


def _deadline(value: str) -> int:
    parsed = int(value)
    if not 30 <= parsed <= 1800:
        raise argparse.ArgumentTypeError("deadline must be in [30, 1800]")
    return parsed


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="scalable GET-only history capture")
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--symbol", choices=("SPY", "QQQ", "IWM", "DIA"), required=True)
    parser.add_argument("--feed", choices=("iex",), required=True)
    parser.add_argument("--scenario", choices=("base",), required=True)
    parser.add_argument("--seed", type=int, choices=(17,), required=True)
    parser.add_argument("--deadline-seconds", type=_deadline, default=300)
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    return parser


def _jsonable(value: object) -> object:
    if isinstance(value, datetime):
        return require_utc(value).isoformat().replace("+00:00", "Z")
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    from .cli import CliBlocked, _require_rotated_credentials, _write_runtime_json

    common: dict[str, object] = {
        "schema_version": 1,
        "requested_operation": "capture-history",
        "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
        "symbol": arguments.symbol,
        "feed": arguments.feed,
        "fixed_alpaca_get_adapters_only": True,
        "provider_writes": 0,
        "orders_submitted": 0,
        "active_order_authority": "NO_TRADE",
        "automatic_promotion": False,
        "secret_values_included": False,
        "provider_response_payloads_included": False,
    }
    try:
        now = datetime.now(UTC)
        if arguments.date > now.astimezone(NEW_YORK).date():
            raise ValueError(
                "capture requires an official session that has completed"
            )
        api_key, secret_key = _require_rotated_credentials(arguments.env_file)
        deadline_at = now + timedelta(seconds=arguments.deadline_seconds)
        output = arguments.state_root.resolve() / "research" / "fixtures"
        implementation = capture_implementation_evidence()
        official_calendar = AlpacaOfficialCalendarRest(
            api_key=api_key,
            secret_key=secret_key,
            clock=lambda: datetime.now(UTC),
        )
        result = capture_scalable_fixture(
            request=HistoricalCaptureRequest(
                session_date=arguments.date,
                symbol=arguments.symbol,
                feed=arguments.feed,
                output_directory=output,
                seed=arguments.seed,
                scenario=arguments.scenario,
                deadline_at_utc=deadline_at,
            ),
            calendar_rest=_CompletedSessionCalendarAdapter(
                official_calendar,
                session_date=arguments.date,
                completed_at_utc=now,
            ),
            market_data_rest=AlpacaMarketDataRest(
                api_key=api_key,
                secret_key=secret_key,
                clock=lambda: datetime.now(UTC),
            ),
            implementation=implementation,
        )
        payload: dict[str, object] = {
            **common,
            "status": "CAPTURED",
            "reason_code": "GET_ONLY_CAPTURE_COMPLETE",
            "scenario": arguments.scenario,
            "seed": arguments.seed,
            "session": {
                "date": arguments.date.isoformat(),
                "open_at_utc": result.session.open_utc,
                "close_at_utc": result.session.close_utc,
                "is_early_close": result.session.is_early_close,
                "calendar_name": result.session.calendar_name,
                "calendar_version": result.session.calendar_version,
                "calendar_checksum": result.calendar_checksum,
            },
            "fixture": {
                "path": result.fixture_path,
                "sha256": result.fixture_sha256,
                "event_count": result.fixture_event_count,
            },
            "manifest": {
                "path": result.manifest_path,
                "sha256": result.manifest_sha256,
            },
            "source_counts": {
                "bars": result.source_bar_count,
                "quotes": result.source_quote_count,
                "selected_quotes": result.selected_quote_count,
            },
            "bounds": {
                "deadline_seconds": arguments.deadline_seconds,
                "deadline_at_utc": deadline_at,
            },
            "capture_transport": TRANSPORT_MODE,
            "capture_implementation_sha256": implementation.aggregate_sha256,
            "note": (
                "completed historical data reconstructed through bounded GET-only "
                "quote chunks; this is not live, paper-fill, or edge evidence"
            ),
        }
        exit_code = 0
    except CliBlocked as exc:
        reason_code = (
            exc.reason_code
            if exc.reason_code in CAPTURE_FAILURE_REASON_CODES
            else "CAPTURE_SCALABLE_FAILED_CLOSED"
        )
        payload = {
            **common,
            "status": "FAILED_SAFE",
            "session_date": arguments.date.isoformat(),
            "error_type": type(exc).__name__,
            "reason_code": reason_code,
        }
        exit_code = 1
    except Exception as exc:
        payload = {
            **common,
            "status": "FAILED_SAFE",
            "session_date": arguments.date.isoformat(),
            "error_type": type(exc).__name__,
            "reason_code": _capture_failure_reason_code(exc),
        }
        exit_code = 1
    report = _write_runtime_json(
        arguments.state_root,
        Path("research") / "latest_capture.json",
        payload,
    )
    payload["runtime_report"] = str(report)
    print(
        json.dumps(
            _jsonable(payload),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return exit_code


__all__ = [
    "BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS",
    "BAR_GAP_FILL_CONTRACT",
    "BAR_GAP_FILL_REFERENCE",
    "BAR_GAP_STRATEGY_POLICY_CONTRACT",
    "BAR_ORIGIN_IMPUTED",
    "BAR_ORIGIN_OBSERVED",
    "BarGapFillEvidence",
    "BarGapFillInterval",
    "CAPTURE_FAILURE_REASON_CODES",
    "CAPTURE_IMPLEMENTATION_FILES",
    "CHUNK_COVERAGE_CONTRACT",
    "CaptureImplementationEvidence",
    "ChunkedQuoteEvidence",
    "ChunkedQuoteMarketDataAdapter",
    "ExcludedBarReceipt",
    "IMPLEMENTATION_HASH_CONTRACT",
    "MAX_QUOTE_CHUNKS",
    "MAX_CONSECUTIVE_IMPUTED_BARS",
    "MAX_IMPUTED_FRACTION_BPS",
    "MAX_TOTAL_IMPUTED_BARS",
    "MAX_TOTAL_QUOTE_PAGES",
    "MAX_TOTAL_QUOTE_SOURCE_EVENTS",
    "QUOTE_CHUNK_SECONDS",
    "QuoteChunkReceipt",
    "RAW_HASH_CONTRACT",
    "ScalableHistoricalCaptureError",
    "TRANSPORT_MODE",
    "capture_implementation_evidence",
    "capture_scalable_fixture",
    "main",
]


if __name__ == "__main__":
    raise SystemExit(main())
