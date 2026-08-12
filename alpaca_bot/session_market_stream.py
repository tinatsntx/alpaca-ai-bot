"""Persistent stream-first IEX session data with bounded REST repair.

This module is deliberately independent from the autonomous session supervisor.
It exposes the three read-only methods expected by ``SessionDataSource`` and
also exposes stream callbacks that can be passed directly to the existing
``AlpacaStockStream`` adapter.  There is no execution, account, or mutation
transport in this module.

The local SQLite buffer is an evidence cache, not a market-data authority.  It
deduplicates exact observations, rejects conflicting identities, records stream
reconnects and temporal gaps, bounds retained rows, and persists every REST
bootstrap/backfill batch with a content hash.  A caller-owned injected clock is
used for all freshness and evidence timestamps.
"""

from __future__ import annotations

import json
import re
import sqlite3
import threading
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from pathlib import Path
from typing import Callable, Mapping, Protocol, Sequence

from .data import (
    DataIntegrityError,
    EventEnvelope,
    Feed,
    MarketBar,
    MarketQuote,
    StaleDataError,
    canonical_json,
    canonical_sha256,
    require_utc,
)
from .market_calendar import MarketSession, OfficialSessionCalendar
from .market_data_adapter import AlpacaEventContext, EventBatch
from .strategy import RESEARCH_UNIVERSE


UTC = timezone.utc
BUFFER_SCHEMA_VERSION = "iex-session-event-buffer-v2"
BATCH_SCHEMA_VERSION = "iex-session-rest-batch-v2"
SOURCE_VERSION = "stream-first-session-source-v2"
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_ORIGINS = frozenset(
    {"stream", "rest_bootstrap", "rest_backfill", "rest_freshness_fallback"}
)


class SessionMarketStreamError(RuntimeError):
    """The bounded session-data component could not preserve its contract."""


class SessionMarketConflict(SessionMarketStreamError):
    """The same event identity was observed with different immutable bytes."""


class SessionMarketCoverageError(SessionMarketStreamError):
    """Required closed-bar coverage could not be proven."""


class RestBatchStatus(StrEnum):
    COMPLETED = "COMPLETED"
    EMPTY = "EMPTY"
    FAILED = "FAILED"


class IngestDisposition(StrEnum):
    INSERTED = "INSERTED"
    DUPLICATE = "DUPLICATE"


@dataclass(frozen=True, slots=True)
class SessionMarketLineage:
    """Immutable session and decision-lineage scope for one persistent buffer."""

    session_date: date
    session_checksum: str
    specification_sha256: str
    manifest_byte_sha256: str
    risk_policy_sha256: str
    strategy_id: str
    model_id: str

    def __post_init__(self) -> None:
        session_date: object = self.session_date
        if isinstance(session_date, Mapping) and set(session_date) == {"$date"}:
            session_date = session_date["$date"]
        if isinstance(session_date, str):
            try:
                session_date = date.fromisoformat(session_date)
            except ValueError as exc:
                raise ValueError("lineage session_date is invalid") from exc
        if not isinstance(session_date, date) or isinstance(session_date, datetime):
            raise TypeError("lineage session_date must be a date")
        object.__setattr__(self, "session_date", session_date)
        object.__setattr__(
            self,
            "session_checksum",
            _sha256(self.session_checksum, "session_checksum"),
        )
        object.__setattr__(
            self,
            "specification_sha256",
            _sha256(self.specification_sha256, "specification_sha256"),
        )
        object.__setattr__(
            self,
            "manifest_byte_sha256",
            _sha256(self.manifest_byte_sha256, "manifest_byte_sha256"),
        )
        object.__setattr__(
            self,
            "risk_policy_sha256",
            _sha256(self.risk_policy_sha256, "risk_policy_sha256"),
        )
        object.__setattr__(
            self, "strategy_id", _identifier(self.strategy_id, "strategy_id")
        )
        object.__setattr__(self, "model_id", _identifier(self.model_id, "model_id"))

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


class _CalendarRest(Protocol):
    def calendar(
        self,
        start_date: date,
        end_date: date,
        *,
        deadline_at_utc: datetime,
    ) -> OfficialSessionCalendar: ...


class _MarketDataRest(Protocol):
    def historical_bar_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int,
        max_pages: int,
        max_events: int,
        deadline_at_utc: datetime,
    ) -> EventBatch: ...

    def historical_quote_batch(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        start_at_utc: datetime,
        end_at_utc: datetime,
        context: AlpacaEventContext,
        page_size: int,
        max_pages: int,
        max_events: int,
        deadline_at_utc: datetime,
    ) -> EventBatch: ...

    def latest_quote(
        self,
        symbol: str,
        *,
        feed: Feed | str,
        deadline_at_utc: datetime,
    ) -> MarketQuote: ...


def _identifier(value: str, name: str) -> str:
    normalized = str(value).strip()
    if not _IDENTIFIER.fullmatch(normalized):
        raise ValueError(f"{name} is invalid")
    return normalized


def _sha256(value: str, name: str) -> str:
    normalized = str(value).strip().lower()
    if not _SHA256.fullmatch(normalized):
        raise ValueError(f"{name} must be lowercase SHA-256")
    return normalized


def _symbol(value: str, allowed: Sequence[str]) -> str:
    normalized = str(value).strip().upper()
    if normalized not in allowed:
        raise ValueError("symbol is outside the configured IEX session universe")
    return normalized


def _utc_text(value: datetime) -> str:
    return require_utc(value).isoformat().replace("+00:00", "Z")


def _utc_value(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        return require_utc(value, name)
    if isinstance(value, Mapping) and set(value) == {"$datetime_utc"}:
        value = value["$datetime_utc"]
    if not isinstance(value, str) or not value:
        raise SessionMarketStreamError(f"{name} is missing")
    try:
        return require_utc(
            datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value),
            name,
        )
    except ValueError as exc:
        raise SessionMarketStreamError(f"{name} is invalid") from exc


def _decimal(value: object, name: str) -> Decimal:
    if isinstance(value, (bool, float)):
        raise SessionMarketStreamError(f"{name} must be an exact decimal")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise SessionMarketStreamError(f"{name} is invalid") from exc
    if not result.is_finite():
        raise SessionMarketStreamError(f"{name} must be finite")
    return result


def _bar_semantic_sha256(bar: MarketBar) -> str:
    """Hash provider facts while excluding transport arrival/identity fields."""

    return canonical_sha256(
        {
            "symbol": bar.symbol,
            "start_at": bar.start_at,
            "end_at": bar.end_at,
            "open": bar.open,
            "high": bar.high,
            "low": bar.low,
            "close": bar.close,
            "volume": bar.volume,
            "feed": bar.feed.value,
        }
    )


def _bars_semantically_equal(left: MarketBar, right: MarketBar) -> bool:
    """Compare validated provider facts without making Decimal scale semantic.

    The content hash intentionally preserves the provider's first-observed
    representation.  Alpaca REST and stream transports can nevertheless spell
    the same exact decimal value with different scale (for example ``340`` and
    ``340.0``).  Decimal numeric equality identifies that transport-only
    difference while timestamp, OHLCV, symbol, and feed changes remain
    conflicts.
    """

    return (
        left.symbol == right.symbol
        and left.start_at == right.start_at
        and left.end_at == right.end_at
        and left.open == right.open
        and left.high == right.high
        and left.low == right.low
        and left.close == right.close
        and left.volume == right.volume
        and left.feed is right.feed
    )


@dataclass(frozen=True, slots=True)
class GapEvidence:
    gap_id: str
    symbol: str
    event_type: str
    start_at_utc: datetime
    end_at_utc: datetime
    reason: str
    status: str

    def __post_init__(self) -> None:
        _identifier(self.gap_id, "gap_id")
        if self.symbol not in RESEARCH_UNIVERSE:
            raise ValueError("gap symbol is outside the research universe")
        if self.event_type not in {"bar", "quote"}:
            raise ValueError("gap event_type is invalid")
        start = require_utc(self.start_at_utc, "gap start")
        end = require_utc(self.end_at_utc, "gap end")
        if end <= start:
            raise ValueError("gap end must follow start")
        object.__setattr__(self, "start_at_utc", start)
        object.__setattr__(self, "end_at_utc", end)
        if self.status not in {"OPEN", "RESOLVED"}:
            raise ValueError("gap status is invalid")
        _identifier(self.reason, "gap reason")


@dataclass(frozen=True, slots=True)
class SessionDataBatchEvidence:
    batch_id: str
    run_id: str
    session_date: date
    kind: str
    status: RestBatchStatus | str
    started_at_utc: datetime
    completed_at_utc: datetime
    requested_through_utc: datetime
    symbols: tuple[str, ...]
    inserted_bars: int
    duplicate_bars: int
    inserted_quotes: int
    duplicate_quotes: int
    open_gaps_before: int
    open_gaps_after: int
    lineage: SessionMarketLineage
    error_code: str | None = None
    schema_version: str = BATCH_SCHEMA_VERSION

    def __post_init__(self) -> None:
        _identifier(self.batch_id, "batch_id")
        _identifier(self.run_id, "run_id")
        session_date: object = self.session_date
        if isinstance(session_date, Mapping) and set(session_date) == {"$date"}:
            session_date = session_date["$date"]
        if isinstance(session_date, str):
            try:
                session_date = date.fromisoformat(session_date)
            except ValueError as exc:
                raise ValueError("batch session_date is invalid") from exc
        if not isinstance(session_date, date) or isinstance(session_date, datetime):
            raise TypeError("batch session_date must be a date")
        object.__setattr__(self, "session_date", session_date)
        if self.kind not in {
            "bootstrap",
            "post_start_catch_up",
            "reconnect_backfill",
            "incremental_backfill",
        }:
            raise ValueError("batch kind is invalid")
        object.__setattr__(self, "status", RestBatchStatus(self.status))
        started = _utc_value(self.started_at_utc, "batch start")
        completed = _utc_value(self.completed_at_utc, "batch completion")
        requested = _utc_value(
            self.requested_through_utc, "batch requested through"
        )
        if completed < started or requested > completed:
            raise ValueError("batch timestamps are invalid")
        object.__setattr__(self, "started_at_utc", started)
        object.__setattr__(self, "completed_at_utc", completed)
        object.__setattr__(self, "requested_through_utc", requested)
        symbols = tuple(dict.fromkeys(str(item).strip().upper() for item in self.symbols))
        if not symbols or any(item not in RESEARCH_UNIVERSE for item in symbols):
            raise ValueError("batch symbols are invalid")
        object.__setattr__(self, "symbols", symbols)
        lineage = self.lineage
        if isinstance(lineage, Mapping):
            lineage = SessionMarketLineage(**lineage)
        if not isinstance(lineage, SessionMarketLineage):
            raise TypeError("batch lineage must be SessionMarketLineage")
        if lineage.session_date != session_date:
            raise ValueError("batch session date differs from its lineage")
        object.__setattr__(self, "lineage", lineage)
        for name in (
            "inserted_bars",
            "duplicate_bars",
            "inserted_quotes",
            "duplicate_quotes",
            "open_gaps_before",
            "open_gaps_after",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
        if self.error_code is not None:
            _identifier(self.error_code, "error_code")
        if (self.status is RestBatchStatus.FAILED) != (self.error_code is not None):
            raise ValueError("batch status and error_code disagree")
        if self.schema_version != BATCH_SCHEMA_VERSION:
            raise ValueError("batch schema version is invalid")

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class SessionMarketBufferEvidence:
    observed_at_utc: datetime
    feed: str
    symbols: tuple[str, ...]
    lineage: SessionMarketLineage
    retained_bar_count: int
    retained_quote_count: int
    duplicate_bar_count: int
    duplicate_quote_count: int
    evicted_bar_count: int
    evicted_quote_count: int
    connection_count: int
    disconnect_count: int
    reconnect_count: int
    connection_evidence_level: str
    open_gaps: tuple[GapEvidence, ...]
    resolved_gap_count: int
    completed_batch_count: int
    failed_batch_count: int
    snapshot_sha256: str
    schema_version: str = BUFFER_SCHEMA_VERSION

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "observed_at_utc",
            require_utc(self.observed_at_utc, "evidence observed_at_utc"),
        )
        if self.feed != Feed.IEX.value:
            raise ValueError("buffer evidence feed must be IEX")
        if not isinstance(self.lineage, SessionMarketLineage):
            raise TypeError("buffer evidence lineage must be SessionMarketLineage")
        if self.connection_evidence_level != "SDK_ATTEMPT_ONLY":
            raise ValueError("connection evidence must remain attempt-level")
        if not _SHA256.fullmatch(self.snapshot_sha256):
            raise ValueError("snapshot_sha256 must be lowercase SHA-256")


class PersistentIexEventBuffer:
    """SQLite-backed bounded cache for exact multi-symbol IEX observations."""

    def __init__(
        self,
        path: Path,
        *,
        symbols: Sequence[str],
        lineage: SessionMarketLineage,
        max_bars_per_symbol: int = 500,
        max_quotes_per_symbol: int = 5_000,
        quote_gap_after: timedelta = timedelta(seconds=10),
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        selected = tuple(dict.fromkeys(str(item).strip().upper() for item in symbols))
        if not selected or any(item not in RESEARCH_UNIVERSE for item in selected):
            raise ValueError("buffer symbols must be a nonempty research-universe subset")
        if not isinstance(lineage, SessionMarketLineage):
            raise TypeError("lineage must be SessionMarketLineage")
        for name, value, lower, upper in (
            ("max_bars_per_symbol", max_bars_per_symbol, 390, 2_000),
            ("max_quotes_per_symbol", max_quotes_per_symbol, 1, 100_000),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or not lower <= value <= upper:
                raise ValueError(f"{name} must be in [{lower}, {upper}]")
        if not timedelta(seconds=1) <= quote_gap_after <= timedelta(minutes=5):
            raise ValueError("quote_gap_after must be in [1 second, 5 minutes]")
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.symbols = selected
        self.lineage = lineage
        self.max_bars_per_symbol = max_bars_per_symbol
        self.max_quotes_per_symbol = max_quotes_per_symbol
        self.quote_gap_after = quote_gap_after
        self._clock = clock or (lambda: datetime.now(UTC))
        self._lock = threading.RLock()
        self._connection = sqlite3.connect(self.path, check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        try:
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.execute("PRAGMA synchronous=FULL")
            self._initialize()
        except Exception:
            self._connection.close()
            raise

    def __enter__(self) -> "PersistentIexEventBuffer":
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def _initialize(self) -> None:
        with self._connection:
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS buffer_scope(
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    schema_version TEXT NOT NULL,
                    feed TEXT NOT NULL,
                    symbols_json TEXT NOT NULL,
                    max_bars_per_symbol INTEGER NOT NULL,
                    max_quotes_per_symbol INTEGER NOT NULL,
                    quote_gap_seconds TEXT NOT NULL,
                    lineage_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS bars(
                    event_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    start_at TEXT NOT NULL,
                    end_at TEXT NOT NULL,
                    available_at TEXT NOT NULL,
                    open TEXT NOT NULL,
                    high TEXT NOT NULL,
                    low TEXT NOT NULL,
                    close TEXT NOT NULL,
                    volume TEXT NOT NULL,
                    sequence INTEGER,
                    record_sha256 TEXT NOT NULL,
                    semantic_sha256 TEXT NOT NULL,
                    origin TEXT NOT NULL,
                    inserted_at TEXT NOT NULL,
                    UNIQUE(symbol,start_at)
                );
                CREATE INDEX IF NOT EXISTS bars_symbol_time ON bars(symbol,start_at);
                CREATE TABLE IF NOT EXISTS quotes(
                    event_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    event_at TEXT NOT NULL,
                    available_at TEXT NOT NULL,
                    bid TEXT NOT NULL,
                    ask TEXT NOT NULL,
                    bid_size TEXT NOT NULL,
                    ask_size TEXT NOT NULL,
                    sequence INTEGER,
                    record_sha256 TEXT NOT NULL,
                    origin TEXT NOT NULL,
                    inserted_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS quotes_symbol_time ON quotes(symbol,event_at);
                CREATE TABLE IF NOT EXISTS gaps(
                    gap_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    start_at TEXT NOT NULL,
                    end_at TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    status TEXT NOT NULL,
                    detected_at TEXT NOT NULL,
                    resolved_at TEXT
                );
                CREATE INDEX IF NOT EXISTS gaps_status ON gaps(status,event_type,symbol);
                CREATE TABLE IF NOT EXISTS connections(
                    connection_event_id TEXT PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    record_sha256 TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS batches(
                    batch_id TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL,
                    record_sha256 TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS counters(
                    name TEXT PRIMARY KEY,
                    value INTEGER NOT NULL
                );
                """
            )
            scope = self._connection.execute(
                "SELECT * FROM buffer_scope WHERE singleton=1"
            ).fetchone()
            expected = (
                BUFFER_SCHEMA_VERSION,
                Feed.IEX.value,
                canonical_json(self.symbols),
                self.max_bars_per_symbol,
                self.max_quotes_per_symbol,
                str(Decimal(str(self.quote_gap_after.total_seconds()))),
                canonical_json(self.lineage),
            )
            if scope is None:
                self._connection.execute(
                    "INSERT INTO buffer_scope VALUES(1,?,?,?,?,?,?,?)", expected
                )
            elif tuple(
                scope[name]
                for name in (
                    "schema_version",
                    "feed",
                    "symbols_json",
                    "max_bars_per_symbol",
                    "max_quotes_per_symbol",
                    "quote_gap_seconds",
                    "lineage_json",
                )
            ) != expected:
                raise SessionMarketConflict("persistent IEX buffer scope differs")

    def _increment(self, name: str, amount: int = 1) -> None:
        self._connection.execute(
            "INSERT INTO counters(name,value) VALUES(?,?) "
            "ON CONFLICT(name) DO UPDATE SET value=value+excluded.value",
            (name, amount),
        )

    def _counter(self, name: str) -> int:
        row = self._connection.execute(
            "SELECT value FROM counters WHERE name=?", (name,)
        ).fetchone()
        return 0 if row is None else int(row[0])

    def _validate_observation(self, symbol: str, feed: Feed | str, origin: str) -> str:
        selected = _symbol(symbol, self.symbols)
        if Feed(feed) is not Feed.IEX:
            raise ValueError("session stream buffer accepts IEX only")
        if origin not in _ORIGINS:
            raise ValueError("event origin is invalid")
        return selected

    def ingest_bar(
        self, bar: MarketBar, *, origin: str = "stream"
    ) -> IngestDisposition:
        symbol = self._validate_observation(bar.symbol, bar.feed, origin)
        digest = bar.checksum
        semantic_digest = _bar_semantic_sha256(bar)
        now = require_utc(self._clock(), "buffer clock")
        with self._lock, self._connection:
            prior = self._connection.execute(
                "SELECT * FROM bars "
                "WHERE event_id=? OR (symbol=? AND start_at=?)",
                (bar.event_id, symbol, _utc_text(bar.start_at)),
            ).fetchone()
            if prior is not None:
                persisted = self._bar_from_row(prior)
                if (
                    prior["semantic_sha256"] != semantic_digest
                    and not _bars_semantically_equal(persisted, bar)
                ):
                    raise SessionMarketConflict("conflicting semantic bar identity")
                self._increment("duplicate_bar_count")
                return IngestDisposition.DUPLICATE
            self._connection.execute(
                "INSERT INTO bars VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    bar.event_id,
                    symbol,
                    _utc_text(bar.start_at),
                    _utc_text(bar.end_at),
                    _utc_text(bar.available_at),
                    str(bar.open),
                    str(bar.high),
                    str(bar.low),
                    str(bar.close),
                    str(bar.volume),
                    bar.sequence,
                    digest,
                    semantic_digest,
                    origin,
                    _utc_text(now),
                ),
            )
            self._increment("inserted_bar_count")
            self._enforce_bound("bars", symbol, "start_at", self.max_bars_per_symbol)
            self._refresh_gaps(symbol, "bar")
        return IngestDisposition.INSERTED

    def ingest_quote(
        self, quote: MarketQuote, *, origin: str = "stream"
    ) -> IngestDisposition:
        symbol = self._validate_observation(quote.symbol, quote.feed, origin)
        digest = quote.checksum
        now = require_utc(self._clock(), "buffer clock")
        with self._lock, self._connection:
            prior = self._connection.execute(
                "SELECT record_sha256 FROM quotes WHERE event_id=?",
                (quote.event_id,),
            ).fetchone()
            if prior is not None:
                if prior[0] != digest:
                    raise SessionMarketConflict("conflicting quote event identity")
                self._increment("duplicate_quote_count")
                return IngestDisposition.DUPLICATE
            self._connection.execute(
                "INSERT INTO quotes VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    quote.event_id,
                    symbol,
                    _utc_text(quote.event_at),
                    _utc_text(quote.available_at),
                    str(quote.bid),
                    str(quote.ask),
                    str(quote.bid_size),
                    str(quote.ask_size),
                    quote.sequence,
                    digest,
                    origin,
                    _utc_text(now),
                ),
            )
            self._increment("inserted_quote_count")
            self._enforce_bound(
                "quotes", symbol, "event_at", self.max_quotes_per_symbol
            )
            self._refresh_gaps(symbol, "quote")
        return IngestDisposition.INSERTED

    def _enforce_bound(self, table: str, symbol: str, time_column: str, limit: int) -> None:
        count = int(
            self._connection.execute(
                f"SELECT COUNT(*) FROM {table} WHERE symbol=?", (symbol,)
            ).fetchone()[0]
        )
        excess = max(0, count - limit)
        if not excess:
            return
        self._connection.execute(
            f"DELETE FROM {table} WHERE event_id IN ("
            f"SELECT event_id FROM {table} WHERE symbol=? ORDER BY {time_column},event_id LIMIT ?)",
            (symbol, excess),
        )
        self._increment("evicted_bar_count" if table == "bars" else "evicted_quote_count", excess)

    def _refresh_gaps(self, symbol: str, event_type: str) -> None:
        if event_type == "bar":
            rows = self._connection.execute(
                "SELECT start_at,end_at,sequence,origin FROM bars "
                "WHERE symbol=? ORDER BY start_at,event_id",
                (symbol,),
            ).fetchall()
            threshold = timedelta(0)
            start_name, end_name = "end_at", "start_at"
        else:
            rows = self._connection.execute(
                "SELECT event_at,available_at,sequence,origin FROM quotes "
                "WHERE symbol=? ORDER BY event_at,event_id",
                (symbol,),
            ).fetchall()
            threshold = self.quote_gap_after
            start_name = end_name = "event_at"
        current: set[str] = set()
        for left, right in zip(rows, rows[1:]):
            left_time = _utc_value(left[start_name], start_name)
            right_time = _utc_value(right[end_name], end_name)
            same_utc_date = left_time.date() == right_time.date()
            time_gap = same_utc_date and right_time - left_time > threshold
            left_sequence, right_sequence = left["sequence"], right["sequence"]
            sequence_gap = (
                event_type == "quote"
                and same_utc_date
                and left["origin"] == "stream"
                and right["origin"] == "stream"
                and right_time > left_time
                and left_sequence is not None
                and right_sequence is not None
                and int(right_sequence) > int(left_sequence) + 1
            )
            if not time_gap and not sequence_gap:
                continue
            reason = (
                "bar_interval_gap"
                if event_type == "bar"
                else (
                    "quote_silence_and_sequence_gap"
                    if time_gap and sequence_gap
                    else "quote_silence_gap"
                    if time_gap
                    else "quote_sequence_gap"
                )
            )
            material = {
                "symbol": symbol,
                "event_type": event_type,
                "start": left_time,
                "end": right_time,
                "reason": reason,
            }
            gap_id = "gap_" + canonical_sha256(material)[:32]
            current.add(gap_id)
            self._connection.execute(
                "INSERT OR IGNORE INTO gaps VALUES(?,?,?,?,?,?,?,?,NULL)",
                (
                    gap_id,
                    symbol,
                    event_type,
                    _utc_text(left_time),
                    _utc_text(right_time),
                    reason,
                    "OPEN",
                    _utc_text(require_utc(self._clock(), "buffer clock")),
                ),
            )
        open_rows = self._connection.execute(
            "SELECT gap_id FROM gaps WHERE symbol=? AND event_type=? AND status='OPEN'",
            (symbol, event_type),
        ).fetchall()
        resolved_at = _utc_text(require_utc(self._clock(), "buffer clock"))
        for row in open_rows:
            if row[0] not in current:
                self._connection.execute(
                    "UPDATE gaps SET status='RESOLVED',resolved_at=? WHERE gap_id=?",
                    (resolved_at, row[0]),
                )

    @staticmethod
    def _gap_from_row(row: sqlite3.Row) -> GapEvidence:
        gap = GapEvidence(
            gap_id=str(row["gap_id"]),
            symbol=str(row["symbol"]),
            event_type=str(row["event_type"]),
            start_at_utc=_utc_value(row["start_at"], "gap start"),
            end_at_utc=_utc_value(row["end_at"], "gap end"),
            reason=str(row["reason"]),
            status=str(row["status"]),
        )
        expected = "gap_" + canonical_sha256(
            {
                "symbol": gap.symbol,
                "event_type": gap.event_type,
                "start": gap.start_at_utc,
                "end": gap.end_at_utc,
                "reason": gap.reason,
            }
        )[:32]
        if gap.gap_id != expected:
            raise SessionMarketConflict("persisted gap identity differs")
        return gap

    def open_gaps(
        self, *, symbol: str | None = None, event_type: str | None = None
    ) -> tuple[GapEvidence, ...]:
        """Return durable unresolved gaps, optionally narrowed for REST repair."""

        clauses = ["status='OPEN'"]
        values: list[str] = []
        if symbol is not None:
            clauses.append("symbol=?")
            values.append(_symbol(symbol, self.symbols))
        if event_type is not None:
            if event_type not in {"bar", "quote"}:
                raise ValueError("gap event_type is invalid")
            clauses.append("event_type=?")
            values.append(event_type)
        query = (
            "SELECT * FROM gaps WHERE "
            + " AND ".join(clauses)
            + " ORDER BY symbol,event_type,start_at,gap_id"
        )
        with self._lock:
            rows = self._connection.execute(query, values).fetchall()
        return tuple(self._gap_from_row(row) for row in rows)

    def bars(self, symbol: str, *, as_of_utc: datetime) -> tuple[MarketBar, ...]:
        selected = _symbol(symbol, self.symbols)
        as_of = require_utc(as_of_utc, "bar as_of")
        with self._lock:
            rows = self._connection.execute(
                "SELECT * FROM bars WHERE symbol=? AND end_at<=? AND available_at<=? "
                "ORDER BY start_at,event_id",
                (selected, _utc_text(as_of), _utc_text(as_of)),
            ).fetchall()
        result = tuple(self._bar_from_row(row) for row in rows)
        return result

    def latest_bar(self, symbol: str) -> MarketBar | None:
        selected = _symbol(symbol, self.symbols)
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM bars WHERE symbol=? ORDER BY end_at DESC,event_id DESC LIMIT 1",
                (selected,),
            ).fetchone()
        return None if row is None else self._bar_from_row(row)

    def latest_quote(self, symbol: str, *, as_of_utc: datetime) -> MarketQuote | None:
        selected = _symbol(symbol, self.symbols)
        as_of = require_utc(as_of_utc, "quote as_of")
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM quotes WHERE symbol=? AND available_at<=? "
                "ORDER BY event_at DESC,sequence DESC,event_id DESC LIMIT 1",
                (selected, _utc_text(as_of)),
            ).fetchone()
        return None if row is None else self._quote_from_row(row)

    def _bar_from_row(self, row: sqlite3.Row) -> MarketBar:
        bar = MarketBar(
            event_id=str(row["event_id"]),
            symbol=str(row["symbol"]),
            start_at=_utc_value(row["start_at"], "bar start"),
            end_at=_utc_value(row["end_at"], "bar end"),
            available_at=_utc_value(row["available_at"], "bar availability"),
            open=_decimal(row["open"], "bar open"),
            high=_decimal(row["high"], "bar high"),
            low=_decimal(row["low"], "bar low"),
            close=_decimal(row["close"], "bar close"),
            volume=_decimal(row["volume"], "bar volume"),
            feed=Feed.IEX,
            sequence=None if row["sequence"] is None else int(row["sequence"]),
        )
        if (
            bar.checksum != row["record_sha256"]
            or _bar_semantic_sha256(bar) != row["semantic_sha256"]
        ):
            raise SessionMarketConflict("persisted bar checksum differs")
        return bar

    def _quote_from_row(self, row: sqlite3.Row) -> MarketQuote:
        quote = MarketQuote(
            event_id=str(row["event_id"]),
            symbol=str(row["symbol"]),
            event_at=_utc_value(row["event_at"], "quote event_at"),
            available_at=_utc_value(row["available_at"], "quote availability"),
            bid=_decimal(row["bid"], "quote bid"),
            ask=_decimal(row["ask"], "quote ask"),
            bid_size=_decimal(row["bid_size"], "quote bid_size"),
            ask_size=_decimal(row["ask_size"], "quote ask_size"),
            feed=Feed.IEX,
            sequence=None if row["sequence"] is None else int(row["sequence"]),
        )
        if quote.checksum != row["record_sha256"]:
            raise SessionMarketConflict("persisted quote checksum differs")
        return quote

    def note_stream_connection_attempt(self, *, observed_at_utc: datetime) -> str:
        return self._connection_event(
            "CONNECTION_ATTEMPT",
            observed_at_utc,
            "sdk_connection_attempt_unconfirmed",
        )

    def note_stream_connected(self, *, observed_at_utc: datetime) -> str:
        """Compatibility alias; this records an attempt, not authenticated state."""

        return self.note_stream_connection_attempt(observed_at_utc=observed_at_utc)

    def note_stream_disconnected(
        self, *, observed_at_utc: datetime, reason: str = "stream_disconnected"
    ) -> str:
        return self._connection_event("DISCONNECTED", observed_at_utc, reason)

    def _connection_event(self, event_type: str, observed_at: datetime, reason: str) -> str:
        observed = require_utc(observed_at, "connection observed_at")
        reason = _identifier(reason, "connection reason")
        material = {"event_type": event_type, "observed_at": observed, "reason": reason}
        digest = canonical_sha256(material)
        event_id = "connection_" + digest[:32]
        with self._lock, self._connection:
            prior = self._connection.execute(
                "SELECT record_sha256 FROM connections WHERE connection_event_id=?",
                (event_id,),
            ).fetchone()
            if prior is not None and prior[0] != digest:
                raise SessionMarketConflict("connection evidence conflicts")
            self._connection.execute(
                "INSERT OR IGNORE INTO connections VALUES(?,?,?,?,?)",
                (event_id, event_type, _utc_text(observed), reason, digest),
            )
        return event_id

    def record_batch(self, evidence: SessionDataBatchEvidence) -> None:
        payload = canonical_json(evidence)
        with self._lock, self._connection:
            prior = self._connection.execute(
                "SELECT record_sha256 FROM batches WHERE batch_id=?",
                (evidence.batch_id,),
            ).fetchone()
            if prior is not None and prior[0] != evidence.checksum:
                raise SessionMarketConflict("REST batch evidence conflicts")
            self._connection.execute(
                "INSERT OR IGNORE INTO batches VALUES(?,?,?)",
                (evidence.batch_id, payload, evidence.checksum),
            )

    def last_batch(self) -> SessionDataBatchEvidence | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT payload_json,record_sha256 FROM batches ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
        if row is None:
            return None
        payload = json.loads(row[0])
        evidence = SessionDataBatchEvidence(**payload)
        if evidence.checksum != row[1]:
            raise SessionMarketConflict("persisted REST batch checksum differs")
        return evidence

    def evidence(self, *, as_of_utc: datetime) -> SessionMarketBufferEvidence:
        as_of = require_utc(as_of_utc, "evidence as_of")
        with self._lock:
            bar_rows = self._connection.execute(
                "SELECT record_sha256 FROM bars ORDER BY symbol,start_at,event_id"
            ).fetchall()
            quote_rows = self._connection.execute(
                "SELECT record_sha256 FROM quotes ORDER BY symbol,event_at,event_id"
            ).fetchall()
            gaps = self._connection.execute(
                "SELECT * FROM gaps WHERE status='OPEN' ORDER BY symbol,event_type,start_at,gap_id"
            ).fetchall()
            resolved_rows = self._connection.execute(
                "SELECT gap_id FROM gaps WHERE status='RESOLVED' ORDER BY gap_id"
            ).fetchall()
            resolved = len(resolved_rows)
            connections = self._connection.execute(
                "SELECT * FROM connections ORDER BY observed_at,connection_event_id"
            ).fetchall()
            batch_rows = self._connection.execute(
                "SELECT payload_json,record_sha256 FROM batches ORDER BY rowid"
            ).fetchall()
            completed = failed = 0
            batch_hashes: list[str] = []
            for row in batch_rows:
                payload = json.loads(row[0])
                if canonical_sha256(payload) != row[1]:
                    raise SessionMarketConflict("persisted REST batch payload differs")
                batch_hashes.append(str(row[1]))
                if payload.get("status") == RestBatchStatus.FAILED.value:
                    failed += 1
                else:
                    completed += 1
            connection_types: list[str] = []
            connection_hashes: list[str] = []
            for row in connections:
                material = {
                    "event_type": str(row["event_type"]),
                    "observed_at": _utc_value(
                        row["observed_at"], "connection observed_at"
                    ),
                    "reason": str(row["reason"]),
                }
                if canonical_sha256(material) != row["record_sha256"]:
                    raise SessionMarketConflict(
                        "persisted connection evidence differs"
                    )
                connection_types.append(str(row["event_type"]))
                connection_hashes.append(str(row["record_sha256"]))
            connection_count = sum(
                value == "CONNECTION_ATTEMPT" for value in connection_types
            )
            disconnect_count = sum(value == "DISCONNECTED" for value in connection_types)
            reconnect_count = max(0, connection_count - 1)
            counters = {
                str(row["name"]): int(row["value"])
                for row in self._connection.execute(
                    "SELECT name,value FROM counters ORDER BY name"
                ).fetchall()
            }
            snapshot = canonical_sha256(
                {
                    "schema_version": BUFFER_SCHEMA_VERSION,
                    "feed": Feed.IEX.value,
                    "symbols": self.symbols,
                    "lineage": self.lineage,
                    "connection_evidence_level": "SDK_ATTEMPT_ONLY",
                    "bar_hashes": [str(row[0]) for row in bar_rows],
                    "quote_hashes": [str(row[0]) for row in quote_rows],
                    "connection_hashes": connection_hashes,
                    "batch_hashes": batch_hashes,
                    "counters": counters,
                    "open_gap_ids": [str(row["gap_id"]) for row in gaps],
                    "resolved_gap_ids": [str(row["gap_id"]) for row in resolved_rows],
                }
            )
            return SessionMarketBufferEvidence(
                observed_at_utc=as_of,
                feed=Feed.IEX.value,
                symbols=self.symbols,
                lineage=self.lineage,
                retained_bar_count=len(bar_rows),
                retained_quote_count=len(quote_rows),
                duplicate_bar_count=self._counter("duplicate_bar_count"),
                duplicate_quote_count=self._counter("duplicate_quote_count"),
                evicted_bar_count=self._counter("evicted_bar_count"),
                evicted_quote_count=self._counter("evicted_quote_count"),
                connection_count=connection_count,
                disconnect_count=disconnect_count,
                reconnect_count=reconnect_count,
                connection_evidence_level="SDK_ATTEMPT_ONLY",
                open_gaps=tuple(self._gap_from_row(row) for row in gaps),
                resolved_gap_count=resolved,
                completed_batch_count=completed,
                failed_batch_count=failed,
                snapshot_sha256=snapshot,
            )


class StreamFirstSessionDataSource:
    """SessionDataSource-compatible facade over stream cache plus REST repair."""

    def __init__(
        self,
        *,
        buffer: PersistentIexEventBuffer,
        calendar_rest: _CalendarRest,
        market_data_rest: _MarketDataRest,
        specification_sha256: str,
        manifest_byte_sha256: str,
        risk_policy_sha256: str,
        strategy_id: str,
        model_id: str,
        clock: Callable[[], datetime] | None = None,
        max_quote_age: timedelta = timedelta(seconds=5),
        quote_backfill_lookback: timedelta = timedelta(seconds=30),
        rest_deadline_budget: timedelta = timedelta(seconds=20),
        max_quote_backfill_events: int = 10_000,
        bar_arrival_grace: timedelta = timedelta(seconds=2),
        include_quotes_in_repairs: bool = True,
    ) -> None:
        self.buffer = buffer
        self._calendar = calendar_rest
        self._market = market_data_rest
        self._specification_sha256 = _sha256(
            specification_sha256, "specification_sha256"
        )
        self._risk_policy_sha256 = _sha256(risk_policy_sha256, "risk_policy_sha256")
        self._manifest_byte_sha256 = _sha256(
            manifest_byte_sha256, "manifest_byte_sha256"
        )
        self.strategy_id = _identifier(strategy_id, "strategy_id")
        self.model_id = _identifier(model_id, "model_id")
        if (
            buffer.lineage.specification_sha256 != self._specification_sha256
            or buffer.lineage.manifest_byte_sha256 != self._manifest_byte_sha256
            or buffer.lineage.risk_policy_sha256 != self._risk_policy_sha256
            or buffer.lineage.strategy_id != self.strategy_id
            or buffer.lineage.model_id != self.model_id
        ):
            raise SessionMarketConflict(
                "stream source lineage differs from persistent buffer scope"
            )
        self._clock = clock or (lambda: datetime.now(UTC))
        if not timedelta(0) < max_quote_age <= timedelta(seconds=30):
            raise ValueError("max_quote_age must be in (0, 30 seconds]")
        if not timedelta(seconds=1) <= quote_backfill_lookback <= timedelta(minutes=5):
            raise ValueError("quote_backfill_lookback must be in [1 second, 5 minutes]")
        if not timedelta(seconds=1) <= rest_deadline_budget <= timedelta(seconds=30):
            raise ValueError("rest_deadline_budget must be in [1, 30 seconds]")
        if (
            isinstance(max_quote_backfill_events, bool)
            or not isinstance(max_quote_backfill_events, int)
            or not 1 <= max_quote_backfill_events <= 100_000
        ):
            raise ValueError("max_quote_backfill_events must be in [1, 100000]")
        if not isinstance(bar_arrival_grace, timedelta) or not (
            timedelta(0) <= bar_arrival_grace <= timedelta(seconds=10)
        ):
            raise ValueError("bar_arrival_grace must be in [0, 10 seconds]")
        if not isinstance(include_quotes_in_repairs, bool):
            raise TypeError("include_quotes_in_repairs must be a boolean")
        self.max_quote_age = max_quote_age
        self.quote_backfill_lookback = quote_backfill_lookback
        self.rest_deadline_budget = rest_deadline_budget
        self.max_quote_backfill_events = max_quote_backfill_events
        self.bar_arrival_grace = bar_arrival_grace
        self.include_quotes_in_repairs = include_quotes_in_repairs

    @property
    def symbols(self) -> tuple[str, ...]:
        return self.buffer.symbols

    def calendar(
        self, start_date: date, end_date: date, *, deadline_at_utc: datetime
    ) -> OfficialSessionCalendar:
        return self._calendar.calendar(
            start_date, end_date, deadline_at_utc=deadline_at_utc
        )

    def ingest_stream_bar(self, bar: MarketBar) -> IngestDisposition:
        return self.buffer.ingest_bar(bar, origin="stream")

    def ingest_stream_quote(self, quote: MarketQuote) -> IngestDisposition:
        return self.buffer.ingest_quote(quote, origin="stream")

    async def on_stream_bar(self, bar: MarketBar) -> None:
        self.ingest_stream_bar(bar)

    async def on_stream_quote(self, quote: MarketQuote) -> None:
        self.ingest_stream_quote(quote)

    def note_stream_connection_attempt(self) -> str:
        return self.buffer.note_stream_connection_attempt(
            observed_at_utc=require_utc(self._clock(), "source clock")
        )

    def note_stream_connected(self) -> str:
        """Compatibility alias for attempt-level SDK evidence."""

        return self.note_stream_connection_attempt()

    def note_stream_disconnected(self, reason: str = "stream_disconnected") -> str:
        return self.buffer.note_stream_disconnected(
            observed_at_utc=require_utc(self._clock(), "source clock"), reason=reason
        )

    def _context(self, run_id: str, session: MarketSession) -> AlpacaEventContext:
        return AlpacaEventContext(
            run_id=_identifier(run_id, "run_id"),
            session_id=session.session_date.isoformat(),
            code_version=SOURCE_VERSION,
            config_hash=self._specification_sha256,
            risk_policy_hash=self._risk_policy_sha256,
            strategy_id=self.strategy_id,
            model_id=self.model_id,
        )

    def bootstrap(
        self,
        *,
        session: MarketSession,
        run_id: str,
        deadline_at_utc: datetime,
    ) -> SessionDataBatchEvidence:
        return self._rest_batch(
            kind="bootstrap",
            session=session,
            run_id=run_id,
            through_utc=min(
                require_utc(self._clock(), "source clock"), session.close_utc
            ),
            deadline_at_utc=deadline_at_utc,
            origins=("rest_bootstrap", "rest_bootstrap"),
            include_quotes=self.include_quotes_in_repairs,
        )

    def post_start_catch_up(
        self,
        *,
        session: MarketSession,
        run_id: str,
        deadline_at_utc: datetime,
    ) -> SessionDataBatchEvidence:
        """Close the bounded bootstrap-to-stream-attempt interval with REST."""

        return self._rest_batch(
            kind="post_start_catch_up",
            session=session,
            run_id=run_id,
            through_utc=min(
                require_utc(self._clock(), "source clock"), session.close_utc
            ),
            deadline_at_utc=deadline_at_utc,
            origins=("rest_backfill", "rest_backfill"),
            include_quotes=self.include_quotes_in_repairs,
        )

    def backfill_after_reconnect(
        self,
        *,
        session: MarketSession,
        run_id: str,
        deadline_at_utc: datetime,
    ) -> SessionDataBatchEvidence:
        return self._rest_batch(
            kind="reconnect_backfill",
            session=session,
            run_id=run_id,
            through_utc=min(
                require_utc(self._clock(), "source clock"), session.close_utc
            ),
            deadline_at_utc=deadline_at_utc,
            origins=("rest_backfill", "rest_backfill"),
            include_quotes=self.include_quotes_in_repairs,
        )

    def _rest_batch(
        self,
        *,
        kind: str,
        session: MarketSession,
        run_id: str,
        through_utc: datetime,
        deadline_at_utc: datetime,
        origins: tuple[str, str],
        include_quotes: bool,
        symbols: Sequence[str] | None = None,
    ) -> SessionDataBatchEvidence:
        run_id = _identifier(run_id, "run_id")
        if (
            session.session_date != self.buffer.lineage.session_date
            or session.checksum != self.buffer.lineage.session_checksum
        ):
            raise SessionMarketConflict(
                "requested session differs from persistent buffer lineage"
            )
        through = require_utc(through_utc, "requested through")
        deadline = require_utc(deadline_at_utc, "REST batch deadline")
        started = require_utc(self._clock(), "source clock")
        if deadline <= started:
            raise ValueError("REST batch deadline must follow the current clock")
        if through > started:
            raise ValueError("REST batch cannot request data beyond the source clock")
        selected = self.symbols if symbols is None else tuple(
            dict.fromkeys(_symbol(item, self.symbols) for item in symbols)
        )
        if not selected:
            raise ValueError("REST batch requires at least one symbol")
        gaps_before = sum(
            len(self.buffer.open_gaps(symbol=symbol)) for symbol in selected
        )
        counts = {
            "inserted_bars": 0,
            "duplicate_bars": 0,
            "inserted_quotes": 0,
            "duplicate_quotes": 0,
        }
        error: Exception | None = None
        latest_event_available_at: datetime | None = None
        try:
            if through > session.open_utc:
                context = self._context(run_id, session)
                for symbol in selected:
                    session_bars = tuple(
                        bar
                        for bar in self.buffer.bars(symbol, as_of_utc=through)
                        if session.open_utc <= bar.start_at
                        and bar.end_at <= session.close_utc
                    )
                    latest_bar = session_bars[-1] if session_bars else None
                    bar_start = session.open_utc
                    if latest_bar is not None:
                        bar_start = max(bar_start, latest_bar.end_at)
                    bar_gaps = tuple(
                        gap
                        for gap in self.buffer.open_gaps(
                            symbol=symbol, event_type="bar"
                        )
                        if session.open_utc <= gap.start_at_utc < through
                    )
                    if bar_gaps:
                        bar_start = min(bar_start, bar_gaps[0].start_at_utc)
                    if bar_start < through:
                        batch = self._market.historical_bar_batch(
                            symbol,
                            feed=Feed.IEX,
                            start_at_utc=bar_start,
                            end_at_utc=through,
                            context=context,
                            page_size=500,
                            max_pages=4,
                            max_events=2_000,
                            deadline_at_utc=deadline,
                        )
                        for event in batch.require_complete():
                            bar = self._bar_from_event(event)
                            if bar.available_at > deadline:
                                raise SessionMarketStreamError(
                                    "REST bar availability exceeds its bounded deadline"
                                )
                            disposition = self.buffer.ingest_bar(
                                bar, origin=origins[0]
                            )
                            latest_event_available_at = max(
                                bar.available_at,
                                latest_event_available_at or bar.available_at,
                            )
                            key = (
                                "inserted_bars"
                                if disposition is IngestDisposition.INSERTED
                                else "duplicate_bars"
                            )
                            counts[key] += 1
                    if include_quotes:
                        prior_quote = self.buffer.latest_quote(symbol, as_of_utc=through)
                        quote_start = max(
                            session.open_utc, through - self.quote_backfill_lookback
                        )
                        if prior_quote is not None:
                            quote_start = max(quote_start, prior_quote.event_at)
                        recent_quote_gaps = tuple(
                            gap
                            for gap in self.buffer.open_gaps(
                                symbol=symbol, event_type="quote"
                            )
                            if quote_start - self.quote_backfill_lookback
                            <= gap.start_at_utc
                            < through
                        )
                        if recent_quote_gaps:
                            quote_start = max(
                                session.open_utc,
                                through - self.quote_backfill_lookback,
                                recent_quote_gaps[0].start_at_utc,
                            )
                        if quote_start < through:
                            quote_batch = self._market.historical_quote_batch(
                                symbol,
                                feed=Feed.IEX,
                                start_at_utc=quote_start,
                                end_at_utc=through,
                                context=context,
                                page_size=1_000,
                                max_pages=10,
                                max_events=self.max_quote_backfill_events,
                                deadline_at_utc=deadline,
                            )
                            for event in quote_batch.require_complete():
                                quote = self._quote_from_event(event)
                                if quote.available_at > deadline:
                                    raise SessionMarketStreamError(
                                        "REST quote availability exceeds its bounded deadline"
                                    )
                                disposition = self.buffer.ingest_quote(
                                    quote, origin=origins[1]
                                )
                                latest_event_available_at = max(
                                    quote.available_at,
                                    latest_event_available_at or quote.available_at,
                                )
                                key = (
                                    "inserted_quotes"
                                    if disposition is IngestDisposition.INSERTED
                                    else "duplicate_quotes"
                                )
                                counts[key] += 1
        except Exception as exc:  # evidence is persisted before the typed failure
            error = exc
        completed_sample = require_utc(self._clock(), "source clock")
        required_completion_floor = max(
            started,
            through,
            latest_event_available_at or started,
        )
        if completed_sample < required_completion_floor and error is None:
            error = SessionMarketStreamError(
                "REST batch completion clock regressed before accepted evidence"
            )
        # A provider event timestamp may prove when that event became
        # available, but it cannot manufacture a trusted source-clock sample.
        # ``max`` preserves the genuine batch-start observation solely so the
        # FAILED evidence remains structurally valid when the later clock
        # sample regresses.
        completed = max(started, completed_sample)
        gaps_after = sum(
            len(self.buffer.open_gaps(symbol=symbol)) for symbol in selected
        )
        material = {
            "run_id": run_id,
            "session_date": session.session_date,
            "kind": kind,
            "started_at": started,
            "completed_at": completed,
            "requested_through": through,
            "symbols": selected,
            "counts": counts,
            "gaps_before": gaps_before,
            "gaps_after": gaps_after,
            "lineage": self.buffer.lineage,
            "error_code": None if error is None else type(error).__name__,
        }
        status = (
            RestBatchStatus.FAILED
            if error is not None
            else RestBatchStatus.EMPTY
            if not any(counts.values())
            else RestBatchStatus.COMPLETED
        )
        evidence = SessionDataBatchEvidence(
            batch_id="rest_batch_" + canonical_sha256(material)[:32],
            run_id=run_id,
            session_date=session.session_date,
            kind=kind,
            status=status,
            started_at_utc=started,
            completed_at_utc=completed,
            requested_through_utc=through,
            symbols=selected,
            inserted_bars=counts["inserted_bars"],
            duplicate_bars=counts["duplicate_bars"],
            inserted_quotes=counts["inserted_quotes"],
            duplicate_quotes=counts["duplicate_quotes"],
            open_gaps_before=gaps_before,
            open_gaps_after=gaps_after,
            lineage=self.buffer.lineage,
            error_code=None if error is None else type(error).__name__,
        )
        self.buffer.record_batch(evidence)
        if error is not None:
            raise SessionMarketStreamError(
                f"{kind} failed after bounded evidence was persisted: {type(error).__name__}"
            ) from None
        return evidence

    @staticmethod
    def _bar_from_event(event: EventEnvelope | MarketBar) -> MarketBar:
        if isinstance(event, MarketBar):
            return event
        payload = event.payload
        return MarketBar(
            event_id=event.event_id,
            symbol=event.symbol or str(payload.get("symbol", "")),
            start_at=_utc_value(
                payload.get("start_at", event.exchange_timestamp), "bar start"
            ),
            end_at=_utc_value(payload.get("end_at"), "bar end"),
            available_at=event.available_at,
            open=_decimal(payload.get("open"), "bar open"),
            high=_decimal(payload.get("high"), "bar high"),
            low=_decimal(payload.get("low"), "bar low"),
            close=_decimal(payload.get("close"), "bar close"),
            volume=_decimal(payload.get("volume"), "bar volume"),
            feed=event.feed,
            sequence=event.sequence,
        )

    @staticmethod
    def _quote_from_event(event: EventEnvelope | MarketQuote) -> MarketQuote:
        if isinstance(event, MarketQuote):
            return event
        payload = event.payload
        return MarketQuote(
            event_id=event.event_id,
            symbol=event.symbol or str(payload.get("symbol", "")),
            event_at=_utc_value(
                payload.get("event_at", event.exchange_timestamp), "quote event_at"
            ),
            available_at=event.available_at,
            bid=_decimal(payload.get("bid"), "quote bid"),
            ask=_decimal(payload.get("ask"), "quote ask"),
            bid_size=_decimal(payload.get("bid_size", "0"), "quote bid_size"),
            ask_size=_decimal(payload.get("ask_size", "0"), "quote ask_size"),
            feed=event.feed,
            sequence=event.sequence,
        )

    def closed_bars(
        self,
        symbol: str,
        *,
        session: MarketSession,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]:
        selected = _symbol(symbol, self.symbols)
        if (
            session.session_date != self.buffer.lineage.session_date
            or session.checksum != self.buffer.lineage.session_checksum
        ):
            raise SessionMarketConflict(
                "requested session differs from persistent buffer lineage"
            )
        as_of = require_utc(as_of_utc, "bar as_of")
        through = min(as_of, session.close_utc)
        expected_end = min(through.replace(second=0, microsecond=0), session.close_utc)
        if (
            expected_end > session.open_utc
            and as_of < expected_end + self.bar_arrival_grace
        ):
            expected_end = max(session.open_utc, expected_end - timedelta(minutes=1))
        if expected_end <= session.open_utc:
            return ()
        cached = tuple(
            bar
            for bar in self.buffer.bars(selected, as_of_utc=as_of)
            if session.open_utc <= bar.start_at
            and bar.end_at <= session.close_utc
            and bar.end_at <= expected_end
        )
        cache_is_contiguous = (
            bool(cached)
            and cached[0].start_at == session.open_utc
            and cached[-1].end_at >= expected_end
            and all(
                left.end_at == right.start_at
                for left, right in zip(cached, cached[1:])
            )
        )
        if not cache_is_contiguous:
            now = require_utc(self._clock(), "source clock")
            repair = self._rest_batch(
                kind="incremental_backfill",
                session=session,
                run_id=run_id,
                through_utc=through,
                deadline_at_utc=now + self.rest_deadline_budget,
                origins=("rest_backfill", "rest_backfill"),
                include_quotes=False,
                symbols=(selected,),
            )
            # REST events are stamped when the response is received, after
            # the caller's pre-fetch ``as_of``.  Re-reading with that stale
            # timestamp would hide the exact bars this repair just admitted.
            # The durable batch completion is the causal post-fetch boundary;
            # ``expected_end`` remains anchored to the original request, so a
            # later minute cannot enter this result.
            as_of = max(as_of, repair.completed_at_utc)
        bars = tuple(
            bar
            for bar in self.buffer.bars(selected, as_of_utc=as_of)
            if session.open_utc <= bar.start_at and bar.end_at <= session.close_utc
        )
        if (
            not bars
            or bars[0].start_at != session.open_utc
            or bars[-1].end_at < expected_end
            or any(left.end_at != right.start_at for left, right in zip(bars, bars[1:]))
        ):
            raise SessionMarketCoverageError(
                "closed-bar cache is not contiguous through the requested minute"
            )
        return tuple(bar for bar in bars if bar.end_at <= expected_end)

    def latest_quote(self, symbol: str, *, deadline_at_utc: datetime) -> MarketQuote:
        selected = _symbol(symbol, self.symbols)
        deadline = require_utc(deadline_at_utc, "quote deadline")
        now = require_utc(self._clock(), "source clock")
        if deadline <= now:
            raise ValueError("quote deadline must follow the current clock")
        quote = self.buffer.latest_quote(selected, as_of_utc=now)
        try:
            if quote is None:
                raise StaleDataError("stream cache contains no quote")
            quote.require_fresh(now, self.max_quote_age)
            return quote
        except (DataIntegrityError, StaleDataError):
            refreshed = self._market.latest_quote(
                selected, feed=Feed.IEX, deadline_at_utc=deadline
            )
            self.buffer.ingest_quote(refreshed, origin="rest_freshness_fallback")
            refreshed.require_fresh(
                require_utc(self._clock(), "source clock"), self.max_quote_age
            )
            return refreshed

    def evidence(self) -> SessionMarketBufferEvidence:
        return self.buffer.evidence(
            as_of_utc=require_utc(self._clock(), "source clock")
        )


__all__ = [
    "BATCH_SCHEMA_VERSION",
    "BUFFER_SCHEMA_VERSION",
    "GapEvidence",
    "IngestDisposition",
    "PersistentIexEventBuffer",
    "RestBatchStatus",
    "SOURCE_VERSION",
    "SessionDataBatchEvidence",
    "SessionMarketBufferEvidence",
    "SessionMarketConflict",
    "SessionMarketCoverageError",
    "SessionMarketLineage",
    "SessionMarketStreamError",
    "StreamFirstSessionDataSource",
]
