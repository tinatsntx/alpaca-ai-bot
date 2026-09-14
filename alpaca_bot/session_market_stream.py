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
from .live_bar_gap_normalization import bar_is_imputed
from .path_identity import canonical_path, path_has_link_component
from .strategy import RESEARCH_UNIVERSE
from .bar_revision_quarantine import build_revision, validate_revision


UTC = timezone.utc
BUFFER_SCHEMA_VERSION = "iex-session-event-buffer-v3"
BATCH_SCHEMA_VERSION = "iex-session-rest-batch-v2"
SOURCE_VERSION = "stream-first-session-source-v2"
BAR_EVIDENCE_STATE_SCHEMA_VERSION = "iex-bar-evidence-state-v1"
BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION = "compact_iex_bar_lineage_v1"
BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION = "compact_iex_bar_revision_lineage_v1"
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_ORIGINS = frozenset(
    {"stream", "rest_bootstrap", "rest_backfill", "rest_freshness_fallback"}
)


class SessionMarketStreamError(RuntimeError):
    """The bounded session-data component could not preserve its contract."""


class SessionMarketConflict(SessionMarketStreamError):
    """The same event identity was observed with different immutable bytes."""


class SessionBarRevision(SessionMarketConflict):
    """A durably quarantined symbol; never a generic integrity exception."""

    def __init__(self, evidence: Mapping[str, object]) -> None:
        validated = validate_revision(
            evidence,
            symbol=str(evidence["symbol"]),
            session_date=date.fromisoformat(str(evidence["session_date"])),
            lineage_sha256=str(evidence["lineage_sha256"]),
        )
        self._evidence_json = canonical_json(validated)
        self.quarantine_sha256 = canonical_sha256(validated)
        super().__init__("conflicting semantic bar identity; symbol quarantined")

    def to_market_evidence(self) -> dict[str, object]:
        return {
            "reason_code": "BAR_REVISION_SESSION_QUARANTINED",
            "quarantine_sha256": self.quarantine_sha256,
            "quarantine": json.loads(self._evidence_json),
            "exception_message_recorded": False,
            "raw_provider_payload_recorded": False,
        }


class SessionMarketCoverageError(SessionMarketStreamError):
    """Required closed-bar coverage could not be proven."""


class RestBatchStatus(StrEnum):
    COMPLETED = "COMPLETED"
    EMPTY = "EMPTY"
    FAILED = "FAILED"


class IngestDisposition(StrEnum):
    INSERTED = "INSERTED"
    DUPLICATE = "DUPLICATE"
    QUARANTINED = "QUARANTINED"


@dataclass(frozen=True, slots=True)
class BarEvidenceSource:
    """One exact, typed source in a normalized bar-evidence state."""

    source_kind: str
    event_id: str
    record_sha256: str
    evidence_sha256: str | None = None

    def __post_init__(self) -> None:
        if self.source_kind not in {"OBSERVED", "DERIVED"}:
            raise ValueError("bar evidence source_kind is invalid")
        object.__setattr__(self, "event_id", _identifier(self.event_id, "event_id"))
        object.__setattr__(
            self,
            "record_sha256",
            _sha256(self.record_sha256, "record_sha256"),
        )
        if self.source_kind == "OBSERVED":
            if self.evidence_sha256 is not None:
                raise ValueError("observed bar evidence cannot name derived evidence")
            return
        if self.evidence_sha256 is None:
            raise ValueError("derived bar evidence requires evidence_sha256")
        object.__setattr__(
            self,
            "evidence_sha256",
            _sha256(self.evidence_sha256, "evidence_sha256"),
        )

    def material(self) -> dict[str, str]:
        material = {
            "source_kind": self.source_kind,
            "event_id": self.event_id,
            "record_sha256": self.record_sha256,
        }
        if self.evidence_sha256 is not None:
            material["evidence_sha256"] = self.evidence_sha256
        return material


@dataclass(frozen=True, slots=True)
class BarEvidenceHead:
    """Durable latest immutable bar-evidence node for one run and symbol."""

    run_id: str
    symbol: str
    revision: int
    head_sha256: str
    state_count: int
    state_lineage_sha256: str
    state: tuple[Mapping[str, object], ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "run_id", _identifier(self.run_id, "run_id"))
        normalized_symbol = str(self.symbol).strip().upper()
        if normalized_symbol not in RESEARCH_UNIVERSE:
            raise ValueError(
                "bar evidence head symbol is outside the research universe"
            )
        object.__setattr__(self, "symbol", normalized_symbol)
        if (
            isinstance(self.revision, bool)
            or not isinstance(self.revision, int)
            or not 1 <= self.revision <= 2_048
        ):
            raise ValueError("bar evidence head revision must be in [1, 2048]")
        object.__setattr__(
            self,
            "head_sha256",
            _sha256(self.head_sha256, "head_sha256"),
        )
        object.__setattr__(
            self,
            "state_lineage_sha256",
            _sha256(self.state_lineage_sha256, "state_lineage_sha256"),
        )
        normalized_sources = _bar_evidence_sources(self.state)
        sources = tuple(source.material() for source in normalized_sources)
        if (
            isinstance(self.state_count, bool)
            or not isinstance(self.state_count, int)
            or self.state_count != len(sources)
        ):
            raise ValueError("bar evidence state_count differs from state")
        object.__setattr__(self, "state", sources)


@dataclass(frozen=True, slots=True)
class BarEvidenceHeadV3:
    """Scalar v3 head; source rows are materialized only for terminal use."""

    run_id: str
    symbol: str
    revision: int
    head_sha256: str
    state_count: int
    state_lineage_sha256: str
    observed_bar_count: int
    imputed_bar_count: int
    maximum_consecutive_imputed_bars: int
    observed_rowid_cursor: int
    state: tuple[Mapping[str, object], ...] | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "run_id", _identifier(self.run_id, "run_id"))
        normalized_symbol = str(self.symbol).strip().upper()
        if normalized_symbol not in RESEARCH_UNIVERSE:
            raise ValueError(
                "bar evidence head symbol is outside the research universe"
            )
        object.__setattr__(self, "symbol", normalized_symbol)
        for name, lower, upper in (
            ("revision", 1, 2_048),
            ("state_count", 1, 500),
            ("observed_bar_count", 0, 500),
            ("imputed_bar_count", 0, 500),
            ("maximum_consecutive_imputed_bars", 0, 500),
            ("observed_rowid_cursor", 0, 2**63 - 1),
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(f"bar evidence head {name} is invalid")
            if not lower <= value <= upper:
                raise ValueError(f"bar evidence head {name} is outside its bound")
        if self.observed_bar_count + self.imputed_bar_count != self.state_count:
            raise ValueError("bar evidence head counts differ")
        if self.maximum_consecutive_imputed_bars > self.imputed_bar_count:
            raise ValueError("bar evidence head imputed run differs")
        object.__setattr__(
            self,
            "head_sha256",
            _sha256(self.head_sha256, "head_sha256"),
        )
        object.__setattr__(
            self,
            "state_lineage_sha256",
            _sha256(self.state_lineage_sha256, "state_lineage_sha256"),
        )
        if self.state is not None:
            normalized_sources = _bar_evidence_sources(self.state)
            if len(normalized_sources) != self.state_count:
                raise ValueError("bar evidence head materialized state count differs")
            if sum(item.source_kind == "OBSERVED" for item in normalized_sources) != (
                self.observed_bar_count
            ):
                raise ValueError(
                    "bar evidence head materialized observed count differs"
                )
            object.__setattr__(
                self,
                "state",
                tuple(item.material() for item in normalized_sources),
            )


@dataclass(frozen=True, slots=True)
class BarEvidenceReplacementV3:
    """One bounded replacement planned against a persisted derived source."""

    index: int
    prior_source_sha256: str
    bar: MarketBar

    def __post_init__(self) -> None:
        if isinstance(self.index, bool) or not isinstance(self.index, int):
            raise ValueError("bar evidence replacement index is invalid")
        if not 0 <= self.index < 500:
            raise ValueError("bar evidence replacement index is outside its bound")
        object.__setattr__(
            self,
            "prior_source_sha256",
            _sha256(self.prior_source_sha256, "prior_source_sha256"),
        )
        if not isinstance(self.bar, MarketBar):
            raise TypeError("bar evidence replacement bar is invalid")


@dataclass(frozen=True, slots=True)
class BarEvidenceDeltaPlanV3:
    """O(delta) source changes proven against the durable observed buffer."""

    prior_head: BarEvidenceHeadV3 | None
    observed_rowid_cursor: int
    replacements: tuple[BarEvidenceReplacementV3, ...]
    appended_bars: tuple[MarketBar, ...]
    observed_bar_count: int
    imputed_bar_count: int
    maximum_consecutive_imputed_bars: int

    def __post_init__(self) -> None:
        if (
            isinstance(self.observed_rowid_cursor, bool)
            or not isinstance(self.observed_rowid_cursor, int)
            or not 0 <= self.observed_rowid_cursor <= 2**63 - 1
        ):
            raise ValueError("bar evidence observed rowid cursor is invalid")
        if len(self.replacements) > 120:
            raise ValueError("bar evidence replacement bound exceeded")
        if len(self.appended_bars) > 500:
            raise ValueError("bar evidence append bound exceeded")
        resulting_count = (
            0 if self.prior_head is None else self.prior_head.state_count
        ) + len(self.appended_bars)
        if self.observed_bar_count + self.imputed_bar_count != resulting_count:
            raise ValueError("bar evidence delta counts differ")
        if not 0 <= self.maximum_consecutive_imputed_bars <= self.imputed_bar_count:
            raise ValueError("bar evidence delta imputed run differs")

    @property
    def unchanged(self) -> bool:
        return not self.replacements and not self.appended_bars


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


def _bar_evidence_sources(
    state: Sequence[BarEvidenceSource | Mapping[str, object]],
) -> tuple[BarEvidenceSource, ...]:
    if isinstance(state, (str, bytes)):
        raise TypeError("bar evidence state must be a source sequence")
    sources: list[BarEvidenceSource] = []
    for item in state:
        if isinstance(item, BarEvidenceSource):
            source = item
        elif isinstance(item, Mapping):
            if set(item) not in (
                {"source_kind", "event_id", "record_sha256"},
                {
                    "source_kind",
                    "event_id",
                    "record_sha256",
                    "evidence_sha256",
                },
            ):
                raise ValueError("bar evidence source fields are invalid")
            source = BarEvidenceSource(
                source_kind=str(item.get("source_kind", "")),
                event_id=str(item.get("event_id", "")),
                record_sha256=str(item.get("record_sha256", "")),
                evidence_sha256=(
                    None
                    if "evidence_sha256" not in item
                    else str(item["evidence_sha256"])
                ),
            )
        else:
            raise TypeError("bar evidence state entries must be mappings")
        sources.append(source)
        if len(sources) > 500:
            raise ValueError("bar evidence state exceeds 500 sources")
    if len({item.event_id for item in sources}) != len(sources):
        raise ValueError("bar evidence state contains duplicate event ids")
    return tuple(sources)


def _bar_evidence_state_lineage_sha256(
    sources: Sequence[BarEvidenceSource],
) -> str:
    lineage = canonical_sha256(
        {
            "schema_version": BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION,
            "source_count": 0,
        }
    )
    for source in sources:
        lineage = canonical_sha256(
            {
                "schema_version": BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION,
                "previous_lineage_sha256": lineage,
                "source_identity_sha256": canonical_sha256(source.material()),
            }
        )
    return lineage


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
            datetime.fromisoformat(
                value[:-1] + "+00:00" if value.endswith("Z") else value
            ),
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
        requested = _utc_value(self.requested_through_utc, "batch requested through")
        if completed < started or requested > completed:
            raise ValueError("batch timestamps are invalid")
        object.__setattr__(self, "started_at_utc", started)
        object.__setattr__(self, "completed_at_utc", completed)
        object.__setattr__(self, "requested_through_utc", requested)
        symbols = tuple(
            dict.fromkeys(str(item).strip().upper() for item in self.symbols)
        )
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
            raise ValueError(
                "buffer symbols must be a nonempty research-universe subset"
            )
        if not isinstance(lineage, SessionMarketLineage):
            raise TypeError("lineage must be SessionMarketLineage")
        for name, value, lower, upper in (
            ("max_bars_per_symbol", max_bars_per_symbol, 390, 2_000),
            ("max_quotes_per_symbol", max_quotes_per_symbol, 1, 100_000),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or not lower <= value <= upper
            ):
                raise ValueError(f"{name} must be in [{lower}, {upper}]")
        if not timedelta(seconds=1) <= quote_gap_after <= timedelta(minutes=5):
            raise ValueError("quote_gap_after must be in [1 second, 5 minutes]")
        selected_path = canonical_path(path)
        if path_has_link_component(selected_path):
            raise SessionMarketConflict("persistent IEX buffer path contains a link")
        selected_path.parent.mkdir(parents=True, exist_ok=True)
        if path_has_link_component(selected_path.parent):
            raise SessionMarketConflict("persistent IEX buffer parent contains a link")
        self.path = selected_path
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
            if (
                self._connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='buffer_scope'"
                ).fetchone()
                is not None
            ):
                scope = self._connection.execute(
                    "SELECT schema_version FROM buffer_scope WHERE singleton=1"
                ).fetchone()
                if scope is None or scope[0] != BUFFER_SCHEMA_VERSION:
                    raise SessionMarketConflict("persistent IEX buffer scope differs")
                if (
                    self._connection.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='bar_revision_quarantines_v1'"
                    ).fetchone()
                    is None
                ):
                    raise SessionMarketConflict(
                        "bar revision quarantine table is absent"
                    )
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
            observed_cursor_index_preexisting = (
                self._connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' "
                    "AND name='bar_observed_cursors_v3'"
                ).fetchone()
                is not None
            )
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
                CREATE TABLE IF NOT EXISTS bar_revision_quarantines_v1(
                    symbol TEXT PRIMARY KEY,
                    evidence_json TEXT NOT NULL,
                    evidence_sha256 TEXT NOT NULL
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
                CREATE TABLE IF NOT EXISTS bar_observed_cursors_v3(
                    symbol TEXT NOT NULL,
                    cutoff_start_at TEXT NOT NULL,
                    observed_rowid_cursor INTEGER NOT NULL,
                    cursor_event_id TEXT NOT NULL,
                    cursor_record_sha256 TEXT NOT NULL,
                    PRIMARY KEY(symbol,cutoff_start_at),
                    CHECK(observed_rowid_cursor > 0)
                );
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
                CREATE TABLE IF NOT EXISTS bar_evidence_heads(
                    run_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    head_sha256 TEXT NOT NULL,
                    state_count INTEGER NOT NULL,
                    state_lineage_sha256 TEXT NOT NULL,
                    state_json TEXT NOT NULL,
                    PRIMARY KEY(run_id,symbol),
                    CHECK(revision >= 1 AND revision <= 2048),
                    CHECK(state_count >= 0 AND state_count <= 500)
                );
                CREATE TABLE IF NOT EXISTS bar_evidence_heads_v3(
                    run_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    head_sha256 TEXT NOT NULL,
                    state_count INTEGER NOT NULL,
                    state_lineage_sha256 TEXT NOT NULL,
                    observed_bar_count INTEGER NOT NULL,
                    imputed_bar_count INTEGER NOT NULL,
                    maximum_consecutive_imputed_bars INTEGER NOT NULL,
                    observed_rowid_cursor INTEGER NOT NULL,
                    PRIMARY KEY(run_id,symbol),
                    CHECK(revision >= 1 AND revision <= 2048),
                    CHECK(state_count >= 1 AND state_count <= 500),
                    CHECK(observed_bar_count >= 0 AND observed_bar_count <= 500),
                    CHECK(imputed_bar_count >= 0 AND imputed_bar_count <= 500),
                    CHECK(observed_bar_count + imputed_bar_count = state_count),
                    CHECK(maximum_consecutive_imputed_bars >= 0),
                    CHECK(maximum_consecutive_imputed_bars <= imputed_bar_count),
                    CHECK(observed_rowid_cursor >= 0)
                );
                CREATE TABLE IF NOT EXISTS bar_evidence_sources_v3(
                    run_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    source_index INTEGER NOT NULL,
                    source_kind TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    record_sha256 TEXT NOT NULL,
                    evidence_sha256 TEXT,
                    PRIMARY KEY(run_id,symbol,source_index),
                    UNIQUE(run_id,symbol,event_id),
                    CHECK(source_index >= 0 AND source_index < 500),
                    CHECK(source_kind IN ('OBSERVED','DERIVED')),
                    CHECK(
                        (source_kind='OBSERVED' AND evidence_sha256 IS NULL)
                        OR
                        (source_kind='DERIVED' AND evidence_sha256 IS NOT NULL)
                    )
                );
                CREATE TABLE IF NOT EXISTS bar_evidence_imputed_runs_v3(
                    run_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    start_index INTEGER NOT NULL,
                    end_index INTEGER NOT NULL,
                    run_length INTEGER NOT NULL,
                    PRIMARY KEY(run_id,symbol,start_index),
                    CHECK(start_index >= 0 AND start_index < 500),
                    CHECK(end_index >= start_index AND end_index < 500),
                    CHECK(run_length = end_index - start_index + 1)
                );
                CREATE INDEX IF NOT EXISTS bar_evidence_imputed_runs_v3_length
                    ON bar_evidence_imputed_runs_v3(
                        run_id,symbol,run_length DESC,start_index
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
            elif (
                tuple(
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
                )
                != expected
            ):
                raise SessionMarketConflict("persistent IEX buffer scope differs")
            if not observed_cursor_index_preexisting:
                self._rebuild_bar_observed_cursor_index()
            self._validate_bar_observed_cursor_index()
            self._validate_revision_quarantines()

    def _expected_bar_observed_cursor_rows(
        self,
        *,
        symbol: str | None = None,
    ) -> tuple[tuple[str, str, int, str, str], ...]:
        values: tuple[object, ...] = () if symbol is None else (symbol,)
        where = "" if symbol is None else " WHERE symbol=?"
        rows = self._connection.execute(
            "SELECT rowid,* FROM bars" + where + " ORDER BY symbol,start_at,event_id",
            values,
        ).fetchall()
        expected: list[tuple[str, str, int, str, str]] = []
        selected_symbol: str | None = None
        cursor_rowid = 0
        cursor_event_id = ""
        cursor_record_sha256 = ""
        for row in rows:
            row_symbol = _symbol(str(row["symbol"]), self.symbols)
            bar = self._bar_from_row(row)
            record_sha256 = _sha256(str(row["record_sha256"]), "record_sha256")
            if bar.checksum != record_sha256:
                raise SessionMarketConflict(
                    "persistent observed cursor bar integrity differs"
                )
            if row_symbol != selected_symbol:
                selected_symbol = row_symbol
                cursor_rowid = 0
                cursor_event_id = ""
                cursor_record_sha256 = ""
            rowid = int(row["rowid"])
            if rowid > cursor_rowid:
                cursor_rowid = rowid
                cursor_event_id = bar.event_id
                cursor_record_sha256 = record_sha256
            expected.append(
                (
                    row_symbol,
                    _utc_text(bar.start_at),
                    cursor_rowid,
                    cursor_event_id,
                    cursor_record_sha256,
                )
            )
        return tuple(expected)

    def _rebuild_bar_observed_cursor_index(self, symbol: str | None = None) -> None:
        if symbol is None:
            self._connection.execute("DELETE FROM bar_observed_cursors_v3")
        else:
            self._connection.execute(
                "DELETE FROM bar_observed_cursors_v3 WHERE symbol=?",
                (symbol,),
            )
        expected = self._expected_bar_observed_cursor_rows(symbol=symbol)
        self._connection.executemany(
            "INSERT INTO bar_observed_cursors_v3 VALUES(?,?,?,?,?)",
            expected,
        )

    def _validate_bar_observed_cursor_index(self) -> None:
        expected = self._expected_bar_observed_cursor_rows()
        rows = self._connection.execute(
            "SELECT symbol,cutoff_start_at,observed_rowid_cursor,cursor_event_id,"
            "cursor_record_sha256 FROM bar_observed_cursors_v3 "
            "ORDER BY symbol,cutoff_start_at"
        ).fetchall()
        observed = tuple(
            (
                str(row["symbol"]),
                str(row["cutoff_start_at"]),
                int(row["observed_rowid_cursor"]),
                str(row["cursor_event_id"]),
                str(row["cursor_record_sha256"]),
            )
            for row in rows
        )
        if observed != expected:
            raise SessionMarketConflict(
                "persistent observed cursor index integrity differs"
            )

    def _record_bar_observed_cursor(
        self,
        *,
        symbol: str,
        bar: MarketBar,
        rowid: int,
    ) -> None:
        if rowid <= 0:
            raise SessionMarketConflict("persistent observed cursor rowid is invalid")
        self._connection.execute(
            "INSERT INTO bar_observed_cursors_v3 VALUES(?,?,?,?,?)",
            (symbol, _utc_text(bar.start_at), rowid, bar.event_id, bar.checksum),
        )
        self._connection.execute(
            "UPDATE bar_observed_cursors_v3 SET observed_rowid_cursor=?,"
            "cursor_event_id=?,cursor_record_sha256=? "
            "WHERE symbol=? AND cutoff_start_at>=?",
            (
                rowid,
                bar.event_id,
                bar.checksum,
                symbol,
                _utc_text(bar.start_at),
            ),
        )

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

    def _validate_revision_quarantines(self) -> None:
        self._validated_revision_inventory()

    def _validated_revision_inventory(self) -> dict[str, dict[str, object]]:
        """Re-validate the complete bounded quarantine inventory.

        The durable quarantine is shared session evidence: a fence read for
        any symbol must fail closed when *any* stored row is corrupt, not
        only when the requested symbol's row is.  The inventory is bounded by
        the configured universe, so the full re-validation stays small.
        """
        row = self._connection.execute(
            "SELECT (SELECT value FROM counters "
            "WHERE name='quarantined_symbol_count') AS quarantine_counter,"
            "(SELECT json_group_array(json_object('symbol',symbol,"
            "'evidence_json_type',typeof(evidence_json),"
            "'evidence_json_hex',hex(evidence_json),"
            "'evidence_sha256',evidence_sha256)) "
            "FROM (SELECT symbol,evidence_json,evidence_sha256 "
            "FROM bar_revision_quarantines_v1 ORDER BY symbol LIMIT ?)) "
            "AS quarantine_inventory_json",
            (len(self.symbols) + 1,),
        ).fetchone()
        if row is None:
            raise SessionMarketConflict("bar revision quarantine inventory differs")
        return self._validated_revision_inventory_entries(
            self._revision_inventory_entries(row["quarantine_inventory_json"]),
            counter=row["quarantine_counter"],
        )

    @staticmethod
    def _revision_inventory_entries(raw: object) -> object:
        try:
            return json.loads(raw) if isinstance(raw, str) else None
        except ValueError:
            return None

    def _validated_revision_inventory_entries(
        self,
        entries: object,
        *,
        counter: object,
    ) -> dict[str, dict[str, object]]:
        counter_value = 0 if counter is None else counter
        if (
            type(counter_value) is not int
            or not isinstance(entries, list)
            or len(entries) > len(self.symbols)
            or len(entries) != counter_value
        ):
            raise SessionMarketConflict("bar revision quarantine inventory differs")
        inventory: dict[str, dict[str, object]] = {}
        for entry in entries:
            if not isinstance(entry, dict):
                raise SessionMarketConflict(
                    "bar revision quarantine inventory differs"
                )
            row_symbol = entry.get("symbol")
            if (
                not isinstance(row_symbol, str)
                or row_symbol not in self.symbols
                or row_symbol in inventory
            ):
                raise SessionMarketConflict(
                    "bar revision quarantine inventory differs"
                )
            evidence_json_hex = entry.get("evidence_json_hex")
            evidence_sha256 = entry.get("evidence_sha256")
            # Hex preserves bytes but erases SQLite TEXT/BLOB storage type.
            # Retain the original TEXT requirement before decoding inventory.
            if entry.get("evidence_json_type") != "text":
                raise SessionMarketConflict(
                    "bar revision quarantine evidence differs"
                )
            try:
                evidence_json = (
                    bytes.fromhex(evidence_json_hex).decode("utf-8")
                    if isinstance(evidence_json_hex, str)
                    else None
                )
            except (ValueError, UnicodeDecodeError):
                evidence_json = None
            if evidence_json is None or evidence_sha256 is None:
                raise SessionMarketConflict(
                    "bar revision quarantine evidence differs"
                )
            inventory[row_symbol] = self._validated_revision_evidence(
                symbol=row_symbol,
                evidence_json=evidence_json,
                evidence_sha256=evidence_sha256,
            )
        return inventory

    def _validated_revision_evidence(
        self,
        *,
        symbol: str,
        evidence_json: object,
        evidence_sha256: object,
    ) -> dict[str, object]:
        try:
            if not isinstance(evidence_json, str) or len(evidence_json) > 4096:
                raise ValueError("bound")
            evidence = validate_revision(
                json.loads(evidence_json),
                symbol=symbol,
                session_date=self.lineage.session_date,
                lineage_sha256=canonical_sha256(self.lineage),
            )
            if (
                canonical_sha256(evidence) != evidence_sha256
                or canonical_json(evidence) != evidence_json
            ):
                raise ValueError("digest")
            original = self._connection.execute(
                "SELECT * FROM bars WHERE symbol=? AND start_at=?",
                (
                    symbol,
                    _utc_text(_utc_value(evidence["start_at_utc"], "revision start")),
                ),
            ).fetchone()
            if original is None or (
                self._bar_from_row(original).checksum
                != evidence["original_record_sha256"]
                or original["origin"] != evidence["original_origin"]
            ):
                raise ValueError("original")
        except (ValueError, TypeError, KeyError) as exc:
            raise SessionMarketConflict(
                "bar revision quarantine evidence differs"
            ) from exc
        return evidence

    def _bar_evidence_head_v3_with_revision_fence(
        self,
        *,
        run_id: str,
        symbol: str,
    ) -> BarEvidenceHeadV3 | None:
        """Load a scalar head and the durable symbol fence in one statement."""

        row = self._connection.execute(
            "SELECT h.run_id,h.symbol,h.revision,h.head_sha256,h.state_count,"
            "h.state_lineage_sha256,h.observed_bar_count,h.imputed_bar_count,"
            "h.maximum_consecutive_imputed_bars,h.observed_rowid_cursor,"
            "q.evidence_json AS quarantine_evidence_json,"
            "q.evidence_sha256 AS quarantine_evidence_sha256,"
            "(SELECT COUNT(*) FROM bar_revision_quarantines_v1) "
            "AS quarantine_count,"
            "(SELECT value FROM counters WHERE name='quarantined_symbol_count') "
            "AS quarantine_counter,"
            "(SELECT json_group_array(json_object('symbol',symbol,"
            "'evidence_json_type',typeof(evidence_json),"
            "'evidence_json_hex',hex(evidence_json),"
            "'evidence_sha256',evidence_sha256)) "
            "FROM (SELECT symbol,evidence_json,evidence_sha256 "
            "FROM bar_revision_quarantines_v1 ORDER BY symbol LIMIT ?)) "
            "AS quarantine_inventory_json FROM (SELECT 1) AS seed "
            "LEFT JOIN bar_evidence_heads_v3 AS h ON h.run_id=? AND h.symbol=? "
            "LEFT JOIN bar_revision_quarantines_v1 AS q ON q.symbol=?",
            (len(self.symbols) + 1, run_id, symbol, symbol),
        ).fetchone()
        if row is None:
            raise SessionMarketConflict("bar revision quarantine inventory differs")
        evidence = self._revision_evidence_from_fence_row(row=row, symbol=symbol)
        if evidence is not None:
            raise SessionBarRevision(evidence)
        return (
            None
            if row["run_id"] is None
            else self._bar_evidence_head_v3_scalar_from_row(row)
        )

    def _revision_evidence_from_fence_row(
        self,
        *,
        row: sqlite3.Row,
        symbol: str,
    ) -> dict[str, object] | None:
        count = row["quarantine_count"]
        counter_value = row["quarantine_counter"]
        counter = 0 if counter_value is None else counter_value
        if (
            type(count) is not int or type(counter) is not int
            or count > len(self.symbols) or count != counter
        ):
            raise SessionMarketConflict("bar revision quarantine inventory differs")
        inventory = self._validated_revision_inventory_entries(
            self._revision_inventory_entries(row["quarantine_inventory_json"]),
            counter=counter,
        )
        if len(inventory) != count:
            raise SessionMarketConflict("bar revision quarantine inventory differs")
        evidence = inventory.get(symbol)
        if (row["quarantine_evidence_json"] is None) != (evidence is None) or (
            row["quarantine_evidence_sha256"] is None
        ) != (evidence is None):
            raise SessionMarketConflict("bar revision quarantine evidence differs")
        return evidence

    def bar_revision_evidence(self, symbol: str) -> dict[str, object] | None:
        selected = _symbol(symbol, self.symbols)
        with self._lock:
            row = self._connection.execute(
                "SELECT q.evidence_json AS quarantine_evidence_json,"
                "q.evidence_sha256 AS quarantine_evidence_sha256,"
                "(SELECT COUNT(*) FROM bar_revision_quarantines_v1) "
                "AS quarantine_count,"
                "(SELECT value FROM counters "
                "WHERE name='quarantined_symbol_count') AS quarantine_counter,"
                "(SELECT json_group_array(json_object('symbol',symbol,"
                "'evidence_json_type',typeof(evidence_json),"
                "'evidence_json_hex',hex(evidence_json),"
                "'evidence_sha256',evidence_sha256)) "
                "FROM (SELECT symbol,evidence_json,evidence_sha256 "
                "FROM bar_revision_quarantines_v1 ORDER BY symbol LIMIT ?)) "
                "AS quarantine_inventory_json "
                "FROM (SELECT 1) AS seed LEFT JOIN "
                "bar_revision_quarantines_v1 AS q ON q.symbol=?",
                (len(self.symbols) + 1, selected),
            ).fetchone()
            if row is None:
                raise SessionMarketConflict("bar revision quarantine inventory differs")
            return self._revision_evidence_from_fence_row(
                row=row,
                symbol=selected,
            )

    def require_symbol_not_quarantined(self, symbol: str) -> None:
        evidence = self.bar_revision_evidence(symbol)
        if evidence is not None:
            raise SessionBarRevision(evidence)

    def ingest_bar(
        self, bar: MarketBar, *, origin: str = "stream"
    ) -> IngestDisposition:
        symbol = self._validate_observation(bar.symbol, bar.feed, origin)
        digest = bar.checksum
        semantic_digest = _bar_semantic_sha256(bar)
        now = require_utc(self._clock(), "buffer clock")
        with self._lock, self._connection:
            self.require_symbol_not_quarantined(symbol)
            prior = self._connection.execute(
                "SELECT * FROM bars WHERE event_id=? OR (symbol=? AND start_at=?)",
                (bar.event_id, symbol, _utc_text(bar.start_at)),
            ).fetchone()
            if prior is not None:
                persisted = self._bar_from_row(prior)
                if prior[
                    "semantic_sha256"
                ] != semantic_digest and not _bars_semantically_equal(persisted, bar):
                    try:
                        evidence = build_revision(
                            persisted,
                            bar,
                            original_origin=prior["origin"],
                            incoming_origin=origin,
                            observed_at_utc=now,
                            session_date=self.lineage.session_date,
                            lineage=self.lineage,
                        )
                    except (ValueError, TypeError) as exc:
                        raise SessionMarketConflict(
                            "conflicting semantic bar identity"
                        ) from exc
                    inserted = self._connection.execute(
                        "INSERT OR IGNORE INTO bar_revision_quarantines_v1 VALUES(?,?,?)",
                        (symbol, canonical_json(evidence), canonical_sha256(evidence)),
                    )
                    if inserted.rowcount == 1:
                        self._increment("quarantined_symbol_count")
                    # Commit before raising: the surrounding context would otherwise
                    # roll back the very evidence that makes the quarantine durable.
                    self._connection.commit()
                    self.require_symbol_not_quarantined(symbol)
                    raise SessionMarketConflict(
                        "bar revision quarantine was not persisted"
                    )
                self._increment("duplicate_bar_count")
                return IngestDisposition.DUPLICATE
            inserted = self._connection.execute(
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
            rowid = inserted.lastrowid
            if not isinstance(rowid, int):
                raise SessionMarketConflict(
                    "persistent observed cursor rowid is unavailable"
                )
            self._record_bar_observed_cursor(
                symbol=symbol,
                bar=bar,
                rowid=rowid,
            )
            self._increment("inserted_bar_count")
            evicted = self._enforce_bound(
                "bars",
                symbol,
                "start_at",
                self.max_bars_per_symbol,
            )
            if evicted:
                self._rebuild_bar_observed_cursor_index(symbol)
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

    def _enforce_bound(
        self,
        table: str,
        symbol: str,
        time_column: str,
        limit: int,
    ) -> int:
        count = int(
            self._connection.execute(
                f"SELECT COUNT(*) FROM {table} WHERE symbol=?", (symbol,)
            ).fetchone()[0]
        )
        excess = max(0, count - limit)
        if not excess:
            return 0
        self._connection.execute(
            f"DELETE FROM {table} WHERE event_id IN ("
            f"SELECT event_id FROM {table} WHERE symbol=? ORDER BY {time_column},event_id LIMIT ?)",
            (symbol, excess),
        )
        self._increment(
            "evicted_bar_count" if table == "bars" else "evicted_quote_count", excess
        )
        return excess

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
        expected = (
            "gap_"
            + canonical_sha256(
                {
                    "symbol": gap.symbol,
                    "event_type": gap.event_type,
                    "start": gap.start_at_utc,
                    "end": gap.end_at_utc,
                    "reason": gap.reason,
                }
            )[:32]
        )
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

    def exact_bar_reference(
        self,
        symbol: str,
        bars: Sequence[MarketBar],
    ) -> dict[str, object]:
        """Prove an ordered observed batch against exact retained SQLite rows."""

        selected = _symbol(symbol, self.symbols)
        ordered = tuple(bars)
        if len(ordered) > self.max_bars_per_symbol:
            raise SessionMarketConflict("bar reference exceeds the buffer bound")
        if path_has_link_component(self.path):
            raise SessionMarketConflict("persistent IEX buffer path contains a link")
        if ordered != tuple(
            sorted(ordered, key=lambda bar: (bar.start_at, bar.event_id))
        ):
            raise SessionMarketConflict("bar reference order differs")
        event_ids = tuple(bar.event_id for bar in ordered)
        if len(event_ids) != len(set(event_ids)):
            raise SessionMarketConflict("bar reference event ids contain duplicates")
        record_sha256s: list[str] = []
        with self._lock:
            for bar in ordered:
                if bar.symbol != selected or bar.feed is not Feed.IEX:
                    raise SessionMarketConflict("bar reference scope differs")
                row = self._connection.execute(
                    "SELECT * FROM bars WHERE event_id=? AND symbol=?",
                    (bar.event_id, selected),
                ).fetchone()
                if row is None:
                    raise SessionMarketConflict("bar reference row is unavailable")
                persisted = self._bar_from_row(row)
                if persisted != bar or str(row["record_sha256"]) != bar.checksum:
                    raise SessionMarketConflict("bar reference row differs")
                record_sha256s.append(bar.checksum)
        material: dict[str, object] = {
            "schema_version": "persistent_iex_bar_reference_v1",
            "session_date": self.lineage.session_date.isoformat(),
            "session_checksum": self.lineage.session_checksum,
            "symbol": selected,
            "event_ids": event_ids,
            "record_sha256s": tuple(record_sha256s),
        }
        return {**material, "reference_sha256": canonical_sha256(material)}

    def _bar_evidence_state_material(
        self,
        *,
        run_id: str,
        symbol: str,
        state: Sequence[BarEvidenceSource | Mapping[str, object]],
    ) -> tuple[dict[str, object], tuple[BarEvidenceSource, ...]]:
        normalized_run_id = _identifier(run_id, "run_id")
        selected = _symbol(symbol, self.symbols)
        sources = _bar_evidence_sources(state)
        material: dict[str, object] = {
            "schema_version": BAR_EVIDENCE_STATE_SCHEMA_VERSION,
            "run_id": normalized_run_id,
            "session_date": self.lineage.session_date.isoformat(),
            "session_checksum": self.lineage.session_checksum,
            "symbol": selected,
            "sources": tuple(source.material() for source in sources),
        }
        return material, sources

    def _bar_evidence_head_from_row(self, row: sqlite3.Row) -> BarEvidenceHead:
        try:
            run_id = _identifier(str(row["run_id"]), "run_id")
            symbol = _symbol(str(row["symbol"]), self.symbols)
            raw_revision = row["revision"]
            raw_state_count = row["state_count"]
            if type(raw_revision) is not int or type(raw_state_count) is not int:
                raise TypeError("bar evidence head integers are invalid")
            revision = raw_revision
            head_sha256 = _sha256(str(row["head_sha256"]), "head_sha256")
            state_count = raw_state_count
            state_lineage_sha256 = _sha256(
                str(row["state_lineage_sha256"]),
                "state_lineage_sha256",
            )
            state_json = str(row["state_json"])
            if len(state_json.encode("utf-8")) > 1_048_576:
                raise ValueError("bar evidence state JSON exceeds its bound")
            decoded = json.loads(state_json)
            if not isinstance(decoded, Mapping) or set(decoded) != {
                "schema_version",
                "run_id",
                "session_date",
                "session_checksum",
                "symbol",
                "sources",
            }:
                raise ValueError("bar evidence state fields are invalid")
            if (
                decoded.get("schema_version") != BAR_EVIDENCE_STATE_SCHEMA_VERSION
                or decoded.get("run_id") != run_id
                or decoded.get("session_date") != self.lineage.session_date.isoformat()
                or decoded.get("session_checksum") != self.lineage.session_checksum
                or decoded.get("symbol") != symbol
                or not isinstance(decoded.get("sources"), list)
            ):
                raise ValueError("bar evidence state scope differs")
            material, sources = self._bar_evidence_state_material(
                run_id=run_id,
                symbol=symbol,
                state=decoded["sources"],
            )
            if (
                canonical_json(material) != state_json
                or _bar_evidence_state_lineage_sha256(sources) != state_lineage_sha256
                or state_count != len(sources)
            ):
                raise ValueError("bar evidence state integrity differs")
            return BarEvidenceHead(
                run_id=run_id,
                symbol=symbol,
                revision=revision,
                head_sha256=head_sha256,
                state_count=state_count,
                state_lineage_sha256=state_lineage_sha256,
                state=tuple(source.material() for source in sources),
            )
        except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
            raise SessionMarketConflict(
                "persistent bar evidence head is invalid"
            ) from exc

    def _validate_bar_evidence_head_bound(self) -> None:
        row = self._connection.execute(
            "SELECT COUNT(*) AS count FROM bar_evidence_heads"
        ).fetchone()
        if row is None:
            raise SessionMarketConflict(
                "persistent bar evidence head count is unavailable"
            )
        count = int(row["count"])
        if count > min(4, len(self.symbols)):
            raise SessionMarketConflict("persistent bar evidence head bound differs")

    def load_bar_evidence_head(
        self,
        *,
        run_id: str,
        symbol: str,
    ) -> BarEvidenceHead | None:
        """Load one exact durable head after recomputing its canonical state."""

        normalized_run_id = _identifier(run_id, "run_id")
        selected = _symbol(symbol, self.symbols)
        with self._lock:
            self._validate_bar_evidence_head_bound()
            row = self._connection.execute(
                "SELECT * FROM bar_evidence_heads WHERE run_id=? AND symbol=?",
                (normalized_run_id, selected),
            ).fetchone()
            return None if row is None else self._bar_evidence_head_from_row(row)

    def bar_evidence_heads(self, *, run_id: str) -> tuple[BarEvidenceHead, ...]:
        """Load the run's unique heads in stable symbol order (at most four)."""

        normalized_run_id = _identifier(run_id, "run_id")
        with self._lock:
            self._validate_bar_evidence_head_bound()
            rows = self._connection.execute(
                "SELECT * FROM bar_evidence_heads WHERE run_id=? ORDER BY symbol",
                (normalized_run_id,),
            ).fetchall()
            if len(rows) > min(4, len(self.symbols)):
                raise SessionMarketConflict(
                    "persistent bar evidence head bound differs"
                )
            heads = tuple(self._bar_evidence_head_from_row(row) for row in rows)
        if len({head.symbol for head in heads}) != len(heads):
            raise SessionMarketConflict("persistent bar evidence heads are not unique")
        return heads

    def compare_and_swap_bar_evidence_head(
        self,
        *,
        run_id: str,
        symbol: str,
        expected_revision: int,
        expected_head_sha256: str | None,
        head_sha256: str,
        state_count: int,
        state_lineage_sha256: str,
        state: Sequence[BarEvidenceSource | Mapping[str, object]],
    ) -> BarEvidenceHead:
        """CAS a file-first immutable head; artifact creation belongs to caller."""

        normalized_run_id = _identifier(run_id, "run_id")
        selected = _symbol(symbol, self.symbols)
        if (
            isinstance(expected_revision, bool)
            or not isinstance(expected_revision, int)
            or not 0 <= expected_revision < 2_048
        ):
            raise ValueError("expected_revision must be in [0, 2047]")
        if expected_revision == 0:
            if expected_head_sha256 is not None:
                raise ValueError("genesis CAS cannot name an expected head")
        elif expected_head_sha256 is None:
            raise ValueError("successor CAS requires an expected head")
        else:
            expected_head_sha256 = _sha256(
                expected_head_sha256,
                "expected_head_sha256",
            )
        new_head_sha256 = _sha256(head_sha256, "head_sha256")
        if expected_head_sha256 == new_head_sha256:
            raise ValueError("successor head must differ from its predecessor")
        material, sources = self._bar_evidence_state_material(
            run_id=normalized_run_id,
            symbol=selected,
            state=state,
        )
        if (
            isinstance(state_count, bool)
            or not isinstance(state_count, int)
            or state_count != len(sources)
        ):
            raise ValueError("state_count differs from the canonical state")
        calculated_lineage = _bar_evidence_state_lineage_sha256(sources)
        if (
            _sha256(
                state_lineage_sha256,
                "state_lineage_sha256",
            )
            != calculated_lineage
        ):
            raise ValueError("state_lineage_sha256 differs from the canonical state")
        state_json = canonical_json(material)
        if len(state_json.encode("utf-8")) > 1_048_576:
            raise ValueError("bar evidence state JSON exceeds its bound")
        revision = expected_revision + 1

        with self._lock:
            try:
                self._connection.execute("BEGIN IMMEDIATE")
                self._validate_bar_evidence_head_bound()
                quarantine = self._validated_revision_inventory().get(selected)
                if quarantine is not None:
                    raise SessionBarRevision(quarantine)
                prior_row = self._connection.execute(
                    "SELECT * FROM bar_evidence_heads WHERE run_id=? AND symbol=?",
                    (normalized_run_id, selected),
                ).fetchone()
                if expected_revision == 0:
                    if prior_row is not None:
                        raise SessionMarketConflict(
                            "bar evidence genesis CAS found an existing head"
                        )
                    count_row = self._connection.execute(
                        "SELECT COUNT(*) FROM bar_evidence_heads"
                    ).fetchone()
                    if count_row is None or int(count_row[0]) >= min(
                        4, len(self.symbols)
                    ):
                        raise SessionMarketConflict(
                            "persistent bar evidence head bound reached"
                        )
                    self._connection.execute(
                        "INSERT INTO bar_evidence_heads VALUES(?,?,?,?,?,?,?)",
                        (
                            normalized_run_id,
                            selected,
                            revision,
                            new_head_sha256,
                            state_count,
                            calculated_lineage,
                            state_json,
                        ),
                    )
                else:
                    if prior_row is None:
                        raise SessionMarketConflict(
                            "bar evidence successor CAS found no prior head"
                        )
                    prior = self._bar_evidence_head_from_row(prior_row)
                    if (
                        prior.revision != expected_revision
                        or prior.head_sha256 != expected_head_sha256
                    ):
                        raise SessionMarketConflict(
                            "bar evidence successor CAS predecessor differs"
                        )
                    cursor = self._connection.execute(
                        "UPDATE bar_evidence_heads SET revision=?,head_sha256=?,"
                        "state_count=?,state_lineage_sha256=?,state_json=? "
                        "WHERE run_id=? AND symbol=? AND revision=? AND head_sha256=?",
                        (
                            revision,
                            new_head_sha256,
                            state_count,
                            calculated_lineage,
                            state_json,
                            normalized_run_id,
                            selected,
                            expected_revision,
                            expected_head_sha256,
                        ),
                    )
                    if cursor.rowcount != 1:
                        raise SessionMarketConflict(
                            "bar evidence successor CAS lost its predecessor"
                        )
                persisted_row = self._connection.execute(
                    "SELECT * FROM bar_evidence_heads WHERE run_id=? AND symbol=?",
                    (normalized_run_id, selected),
                ).fetchone()
                if persisted_row is None:
                    raise SessionMarketConflict(
                        "bar evidence CAS result is unavailable"
                    )
                persisted = self._bar_evidence_head_from_row(persisted_row)
                self._connection.commit()
                return persisted
            except Exception:
                self._connection.rollback()
                raise

    def _validate_bar_evidence_head_v3_bound(self) -> None:
        row = self._connection.execute(
            "SELECT COUNT(*) AS count FROM bar_evidence_heads_v3"
        ).fetchone()
        if row is None or int(row["count"]) > min(4, len(self.symbols)):
            raise SessionMarketConflict("persistent v3 bar evidence head bound differs")

    def _bar_evidence_head_v3_scalar_from_row(
        self,
        row: sqlite3.Row,
    ) -> BarEvidenceHeadV3:
        try:
            integer_names = (
                "revision",
                "state_count",
                "observed_bar_count",
                "imputed_bar_count",
                "maximum_consecutive_imputed_bars",
                "observed_rowid_cursor",
            )
            integers: dict[str, int] = {}
            for name in integer_names:
                value = row[name]
                if type(value) is not int:
                    raise TypeError(f"v3 bar evidence head {name} is invalid")
                integers[name] = value
            return BarEvidenceHeadV3(
                run_id=str(row["run_id"]),
                symbol=str(row["symbol"]),
                revision=integers["revision"],
                head_sha256=str(row["head_sha256"]),
                state_count=integers["state_count"],
                state_lineage_sha256=str(row["state_lineage_sha256"]),
                observed_bar_count=integers["observed_bar_count"],
                imputed_bar_count=integers["imputed_bar_count"],
                maximum_consecutive_imputed_bars=integers[
                    "maximum_consecutive_imputed_bars"
                ],
                observed_rowid_cursor=integers["observed_rowid_cursor"],
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise SessionMarketConflict(
                "persistent v3 bar evidence scalar head is invalid"
            ) from exc

    def _bar_evidence_head_v3_from_row(
        self,
        row: sqlite3.Row,
        *,
        materialize_state: bool,
    ) -> BarEvidenceHeadV3:
        try:
            scalar = self._bar_evidence_head_v3_scalar_from_row(row)
            run_id = scalar.run_id
            symbol = scalar.symbol
            source_stats = self._connection.execute(
                "SELECT COUNT(*) AS source_count,MIN(source_index) AS min_index,"
                "MAX(source_index) AS max_index,"
                "SUM(CASE WHEN source_kind='OBSERVED' THEN 1 ELSE 0 END) "
                "AS observed_count FROM bar_evidence_sources_v3 "
                "WHERE run_id=? AND symbol=?",
                (run_id, symbol),
            ).fetchone()
            run_stats = self._connection.execute(
                "SELECT COALESCE(SUM(run_length),0) AS imputed_count,"
                "COALESCE(MAX(run_length),0) AS maximum_run "
                "FROM bar_evidence_imputed_runs_v3 WHERE run_id=? AND symbol=?",
                (run_id, symbol),
            ).fetchone()
            cursor_row = self._connection.execute(
                "SELECT COALESCE(MAX(b.rowid),0) AS observed_cursor "
                "FROM bar_evidence_sources_v3 AS s JOIN bars AS b "
                "ON b.event_id=s.event_id AND b.symbol=s.symbol "
                "WHERE s.run_id=? AND s.symbol=? AND s.source_kind='OBSERVED'",
                (run_id, symbol),
            ).fetchone()
            if source_stats is None or run_stats is None or cursor_row is None:
                raise ValueError("v3 bar evidence normalized state is unavailable")
            state_count = scalar.state_count
            if (
                int(source_stats["source_count"]) != state_count
                or int(source_stats["min_index"]) != 0
                or int(source_stats["max_index"]) != state_count - 1
                or int(source_stats["observed_count"]) != scalar.observed_bar_count
                or int(run_stats["imputed_count"]) != scalar.imputed_bar_count
                or int(run_stats["maximum_run"])
                != scalar.maximum_consecutive_imputed_bars
                or int(cursor_row["observed_cursor"]) != scalar.observed_rowid_cursor
            ):
                raise ValueError("v3 bar evidence normalized state differs")

            state: tuple[Mapping[str, object], ...] | None = None
            if materialize_state:
                source_rows = self._connection.execute(
                    "SELECT * FROM bar_evidence_sources_v3 "
                    "WHERE run_id=? AND symbol=? ORDER BY source_index",
                    (run_id, symbol),
                ).fetchall()
                sources: list[Mapping[str, object]] = []
                expected_imputed_runs: list[tuple[int, int, int]] = []
                run_start: int | None = None
                for expected_index, source_row in enumerate(source_rows):
                    if source_row["source_index"] != expected_index:
                        raise ValueError("v3 bar evidence source order differs")
                    source = BarEvidenceSource(
                        source_kind=str(source_row["source_kind"]),
                        event_id=str(source_row["event_id"]),
                        record_sha256=str(source_row["record_sha256"]),
                        evidence_sha256=(
                            None
                            if source_row["evidence_sha256"] is None
                            else str(source_row["evidence_sha256"])
                        ),
                    )
                    sources.append(source.material())
                    if source.source_kind == "DERIVED" and run_start is None:
                        run_start = expected_index
                    if source.source_kind == "OBSERVED" and run_start is not None:
                        expected_imputed_runs.append(
                            (run_start, expected_index - 1, expected_index - run_start)
                        )
                        run_start = None
                if run_start is not None:
                    expected_imputed_runs.append(
                        (run_start, state_count - 1, state_count - run_start)
                    )
                persisted_runs = tuple(
                    tuple(
                        int(item[name])
                        for name in (
                            "start_index",
                            "end_index",
                            "run_length",
                        )
                    )
                    for item in self._connection.execute(
                        "SELECT start_index,end_index,run_length "
                        "FROM bar_evidence_imputed_runs_v3 "
                        "WHERE run_id=? AND symbol=? ORDER BY start_index",
                        (run_id, symbol),
                    ).fetchall()
                )
                if tuple(expected_imputed_runs) != persisted_runs:
                    raise ValueError("v3 bar evidence imputed runs differ")
                state = tuple(sources)
            return BarEvidenceHeadV3(
                run_id=run_id,
                symbol=symbol,
                revision=scalar.revision,
                head_sha256=scalar.head_sha256,
                state_count=state_count,
                state_lineage_sha256=scalar.state_lineage_sha256,
                observed_bar_count=scalar.observed_bar_count,
                imputed_bar_count=scalar.imputed_bar_count,
                maximum_consecutive_imputed_bars=(
                    scalar.maximum_consecutive_imputed_bars
                ),
                observed_rowid_cursor=scalar.observed_rowid_cursor,
                state=state,
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise SessionMarketConflict(
                "persistent v3 bar evidence head is invalid"
            ) from exc

    def load_bar_evidence_head_v3(
        self,
        *,
        run_id: str,
        symbol: str,
    ) -> BarEvidenceHeadV3 | None:
        """Load only the scalar v3 cursor/head state used on every poll."""

        normalized_run_id = _identifier(run_id, "run_id")
        selected = _symbol(symbol, self.symbols)
        with self._lock:
            self._validate_bar_evidence_head_v3_bound()
            row = self._connection.execute(
                "SELECT * FROM bar_evidence_heads_v3 WHERE run_id=? AND symbol=?",
                (normalized_run_id, selected),
            ).fetchone()
            return (
                None
                if row is None
                else self._bar_evidence_head_v3_from_row(
                    row,
                    materialize_state=False,
                )
            )

    def bar_evidence_heads_v3(
        self,
        *,
        run_id: str,
    ) -> tuple[BarEvidenceHeadV3, ...]:
        """Materialize ordered source rows exactly once for terminal heads."""

        normalized_run_id = _identifier(run_id, "run_id")
        with self._lock:
            self._validate_bar_evidence_head_v3_bound()
            rows = self._connection.execute(
                "SELECT * FROM bar_evidence_heads_v3 WHERE run_id=? ORDER BY symbol",
                (normalized_run_id,),
            ).fetchall()
            return tuple(
                self._bar_evidence_head_v3_from_row(
                    row,
                    materialize_state=True,
                )
                for row in rows
            )

    def _bar_evidence_source_v3(
        self,
        *,
        run_id: str,
        symbol: str,
        source_index: int,
    ) -> BarEvidenceSource:
        row = self._connection.execute(
            "SELECT * FROM bar_evidence_sources_v3 "
            "WHERE run_id=? AND symbol=? AND source_index=?",
            (run_id, symbol, source_index),
        ).fetchone()
        if row is None:
            raise SessionMarketConflict("v3 bar evidence source is unavailable")
        return BarEvidenceSource(
            source_kind=str(row["source_kind"]),
            event_id=str(row["event_id"]),
            record_sha256=str(row["record_sha256"]),
            evidence_sha256=(
                None if row["evidence_sha256"] is None else str(row["evidence_sha256"])
            ),
        )

    def _validate_observed_bar_v3(self, *, symbol: str, bar: MarketBar) -> int:
        row = self._connection.execute(
            "SELECT rowid,* FROM bars WHERE event_id=? AND symbol=?",
            (bar.event_id, symbol),
        ).fetchone()
        if row is None:
            raise SessionMarketConflict("v3 observed bar row is unavailable")
        persisted = self._bar_from_row(row)
        if persisted != bar or str(row["record_sha256"]) != bar.checksum:
            raise SessionMarketConflict("v3 observed bar row differs")
        return int(row["rowid"])

    def _project_v3_maximum_imputed_run(
        self,
        *,
        run_id: str,
        symbol: str,
        base_count: int,
        replacements: Sequence[BarEvidenceReplacementV3],
        appended_bars: Sequence[MarketBar],
    ) -> int:
        affected: dict[int, tuple[int, int]] = {}
        observed_replacement_indices = {
            replacement.index
            for replacement in replacements
            if not bar_is_imputed(replacement.bar)
        }
        for index in sorted(observed_replacement_indices):
            row = self._connection.execute(
                "SELECT start_index,end_index FROM bar_evidence_imputed_runs_v3 "
                "WHERE run_id=? AND symbol=? AND start_index<=? AND end_index>=?",
                (run_id, symbol, index, index),
            ).fetchone()
            if row is None:
                raise SessionMarketConflict(
                    "v3 replacement does not name a persisted derived run"
                )
            affected[int(row["start_index"])] = (
                int(row["start_index"]),
                int(row["end_index"]),
            )

        excluded_starts = tuple(sorted(affected))
        query = (
            "SELECT run_length FROM bar_evidence_imputed_runs_v3 "
            "WHERE run_id=? AND symbol=?"
        )
        values: list[object] = [run_id, symbol]
        if excluded_starts:
            query += (
                " AND start_index NOT IN ("
                + ",".join("?" for _ in excluded_starts)
                + ")"
            )
            values.extend(excluded_starts)
        query += " ORDER BY run_length DESC,start_index LIMIT 1"
        row = self._connection.execute(query, values).fetchone()
        maximum = 0 if row is None else int(row["run_length"])

        simulated_runs: list[tuple[int, int]] = []
        for start, end in affected.values():
            cuts = sorted(
                index for index in observed_replacement_indices if start <= index <= end
            )
            cursor = start
            for cut in cuts:
                if cursor <= cut - 1:
                    simulated_runs.append((cursor, cut - 1))
                cursor = cut + 1
            if cursor <= end:
                simulated_runs.append((cursor, end))
        maximum = max((maximum, *(end - start + 1 for start, end in simulated_runs)))

        tail_length = 0
        if base_count:
            for start, end in simulated_runs:
                if end == base_count - 1:
                    tail_length = end - start + 1
                    break
            else:
                row = self._connection.execute(
                    "SELECT run_length FROM bar_evidence_imputed_runs_v3 "
                    "WHERE run_id=? AND symbol=? AND end_index=?",
                    (run_id, symbol, base_count - 1),
                ).fetchone()
                tail_length = 0 if row is None else int(row["run_length"])
        for bar in appended_bars:
            if bar_is_imputed(bar):
                tail_length += 1
                maximum = max(maximum, tail_length)
            else:
                tail_length = 0
        return maximum

    def plan_bar_evidence_delta_v3(
        self,
        *,
        run_id: str,
        symbol: str,
        prior_head: BarEvidenceHeadV3 | None,
        bars: Sequence[MarketBar],
    ) -> BarEvidenceDeltaPlanV3:
        """Plan constant-work repeats and validate only new/repaired sources."""

        normalized_run_id = _identifier(run_id, "run_id")
        selected = _symbol(symbol, self.symbols)
        ordered = bars if isinstance(bars, tuple) else tuple(bars)
        if not ordered or len(ordered) > 500:
            raise SessionMarketConflict("v3 bar evidence batch is outside its bound")
        if path_has_link_component(self.path):
            raise SessionMarketConflict("persistent IEX buffer path contains a link")
        first = ordered[0]
        last = ordered[-1]
        if (
            first.symbol != selected
            or last.symbol != selected
            or first.feed is not Feed.IEX
            or last.feed is not Feed.IEX
        ):
            raise SessionMarketConflict("v3 bar evidence batch scope differs")

        with self._lock:
            persisted_head = self._bar_evidence_head_v3_with_revision_fence(
                run_id=normalized_run_id,
                symbol=selected,
            )
            if persisted_head != prior_head:
                raise SessionMarketConflict("v3 bar evidence plan predecessor differs")
            base_count = 0 if prior_head is None else prior_head.state_count
            if len(ordered) < base_count:
                raise SessionMarketConflict("v3 bar evidence cannot shrink")
            cutoff_start_at = _utc_text(last.start_at)
            cursor_row = self._connection.execute(
                "SELECT eligible.start_at AS eligible_start_at,"
                "cursor_index.cutoff_start_at AS indexed_cutoff_start_at,"
                "cursor_index.observed_rowid_cursor AS observed_cursor,"
                "cursor_index.cursor_event_id AS indexed_event_id,"
                "cursor_index.cursor_record_sha256 AS indexed_record_sha256,"
                "cursor_bar.symbol AS cursor_symbol,"
                "cursor_bar.event_id AS cursor_event_id,"
                "cursor_bar.record_sha256 AS cursor_record_sha256 "
                "FROM (SELECT (SELECT start_at FROM bars "
                "WHERE symbol=? AND start_at<=? "
                "ORDER BY start_at DESC LIMIT 1) AS start_at) eligible "
                "LEFT JOIN bar_observed_cursors_v3 cursor_index "
                "ON cursor_index.symbol=? "
                "AND cursor_index.cutoff_start_at=eligible.start_at "
                "LEFT JOIN bars cursor_bar "
                "ON cursor_bar.rowid=cursor_index.observed_rowid_cursor",
                (selected, cutoff_start_at, selected),
            ).fetchone()
            if cursor_row is None:
                raise SessionMarketConflict("v3 observed cursor is unavailable")
            eligible_start_at = cursor_row["eligible_start_at"]
            if eligible_start_at is None:
                if any(
                    cursor_row[name] is not None
                    for name in (
                        "indexed_cutoff_start_at",
                        "observed_cursor",
                        "indexed_event_id",
                        "indexed_record_sha256",
                        "cursor_symbol",
                        "cursor_event_id",
                        "cursor_record_sha256",
                    )
                ):
                    raise SessionMarketConflict(
                        "v3 empty observed cursor index differs"
                    )
                observed_cursor = 0
            else:
                if (
                    cursor_row["indexed_cutoff_start_at"] != eligible_start_at
                    or cursor_row["observed_cursor"] is None
                    or cursor_row["cursor_symbol"] != selected
                    or cursor_row["indexed_event_id"] != cursor_row["cursor_event_id"]
                    or cursor_row["indexed_record_sha256"]
                    != cursor_row["cursor_record_sha256"]
                ):
                    raise SessionMarketConflict(
                        "v3 observed cursor index integrity differs"
                    )
                observed_cursor = int(cursor_row["observed_cursor"])
            prior_cursor = 0 if prior_head is None else prior_head.observed_rowid_cursor
            if observed_cursor < prior_cursor:
                raise SessionMarketConflict("v3 observed cursor regressed")
            if len(ordered) == base_count and observed_cursor == prior_cursor:
                assert prior_head is not None
                return BarEvidenceDeltaPlanV3(
                    prior_head=prior_head,
                    observed_rowid_cursor=observed_cursor,
                    replacements=(),
                    appended_bars=(),
                    observed_bar_count=prior_head.observed_bar_count,
                    imputed_bar_count=prior_head.imputed_bar_count,
                    maximum_consecutive_imputed_bars=(
                        prior_head.maximum_consecutive_imputed_bars
                    ),
                )

            new_observed_rows = self._connection.execute(
                "SELECT rowid,* FROM bars WHERE symbol=? AND rowid>? AND start_at<=? "
                "ORDER BY rowid",
                (selected, prior_cursor, _utc_text(last.start_at)),
            ).fetchall()
            replacement_by_index: dict[int, BarEvidenceReplacementV3] = {}
            for observed_row in new_observed_rows:
                observed = self._bar_from_row(observed_row)
                elapsed = observed.start_at - first.start_at
                elapsed_seconds = elapsed.total_seconds()
                if elapsed_seconds < 0 or elapsed_seconds % 60:
                    raise SessionMarketConflict("v3 observed bar grid differs")
                index = int(elapsed_seconds // 60)
                if index >= len(ordered) or ordered[index] != observed:
                    raise SessionMarketConflict("v3 normalized observed bar differs")
                if index >= base_count:
                    continue
                scan_index = index
                while scan_index < base_count:
                    prior_source = self._bar_evidence_source_v3(
                        run_id=normalized_run_id,
                        symbol=selected,
                        source_index=scan_index,
                    )
                    if scan_index > index and prior_source.source_kind == "OBSERVED":
                        break
                    current_bar = ordered[scan_index]
                    current_kind = (
                        "DERIVED" if bar_is_imputed(current_bar) else "OBSERVED"
                    )
                    if current_kind == "OBSERVED":
                        self._validate_observed_bar_v3(
                            symbol=selected,
                            bar=current_bar,
                        )
                    if (
                        prior_source.source_kind != current_kind
                        or prior_source.event_id != current_bar.event_id
                        or prior_source.record_sha256 != current_bar.checksum
                    ):
                        if prior_source.source_kind == "OBSERVED":
                            raise SessionMarketConflict(
                                "v3 observed canonical source cannot be replaced"
                            )
                        replacement_by_index[scan_index] = BarEvidenceReplacementV3(
                            index=scan_index,
                            prior_source_sha256=canonical_sha256(
                                prior_source.material()
                            ),
                            bar=current_bar,
                        )
                        if len(replacement_by_index) > 120:
                            raise SessionMarketConflict(
                                "v3 bar evidence replacement bound exceeded"
                            )
                    scan_index += 1

            appended = ordered[base_count:]
            previous_bar = ordered[base_count - 1] if base_count else None
            for bar in appended:
                if bar.symbol != selected or bar.feed is not Feed.IEX:
                    raise SessionMarketConflict("v3 appended bar scope differs")
                if previous_bar is not None and (
                    bar.start_at != previous_bar.end_at
                    or bar.start_at <= previous_bar.start_at
                ):
                    raise SessionMarketConflict("v3 appended bar order differs")
                if not bar_is_imputed(bar):
                    self._validate_observed_bar_v3(symbol=selected, bar=bar)
                previous_bar = bar

            replacements = tuple(
                replacement_by_index[index] for index in sorted(replacement_by_index)
            )
            prior_observed = 0 if prior_head is None else prior_head.observed_bar_count
            prior_imputed = 0 if prior_head is None else prior_head.imputed_bar_count
            repaired_to_observed = sum(
                not bar_is_imputed(replacement.bar) for replacement in replacements
            )
            appended_observed = sum(not bar_is_imputed(bar) for bar in appended)
            appended_imputed = len(appended) - appended_observed
            observed_count = prior_observed + repaired_to_observed + appended_observed
            imputed_count = prior_imputed - repaired_to_observed + appended_imputed
            maximum_run = self._project_v3_maximum_imputed_run(
                run_id=normalized_run_id,
                symbol=selected,
                base_count=base_count,
                replacements=replacements,
                appended_bars=appended,
            )
            return BarEvidenceDeltaPlanV3(
                prior_head=prior_head,
                observed_rowid_cursor=observed_cursor,
                replacements=replacements,
                appended_bars=appended,
                observed_bar_count=observed_count,
                imputed_bar_count=imputed_count,
                maximum_consecutive_imputed_bars=maximum_run,
            )

    def _replace_imputed_run_index_v3(
        self,
        *,
        run_id: str,
        symbol: str,
        source_index: int,
    ) -> None:
        row = self._connection.execute(
            "SELECT start_index,end_index FROM bar_evidence_imputed_runs_v3 "
            "WHERE run_id=? AND symbol=? AND start_index<=? AND end_index>=?",
            (run_id, symbol, source_index, source_index),
        ).fetchone()
        if row is None:
            raise SessionMarketConflict(
                "v3 observed repair does not name a derived run"
            )
        start = int(row["start_index"])
        end = int(row["end_index"])
        self._connection.execute(
            "DELETE FROM bar_evidence_imputed_runs_v3 "
            "WHERE run_id=? AND symbol=? AND start_index=?",
            (run_id, symbol, start),
        )
        for replacement_start, replacement_end in (
            (start, source_index - 1),
            (source_index + 1, end),
        ):
            if replacement_start <= replacement_end:
                self._connection.execute(
                    "INSERT INTO bar_evidence_imputed_runs_v3 VALUES(?,?,?,?,?)",
                    (
                        run_id,
                        symbol,
                        replacement_start,
                        replacement_end,
                        replacement_end - replacement_start + 1,
                    ),
                )

    def _append_imputed_run_source_v3(
        self,
        *,
        run_id: str,
        symbol: str,
        source_index: int,
        source_kind: str,
    ) -> None:
        if source_kind == "OBSERVED":
            return
        prior = self._connection.execute(
            "SELECT start_index,end_index FROM bar_evidence_imputed_runs_v3 "
            "WHERE run_id=? AND symbol=? AND end_index=?",
            (run_id, symbol, source_index - 1),
        ).fetchone()
        if prior is None:
            self._connection.execute(
                "INSERT INTO bar_evidence_imputed_runs_v3 VALUES(?,?,?,?,?)",
                (run_id, symbol, source_index, source_index, 1),
            )
            return
        start = int(prior["start_index"])
        self._connection.execute(
            "UPDATE bar_evidence_imputed_runs_v3 "
            "SET end_index=?,run_length=? "
            "WHERE run_id=? AND symbol=? AND start_index=?",
            (
                source_index,
                source_index - start + 1,
                run_id,
                symbol,
                start,
            ),
        )

    def compare_and_swap_bar_evidence_head_v3(
        self,
        *,
        run_id: str,
        symbol: str,
        expected_revision: int,
        expected_head_sha256: str | None,
        head_sha256: str,
        state_lineage_sha256: str,
        observed_rowid_cursor: int,
        replacements: Sequence[Mapping[str, object]],
        appended_sources: Sequence[BarEvidenceSource | Mapping[str, object]],
        observed_bar_count: int,
        imputed_bar_count: int,
        maximum_consecutive_imputed_bars: int,
        lineage_material: Mapping[str, object],
    ) -> BarEvidenceHeadV3:
        """Transactionally apply only the v3 replacements and appends."""

        normalized_run_id = _identifier(run_id, "run_id")
        selected = _symbol(symbol, self.symbols)
        if (
            isinstance(expected_revision, bool)
            or not isinstance(expected_revision, int)
            or not 0 <= expected_revision < 2_048
        ):
            raise ValueError("expected_revision must be in [0, 2047]")
        if expected_revision == 0:
            if expected_head_sha256 is not None:
                raise ValueError("v3 genesis CAS cannot name an expected head")
        elif expected_head_sha256 is None:
            raise ValueError("v3 successor CAS requires an expected head")
        else:
            expected_head_sha256 = _sha256(
                expected_head_sha256,
                "expected_head_sha256",
            )
        new_head_sha256 = _sha256(head_sha256, "head_sha256")
        selected_lineage_sha256 = _sha256(
            state_lineage_sha256,
            "state_lineage_sha256",
        )
        if expected_head_sha256 == new_head_sha256:
            raise ValueError("v3 successor head must differ from its predecessor")
        if (
            isinstance(observed_rowid_cursor, bool)
            or not isinstance(observed_rowid_cursor, int)
            or observed_rowid_cursor < 0
        ):
            raise ValueError("v3 observed rowid cursor is invalid")

        normalized_replacements: list[
            tuple[int, str, BarEvidenceSource, dict[str, object]]
        ] = []
        for raw in replacements:
            if not isinstance(raw, Mapping) or set(raw) != {
                "index",
                "prior_source_sha256",
                "new_source",
            }:
                raise ValueError("v3 replacement fields are invalid")
            index = raw["index"]
            if (
                isinstance(index, bool)
                or not isinstance(index, int)
                or not 0 <= index < 500
            ):
                raise ValueError("v3 replacement index is invalid")
            prior_digest = _sha256(
                str(raw["prior_source_sha256"]),
                "prior_source_sha256",
            )
            raw_source = raw["new_source"]
            if not isinstance(raw_source, Mapping):
                raise ValueError("v3 replacement source is invalid")
            source = _bar_evidence_sources((raw_source,))[0]
            material = {
                "index": index,
                "prior_source_sha256": prior_digest,
                "new_source": source.material(),
            }
            normalized_replacements.append((index, prior_digest, source, material))
        if len(normalized_replacements) > 120:
            raise ValueError("v3 replacement bound exceeded")
        if [item[0] for item in normalized_replacements] != sorted(
            {item[0] for item in normalized_replacements}
        ):
            raise ValueError("v3 replacements must be unique and ordered")
        normalized_appends = _bar_evidence_sources(appended_sources)

        required_lineage_fields = {
            "schema_version",
            "previous_lineage_sha256",
            "previous_bar_batch_sha256",
            "run_id",
            "session_date",
            "session_checksum",
            "calendar_sha256",
            "specification_sha256",
            "manifest_byte_sha256",
            "risk_policy_sha256",
            "strategy_id",
            "strategy_version",
            "model_id",
            "symbol",
            "feed",
            "buffer_relative_path",
            "revision",
            "base_bar_count",
            "replacements",
            "appended_sources",
            "result_bar_count",
        }
        if set(lineage_material) != required_lineage_fields:
            raise ValueError("v3 revision lineage fields are invalid")
        revision = expected_revision + 1
        empty_lineage = canonical_sha256(
            {
                "schema_version": BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION,
                "revision": 0,
                "source_count": 0,
            }
        )
        previous_lineage = (
            empty_lineage
            if expected_revision == 0
            else str(lineage_material["previous_lineage_sha256"])
        )
        base_count = lineage_material["base_bar_count"]
        if isinstance(base_count, bool) or not isinstance(base_count, int):
            raise ValueError("v3 lineage base_bar_count is invalid")
        result_count = base_count + len(normalized_appends)
        expected_scope = {
            "schema_version": BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION,
            "previous_lineage_sha256": previous_lineage,
            "previous_bar_batch_sha256": expected_head_sha256,
            "run_id": normalized_run_id,
            "session_date": self.lineage.session_date.isoformat(),
            "session_checksum": self.lineage.session_checksum,
            "calendar_sha256": str(lineage_material["calendar_sha256"]),
            "specification_sha256": self.lineage.specification_sha256,
            "manifest_byte_sha256": self.lineage.manifest_byte_sha256,
            "risk_policy_sha256": self.lineage.risk_policy_sha256,
            "strategy_id": self.lineage.strategy_id,
            "strategy_version": str(lineage_material["strategy_version"]),
            "model_id": self.lineage.model_id,
            "symbol": selected,
            "feed": Feed.IEX.value,
            "buffer_relative_path": str(lineage_material["buffer_relative_path"]),
            "revision": revision,
            "base_bar_count": base_count,
            "replacements": tuple(item[3] for item in normalized_replacements),
            "appended_sources": tuple(
                source.material() for source in normalized_appends
            ),
            "result_bar_count": result_count,
        }
        for digest_name in (
            "previous_lineage_sha256",
            "calendar_sha256",
            "specification_sha256",
            "manifest_byte_sha256",
            "risk_policy_sha256",
        ):
            _sha256(str(expected_scope[digest_name]), digest_name)
        _identifier(str(expected_scope["strategy_version"]), "strategy_version")
        relative_path = str(expected_scope["buffer_relative_path"])
        if (
            not relative_path
            or relative_path.startswith(("/", "\\"))
            or ":" in relative_path
            or ".." in relative_path.replace("\\", "/").split("/")
        ):
            raise ValueError("v3 buffer relative path is invalid")
        if dict(lineage_material) != expected_scope:
            raise ValueError("v3 revision lineage scope differs")
        if canonical_sha256(expected_scope) != selected_lineage_sha256:
            raise ValueError("v3 revision lineage digest differs")
        if lineage_material["result_bar_count"] != result_count:
            raise ValueError("v3 lineage result count differs")

        with self._lock:
            try:
                self._connection.execute("BEGIN IMMEDIATE")
                self._validate_bar_evidence_head_v3_bound()
                prior_head = self._bar_evidence_head_v3_with_revision_fence(
                    run_id=normalized_run_id,
                    symbol=selected,
                )
                if expected_revision == 0:
                    if prior_head is not None or base_count != 0:
                        raise SessionMarketConflict(
                            "v3 genesis CAS found an existing predecessor"
                        )
                    count_row = self._connection.execute(
                        "SELECT COUNT(*) FROM bar_evidence_heads_v3"
                    ).fetchone()
                    if count_row is None or int(count_row[0]) >= min(
                        4, len(self.symbols)
                    ):
                        raise SessionMarketConflict(
                            "persistent v3 bar evidence head bound reached"
                        )
                else:
                    if (
                        prior_head is None
                        or prior_head.revision != expected_revision
                        or prior_head.head_sha256 != expected_head_sha256
                        or prior_head.state_lineage_sha256 != previous_lineage
                        or prior_head.state_count != base_count
                    ):
                        raise SessionMarketConflict(
                            "v3 successor CAS predecessor differs"
                        )

                calculated_observed = (
                    0 if prior_head is None else prior_head.observed_bar_count
                )
                calculated_imputed = (
                    0 if prior_head is None else prior_head.imputed_bar_count
                )
                calculated_cursor = (
                    0 if prior_head is None else prior_head.observed_rowid_cursor
                )

                for index, prior_digest, source, _material in normalized_replacements:
                    if index >= base_count:
                        raise SessionMarketConflict(
                            "v3 replacement index exceeds the predecessor"
                        )
                    prior_source = self._bar_evidence_source_v3(
                        run_id=normalized_run_id,
                        symbol=selected,
                        source_index=index,
                    )
                    if (
                        prior_source.source_kind != "DERIVED"
                        or canonical_sha256(prior_source.material()) != prior_digest
                    ):
                        raise SessionMarketConflict(
                            "v3 replacement predecessor source differs"
                        )
                    if source.source_kind == "OBSERVED":
                        observed_row = self._connection.execute(
                            "SELECT rowid,record_sha256 FROM bars "
                            "WHERE event_id=? AND symbol=?",
                            (source.event_id, selected),
                        ).fetchone()
                        if (
                            observed_row is None
                            or str(observed_row["record_sha256"])
                            != source.record_sha256
                        ):
                            raise SessionMarketConflict(
                                "v3 replacement observed source differs"
                            )
                        self._replace_imputed_run_index_v3(
                            run_id=normalized_run_id,
                            symbol=selected,
                            source_index=index,
                        )
                        calculated_observed += 1
                        calculated_imputed -= 1
                        calculated_cursor = max(
                            calculated_cursor,
                            int(observed_row["rowid"]),
                        )
                    self._connection.execute(
                        "UPDATE bar_evidence_sources_v3 SET source_kind=?,"
                        "event_id=?,record_sha256=?,evidence_sha256=? "
                        "WHERE run_id=? AND symbol=? AND source_index=?",
                        (
                            source.source_kind,
                            source.event_id,
                            source.record_sha256,
                            source.evidence_sha256,
                            normalized_run_id,
                            selected,
                            index,
                        ),
                    )

                for offset, source in enumerate(normalized_appends):
                    index = base_count + offset
                    if source.source_kind == "OBSERVED":
                        observed_row = self._connection.execute(
                            "SELECT rowid,record_sha256 FROM bars "
                            "WHERE event_id=? AND symbol=?",
                            (source.event_id, selected),
                        ).fetchone()
                        if (
                            observed_row is None
                            or str(observed_row["record_sha256"])
                            != source.record_sha256
                        ):
                            raise SessionMarketConflict(
                                "v3 appended observed source differs"
                            )
                        calculated_observed += 1
                        calculated_cursor = max(
                            calculated_cursor,
                            int(observed_row["rowid"]),
                        )
                    else:
                        calculated_imputed += 1
                    self._connection.execute(
                        "INSERT INTO bar_evidence_sources_v3 VALUES(?,?,?,?,?,?,?)",
                        (
                            normalized_run_id,
                            selected,
                            index,
                            source.source_kind,
                            source.event_id,
                            source.record_sha256,
                            source.evidence_sha256,
                        ),
                    )
                    self._append_imputed_run_source_v3(
                        run_id=normalized_run_id,
                        symbol=selected,
                        source_index=index,
                        source_kind=source.source_kind,
                    )

                maximum_row = self._connection.execute(
                    "SELECT run_length FROM bar_evidence_imputed_runs_v3 "
                    "WHERE run_id=? AND symbol=? "
                    "ORDER BY run_length DESC,start_index LIMIT 1",
                    (normalized_run_id, selected),
                ).fetchone()
                calculated_maximum = (
                    0 if maximum_row is None else int(maximum_row["run_length"])
                )
                if (
                    calculated_observed + calculated_imputed != result_count
                    or calculated_observed != observed_bar_count
                    or calculated_imputed != imputed_bar_count
                    or calculated_maximum != maximum_consecutive_imputed_bars
                    or calculated_cursor != observed_rowid_cursor
                ):
                    raise SessionMarketConflict("v3 CAS result summary differs")

                head_values = (
                    normalized_run_id,
                    selected,
                    revision,
                    new_head_sha256,
                    result_count,
                    selected_lineage_sha256,
                    observed_bar_count,
                    imputed_bar_count,
                    maximum_consecutive_imputed_bars,
                    observed_rowid_cursor,
                )
                if expected_revision == 0:
                    self._connection.execute(
                        "INSERT INTO bar_evidence_heads_v3 VALUES(?,?,?,?,?,?,?,?,?,?)",
                        head_values,
                    )
                else:
                    cursor = self._connection.execute(
                        "UPDATE bar_evidence_heads_v3 SET revision=?,head_sha256=?,"
                        "state_count=?,state_lineage_sha256=?,observed_bar_count=?,"
                        "imputed_bar_count=?,maximum_consecutive_imputed_bars=?,"
                        "observed_rowid_cursor=? WHERE run_id=? AND symbol=? "
                        "AND revision=? AND head_sha256=?",
                        (
                            revision,
                            new_head_sha256,
                            result_count,
                            selected_lineage_sha256,
                            observed_bar_count,
                            imputed_bar_count,
                            maximum_consecutive_imputed_bars,
                            observed_rowid_cursor,
                            normalized_run_id,
                            selected,
                            expected_revision,
                            expected_head_sha256,
                        ),
                    )
                    if cursor.rowcount != 1:
                        raise SessionMarketConflict(
                            "v3 successor CAS lost its predecessor"
                        )
                persisted_row = self._connection.execute(
                    "SELECT * FROM bar_evidence_heads_v3 WHERE run_id=? AND symbol=?",
                    (normalized_run_id, selected),
                ).fetchone()
                if persisted_row is None:
                    raise SessionMarketConflict("v3 CAS result is unavailable")
                persisted = self._bar_evidence_head_v3_scalar_from_row(persisted_row)
                self._connection.commit()
                return persisted
            except sqlite3.IntegrityError as exc:
                self._connection.rollback()
                raise SessionMarketConflict(
                    "v3 CAS normalized state conflicts"
                ) from exc
            except Exception:
                self._connection.rollback()
                raise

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

    def _connection_event(
        self, event_type: str, observed_at: datetime, reason: str
    ) -> str:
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
                    raise SessionMarketConflict("persisted connection evidence differs")
                connection_types.append(str(row["event_type"]))
                connection_hashes.append(str(row["record_sha256"]))
            connection_count = sum(
                value == "CONNECTION_ATTEMPT" for value in connection_types
            )
            disconnect_count = sum(
                value == "DISCONNECTED" for value in connection_types
            )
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
        try:
            return self.buffer.ingest_bar(bar, origin="stream")
        except SessionBarRevision:
            # The durable per-symbol decision fence must not kill other callbacks.
            return IngestDisposition.QUARANTINED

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
        selected = (
            self.symbols
            if symbols is None
            else tuple(dict.fromkeys(_symbol(item, self.symbols) for item in symbols))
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
                            disposition = self.buffer.ingest_bar(bar, origin=origins[0])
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
                        prior_quote = self.buffer.latest_quote(
                            symbol, as_of_utc=through
                        )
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
            if isinstance(error, SessionBarRevision):
                raise error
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
        self.buffer.require_symbol_not_quarantined(selected)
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
                left.end_at == right.start_at for left, right in zip(cached, cached[1:])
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
    "BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION",
    "BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION",
    "BAR_EVIDENCE_STATE_SCHEMA_VERSION",
    "BUFFER_SCHEMA_VERSION",
    "BarEvidenceDeltaPlanV3",
    "BarEvidenceHead",
    "BarEvidenceHeadV3",
    "BarEvidenceReplacementV3",
    "BarEvidenceSource",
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
