"""Canonical, point-in-time market-data records for V4.

This module is deliberately provider-neutral and performs no I/O.  Live data,
historical data, and replay must all construct the same immutable records so
feed, timestamp, checksum, and gap invariants are enforced in one place.
"""

from __future__ import annotations

import base64
import hashlib
import json
import math
import re
from dataclasses import dataclass, fields, is_dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from types import MappingProxyType
from typing import Any, Iterable, Mapping


UTC = timezone.utc
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CORE_LINEAGE_ID_RE = re.compile(r"^(?:config|risk)_[0-9a-f]{8,64}$")


class DataIntegrityError(ValueError):
    """Base class for fail-closed data-integrity failures."""


class FeedIntegrityError(DataIntegrityError):
    """Raised when feed provenance is missing, delayed, or inconsistent."""


class TimestampIntegrityError(DataIntegrityError):
    """Raised for naive, future, or causally invalid timestamps."""


class DataGapError(DataIntegrityError):
    """Raised when a stream sequence has an unresolved gap."""


class DuplicateEventError(DataIntegrityError):
    """Raised when an event or sequence is observed more than once."""


class OutOfOrderEventError(DataIntegrityError):
    """Raised when stream sequence or availability time goes backwards."""


class StaleDataError(DataIntegrityError):
    """Raised when a decision attempts to consume stale data."""


class ChecksumMismatchError(DataIntegrityError):
    """Raised when durable payload data no longer matches its checksum."""


class Feed(str, Enum):
    IEX = "iex"
    SIP = "sip"


def require_feed(value: Feed | str) -> Feed:
    """Return an exact decision-grade feed or fail closed.

    ``delayed_sip`` is rejected explicitly.  Unknown values are never mapped or
    silently replaced with a default.
    """

    if isinstance(value, Feed):
        return value
    if not isinstance(value, str):
        raise FeedIntegrityError("feed must be exactly 'iex' or 'sip'")
    normalized = value.strip().lower()
    if normalized == "delayed_sip":
        raise FeedIntegrityError("delayed_sip is forbidden for decisions")
    try:
        return Feed(normalized)
    except ValueError as exc:
        raise FeedIntegrityError(
            f"unapproved feed {value!r}; expected exactly 'iex' or 'sip'"
        ) from exc


def require_utc(value: datetime, field_name: str = "timestamp") -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise TimestampIntegrityError(f"{field_name} must be timezone-aware")
    offset = value.utcoffset()
    if offset is None:
        raise TimestampIntegrityError(f"{field_name} must have a UTC offset")
    return value.astimezone(UTC)


def _require_nonempty(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DataIntegrityError(f"{field_name} must be a non-empty string")
    return value.strip()


def _require_sha256(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        raise DataIntegrityError(f"{field_name} must be lowercase SHA-256 hex")
    return value


def _canonicalize(value: Any) -> Any:
    """Convert supported values to a type-tagged, deterministic JSON shape."""

    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise DataIntegrityError("non-finite Decimal is not canonical")
        return {"$decimal": format(value, "f")}
    if isinstance(value, float):
        if not math.isfinite(value):
            raise DataIntegrityError("non-finite float is not canonical")
        return {"$float": format(value, ".17g")}
    if isinstance(value, datetime):
        return {"$datetime_utc": require_utc(value).isoformat()}
    if isinstance(value, timedelta):
        return {
            "$timedelta": {
                "days": value.days,
                "seconds": value.seconds,
                "microseconds": value.microseconds,
            }
        }
    if isinstance(value, date):
        return {"$date": value.isoformat()}
    if isinstance(value, Enum):
        return _canonicalize(value.value)
    if isinstance(value, bytes):
        return {"$bytes_b64": base64.b64encode(value).decode("ascii")}
    if is_dataclass(value):
        return {
            field.name: _canonicalize(getattr(value, field.name))
            for field in fields(value)
            if not field.name.startswith("_")
        }
    if isinstance(value, Mapping):
        canonical: dict[str, Any] = {}
        for key in sorted(value):
            if not isinstance(key, str):
                raise DataIntegrityError("canonical mapping keys must be strings")
            canonical[key] = _canonicalize(value[key])
        return canonical
    if isinstance(value, (tuple, list)):
        return [_canonicalize(item) for item in value]
    if isinstance(value, (set, frozenset)):
        items = [_canonicalize(item) for item in value]
        return sorted(
            items,
            key=lambda item: json.dumps(
                item, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            ),
        )
    raise TypeError(f"unsupported canonical value type: {type(value).__name__}")


def canonical_json(value: Any) -> str:
    return json.dumps(
        _canonicalize(value),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def canonical_sha256(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def canonical_lineage_hash(value: str) -> str:
    """Return the one durable SHA-256 representation for lineage IDs.

    Core configuration objects expose bounded ``config_<digest>`` and
    ``risk_<digest>`` identifiers because those are convenient in logs and
    domain records.  Event and dataset lineage is persisted as full SHA-256.
    This adapter is the only conversion between the two representations; it
    never truncates a full hash and never accepts an unknown prefix.
    """

    if isinstance(value, str) and _SHA256_RE.fullmatch(value):
        return value
    if not isinstance(value, str) or not _CORE_LINEAGE_ID_RE.fullmatch(value):
        raise DataIntegrityError(
            "lineage must be full SHA-256 or a core config_/risk_ digest ID"
        )
    # This is intentionally the same raw-string expansion used by RunManifest;
    # a given bounded core ID therefore has one full lineage hash everywhere.
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise DataIntegrityError("event payload mapping keys must be strings")
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_freeze(item) for item in value)
    return value


@dataclass(frozen=True, slots=True)
class EventEnvelope:
    """Canonical immutable event envelope shared by live and replay paths."""

    event_id: str
    event_type: str
    schema_version: str
    provider: str
    feed: Feed | str
    exchange_timestamp: datetime
    provider_received_at: datetime
    ingested_at: datetime
    available_at: datetime
    run_id: str
    session_id: str
    code_version: str
    config_hash: str
    risk_policy_hash: str
    payload: Mapping[str, Any]
    symbol: str | None = None
    asset_class: str | None = "us_equity"
    sequence: int | None = None
    deduplication_key: str | None = None
    strategy_id: str | None = None
    model_id: str | None = None
    prompt_id: str | None = None
    redaction_class: str = "none"
    retention_class: str = "derived"
    payload_checksum: str | None = None

    def __post_init__(self) -> None:
        for name in (
            "event_id",
            "event_type",
            "schema_version",
            "provider",
            "run_id",
            "session_id",
            "code_version",
            "redaction_class",
            "retention_class",
        ):
            object.__setattr__(self, name, _require_nonempty(getattr(self, name), name))
        object.__setattr__(self, "feed", require_feed(self.feed))
        if self.symbol is not None:
            object.__setattr__(self, "symbol", _require_nonempty(self.symbol, "symbol").upper())
        for name in (
            "asset_class",
            "deduplication_key",
            "strategy_id",
            "model_id",
            "prompt_id",
        ):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, _require_nonempty(value, name))
        if self.sequence is not None and self.sequence < 0:
            raise DataIntegrityError("sequence must be non-negative")
        for name in ("config_hash", "risk_policy_hash"):
            object.__setattr__(self, name, canonical_lineage_hash(getattr(self, name)))

        ordered_times = []
        for name in (
            "exchange_timestamp",
            "provider_received_at",
            "ingested_at",
            "available_at",
        ):
            normalized = require_utc(getattr(self, name), name)
            object.__setattr__(self, name, normalized)
            ordered_times.append(normalized)
        if ordered_times != sorted(ordered_times):
            raise TimestampIntegrityError(
                "event timestamps must satisfy exchange <= provider_received "
                "<= ingested <= available"
            )

        frozen_payload = _freeze(dict(self.payload))
        object.__setattr__(self, "payload", frozen_payload)
        computed = canonical_sha256(frozen_payload)
        if self.payload_checksum is not None:
            _require_sha256(self.payload_checksum, "payload_checksum")
            if self.payload_checksum != computed:
                raise ChecksumMismatchError("payload checksum does not match payload")
        object.__setattr__(self, "payload_checksum", computed)

    @property
    def checksum(self) -> str:
        return canonical_sha256(self.canonical_record())

    def verify_checksum(self) -> None:
        if canonical_sha256(self.payload) != self.payload_checksum:
            raise ChecksumMismatchError("payload checksum no longer matches payload")

    def canonical_record(self) -> Mapping[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "schema_version": self.schema_version,
            "symbol": self.symbol,
            "asset_class": self.asset_class,
            "provider": self.provider,
            "feed": self.feed.value,
            "exchange_timestamp": self.exchange_timestamp,
            "provider_received_at": self.provider_received_at,
            "ingested_at": self.ingested_at,
            "available_at": self.available_at,
            "sequence": self.sequence,
            "deduplication_key": self.deduplication_key,
            "run_id": self.run_id,
            "session_id": self.session_id,
            "code_version": self.code_version,
            "config_hash": self.config_hash,
            "risk_policy_hash": self.risk_policy_hash,
            "strategy_id": self.strategy_id,
            "model_id": self.model_id,
            "prompt_id": self.prompt_id,
            "payload": self.payload,
            "payload_checksum": self.payload_checksum,
            "redaction_class": self.redaction_class,
            "retention_class": self.retention_class,
        }


@dataclass(frozen=True, slots=True)
class MarketBar:
    event_id: str
    symbol: str
    start_at: datetime
    end_at: datetime
    available_at: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    feed: Feed | str
    sequence: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_id", _require_nonempty(self.event_id, "event_id"))
        object.__setattr__(self, "symbol", _require_nonempty(self.symbol, "symbol").upper())
        object.__setattr__(self, "feed", require_feed(self.feed))
        for name in ("start_at", "end_at", "available_at"):
            object.__setattr__(self, name, require_utc(getattr(self, name), name))
        if not self.start_at < self.end_at:
            raise TimestampIntegrityError("bar start_at must be before end_at")
        if self.available_at < self.end_at:
            raise TimestampIntegrityError("a bar cannot be available before it closes")
        for name in ("open", "high", "low", "close", "volume"):
            value = getattr(self, name)
            if not isinstance(value, Decimal) or not value.is_finite():
                raise DataIntegrityError(f"bar {name} must be a finite Decimal")
        if min(self.open, self.high, self.low, self.close) <= 0:
            raise DataIntegrityError("bar prices must be positive")
        if self.volume < 0:
            raise DataIntegrityError("bar volume cannot be negative")
        if self.high < max(self.open, self.low, self.close):
            raise DataIntegrityError("bar high is inconsistent with OHLC values")
        if self.low > min(self.open, self.high, self.close):
            raise DataIntegrityError("bar low is inconsistent with OHLC values")
        if self.sequence is not None and self.sequence < 0:
            raise DataIntegrityError("bar sequence must be non-negative")

    def require_closed(self, as_of: datetime) -> None:
        as_of = require_utc(as_of, "as_of")
        if self.end_at > as_of or self.available_at > as_of:
            raise TimestampIntegrityError("bar is not closed and available at as_of")

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class MarketQuote:
    event_id: str
    symbol: str
    event_at: datetime
    available_at: datetime
    bid: Decimal
    ask: Decimal
    bid_size: Decimal
    ask_size: Decimal
    feed: Feed | str
    sequence: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_id", _require_nonempty(self.event_id, "event_id"))
        object.__setattr__(self, "symbol", _require_nonempty(self.symbol, "symbol").upper())
        object.__setattr__(self, "feed", require_feed(self.feed))
        for name in ("event_at", "available_at"):
            object.__setattr__(self, name, require_utc(getattr(self, name), name))
        if self.available_at < self.event_at:
            raise TimestampIntegrityError("quote cannot be available before event_at")
        for name in ("bid", "ask", "bid_size", "ask_size"):
            value = getattr(self, name)
            if not isinstance(value, Decimal) or not value.is_finite():
                raise DataIntegrityError(f"quote {name} must be a finite Decimal")
        if self.bid <= 0 or self.ask <= 0:
            raise DataIntegrityError("quote prices must be positive")
        if self.bid > self.ask:
            raise DataIntegrityError("crossed quotes are forbidden")
        if self.bid_size < 0 or self.ask_size < 0:
            raise DataIntegrityError("quote sizes cannot be negative")
        if self.sequence is not None and self.sequence < 0:
            raise DataIntegrityError("quote sequence must be non-negative")

    @property
    def midpoint(self) -> Decimal:
        return (self.bid + self.ask) / Decimal("2")

    @property
    def spread(self) -> Decimal:
        return self.ask - self.bid

    @property
    def spread_bps(self) -> Decimal:
        return (self.spread / self.midpoint) * Decimal("10000")

    def require_fresh(self, as_of: datetime, max_age: timedelta) -> None:
        as_of = require_utc(as_of, "as_of")
        if max_age < timedelta(0):
            raise DataIntegrityError("max_age cannot be negative")
        if self.available_at > as_of:
            raise TimestampIntegrityError("quote is not yet available")
        age = as_of - self.event_at
        if age < timedelta(0):
            raise TimestampIntegrityError("quote event_at is in the future")
        if age > max_age:
            raise StaleDataError(f"quote age {age} exceeds {max_age}")

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


class DataQualityGate:
    """Stateful feed, freshness, duplicate, ordering, and gap guard."""

    def __init__(self, expected_feed: Feed | str, max_age: timedelta) -> None:
        if max_age < timedelta(0):
            raise DataIntegrityError("max_age cannot be negative")
        self.expected_feed = require_feed(expected_feed)
        self.max_age = max_age
        self._seen_event_ids: set[str] = set()
        self._last_sequence: dict[str, int] = {}
        self._last_available_at: dict[str, datetime] = {}
        self._gapped_streams: set[str] = set()

    @property
    def unresolved_gaps(self) -> frozenset[str]:
        return frozenset(self._gapped_streams)

    def mark_gap(self, stream_key: str) -> None:
        self._gapped_streams.add(_require_nonempty(stream_key, "stream_key"))

    def resolve_gap(self, stream_key: str, next_sequence: int | None = None) -> None:
        key = _require_nonempty(stream_key, "stream_key")
        self._gapped_streams.discard(key)
        if next_sequence is not None:
            if next_sequence < 0:
                raise DataIntegrityError("next_sequence must be non-negative")
            self._last_sequence[key] = next_sequence

    def observe(
        self,
        *,
        event_id: str,
        stream_key: str,
        feed: Feed | str,
        available_at: datetime,
        as_of: datetime,
        sequence: int | None = None,
    ) -> None:
        event_id = _require_nonempty(event_id, "event_id")
        stream_key = _require_nonempty(stream_key, "stream_key")
        actual_feed = require_feed(feed)
        if actual_feed is not self.expected_feed:
            raise FeedIntegrityError(
                f"feed mismatch: expected {self.expected_feed.value}, "
                f"received {actual_feed.value}"
            )
        available_at = require_utc(available_at, "available_at")
        as_of = require_utc(as_of, "as_of")
        if available_at > as_of:
            raise TimestampIntegrityError("event is not available at as_of")
        if as_of - available_at > self.max_age:
            raise StaleDataError("event exceeds configured freshness")
        if event_id in self._seen_event_ids:
            raise DuplicateEventError(f"duplicate event_id {event_id}")

        prior_time = self._last_available_at.get(stream_key)
        if prior_time is not None and available_at < prior_time:
            raise OutOfOrderEventError("event availability moved backwards")
        if sequence is not None:
            if sequence < 0:
                raise DataIntegrityError("sequence must be non-negative")
            prior_sequence = self._last_sequence.get(stream_key)
            if prior_sequence is not None:
                if sequence <= prior_sequence:
                    raise OutOfOrderEventError("sequence was duplicate or out of order")
                if sequence != prior_sequence + 1:
                    self._gapped_streams.add(stream_key)
                    raise DataGapError(
                        f"sequence gap on {stream_key}: "
                        f"expected {prior_sequence + 1}, received {sequence}"
                    )
            self._last_sequence[stream_key] = sequence

        if stream_key in self._gapped_streams:
            raise DataGapError(f"stream {stream_key} has an unresolved gap")
        self._seen_event_ids.add(event_id)
        self._last_available_at[stream_key] = available_at

    def require_quote(
        self,
        quote: MarketQuote,
        *,
        as_of: datetime,
        max_spread_bps: Decimal | None = None,
    ) -> None:
        self.observe(
            event_id=quote.event_id,
            stream_key=f"quote:{quote.symbol}:{quote.feed.value}",
            feed=quote.feed,
            available_at=quote.available_at,
            as_of=as_of,
            sequence=quote.sequence,
        )
        quote.require_fresh(as_of, self.max_age)
        if max_spread_bps is not None:
            if max_spread_bps < 0:
                raise DataIntegrityError("max_spread_bps cannot be negative")
            if quote.spread_bps > max_spread_bps:
                raise DataIntegrityError("quote spread exceeds configured maximum")


def stable_journal_hash(events: Iterable[EventEnvelope]) -> str:
    records = []
    for event in events:
        event.verify_checksum()
        records.append({"event_id": event.event_id, "checksum": event.checksum})
    return canonical_sha256(records)
