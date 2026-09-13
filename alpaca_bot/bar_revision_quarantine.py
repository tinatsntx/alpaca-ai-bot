"""Bounded, sanitized evidence for an immutable session symbol quarantine."""
from __future__ import annotations

from datetime import date, datetime, timedelta
import re
from typing import Mapping

from .data import Feed, MarketBar, canonical_sha256, require_utc

SCHEMA = "iex-bar-revision-quarantine-v1"
FIELDS = ("open", "high", "low", "close", "volume")
ORIGINS = frozenset({"stream", "rest_bootstrap", "rest_backfill", "rest_freshness_fallback"})
_HASH = re.compile(r"[0-9a-f]{64}\Z")
_SYMBOL = re.compile(r"[A-Z][A-Z0-9.]{0,9}\Z")
_KEYS = frozenset({
    "schema_version", "session_date", "lineage_sha256", "symbol", "feed",
    "start_at_utc", "end_at_utc", "observed_at_utc", "original_record_sha256",
    "incoming_record_sha256", "original_origin", "incoming_origin", "changed_fields",
})


def validate_revision(
    value: Mapping[str, object], *, symbol: str, session_date: date, lineage_sha256: str,
) -> dict[str, object]:
    if (
        set(value) != _KEYS
        or not isinstance(symbol, str) or not _SYMBOL.fullmatch(symbol)
        or value.get("schema_version") != SCHEMA
        or value.get("session_date") != session_date.isoformat()
        or value.get("lineage_sha256") != lineage_sha256
        or value.get("symbol") != symbol
        or value.get("feed") != Feed.IEX.value
        or value.get("original_origin") not in ORIGINS
        or value.get("incoming_origin") not in ORIGINS
    ):
        raise ValueError("bar revision scope differs")
    for key in ("lineage_sha256", "original_record_sha256", "incoming_record_sha256"):
        if not isinstance(value[key], str) or not _HASH.fullmatch(value[key]):
            raise ValueError("bar revision digest differs")
    if value["original_record_sha256"] == value["incoming_record_sha256"]:
        raise ValueError("bar revision digests are identical")
    times = []
    for key in ("start_at_utc", "end_at_utc", "observed_at_utc"):
        raw = value[key]
        if not isinstance(raw, str) or len(raw) > 40:
            raise ValueError("bar revision timestamp differs")
        parsed = require_utc(datetime.fromisoformat(raw), key)
        if raw != parsed.isoformat():
            raise ValueError("bar revision timestamp is not canonical")
        times.append(parsed)
    start, end, observed = times
    if (
        end - start != timedelta(minutes=1) or start.second or start.microsecond
        or start.date() != session_date or end.date() != session_date or observed < end
    ):
        raise ValueError("bar revision interval differs")
    changed = value["changed_fields"]
    if (
        not isinstance(changed, list) or not changed
        or changed != [key for key in FIELDS if key in changed]
    ):
        raise ValueError("bar revision fields differ")
    return {**value, "changed_fields": list(changed)}


def build_revision(
    original: MarketBar, incoming: MarketBar, *, original_origin: str,
    incoming_origin: str, observed_at_utc: datetime, session_date: date,
    lineage: object,
) -> dict[str, object]:
    if (
        original.symbol != incoming.symbol or original.feed is not incoming.feed
        or original.start_at != incoming.start_at or original.end_at != incoming.end_at
        or original.feed is not Feed.IEX
    ):
        raise ValueError("bar revision identity differs")
    observed = require_utc(observed_at_utc)
    if observed < max(original.available_at, incoming.available_at):
        raise ValueError("bar revision is not causally available")
    material = {
        "schema_version": SCHEMA, "session_date": session_date.isoformat(),
        "lineage_sha256": canonical_sha256(lineage), "symbol": original.symbol,
        "feed": Feed.IEX.value, "start_at_utc": original.start_at.isoformat(),
        "end_at_utc": original.end_at.isoformat(), "observed_at_utc": observed.isoformat(),
        "original_record_sha256": original.checksum,
        "incoming_record_sha256": incoming.checksum,
        "original_origin": original_origin, "incoming_origin": incoming_origin,
        "changed_fields": [key for key in FIELDS if getattr(original, key) != getattr(incoming, key)],
    }
    return validate_revision(material, symbol=original.symbol, session_date=session_date,
                             lineage_sha256=canonical_sha256(lineage))
