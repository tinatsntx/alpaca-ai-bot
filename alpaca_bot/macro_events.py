"""Authoritative macro-event calendar evidence and shadow-only assessments.

This module deliberately has no strategy, risk, execution, broker, account, or
credential dependency.  It retrieves only two bounded machine-readable U.S.
government schedules, normalizes a fixed allowlist of economically material
release categories, and publishes immutable evidence.  Its assessments are
counterfactual: the applied action is always ``ABSTAIN`` and cannot alter or
originate an order.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from enum import Enum
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from typing import Any, Callable, Mapping, Sequence
from zoneinfo import ZoneInfo

from .domain import canonical_json, require_utc
from .path_identity import canonical_path, path_has_link_component


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")

SCHEMA_VERSION = "authoritative-macro-calendar-shadow-v1"
ASSESSMENT_SCHEMA_VERSION = "macro-event-shadow-assessment-v1"
POINTER_SCHEMA_VERSION = "authoritative-macro-calendar-pointer-v1"
AUTHORITY = "SHADOW_ONLY"
APPLIED_ACTION = "ABSTAIN"
LIVE_MONEY_AUTHORITY = "STRUCTURALLY_FORBIDDEN"

BLS_ICS_URL = "https://www.bls.gov/schedule/news_release/bls.ics"
OMB_PFEI_2026_PDF_URL = (
    "https://www.whitehouse.gov/wp-content/uploads/2025/09/"
    "pfei_schedule_release_dates_cy2026.pdf"
)
BEA_JSON_URL = "https://apps.bea.gov/API/signup/release_dates.json"
FOMC_CALENDAR_URL = "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"
OFFICIAL_SOURCE_URLS = frozenset(
    (BLS_ICS_URL, OMB_PFEI_2026_PDF_URL, BEA_JSON_URL, FOMC_CALENDAR_URL)
)

OMB_PFEI_2026_PDF_SHA256 = (
    "5d2c16011a816bc527f628c1e20ff781ed309ed5de55c262ba7ba5bb7718c734"
)

MAX_SOURCE_BYTES = 5 * 1024 * 1024
MAX_SOURCE_RECORDS = 4096
MAX_NORMALIZED_EVENTS = 512
MAX_CALENDAR_ARTIFACTS = 512
MAX_CANDIDATE_EVIDENCE_FILES = 2048
PAST_RETENTION_DAYS = 7
FUTURE_HORIZON_DAYS = 370
MAX_CALENDAR_AGE = timedelta(hours=26)

# These are simultaneous research arms, not a selected trading rule.
SHADOW_WINDOWS_MINUTES = (5, 15, 30, 60)


class MacroCalendarError(RuntimeError):
    """Raised when macro-calendar evidence cannot be trusted."""


class SourceId(str, Enum):
    LABOR_SCHEDULE = "OFFICIAL_LABOR_RELEASE_SCHEDULE"
    BEA_JSON = "BEA_OFFICIAL_JSON"
    FEDERAL_RESERVE_SCHEDULE = "FEDERAL_RESERVE_FOMC_SCHEDULE"


class EventKind(str, Enum):
    CPI = "CPI"
    EMPLOYMENT_SITUATION = "EMPLOYMENT_SITUATION"
    PPI = "PPI"
    JOLTS = "JOLTS"
    GDP = "GDP"
    PERSONAL_INCOME_AND_OUTLAYS = "PERSONAL_INCOME_AND_OUTLAYS"
    FOMC_STATEMENT = "FOMC_STATEMENT"


_BLS_KINDS = {
    "consumer price index": EventKind.CPI,
    "employment situation": EventKind.EMPLOYMENT_SITUATION,
    "producer price index": EventKind.PPI,
    "job openings and labor turnover survey": EventKind.JOLTS,
}
_BEA_KINDS = {
    "Gross Domestic Product": EventKind.GDP,
    "Personal Income and Outlays": EventKind.PERSONAL_INCOME_AND_OUTLAYS,
}
_MONTH_NUMBER = {
    name: number
    for number, name in enumerate(
        (
            "January",
            "February",
            "March",
            "April",
            "May",
            "June",
            "July",
            "August",
            "September",
            "October",
            "November",
            "December",
        ),
        start=1,
    )
}

_OMB_2026_LABOR_DATES = {
    EventKind.EMPLOYMENT_SITUATION: (
        1, 9, 2, 6, 3, 6, 4, 3, 5, 8, 6, 5,
        7, 2, 8, 7, 9, 4, 10, 2, 11, 6, 12, 4,
    ),
    EventKind.PPI: (
        1, 14, 2, 12, 3, 12, 4, 14, 5, 13, 6, 11,
        7, 15, 8, 13, 9, 10, 10, 15, 11, 13, 12, 15,
    ),
    EventKind.CPI: (
        1, 13, 2, 11, 3, 11, 4, 10, 5, 12, 6, 10,
        7, 14, 8, 12, 9, 11, 10, 14, 11, 10, 12, 10,
    ),
}


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _utc_text(value: datetime) -> str:
    return require_utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _parse_utc_text(value: str, label: str) -> datetime:
    if not isinstance(value, str) or len(value) > 64:
        raise MacroCalendarError(f"{label} is invalid")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise MacroCalendarError(f"{label} is invalid") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise MacroCalendarError(f"{label} must include an offset")
    return parsed.astimezone(UTC)


def _bounded_token(value: object, label: str, *, maximum: int = 256) -> str:
    if not isinstance(value, str):
        raise MacroCalendarError(f"{label} is invalid")
    selected = value.strip()
    if not selected or len(selected) > maximum or any(ord(char) < 32 for char in selected):
        raise MacroCalendarError(f"{label} is invalid")
    return selected


@dataclass(frozen=True, slots=True)
class MacroEvent:
    event_id: str
    source_id: SourceId
    kind: EventKind
    scheduled_at_utc: datetime
    source_record_sha256: str
    revision_token_sha256: str

    def __post_init__(self) -> None:
        if not re.fullmatch(r"macro_[0-9a-f]{32}", self.event_id):
            raise ValueError("event_id is invalid")
        object.__setattr__(self, "source_id", SourceId(self.source_id))
        object.__setattr__(self, "kind", EventKind(self.kind))
        object.__setattr__(
            self, "scheduled_at_utc", require_utc(self.scheduled_at_utc, "scheduled_at_utc")
        )
        for value in (self.source_record_sha256, self.revision_token_sha256):
            if not re.fullmatch(r"[0-9a-f]{64}", value):
                raise ValueError("event source hash is invalid")

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "source_id": self.source_id.value,
            "kind": self.kind.value,
            "scheduled_at_utc": self.scheduled_at_utc,
            "source_record_sha256": self.source_record_sha256,
            "revision_token_sha256": self.revision_token_sha256,
            "impact": "HIGH_RESEARCH_CLASSIFICATION",
        }


@dataclass(frozen=True, slots=True)
class SourceResult:
    source_id: SourceId
    source_url: str
    observed_at_utc: datetime
    status: str
    reason_code: str
    source_sha256: str | None
    revision_sha256: str | None
    events: tuple[MacroEvent, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "source_id", SourceId(self.source_id))
        object.__setattr__(
            self, "observed_at_utc", require_utc(self.observed_at_utc, "observed_at_utc")
        )
        if self.source_url not in OFFICIAL_SOURCE_URLS:
            raise ValueError("source URL is not authoritative")
        if self.status not in {"VERIFIED", "FAILED_SAFE"}:
            raise ValueError("source status is invalid")
        if not re.fullmatch(r"[A-Z0-9_]{1,80}", self.reason_code):
            raise ValueError("source reason code is invalid")
        if self.status == "VERIFIED":
            if self.source_sha256 is None or self.revision_sha256 is None:
                raise ValueError("verified source hashes are required")
        elif self.source_sha256 is not None or self.revision_sha256 is not None or self.events:
            raise ValueError("failed source cannot claim verified content")
        for value in (self.source_sha256, self.revision_sha256):
            if value is not None and not re.fullmatch(r"[0-9a-f]{64}", value):
                raise ValueError("source hash is invalid")
        if tuple(sorted(self.events, key=_event_key)) != self.events:
            raise ValueError("source events must be ordered")
        if any(event.source_id is not self.source_id for event in self.events):
            raise ValueError("event source identity differs")

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id.value,
            "source_url": self.source_url,
            "observed_at_utc": self.observed_at_utc,
            "status": self.status,
            "reason_code": self.reason_code,
            "source_sha256": self.source_sha256,
            "revision_sha256": self.revision_sha256,
            "event_count": len(self.events),
        }


def _event_key(event: MacroEvent) -> tuple[datetime, str, str]:
    return event.scheduled_at_utc, event.kind.value, event.source_id.value


def _make_event(
    *,
    source_id: SourceId,
    kind: EventKind,
    scheduled_at_utc: datetime,
    source_row: Mapping[str, object],
    revision_token: str,
) -> MacroEvent:
    scheduled = require_utc(scheduled_at_utc, "scheduled_at_utc")
    row_raw = canonical_json(source_row).encode("utf-8")
    identity_raw = canonical_json(
        {
            "source_id": source_id.value,
            "kind": kind.value,
            "scheduled_at_utc": scheduled,
            "source_record_sha256": _sha256(row_raw),
        }
    ).encode("utf-8")
    return MacroEvent(
        event_id=f"macro_{_sha256(identity_raw)[:32]}",
        source_id=source_id,
        kind=kind,
        scheduled_at_utc=scheduled,
        source_record_sha256=_sha256(row_raw),
        revision_token_sha256=_sha256(revision_token.encode("utf-8")),
    )


def _unfold_ics(raw: bytes) -> list[str]:
    if len(raw) > MAX_SOURCE_BYTES:
        raise MacroCalendarError("BLS_SOURCE_OVERSIZED")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeError as exc:
        raise MacroCalendarError("BLS_SOURCE_ENCODING_INVALID") from exc
    lines: list[str] = []
    for physical in text.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        if physical.startswith((" ", "\t")):
            if not lines:
                raise MacroCalendarError("BLS_ICS_FOLD_INVALID")
            lines[-1] += physical[1:]
        else:
            lines.append(physical)
    return lines


def _parse_ics_timestamp(key: str, value: str) -> datetime:
    if len(value) > 32:
        raise MacroCalendarError("BLS_EVENT_TIME_INVALID")
    # BLS documents its release calendar in Eastern Time.  Its historical ICS
    # generator has emitted wall-clock Eastern timestamps with VALUE=DATE and
    # a trailing ``Z``.  Treating that suffix as UTC moves an 08:30 release to
    # 03:30 ET.  This source-specific parser therefore requires the known BLS
    # wall-clock forms and applies America/New_York explicitly.
    if not (
        ";VALUE=DATE" in key
        or ";TZID=America/New_York" in key
        or key == "DTSTART"
    ):
        raise MacroCalendarError("BLS_EVENT_TIME_NOT_AUTHORITATIVE")
    selected = value.removesuffix("Z")
    try:
        local = datetime.strptime(selected, "%Y%m%dT%H%M%S").replace(tzinfo=NEW_YORK)
    except ValueError as exc:
        raise MacroCalendarError("BLS_EVENT_TIME_INVALID") from exc
    return local.astimezone(UTC)


def parse_bls_ics(raw: bytes, *, observed_at_utc: datetime) -> SourceResult:
    """Parse the official BLS ICS feed into a fixed, bounded event taxonomy."""

    observed = require_utc(observed_at_utc, "observed_at_utc")
    records: list[dict[str, str]] = []
    current: dict[str, str] | None = None
    for line in _unfold_ics(raw):
        if line == "BEGIN:VEVENT":
            if current is not None:
                raise MacroCalendarError("BLS_ICS_NESTING_INVALID")
            current = {}
            continue
        if line == "END:VEVENT":
            if current is None:
                raise MacroCalendarError("BLS_ICS_NESTING_INVALID")
            records.append(current)
            if len(records) > MAX_SOURCE_RECORDS:
                raise MacroCalendarError("BLS_SOURCE_RECORD_BOUND_EXCEEDED")
            current = None
            continue
        if current is None or ":" not in line:
            continue
        key, value = line.split(":", 1)
        base = key.split(";", 1)[0]
        if base in {"SUMMARY", "DTSTART", "DTSTAMP", "UID", "SEQUENCE"}:
            if base in current:
                raise MacroCalendarError("BLS_EVENT_FIELD_DUPLICATED")
            current[base] = value
            if base == "DTSTART":
                current["DTSTART_KEY"] = key
    if current is not None:
        raise MacroCalendarError("BLS_ICS_EVENT_UNTERMINATED")

    events: list[MacroEvent] = []
    revision_parts: list[str] = []
    for record in records:
        summary = _bounded_token(record.get("SUMMARY"), "BLS summary", maximum=512)
        normalized = summary.replace("\\,", ",").casefold()
        kind = next(
            (candidate for prefix, candidate in _BLS_KINDS.items() if normalized.startswith(prefix)),
            None,
        )
        if kind is None:
            continue
        uid = _bounded_token(record.get("UID"), "BLS UID")
        sequence = _bounded_token(record.get("SEQUENCE", "0"), "BLS sequence", maximum=16)
        dtstamp = _bounded_token(record.get("DTSTAMP"), "BLS DTSTAMP", maximum=32)
        scheduled = _parse_ics_timestamp(
            _bounded_token(record.get("DTSTART_KEY"), "BLS DTSTART key", maximum=96),
            _bounded_token(record.get("DTSTART"), "BLS DTSTART", maximum=32),
        )
        revision = f"{uid}|{sequence}|{dtstamp}"
        revision_parts.append(revision)
        events.append(
            _make_event(
                source_id=SourceId.LABOR_SCHEDULE,
                kind=kind,
                scheduled_at_utc=scheduled,
                source_row={
                    "uid_sha256": _sha256(uid.encode("utf-8")),
                    "kind": kind.value,
                    "scheduled_at_utc": scheduled,
                    "sequence": sequence,
                    "dtstamp": dtstamp,
                },
                revision_token=revision,
            )
        )
    selected = _deduplicate_events(events)
    return SourceResult(
        source_id=SourceId.LABOR_SCHEDULE,
        source_url=BLS_ICS_URL,
        observed_at_utc=observed,
        status="VERIFIED",
        reason_code="OFFICIAL_SOURCE_VERIFIED",
        source_sha256=_sha256(raw),
        revision_sha256=_sha256("\n".join(sorted(revision_parts)).encode("utf-8")),
        events=selected,
    )


def parse_omb_pfei_2026_pdf(raw: bytes, *, observed_at_utc: datetime) -> SourceResult:
    """Verify the official 2026 OMB PFEI PDF and use its fixed labor table.

    The PDF is accepted only at the exact byte identity published by both the
    White House and Census Bureau. This avoids adding a PDF parser to the
    runtime and prevents changed document bytes from inheriting reviewed dates.
    """

    observed = require_utc(observed_at_utc, "observed_at_utc")
    if len(raw) > MAX_SOURCE_BYTES:
        raise MacroCalendarError("OMB_SOURCE_OVERSIZED")
    digest = _sha256(raw)
    if digest != OMB_PFEI_2026_PDF_SHA256:
        raise MacroCalendarError("OMB_SOURCE_IDENTITY_INVALID")
    events: list[MacroEvent] = []
    for kind, flattened_dates in _OMB_2026_LABOR_DATES.items():
        pairs = tuple(zip(flattened_dates[::2], flattened_dates[1::2], strict=True))
        for month, day in pairs:
            scheduled = datetime(2026, month, day, 8, 30, tzinfo=NEW_YORK).astimezone(UTC)
            events.append(
                _make_event(
                    source_id=SourceId.LABOR_SCHEDULE,
                    kind=kind,
                    scheduled_at_utc=scheduled,
                    source_row={
                        "official_document_sha256": digest,
                        "kind": kind.value,
                        "scheduled_at_utc": scheduled,
                    },
                    revision_token=digest,
                )
            )
    return SourceResult(
        source_id=SourceId.LABOR_SCHEDULE,
        source_url=OMB_PFEI_2026_PDF_URL,
        observed_at_utc=observed,
        status="VERIFIED",
        reason_code="OFFICIAL_OMB_FALLBACK_VERIFIED",
        source_sha256=digest,
        revision_sha256=digest,
        events=_deduplicate_events(events),
    )


def parse_bea_json(raw: bytes, *, observed_at_utc: datetime) -> SourceResult:
    """Parse the official BEA release-date JSON into the fixed event taxonomy."""

    observed = require_utc(observed_at_utc, "observed_at_utc")
    if len(raw) > MAX_SOURCE_BYTES:
        raise MacroCalendarError("BEA_SOURCE_OVERSIZED")
    try:
        document = json.loads(raw, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value)))
    except (UnicodeError, json.JSONDecodeError, ValueError) as exc:
        raise MacroCalendarError("BEA_SOURCE_JSON_INVALID") from exc
    if not isinstance(document, dict) or len(document) > MAX_SOURCE_RECORDS:
        raise MacroCalendarError("BEA_SOURCE_SCHEMA_INVALID")
    revision = _bounded_token(document.get("file_last_updated"), "BEA revision", maximum=64)
    events: list[MacroEvent] = []
    for official_name, kind in _BEA_KINDS.items():
        entry = document.get(official_name)
        if not isinstance(entry, dict) or set(entry) != {"release_dates"}:
            raise MacroCalendarError("BEA_REQUIRED_SERIES_MISSING")
        values = entry.get("release_dates")
        if not isinstance(values, list) or len(values) > MAX_SOURCE_RECORDS:
            raise MacroCalendarError("BEA_RELEASE_DATES_INVALID")
        for value in values:
            scheduled = _parse_utc_text(value, "BEA release date")
            events.append(
                _make_event(
                    source_id=SourceId.BEA_JSON,
                    kind=kind,
                    scheduled_at_utc=scheduled,
                    source_row={
                        "series": official_name,
                        "scheduled_at_utc": scheduled,
                        "file_revision_sha256": _sha256(revision.encode("utf-8")),
                    },
                    revision_token=revision,
                )
            )
    selected = _deduplicate_events(events)
    return SourceResult(
        source_id=SourceId.BEA_JSON,
        source_url=BEA_JSON_URL,
        observed_at_utc=observed,
        status="VERIFIED",
        reason_code="OFFICIAL_SOURCE_VERIFIED",
        source_sha256=_sha256(raw),
        revision_sha256=_sha256(revision.encode("utf-8")),
        events=selected,
    )


def parse_fomc_calendar_html(raw: bytes, *, observed_at_utc: datetime) -> SourceResult:
    """Parse scheduled FOMC decision dates from the Federal Reserve calendar.

    The public calendar supplies meeting dates. Regularly scheduled policy
    statements are released at 2:00 p.m. Eastern; the shadow timestamp uses
    that fixed official release convention, converted to UTC.
    """

    observed = require_utc(observed_at_utc, "observed_at_utc")
    if len(raw) > MAX_SOURCE_BYTES:
        raise MacroCalendarError("FOMC_SOURCE_OVERSIZED")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeError as exc:
        raise MacroCalendarError("FOMC_SOURCE_ENCODING_INVALID") from exc
    panels = list(
        re.finditer(
            r"(?is)(?P<year>20\d{2})\s+FOMC\s+Meetings(?P<body>.*?)(?=(?:20\d{2}\s+FOMC\s+Meetings)|\Z)",
            text,
        )
    )
    if not panels or len(panels) > 12:
        raise MacroCalendarError("FOMC_CALENDAR_SCHEMA_INVALID")
    events: list[MacroEvent] = []
    digest = _sha256(raw)
    for panel in panels:
        year = int(panel.group("year"))
        body = panel.group("body")
        rows = re.finditer(
            r"(?is)fomc-meeting__month[^>]*>\s*<strong>(?P<month>[A-Za-z]+)</strong>.*?"
            r"fomc-meeting__date[^>]*>\s*(?P<days>[0-9*\-\u2013\u2014\s]+)</div>",
            body,
        )
        for row in rows:
            month_name = row.group("month")
            month = _MONTH_NUMBER.get(month_name)
            day_values = tuple(int(value) for value in re.findall(r"\d+", row.group("days")))
            if month is None or not day_values or len(day_values) > 2:
                raise MacroCalendarError("FOMC_MEETING_DATE_INVALID")
            try:
                local = datetime(year, month, day_values[-1], 14, 0, tzinfo=NEW_YORK)
            except ValueError as exc:
                raise MacroCalendarError("FOMC_MEETING_DATE_INVALID") from exc
            scheduled = local.astimezone(UTC)
            events.append(
                _make_event(
                    source_id=SourceId.FEDERAL_RESERVE_SCHEDULE,
                    kind=EventKind.FOMC_STATEMENT,
                    scheduled_at_utc=scheduled,
                    source_row={
                        "calendar_source_sha256": digest,
                        "meeting_year": year,
                        "meeting_month": month,
                        "decision_day": day_values[-1],
                        "scheduled_at_utc": scheduled,
                    },
                    revision_token=digest,
                )
            )
    selected = _deduplicate_events(events)
    if not selected:
        raise MacroCalendarError("FOMC_CALENDAR_EMPTY")
    return SourceResult(
        source_id=SourceId.FEDERAL_RESERVE_SCHEDULE,
        source_url=FOMC_CALENDAR_URL,
        observed_at_utc=observed,
        status="VERIFIED",
        reason_code="OFFICIAL_SOURCE_VERIFIED",
        source_sha256=digest,
        revision_sha256=digest,
        events=selected,
    )


def _deduplicate_events(events: Sequence[MacroEvent]) -> tuple[MacroEvent, ...]:
    selected: dict[tuple[SourceId, EventKind, datetime], MacroEvent] = {}
    for event in events:
        key = event.source_id, event.kind, event.scheduled_at_utc
        prior = selected.get(key)
        if prior is not None and prior != event:
            raise MacroCalendarError("OFFICIAL_EVENT_CONFLICT")
        selected[key] = event
    return tuple(sorted(selected.values(), key=_event_key))


def failed_source_result(
    source_id: SourceId,
    *,
    observed_at_utc: datetime,
    reason_code: str,
) -> SourceResult:
    url = {
        SourceId.LABOR_SCHEDULE: BLS_ICS_URL,
        SourceId.BEA_JSON: BEA_JSON_URL,
        SourceId.FEDERAL_RESERVE_SCHEDULE: FOMC_CALENDAR_URL,
    }[source_id]
    return SourceResult(
        source_id=source_id,
        source_url=url,
        observed_at_utc=observed_at_utc,
        status="FAILED_SAFE",
        reason_code=reason_code,
        source_sha256=None,
        revision_sha256=None,
        events=(),
    )


@dataclass(frozen=True, slots=True)
class MacroCalendarSnapshot:
    observed_at_utc: datetime
    range_start: date
    range_end: date
    status: str
    reason_codes: tuple[str, ...]
    sources: tuple[SourceResult, ...]
    events: tuple[MacroEvent, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "observed_at_utc", require_utc(self.observed_at_utc, "observed_at_utc")
        )
        if self.range_end < self.range_start:
            raise ValueError("calendar range is invalid")
        if self.status not in {"COMPLETE", "INCOMPLETE_FAIL_CLOSED"}:
            raise ValueError("calendar status is invalid")
        if tuple(source.source_id for source in self.sources) != tuple(SourceId):
            raise ValueError("calendar sources must be exact and ordered")
        if tuple(sorted(self.events, key=_event_key)) != self.events:
            raise ValueError("calendar events must be ordered")
        if self.status == "COMPLETE" and not all(
            source.status == "VERIFIED" for source in self.sources
        ):
            raise ValueError("complete calendar lacks verified sources")
        if not self.reason_codes or any(
            not re.fullmatch(r"[A-Z0-9_]{1,80}", value) for value in self.reason_codes
        ):
            raise ValueError("calendar reason codes are invalid")

    def to_dict(self) -> dict[str, Any]:
        source_rows: list[dict[str, Any]] = []
        for source in self.sources:
            row = source.to_dict()
            row["event_count"] = sum(
                event.source_id is source.source_id for event in self.events
            )
            source_rows.append(row)
        return {
            "schema_version": SCHEMA_VERSION,
            "observed_at_utc": self.observed_at_utc,
            "range_start": self.range_start.isoformat(),
            "range_end": self.range_end.isoformat(),
            "status": self.status,
            "reason_codes": list(self.reason_codes),
            "sources": source_rows,
            "events": [event.to_dict() for event in self.events],
            "shadow_policy": {
                "candidate_symmetric_windows_minutes": list(SHADOW_WINDOWS_MINUTES),
                "selected_window": None,
                "applied_action": APPLIED_ACTION,
                "execution_authority": "NONE",
                "broker_clients_created": 0,
                "orders_submitted": 0,
                "order_mutations": 0,
                "live_money_authority": LIVE_MONEY_AUTHORITY,
            },
            "secondary_websites": {
                "yahoo_finance": "CONTEXT_ONLY_NOT_INGESTED",
                "forex_factory": "CONTEXT_ONLY_NOT_INGESTED",
                "bloomberg": "CONTEXT_ONLY_NOT_INGESTED",
            },
            "secret_values_included": False,
            "raw_provider_payload_included": False,
        }


def build_snapshot(
    sources: Sequence[SourceResult], *, observed_at_utc: datetime
) -> MacroCalendarSnapshot:
    observed = require_utc(observed_at_utc, "observed_at_utc")
    ordered = tuple(sorted(sources, key=lambda item: tuple(SourceId).index(item.source_id)))
    if tuple(source.source_id for source in ordered) != tuple(SourceId):
        raise MacroCalendarError("OFFICIAL_SOURCE_SET_INCOMPLETE")
    if any(source.observed_at_utc > observed for source in ordered):
        raise MacroCalendarError("SOURCE_OBSERVATION_FROM_FUTURE")
    observed_day = observed.astimezone(NEW_YORK).date()
    start = observed_day - timedelta(days=PAST_RETENTION_DAYS)
    end = observed_day + timedelta(days=FUTURE_HORIZON_DAYS)
    events = _deduplicate_events(
        tuple(
            event
            for source in ordered
            if source.status == "VERIFIED"
            for event in source.events
            if start <= event.scheduled_at_utc.astimezone(NEW_YORK).date() <= end
        )
    )
    if len(events) > MAX_NORMALIZED_EVENTS:
        raise MacroCalendarError("NORMALIZED_EVENT_BOUND_EXCEEDED")
    verified = all(source.status == "VERIFIED" for source in ordered)
    future_sources = {
        event.source_id
        for event in events
        if event.scheduled_at_utc.astimezone(NEW_YORK).date() >= observed_day
    }
    coverage_complete = verified and future_sources == set(SourceId)
    reasons = (
        ("OFFICIAL_SOURCES_COMPLETE",)
        if coverage_complete
        else tuple(
            sorted(
                {
                    source.reason_code
                    for source in ordered
                    if source.status != "VERIFIED"
                }
                | {"OFFICIAL_SOURCE_INCOMPLETE"}
                | (
                    {"OFFICIAL_SOURCE_FUTURE_HORIZON_EMPTY"}
                    if verified and not coverage_complete
                    else set()
                )
            )
        )
    )
    return MacroCalendarSnapshot(
        observed_at_utc=observed,
        range_start=start,
        range_end=end,
        status="COMPLETE" if coverage_complete else "INCOMPLETE_FAIL_CLOSED",
        reason_codes=reasons,
        sources=ordered,
        events=events,
    )


def assess_decision_shadow(
    snapshot: MacroCalendarSnapshot,
    *,
    decision_at_utc: datetime,
    session_open_utc: datetime,
    session_close_utc: datetime,
) -> dict[str, Any]:
    """Evaluate several candidate blackout windows without applying any veto."""

    decision = require_utc(decision_at_utc, "decision_at_utc")
    session_open = require_utc(session_open_utc, "session_open_utc")
    session_close = require_utc(session_close_utc, "session_close_utc")
    if not session_open < session_close:
        raise MacroCalendarError("SESSION_BOUNDARY_INVALID")
    if not session_open <= decision < session_close:
        raise MacroCalendarError("DECISION_OUTSIDE_SESSION")
    if decision < snapshot.observed_at_utc:
        raise MacroCalendarError("CALENDAR_NOT_CAUSALLY_AVAILABLE")
    calendar_fresh = decision - snapshot.observed_at_utc <= MAX_CALENDAR_AGE

    session_day = session_open.astimezone(NEW_YORK).date()
    same_day = tuple(
        event
        for event in snapshot.events
        if event.scheduled_at_utc.astimezone(NEW_YORK).date() == session_day
    )
    rows: list[dict[str, object]] = []
    for minutes in SHADOW_WINDOWS_MINUTES:
        matched = tuple(
            event
            for event in same_day
            if event.scheduled_at_utc - timedelta(minutes=minutes)
            <= decision
            < event.scheduled_at_utc + timedelta(minutes=minutes)
        )
        if snapshot.status != "COMPLETE" or not calendar_fresh:
            result = "UNKNOWN_FAIL_CLOSED_WOULD_VETO"
        else:
            result = "WOULD_VETO" if matched else "WOULD_ALLOW"
        rows.append(
            {
                "symmetric_window_minutes": minutes,
                "counterfactual_result": result,
                "matched_event_ids": [event.event_id for event in matched],
            }
        )
    nearest = sorted(
        same_day,
        key=lambda event: (abs((decision - event.scheduled_at_utc).total_seconds()), _event_key(event)),
    )[:1]
    payload: dict[str, Any] = {
        "schema_version": ASSESSMENT_SCHEMA_VERSION,
        "calendar_status": snapshot.status,
        "calendar_fresh": calendar_fresh,
        "calendar_observed_at_utc": snapshot.observed_at_utc,
        "decision_at_utc": decision,
        "session_open_utc": session_open,
        "session_close_utc": session_close,
        "event_day": bool(same_day),
        "candidate_observed": True,
        "candidate_taken": None,
        "candidate_outcome": "NOT_YET_BOUND",
        "same_day_event_ids": [event.event_id for event in same_day],
        "nearest_event_id": nearest[0].event_id if nearest else None,
        "nearest_event_offset_seconds": (
            int((decision - nearest[0].scheduled_at_utc).total_seconds()) if nearest else None
        ),
        "counterfactual_windows": rows,
        "selected_window": None,
        "applied_action": APPLIED_ACTION,
        "execution_authority": "NONE",
        "broker_clients_created": 0,
        "orders_submitted": 0,
        "order_mutations": 0,
        "live_money_authority": LIVE_MONEY_AUTHORITY,
        "edge_claim": "NONE",
    }
    raw = canonical_json(payload).encode("utf-8")
    payload["assessment_sha256"] = _sha256(raw)
    return payload


def _snapshot_from_document(document: Mapping[str, object]) -> MacroCalendarSnapshot:
    if document.get("schema_version") != SCHEMA_VERSION:
        raise MacroCalendarError("MACRO_ARTIFACT_SCHEMA_INVALID")
    raw_events = document.get("events")
    raw_sources = document.get("sources")
    reasons = document.get("reason_codes")
    if (
        not isinstance(raw_events, list)
        or not isinstance(raw_sources, list)
        or not isinstance(reasons, list)
    ):
        raise MacroCalendarError("MACRO_ARTIFACT_SCHEMA_INVALID")
    events: list[MacroEvent] = []
    for item in raw_events:
        if not isinstance(item, dict):
            raise MacroCalendarError("MACRO_ARTIFACT_SCHEMA_INVALID")
        try:
            events.append(
                MacroEvent(
                    event_id=str(item["event_id"]),
                    source_id=SourceId(str(item["source_id"])),
                    kind=EventKind(str(item["kind"])),
                    scheduled_at_utc=_parse_utc_text(
                        str(item["scheduled_at_utc"]), "event time"
                    ),
                    source_record_sha256=str(item["source_record_sha256"]),
                    revision_token_sha256=str(item["revision_token_sha256"]),
                )
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise MacroCalendarError("MACRO_ARTIFACT_SCHEMA_INVALID") from exc
    grouped = {
        source_id: tuple(event for event in events if event.source_id is source_id)
        for source_id in SourceId
    }
    sources: list[SourceResult] = []
    for item in raw_sources:
        if not isinstance(item, dict):
            raise MacroCalendarError("MACRO_ARTIFACT_SCHEMA_INVALID")
        try:
            source_id = SourceId(str(item["source_id"]))
            result = SourceResult(
                source_id=source_id,
                source_url=str(item["source_url"]),
                observed_at_utc=_parse_utc_text(
                    str(item["observed_at_utc"]), "source observation"
                ),
                status=str(item["status"]),
                reason_code=str(item["reason_code"]),
                source_sha256=(
                    None
                    if item.get("source_sha256") is None
                    else str(item["source_sha256"])
                ),
                revision_sha256=(
                    None
                    if item.get("revision_sha256") is None
                    else str(item["revision_sha256"])
                ),
                events=grouped[source_id],
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise MacroCalendarError("MACRO_ARTIFACT_SCHEMA_INVALID") from exc
        if item.get("event_count") != len(result.events):
            raise MacroCalendarError("MACRO_ARTIFACT_EVENT_COUNT_INVALID")
        sources.append(result)
    try:
        snapshot = MacroCalendarSnapshot(
            observed_at_utc=_parse_utc_text(
                str(document["observed_at_utc"]), "calendar observation"
            ),
            range_start=date.fromisoformat(str(document["range_start"])),
            range_end=date.fromisoformat(str(document["range_end"])),
            status=str(document["status"]),
            reason_codes=tuple(str(value) for value in reasons),
            sources=tuple(sources),
            events=tuple(events),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise MacroCalendarError("MACRO_ARTIFACT_SCHEMA_INVALID") from exc
    if canonical_json(snapshot.to_dict()) != canonical_json(document):
        raise MacroCalendarError("MACRO_ARTIFACT_CANONICAL_MISMATCH")
    return snapshot


def _calendar_artifacts(state_root: Path) -> tuple[tuple[Path, bytes], ...]:
    root = _validated_state_root(state_root)
    calendar_root = _safe_target(root, root / "research" / "macro_events")
    if not calendar_root.exists():
        return ()
    paths = sorted(calendar_root.glob("????-??-??/??/calendar-*.json"))
    if len(paths) > MAX_CALENDAR_ARTIFACTS:
        raise MacroCalendarError("MACRO_ARTIFACT_BOUND_EXCEEDED")
    selected: list[tuple[Path, bytes]] = []
    for path in paths:
        safe = _safe_target(root, path)
        try:
            raw = safe.read_bytes()
        except OSError as exc:
            raise MacroCalendarError("MACRO_ARTIFACT_UNREADABLE") from exc
        match = re.fullmatch(r"calendar-([0-9a-f]{64})\.json", safe.name)
        if match is None or _sha256(raw) != match.group(1):
            raise MacroCalendarError("MACRO_ARTIFACT_HASH_INVALID")
        selected.append((safe, raw))
    return tuple(selected)


def load_snapshot_for_decision(
    state_root: Path, decision_at_utc: datetime
) -> MacroCalendarSnapshot | None:
    decision = require_utc(decision_at_utc, "decision_at_utc")
    matches: list[tuple[datetime, str, MacroCalendarSnapshot]] = []
    for path, raw in _calendar_artifacts(state_root):
        try:
            document = json.loads(raw)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise MacroCalendarError("MACRO_ARTIFACT_INVALID") from exc
        if not isinstance(document, dict):
            raise MacroCalendarError("MACRO_ARTIFACT_INVALID")
        snapshot = _snapshot_from_document(document)
        if snapshot.observed_at_utc <= decision:
            matches.append((snapshot.observed_at_utc, path.name, snapshot))
    if not matches:
        return None
    return max(matches, key=lambda item: (item[0], item[1]))[2]


def _candidate_observations(state_root: Path) -> tuple[dict[str, str], ...]:
    root = _validated_state_root(state_root)
    evidence_root = _safe_target(
        root, root / "autonomy" / "session_evidence" / "candidate_causal_lock"
    )
    if not evidence_root.exists():
        return ()
    paths = sorted(evidence_root.glob("??/*.json"))
    if len(paths) > MAX_CANDIDATE_EVIDENCE_FILES:
        raise MacroCalendarError("CANDIDATE_EVIDENCE_BOUND_EXCEEDED")
    observations: list[dict[str, str]] = []
    for path in paths:
        safe = _safe_target(root, path)
        try:
            raw = safe.read_bytes()
        except OSError as exc:
            raise MacroCalendarError("CANDIDATE_EVIDENCE_UNREADABLE") from exc
        digest = safe.stem
        if not re.fullmatch(r"[0-9a-f]{64}", digest) or _sha256(raw) != digest:
            raise MacroCalendarError("CANDIDATE_EVIDENCE_HASH_INVALID")
        try:
            document = json.loads(raw)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise MacroCalendarError("CANDIDATE_EVIDENCE_INVALID") from exc
        if (
            not isinstance(document, dict)
            or document.get("schema_version") != "autonomous_paper_session_evidence_v1"
            or document.get("kind") != "candidate_causal_lock"
            or document.get("live_money_authority") != LIVE_MONEY_AUTHORITY
            or not isinstance(document.get("payload"), dict)
        ):
            raise MacroCalendarError("CANDIDATE_EVIDENCE_INVALID")
        payload = document["payload"]
        assert isinstance(payload, dict)
        try:
            run_id = _bounded_token(payload["run_id"], "candidate run ID")
            session_date = date.fromisoformat(
                _bounded_token(payload["session_date"], "candidate session date", maximum=10)
            ).isoformat()
            symbol = _bounded_token(payload["symbol"], "candidate symbol", maximum=16)
            signal_event_id = _bounded_token(
                payload["signal_event_id"], "candidate signal ID"
            )
            decision = _parse_utc_text(str(payload["decision_at_utc"]), "candidate decision")
        except (KeyError, TypeError, ValueError) as exc:
            raise MacroCalendarError("CANDIDATE_EVIDENCE_INVALID") from exc
        if decision.astimezone(NEW_YORK).date().isoformat() != session_date:
            raise MacroCalendarError("CANDIDATE_SESSION_BINDING_INVALID")
        observations.append(
            {
                "candidate_evidence_sha256": digest,
                "run_id": run_id,
                "session_date": session_date,
                "symbol": symbol,
                "signal_event_id": signal_event_id,
                "decision_at_utc": _utc_text(decision),
            }
        )
    return tuple(observations)


def _publish_assessment(payload: Mapping[str, object], state_root: Path) -> str:
    root = _validated_state_root(state_root)
    raw = (canonical_json(payload) + "\n").encode("utf-8")
    digest = _sha256(raw)
    path = _safe_target(
        root,
        root
        / "research"
        / "macro_events"
        / "assessments"
        / digest[:2]
        / f"assessment-{digest}.json",
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("xb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        if path.read_bytes() != raw:
            raise MacroCalendarError("MACRO_ASSESSMENT_CONTENT_ADDRESS_CONFLICT")
    return digest


def assess_recorded_candidates(
    state_root: Path, *, observed_at_utc: datetime
) -> dict[str, object]:
    observed = require_utc(observed_at_utc, "observed_at_utc")
    cutoff = observed.astimezone(NEW_YORK).date() - timedelta(days=PAST_RETENTION_DAYS)
    published: list[str] = []
    missing_calendar = 0
    for candidate in _candidate_observations(state_root):
        if date.fromisoformat(candidate["session_date"]) < cutoff:
            continue
        decision = _parse_utc_text(candidate["decision_at_utc"], "candidate decision")
        snapshot = load_snapshot_for_decision(state_root, decision)
        if snapshot is None:
            missing_calendar += 1
            continue
        local_day = decision.astimezone(NEW_YORK).date()
        session_open = datetime.combine(
            local_day, datetime.min.time().replace(hour=9, minute=30), NEW_YORK
        ).astimezone(UTC)
        session_close = datetime.combine(
            local_day, datetime.min.time().replace(hour=16), NEW_YORK
        ).astimezone(UTC)
        assessment = assess_decision_shadow(
            snapshot,
            decision_at_utc=decision,
            session_open_utc=session_open,
            session_close_utc=session_close,
        )
        assessment.update(candidate)
        assessment["assessment_observed_at_utc"] = observed
        assessment["raw_provider_payload_included"] = False
        assessment["secret_values_included"] = False
        assessment.pop("assessment_sha256", None)
        assessment["assessment_sha256"] = _sha256(
            canonical_json(assessment).encode("utf-8")
        )
        published.append(_publish_assessment(assessment, state_root))
    return {
        "status": "COMPLETE" if missing_calendar == 0 else "INCOMPLETE_FAIL_CLOSED",
        "candidate_assessments_published": len(published),
        "candidate_evidence_without_causal_calendar": missing_calendar,
        "assessment_sha256s": published,
        "selected_window": None,
        "applied_action": APPLIED_ACTION,
        "execution_authority": "NONE",
        "broker_clients_created": 0,
        "orders_submitted": 0,
        "live_money_authority": LIVE_MONEY_AUTHORITY,
        "edge_claim": "NONE",
    }


def _validated_state_root(state_root: Path) -> Path:
    absolute = state_root.absolute()
    if path_has_link_component(absolute):
        raise MacroCalendarError("STATE_ROOT_LINKED")
    root = canonical_path(absolute)
    if root.exists() and not root.is_dir():
        raise MacroCalendarError("STATE_ROOT_NOT_DIRECTORY")
    return root


def _safe_target(root: Path, target: Path) -> Path:
    absolute = target.absolute()
    if path_has_link_component(absolute):
        raise MacroCalendarError("MACRO_PATH_LINKED")
    selected = canonical_path(absolute)
    try:
        selected.relative_to(root)
    except ValueError as exc:
        raise MacroCalendarError("MACRO_PATH_ESCAPED_STATE_ROOT") from exc
    return selected


def _atomic_write(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path_has_link_component(path):
        raise MacroCalendarError("MACRO_PATH_LINKED")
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


@dataclass(frozen=True, slots=True)
class PublishedMacroCalendar:
    artifact_path: Path
    latest_pointer_path: Path
    artifact_sha256: str
    artifact_bytes: int


def publish_snapshot(
    snapshot: MacroCalendarSnapshot, state_root: Path
) -> PublishedMacroCalendar:
    root = _validated_state_root(state_root)
    raw = (canonical_json(snapshot.to_dict()) + "\n").encode("utf-8")
    digest = _sha256(raw)
    artifact = _safe_target(
        root,
        root
        / "research"
        / "macro_events"
        / snapshot.observed_at_utc.date().isoformat()
        / digest[:2]
        / f"calendar-{digest}.json",
    )
    artifact.parent.mkdir(parents=True, exist_ok=True)
    try:
        with artifact.open("xb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        if artifact.read_bytes() != raw:
            raise MacroCalendarError("MACRO_CONTENT_ADDRESS_CONFLICT")
    pointer_payload = {
        "schema_version": POINTER_SCHEMA_VERSION,
        "artifact_path": artifact.relative_to(root).as_posix(),
        "artifact_sha256": digest,
        "observed_at_utc": snapshot.observed_at_utc,
        "status": snapshot.status,
        "authority": AUTHORITY,
        "broker_clients_created": 0,
        "orders_submitted": 0,
        "live_money_authority": LIVE_MONEY_AUTHORITY,
    }
    pointer_raw = (canonical_json(pointer_payload) + "\n").encode("utf-8")
    pointer = _safe_target(root, root / "research" / "macro_events" / "latest.json")
    try:
        existing_pointer = json.loads(pointer.read_bytes())
    except FileNotFoundError:
        existing_pointer = None
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise MacroCalendarError("MACRO_POINTER_INVALID") from exc
    if existing_pointer is not None:
        if not isinstance(existing_pointer, dict):
            raise MacroCalendarError("MACRO_POINTER_INVALID")
        existing_observed_value = existing_pointer.get("observed_at_utc")
        if not isinstance(existing_observed_value, str):
            raise MacroCalendarError("MACRO_POINTER_INVALID")
        existing_observed = _parse_utc_text(
            existing_observed_value, "existing pointer observation"
        )
        if snapshot.observed_at_utc < existing_observed:
            raise MacroCalendarError("MACRO_POINTER_TIME_REGRESSION")
        if snapshot.observed_at_utc == existing_observed:
            existing_digest = existing_pointer.get("artifact_sha256")
            if existing_digest != digest:
                raise MacroCalendarError("MACRO_POINTER_SAME_TIME_CONFLICT")
    _atomic_write(pointer, pointer_raw)
    return PublishedMacroCalendar(artifact, pointer, digest, len(raw))


def load_latest_snapshot(state_root: Path) -> dict[str, Any] | None:
    root = _validated_state_root(state_root)
    pointer = _safe_target(root, root / "research" / "macro_events" / "latest.json")
    try:
        pointer_raw = pointer.read_bytes()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise MacroCalendarError("MACRO_POINTER_UNREADABLE") from exc
    try:
        pointer_document = json.loads(pointer_raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise MacroCalendarError("MACRO_POINTER_INVALID") from exc
    if not isinstance(pointer_document, dict) or set(pointer_document) != {
        "schema_version",
        "artifact_path",
        "artifact_sha256",
        "observed_at_utc",
        "status",
        "authority",
        "broker_clients_created",
        "orders_submitted",
        "live_money_authority",
    }:
        raise MacroCalendarError("MACRO_POINTER_SCHEMA_INVALID")
    if pointer_document.get("schema_version") != POINTER_SCHEMA_VERSION:
        raise MacroCalendarError("MACRO_POINTER_SCHEMA_INVALID")
    relative = pointer_document.get("artifact_path")
    digest = pointer_document.get("artifact_sha256")
    if not isinstance(relative, str) or not re.fullmatch(r"[0-9A-Za-z_./-]{1,512}", relative):
        raise MacroCalendarError("MACRO_POINTER_PATH_INVALID")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise MacroCalendarError("MACRO_POINTER_HASH_INVALID")
    artifact = _safe_target(root, root / Path(relative))
    if artifact.name != f"calendar-{digest}.json":
        raise MacroCalendarError("MACRO_POINTER_PATH_INVALID")
    try:
        raw = artifact.read_bytes()
    except OSError as exc:
        raise MacroCalendarError("MACRO_ARTIFACT_UNREADABLE") from exc
    if _sha256(raw) != digest:
        raise MacroCalendarError("MACRO_ARTIFACT_HASH_INVALID")
    try:
        document = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise MacroCalendarError("MACRO_ARTIFACT_INVALID") from exc
    if not isinstance(document, dict) or document.get("schema_version") != SCHEMA_VERSION:
        raise MacroCalendarError("MACRO_ARTIFACT_SCHEMA_INVALID")
    return document


def _sanitized_failure_reason(error: BaseException) -> str:
    if isinstance(error, MacroCalendarError):
        rendered = str(error).strip().upper()
        if re.fullmatch(r"[A-Z0-9_]{1,80}", rendered):
            return rendered
        return "SOURCE_CONTRACT_REJECTED"
    if isinstance(error, OSError):
        return "SOURCE_IO_ERROR"
    return "SOURCE_UNEXPECTED_ERROR"


def collect_snapshot(
    *,
    observed_at_utc: datetime,
    fetch: Callable[[str], bytes],
) -> MacroCalendarSnapshot:
    observed = require_utc(observed_at_utc, "observed_at_utc")
    results: list[SourceResult] = []
    try:
        results.append(parse_bls_ics(fetch(BLS_ICS_URL), observed_at_utc=observed))
    except Exception:
        try:
            results.append(
                parse_omb_pfei_2026_pdf(
                    fetch(OMB_PFEI_2026_PDF_URL), observed_at_utc=observed
                )
            )
        except Exception as fallback_error:
            results.append(
                failed_source_result(
                    SourceId.LABOR_SCHEDULE,
                    observed_at_utc=observed,
                    reason_code=_sanitized_failure_reason(fallback_error),
                )
            )
    try:
        results.append(parse_bea_json(fetch(BEA_JSON_URL), observed_at_utc=observed))
    except Exception as error:
        results.append(
            failed_source_result(
                SourceId.BEA_JSON,
                observed_at_utc=observed,
                reason_code=_sanitized_failure_reason(error),
            )
        )
    try:
        results.append(
            parse_fomc_calendar_html(fetch(FOMC_CALENDAR_URL), observed_at_utc=observed)
        )
    except Exception as error:
        results.append(
            failed_source_result(
                SourceId.FEDERAL_RESERVE_SCHEDULE,
                observed_at_utc=observed,
                reason_code=_sanitized_failure_reason(error),
            )
        )
    return build_snapshot(results, observed_at_utc=observed)


def _read_source_file(path: Path) -> bytes:
    absolute = path.absolute()
    if path_has_link_component(absolute):
        raise MacroCalendarError("SOURCE_FILE_LINKED")
    resolved = canonical_path(absolute)
    if not resolved.is_file():
        raise MacroCalendarError("SOURCE_FILE_UNAVAILABLE")
    try:
        raw = resolved.read_bytes()
    except OSError as exc:
        raise MacroCalendarError("SOURCE_IO_ERROR") from exc
    if not raw:
        raise MacroCalendarError("OFFICIAL_SOURCE_EMPTY")
    if len(raw) > MAX_SOURCE_BYTES:
        raise MacroCalendarError("OFFICIAL_SOURCE_OVERSIZED")
    return raw


def collect_snapshot_from_files(
    *,
    observed_at_utc: datetime,
    bls_ics_path: Path | None,
    omb_pfei_pdf_path: Path | None,
    bea_json_path: Path,
    fomc_html_path: Path,
) -> MacroCalendarSnapshot:
    payloads: dict[str, bytes] = {
        BEA_JSON_URL: _read_source_file(bea_json_path),
        FOMC_CALENDAR_URL: _read_source_file(fomc_html_path),
    }
    if bls_ics_path is not None:
        payloads[BLS_ICS_URL] = _read_source_file(bls_ics_path)
    if omb_pfei_pdf_path is not None:
        payloads[OMB_PFEI_2026_PDF_URL] = _read_source_file(omb_pfei_pdf_path)

    def fetch(url: str) -> bytes:
        try:
            return payloads[url]
        except KeyError as exc:
            raise OSError("official source file was not supplied") from exc

    return collect_snapshot(observed_at_utc=observed_at_utc, fetch=fetch)


def _parse_cli_utc(value: str) -> datetime:
    try:
        return _parse_utc_text(value, "CLI timestamp")
    except MacroCalendarError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m alpaca_bot.macro_events")
    subparsers = parser.add_subparsers(dest="command", required=True)
    collect = subparsers.add_parser("collect", help="collect official macro schedules")
    collect.add_argument("--state-root", required=True, type=Path)
    collect.add_argument("--as-of-utc", type=_parse_cli_utc)
    collect.add_argument("--bls-ics-path", type=Path)
    collect.add_argument("--omb-pfei-pdf-path", type=Path)
    collect.add_argument("--bea-json-path", required=True, type=Path)
    collect.add_argument("--fomc-html-path", required=True, type=Path)
    inspect = subparsers.add_parser("inspect", help="show sanitized latest evidence")
    inspect.add_argument("--state-root", required=True, type=Path)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "inspect":
        latest = load_latest_snapshot(args.state_root)
        events = latest.get("events", []) if latest is not None else []
        if not isinstance(events, list):
            raise MacroCalendarError("MACRO_ARTIFACT_SCHEMA_INVALID")
        payload = (
            {"status": "NOT_INITIALIZED", "authority": AUTHORITY}
            if latest is None
            else {
                "status": latest.get("status"),
                "observed_at_utc": latest.get("observed_at_utc"),
                "event_count": len(events),
                "reason_codes": latest.get("reason_codes"),
                "authority": AUTHORITY,
            }
        )
        print(canonical_json(payload))
        return 0
    observed = args.as_of_utc or datetime.now(UTC)
    snapshot = collect_snapshot_from_files(
        observed_at_utc=observed,
        bls_ics_path=args.bls_ics_path,
        omb_pfei_pdf_path=args.omb_pfei_pdf_path,
        bea_json_path=args.bea_json_path,
        fomc_html_path=args.fomc_html_path,
    )
    published = publish_snapshot(snapshot, args.state_root)
    assessments = assess_recorded_candidates(
        args.state_root, observed_at_utc=max(observed, snapshot.observed_at_utc)
    )
    print(
        canonical_json(
            {
                "status": snapshot.status,
                "reason_codes": list(snapshot.reason_codes),
                "event_count": len(snapshot.events),
                "artifact_sha256": published.artifact_sha256,
                "artifact_bytes": published.artifact_bytes,
                "candidate_assessments": assessments,
                "authority": AUTHORITY,
                "applied_action": APPLIED_ACTION,
                "broker_clients_created": 0,
                "orders_submitted": 0,
                "live_money_authority": LIVE_MONEY_AUTHORITY,
            }
        )
    )
    return 0 if snapshot.status == "COMPLETE" else 3


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())


__all__ = [
    "APPLIED_ACTION",
    "ASSESSMENT_SCHEMA_VERSION",
    "AUTHORITY",
    "BEA_JSON_URL",
    "BLS_ICS_URL",
    "FOMC_CALENDAR_URL",
    "OMB_PFEI_2026_PDF_SHA256",
    "OMB_PFEI_2026_PDF_URL",
    "EventKind",
    "MacroCalendarError",
    "MacroCalendarSnapshot",
    "MacroEvent",
    "PublishedMacroCalendar",
    "SHADOW_WINDOWS_MINUTES",
    "SourceId",
    "SourceResult",
    "assess_decision_shadow",
    "assess_recorded_candidates",
    "build_snapshot",
    "collect_snapshot",
    "collect_snapshot_from_files",
    "failed_source_result",
    "load_latest_snapshot",
    "load_snapshot_for_decision",
    "parse_bea_json",
    "parse_bls_ics",
    "parse_fomc_calendar_html",
    "parse_omb_pfei_2026_pdf",
    "publish_snapshot",
]
