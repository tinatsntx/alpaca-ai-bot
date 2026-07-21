"""Injected official US-equity sessions used by live and replay paths.

The module intentionally contains no holiday heuristics and performs no I/O.
Callers must inject a versioned authoritative schedule.  An absent date is an
error, not an invitation to assume a normal weekday session.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from types import MappingProxyType
from typing import Iterable, Mapping
from zoneinfo import ZoneInfo

from .data import canonical_sha256, require_utc


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")


class CalendarError(ValueError):
    """Base class for invalid or unavailable official-session data."""


class CalendarUnavailable(CalendarError):
    """Raised when no injected authoritative answer exists for a date."""


class MarketClosed(CalendarError):
    """Raised when a timestamp is outside its official trading session."""


@dataclass(frozen=True, slots=True)
class MarketSession:
    session_date: date
    open_utc: datetime
    close_utc: datetime
    calendar_name: str
    calendar_version: str
    source: str
    is_early_close: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.session_date, date):
            raise TypeError("session_date must be a date")
        for name in ("calendar_name", "calendar_version", "source"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise CalendarError(f"{name} cannot be blank")
        open_utc = require_utc(self.open_utc, "open_utc")
        close_utc = require_utc(self.close_utc, "close_utc")
        if close_utc <= open_utc:
            raise CalendarError("session close must follow session open")
        if open_utc.astimezone(NEW_YORK).date() != self.session_date:
            raise CalendarError("session_date disagrees with official open")
        object.__setattr__(self, "open_utc", open_utc)
        object.__setattr__(self, "close_utc", close_utc)

    def contains(self, timestamp: datetime, *, include_close: bool = False) -> bool:
        timestamp = require_utc(timestamp, "timestamp")
        if include_close:
            return self.open_utc <= timestamp <= self.close_utc
        return self.open_utc <= timestamp < self.close_utc

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


def session_from_eastern(
    session_date: date,
    *,
    open_time: time = time(9, 30),
    close_time: time = time(16, 0),
    calendar_name: str = "XNYS",
    calendar_version: str,
    source: str,
    is_early_close: bool = False,
) -> MarketSession:
    """Build an explicit official session with DST-correct UTC timestamps."""

    if open_time.tzinfo is not None or close_time.tzinfo is not None:
        raise CalendarError("local session times must be naive wall-clock times")
    local_open = datetime.combine(session_date, open_time, tzinfo=NEW_YORK)
    local_close = datetime.combine(session_date, close_time, tzinfo=NEW_YORK)
    return MarketSession(
        session_date=session_date,
        open_utc=local_open.astimezone(UTC),
        close_utc=local_close.astimezone(UTC),
        calendar_name=calendar_name,
        calendar_version=calendar_version,
        source=source,
        is_early_close=is_early_close,
    )


class OfficialSessionCalendar:
    """A finite, immutable, injected official schedule.

    ``covered_dates`` distinguishes known closures from unavailable calendar
    data.  Every covered date must have either a session or an explicit closed
    marker.  This lets all decision paths fail closed when coverage is missing.
    """

    def __init__(
        self,
        sessions: Iterable[MarketSession],
        *,
        covered_dates: Iterable[date],
        calendar_name: str,
        calendar_version: str,
        source: str,
    ) -> None:
        for name, value in (
            ("calendar_name", calendar_name),
            ("calendar_version", calendar_version),
            ("source", source),
        ):
            if not isinstance(value, str) or not value.strip():
                raise CalendarError(f"{name} cannot be blank")
        coverage = frozenset(covered_dates)
        if not coverage:
            raise CalendarError("covered_dates cannot be empty")
        mapping: dict[date, MarketSession] = {}
        for session in sessions:
            if session.calendar_name != calendar_name:
                raise CalendarError("mixed calendar names are forbidden")
            if session.calendar_version != calendar_version:
                raise CalendarError("mixed calendar versions are forbidden")
            if session.source != source:
                raise CalendarError("mixed calendar sources are forbidden")
            if session.session_date not in coverage:
                raise CalendarError("session falls outside declared coverage")
            if session.session_date in mapping:
                raise CalendarError("duplicate official session date")
            mapping[session.session_date] = session
        self.calendar_name = calendar_name
        self.calendar_version = calendar_version
        self.source = source
        self._covered_dates = coverage
        self._sessions: Mapping[date, MarketSession] = MappingProxyType(mapping)

    @property
    def checksum(self) -> str:
        return canonical_sha256(
            {
                "calendar_name": self.calendar_name,
                "calendar_version": self.calendar_version,
                "source": self.source,
                "covered_dates": sorted(value.isoformat() for value in self._covered_dates),
                "sessions": [
                    self._sessions[key] for key in sorted(self._sessions)
                ],
            }
        )

    def session_on(self, session_date: date) -> MarketSession | None:
        if session_date not in self._covered_dates:
            raise CalendarUnavailable(
                f"official calendar has no coverage for {session_date.isoformat()}"
            )
        return self._sessions.get(session_date)

    def require_session(self, session_date: date) -> MarketSession:
        session = self.session_on(session_date)
        if session is None:
            raise MarketClosed(f"market is officially closed on {session_date.isoformat()}")
        return session

    def session_for_timestamp(self, timestamp: datetime) -> MarketSession | None:
        timestamp = require_utc(timestamp, "timestamp")
        local_date = timestamp.astimezone(NEW_YORK).date()
        return self.session_on(local_date)

    def require_open(self, timestamp: datetime) -> MarketSession:
        timestamp = require_utc(timestamp, "timestamp")
        session = self.session_for_timestamp(timestamp)
        if session is None or not session.contains(timestamp):
            raise MarketClosed("timestamp is outside the official market session")
        return session

    def entry_cutoff(self, session: MarketSession, minutes_before_close: int) -> datetime:
        if minutes_before_close < 0:
            raise CalendarError("minutes_before_close cannot be negative")
        authoritative = self.require_session(session.session_date)
        if authoritative != session:
            raise CalendarError("session is not from this exact calendar snapshot")
        cutoff = session.close_utc - timedelta(minutes=minutes_before_close)
        if cutoff <= session.open_utc:
            raise CalendarError("entry cutoff leaves no valid trading interval")
        return cutoff

    def require_before_entry_cutoff(
        self, timestamp: datetime, *, minutes_before_close: int
    ) -> MarketSession:
        session = self.require_open(timestamp)
        if require_utc(timestamp, "timestamp") >= self.entry_cutoff(
            session, minutes_before_close
        ):
            raise MarketClosed("entry timestamp is at or after official cutoff")
        return session
