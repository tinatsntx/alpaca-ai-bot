"""Time helpers. Everything is stored in UTC; New York time is only used for
market-session logic and display."""

from __future__ import annotations

import re
import time as _time
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Protocol
from zoneinfo import ZoneInfo

UTC = timezone.utc
NY = ZoneInfo("America/New_York")

_FRACTION = re.compile(r"\.(\d+)")


def utcnow() -> datetime:
    return datetime.now(UTC)


def parse_ts(value: str) -> datetime:
    """Parse an RFC 3339 timestamp (Alpaca uses nanosecond precision and 'Z')."""
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    match = _FRACTION.search(text)
    if match and len(match.group(1)) > 6:
        text = text[: match.start()] + "." + match.group(1)[:6] + text[match.end():]
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def epoch(dt: datetime) -> int:
    return int(dt.timestamp())


def from_epoch(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, UTC)


def iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def ny_date(dt: datetime) -> date:
    return dt.astimezone(NY).date()


@dataclass(frozen=True)
class Session:
    """One official regular trading session."""

    day: date
    open: datetime  # UTC
    close: datetime  # UTC

    @property
    def minutes(self) -> int:
        return int((self.close - self.open).total_seconds() // 60)

    def minute_of(self, dt: datetime) -> float:
        return (dt - self.open).total_seconds() / 60.0

    def is_open_at(self, dt: datetime) -> bool:
        return self.open <= dt < self.close

    @staticmethod
    def from_calendar_row(row: dict) -> "Session":
        day = date.fromisoformat(row["date"])
        open_t = _parse_hhmm(row["open"])
        close_t = _parse_hhmm(row["close"])
        return Session(
            day=day,
            open=datetime.combine(day, open_t, NY).astimezone(UTC),
            close=datetime.combine(day, close_t, NY).astimezone(UTC),
        )

    @staticmethod
    def regular(day: date, close_hour: int = 16) -> "Session":
        """A standard 09:30-16:00 New York session (used by tests/offline tools)."""
        return Session(
            day=day,
            open=datetime.combine(day, time(9, 30), NY).astimezone(UTC),
            close=datetime.combine(day, time(close_hour, 0), NY).astimezone(UTC),
        )


def _parse_hhmm(value: str) -> time:
    value = value.strip()
    if ":" in value:
        hour, minute = value.split(":")[:2]
    else:
        hour, minute = value[:2], value[2:4]
    return time(int(hour), int(minute))


class Clock(Protocol):
    def now(self) -> datetime: ...

    def sleep(self, seconds: float) -> None: ...


class SystemClock:
    def now(self) -> datetime:
        return utcnow()

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            _time.sleep(seconds)


class FakeClock:
    """Deterministic clock for tests and offline simulation."""

    def __init__(self, start: datetime):
        self._now = start.astimezone(UTC)

    def now(self) -> datetime:
        return self._now

    def sleep(self, seconds: float) -> None:
        self._now += timedelta(seconds=max(seconds, 0.0))

    def set(self, dt: datetime) -> None:
        self._now = dt.astimezone(UTC)
