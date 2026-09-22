"""Bar containers, resampling, the live bar store, the research cache, and the
market-data sources (Alpaca REST and an in-memory fake).

Data-quality policy (deliberately tolerant, unlike the retired bot):
* a revised bar simply replaces the earlier version (latest wins);
* a missing minute is just a missing minute - strategies work on the bars
  that exist and skip a symbol only when too little data is present;
* nothing here can stop trading for the whole day.
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Iterable, Protocol

import numpy as np

from trader.timeutil import UTC, Session, epoch, parse_ts, utcnow


@dataclass
class DayBars:
    symbol: str
    session: Session
    ts: np.ndarray  # int64 epoch seconds (bar start)
    o: np.ndarray
    h: np.ndarray
    l: np.ndarray  # noqa: E741
    c: np.ndarray
    v: np.ndarray
    tf_minutes: int = 1

    def __len__(self) -> int:
        return int(self.ts.shape[0])

    @property
    def open_epoch(self) -> int:
        return epoch(self.session.open)

    @property
    def minute(self) -> np.ndarray:
        """Minutes from the session open to each bar's start."""
        return (self.ts - self.open_epoch) / 60.0

    def upto(self, count: int) -> "DayBars":
        return DayBars(self.symbol, self.session, self.ts[:count], self.o[:count], self.h[:count],
                       self.l[:count], self.c[:count], self.v[:count], self.tf_minutes)

    def completed(self, now_epoch: float) -> "DayBars":
        """Only bars whose interval has fully elapsed at ``now_epoch``."""
        end = self.ts + self.tf_minutes * 60
        return self.upto(int(np.searchsorted(end, now_epoch, side="right")))

    @staticmethod
    def empty(symbol: str, session: Session, tf_minutes: int = 1) -> "DayBars":
        z = np.zeros(0)
        return DayBars(symbol, session, np.zeros(0, dtype=np.int64), z, z, z, z, z, tf_minutes)

    @staticmethod
    def from_tuples(symbol: str, session: Session, rows: Iterable[tuple]) -> "DayBars":
        """rows: (epoch_seconds, o, h, l, c, v); filtered to the regular session."""
        open_s, close_s = epoch(session.open), epoch(session.close)
        cleaned: dict[int, tuple] = {}
        for row in rows:
            t = int(row[0])
            if open_s <= t < close_s and all(np.isfinite(row[1:6])) and row[4] > 0:
                cleaned[t] = row  # later duplicates (revisions) win
        if not cleaned:
            return DayBars.empty(symbol, session)
        keys = sorted(cleaned)
        arr = np.array([cleaned[k] for k in keys], dtype=np.float64)
        return DayBars(symbol, session, np.array(keys, dtype=np.int64), arr[:, 1], arr[:, 2],
                       arr[:, 3], arr[:, 4], arr[:, 5])

    def resample(self, minutes: int) -> "DayBars":
        if minutes == self.tf_minutes:
            return self
        if len(self) == 0:
            return DayBars.empty(self.symbol, self.session, minutes)
        width = minutes * 60
        bucket = (self.ts - self.open_epoch) // width
        starts = np.flatnonzero(np.r_[True, bucket[1:] != bucket[:-1]])
        ends = np.r_[starts[1:], len(self)]
        o = self.o[starts]
        c = self.c[ends - 1]
        h = np.maximum.reduceat(self.h, starts)
        low = np.minimum.reduceat(self.l, starts)
        v = np.add.reduceat(self.v, starts)
        ts = self.open_epoch + bucket[starts] * width
        return DayBars(self.symbol, self.session, ts.astype(np.int64), o, h, low, c, v, minutes)


def alpaca_bar_tuple(row: dict) -> tuple:
    return (epoch(parse_ts(row["t"])), float(row["o"]), float(row["h"]), float(row["l"]),
            float(row["c"]), float(row.get("v", 0.0)))


@dataclass
class DailyBars:
    symbol: str
    days: np.ndarray  # int ordinal (date.toordinal)
    o: np.ndarray
    h: np.ndarray
    l: np.ndarray  # noqa: E741
    c: np.ndarray
    v: np.ndarray

    def __len__(self) -> int:
        return int(self.days.shape[0])

    def day(self, index: int) -> date:
        return date.fromordinal(int(self.days[index]))

    def index_of(self, day: date) -> int | None:
        idx = int(np.searchsorted(self.days, day.toordinal()))
        if idx < len(self) and int(self.days[idx]) == day.toordinal():
            return idx
        return None

    def before(self, day: date) -> "DailyBars":
        cut = int(np.searchsorted(self.days, day.toordinal(), side="left"))
        return self.slice(0, cut)

    def slice(self, start: int, stop: int) -> "DailyBars":
        return DailyBars(self.symbol, self.days[start:stop], self.o[start:stop], self.h[start:stop],
                         self.l[start:stop], self.c[start:stop], self.v[start:stop])

    def with_partial(self, day: date, o: float, h: float, low: float, c: float, v: float) -> "DailyBars":
        base = self.before(day)
        return DailyBars(self.symbol, np.r_[base.days, day.toordinal()], np.r_[base.o, o],
                         np.r_[base.h, h], np.r_[base.l, low], np.r_[base.c, c], np.r_[base.v, v])

    @staticmethod
    def from_rows(symbol: str, rows: Iterable[dict]) -> "DailyBars":
        cleaned: dict[int, tuple] = {}
        for row in rows:
            d = parse_ts(row["t"]).astimezone(UTC).date()
            # Alpaca daily bars are stamped at 04:00/05:00 UTC of the session date.
            cleaned[d.toordinal()] = (float(row["o"]), float(row["h"]), float(row["l"]),
                                      float(row["c"]), float(row.get("v", 0.0)))
        keys = sorted(cleaned)
        arr = np.array([cleaned[k] for k in keys], dtype=np.float64).reshape(-1, 5)
        return DailyBars(symbol, np.array(keys, dtype=np.int64), arr[:, 0], arr[:, 1], arr[:, 2],
                         arr[:, 3], arr[:, 4])

    @staticmethod
    def empty(symbol: str) -> "DailyBars":
        z = np.zeros(0)
        return DailyBars(symbol, np.zeros(0, dtype=np.int64), z, z, z, z, z)


class LiveBarStore:
    """Today's minute bars per symbol. Revisions overwrite; gaps are fine."""

    def __init__(self, session: Session):
        self.session = session
        self._bars: dict[str, dict[int, tuple]] = {}
        self.last_update: dict[str, datetime] = {}

    def update(self, symbol: str, rows: Iterable[tuple], observed_at: datetime) -> int:
        book = self._bars.setdefault(symbol, {})
        count = 0
        for row in rows:
            book[int(row[0])] = row
            count += 1
        if count:
            self.last_update[symbol] = observed_at
        return count

    def latest_ts(self) -> int | None:
        stamps = [max(b) for b in self._bars.values() if b]
        return max(stamps) if stamps else None

    def day_bars(self, symbol: str, now: datetime) -> DayBars:
        bars = DayBars.from_tuples(symbol, self.session, self._bars.get(symbol, {}).values())
        return bars.completed(now.timestamp())

    def symbols(self) -> list[str]:
        return sorted(self._bars)


# ------------------------------------------------------------ data sources
class MarketData(Protocol):
    def minute_bars(self, symbols: list[str], start: datetime, end: datetime | None,
                    feed: str) -> dict[str, list[tuple]]: ...

    def daily_bars(self, symbols: list[str], start: date, end: date, feed: str,
                   adjustment: str = "all") -> dict[str, DailyBars]: ...

    def latest_prices(self, symbols: list[str], feed: str) -> dict[str, tuple[float, datetime]]: ...


class AlpacaMarketData:
    def __init__(self, rest):
        self.rest = rest

    def minute_bars(self, symbols, start, end, feed):
        raw = self.rest.get_bars(symbols, "1Min", start, end, feed=feed, adjustment="raw")
        return {sym: [alpaca_bar_tuple(r) for r in rows] for sym, rows in raw.items()}

    def daily_bars(self, symbols, start, end, feed, adjustment="all"):
        start_dt = datetime.combine(start, datetime.min.time(), UTC)
        end_dt = datetime.combine(end, datetime.min.time(), UTC) + timedelta(days=1)
        if feed == "sip":  # the free plan serves SIP data only when it is 15+ minutes old
            end_dt = min(end_dt, utcnow() - timedelta(minutes=16))
        out: dict[str, DailyBars] = {}
        for chunk in _chunks(list(symbols), 30):
            raw = self.rest.get_bars(chunk, "1Day", start_dt, end_dt, feed=feed, adjustment=adjustment)
            for sym, rows in raw.items():
                out[sym] = DailyBars.from_rows(sym, rows)
        return out

    def latest_prices(self, symbols, feed):
        snaps = self.rest.get_snapshots(symbols, feed=feed)
        out: dict[str, tuple[float, datetime]] = {}
        for sym, snap in snaps.items():
            trade = (snap or {}).get("latestTrade") or {}
            bar = (snap or {}).get("minuteBar") or {}
            if trade.get("p"):
                out[sym] = (float(trade["p"]), parse_ts(trade["t"]))
            elif bar.get("c"):
                out[sym] = (float(bar["c"]), parse_ts(bar["t"]) + timedelta(minutes=1))
        return out


class FakeMarketData:
    """Serves preloaded minute/daily bars, never revealing bars from the future."""

    def __init__(self, clock, minute: dict[str, list[tuple]] | None = None,
                 daily: dict[str, DailyBars] | None = None):
        self.clock = clock
        self.minute = minute or {}
        self.daily = daily or {}
        self.calls = 0

    def minute_bars(self, symbols, start, end, feed):
        self.calls += 1
        now_s = self.clock.now().timestamp()
        lo = start.timestamp()
        hi = end.timestamp() if end else float("inf")
        return {
            s: [r for r in self.minute.get(s, []) if lo <= r[0] < hi and r[0] + 60 <= now_s]
            for s in symbols if s in self.minute
        }

    def daily_bars(self, symbols, start, end, feed, adjustment="all"):
        out = {}
        for s in symbols:
            d = self.daily.get(s)
            if d is None:
                continue
            lo = int(np.searchsorted(d.days, start.toordinal()))
            hi = int(np.searchsorted(d.days, end.toordinal(), side="right"))
            out[s] = d.slice(lo, hi)
        return out

    def latest_prices(self, symbols, feed):
        now = self.clock.now()
        out = {}
        for s in symbols:
            rows = [r for r in self.minute.get(s, []) if r[0] + 60 <= now.timestamp()]
            if rows:
                out[s] = (float(rows[-1][4]), now)
        return out


def _chunks(items: list, size: int):
    for i in range(0, len(items), size):
        yield items[i:i + size]


# ---------------------------------------------------------- research cache
def _atomic_write_bytes(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=path.name, suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(payload)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def atomic_write_json(path: Path, doc) -> None:
    _atomic_write_bytes(path, (json.dumps(doc, indent=1, sort_keys=True, default=str) + "\n").encode())


class BarCache:
    """On-disk minute/daily bars for nightly research (numpy .npz files)."""

    def __init__(self, root: Path):
        self.root = root

    def _minute_path(self, feed: str, symbol: str, day: date) -> Path:
        return self.root / "minute" / feed / symbol / f"{day.isoformat()}.npz"

    def has_minute(self, feed: str, symbol: str, day: date) -> bool:
        return self._minute_path(feed, symbol, day).is_file()

    def save_minute(self, feed: str, bars: DayBars) -> None:
        import io
        buf = io.BytesIO()
        np.savez_compressed(buf, ts=bars.ts, o=bars.o, h=bars.h, l=bars.l, c=bars.c, v=bars.v)
        _atomic_write_bytes(self._minute_path(feed, bars.symbol, bars.session.day), buf.getvalue())

    def load_minute(self, feed: str, symbol: str, session: Session) -> DayBars | None:
        path = self._minute_path(feed, symbol, session.day)
        if not path.is_file():
            return None
        try:
            with np.load(path) as z:
                return DayBars(symbol, session, z["ts"].astype(np.int64), z["o"], z["h"], z["l"],
                               z["c"], z["v"])
        except (OSError, ValueError, KeyError):
            return None

    def save_daily(self, feed: str, bars: DailyBars, adjustment: str = "all") -> None:
        import io
        buf = io.BytesIO()
        np.savez_compressed(buf, days=bars.days, o=bars.o, h=bars.h, l=bars.l, c=bars.c, v=bars.v)
        _atomic_write_bytes(self.root / "daily" / f"{feed}-{adjustment}" / f"{bars.symbol}.npz", buf.getvalue())

    def load_daily(self, feed: str, symbol: str, adjustment: str = "all") -> DailyBars | None:
        path = self.root / "daily" / f"{feed}-{adjustment}" / f"{symbol}.npz"
        if not path.is_file():
            return None
        try:
            with np.load(path) as z:
                return DailyBars(symbol, z["days"].astype(np.int64), z["o"], z["h"], z["l"], z["c"], z["v"])
        except (OSError, ValueError, KeyError):
            return None

    def save_sessions(self, sessions: list[Session]) -> None:
        rows = [{"date": s.day.isoformat(), "open": s.open.isoformat(), "close": s.close.isoformat()}
                for s in sessions]
        atomic_write_json(self.root / "sessions.json", rows)

    def load_sessions(self) -> list[Session]:
        path = self.root / "sessions.json"
        if not path.is_file():
            return []
        rows = json.loads(path.read_text(encoding="utf-8"))
        return [Session(date.fromisoformat(r["date"]), datetime.fromisoformat(r["open"]),
                        datetime.fromisoformat(r["close"])) for r in rows]
