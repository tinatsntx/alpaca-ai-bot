"""Durable SQLite ledger: bot-owned positions, orders, signals, and events.

A position row is written BEFORE its entry order is sent (write-ahead), and
its deterministic client order id makes every submission idempotent across
restarts. Only positions recorded here are ever managed or closed.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable

from trader.timeutil import UTC, iso, utcnow

ACTIVE = ("pending", "open", "closing")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS positions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    strategy TEXT NOT NULL,
    style TEXT NOT NULL,
    status TEXT NOT NULL,
    planned_qty REAL NOT NULL,
    qty REAL NOT NULL DEFAULT 0,
    entry_cid TEXT NOT NULL UNIQUE,
    entry_order_id TEXT,
    entry_limit REAL,
    entry_price REAL,
    stop REAL NOT NULL,
    target REAL,
    protect_cid TEXT,
    protect_order_id TEXT,
    protect_attempts INTEGER NOT NULL DEFAULT 0,
    exit_cid TEXT,
    exit_order_id TEXT,
    exit_attempts INTEGER NOT NULL DEFAULT 0,
    exit_price REAL,
    exit_reason TEXT,
    session_date TEXT NOT NULL,
    weight REAL NOT NULL DEFAULT 1.0,
    signal_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    opened_at TEXT,
    closed_at TEXT,
    pnl REAL,
    r_multiple REAL,
    notes TEXT
);
CREATE INDEX IF NOT EXISTS positions_status ON positions(status);
CREATE INDEX IF NOT EXISTS positions_session ON positions(session_date);
CREATE TABLE IF NOT EXISTS signals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_date TEXT NOT NULL,
    created_at TEXT NOT NULL,
    strategy TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    decision_ts INTEGER NOT NULL,
    entry_ref REAL NOT NULL,
    stop REAL NOT NULL,
    target REAL,
    score REAL,
    outcome TEXT NOT NULL,
    reason TEXT,
    UNIQUE(strategy, symbol, side, decision_ts)
);
CREATE TABLE IF NOT EXISTS daily (
    session_date TEXT PRIMARY KEY,
    start_equity REAL,
    end_equity REAL,
    pnl REAL,
    halted INTEGER NOT NULL DEFAULT 0,
    halt_reason TEXT,
    nightly_done INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at TEXT NOT NULL,
    level TEXT NOT NULL,
    kind TEXT NOT NULL,
    message TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


@dataclass
class Position:
    id: int
    symbol: str
    side: str
    strategy: str
    style: str
    status: str
    planned_qty: float
    qty: float
    entry_cid: str
    entry_order_id: str | None
    entry_limit: float | None
    entry_price: float | None
    stop: float
    target: float | None
    protect_cid: str | None
    protect_order_id: str | None
    protect_attempts: int
    exit_cid: str | None
    exit_order_id: str | None
    exit_attempts: int
    exit_price: float | None
    exit_reason: str | None
    session_date: str
    weight: float
    signal_json: str
    created_at: str
    opened_at: str | None
    closed_at: str | None
    pnl: float | None
    r_multiple: float | None
    notes: str | None
    partial_qty: float = 0.0  # shares already closed by a partly filled protective order
    partial_pnl: float = 0.0  # realized P&L on those shares

    @property
    def is_long(self) -> bool:
        return self.side == "long"

    @property
    def created_dt(self) -> datetime:
        return datetime.fromisoformat(self.created_at.replace("Z", "+00:00"))

    @property
    def signal(self) -> dict:
        return json.loads(self.signal_json)


class Ledger:
    def __init__(self, path: Path):
        self.path = path
        self.observer: Callable[[str, str, str], None] | None = None  # called after each event() insert
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(path), timeout=30, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.executescript(_SCHEMA)
        columns = {row[1] for row in self._conn.execute("PRAGMA table_info(positions)")}
        for name in ("partial_qty", "partial_pnl"):  # added 2026-09-24
            if name not in columns:
                self._conn.execute(f"ALTER TABLE positions ADD COLUMN {name} REAL NOT NULL DEFAULT 0")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _exec(self, sql: str, args: tuple = ()) -> sqlite3.Cursor:
        with self._lock:
            return self._conn.execute(sql, args)

    # ------------------------------------------------------------ positions
    def add_pending(self, *, symbol: str, side: str, strategy: str, style: str, planned_qty: float,
                    entry_cid: str, entry_limit: float, stop: float, target: float | None,
                    session_date: date, weight: float, signal: dict, now: datetime | None = None) -> int:
        cur = self._exec(
            """INSERT INTO positions (symbol, side, strategy, style, status, planned_qty, entry_cid,
               entry_limit, stop, target, session_date, weight, signal_json, created_at)
               VALUES (?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (symbol, side, strategy, style, planned_qty, entry_cid, entry_limit, stop, target,
             session_date.isoformat(), weight, json.dumps(signal, sort_keys=True, default=str),
             iso(now or utcnow())),
        )
        assert cur.lastrowid is not None
        return int(cur.lastrowid)

    def update(self, position_id: int, **fields: Any) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields)
        self._exec(f"UPDATE positions SET {cols} WHERE id = ?", (*fields.values(), position_id))

    def get(self, position_id: int) -> Position | None:
        row = self._exec("SELECT * FROM positions WHERE id = ?", (position_id,)).fetchone()
        return Position(**dict(row)) if row else None

    def by_entry_cid(self, cid: str) -> Position | None:
        row = self._exec("SELECT * FROM positions WHERE entry_cid = ?", (cid,)).fetchone()
        return Position(**dict(row)) if row else None

    def active_positions(self) -> list[Position]:
        rows = self._exec(
            f"SELECT * FROM positions WHERE status IN ({','.join('?' * len(ACTIVE))}) ORDER BY id", ACTIVE
        ).fetchall()
        return [Position(**dict(r)) for r in rows]

    def positions_for_session(self, session_date: date) -> list[Position]:
        rows = self._exec("SELECT * FROM positions WHERE session_date = ? ORDER BY id",
                          (session_date.isoformat(),)).fetchall()
        return [Position(**dict(r)) for r in rows]

    def has_traded(self, strategy: str, symbol: str, session_date: date) -> bool:
        row = self._exec(
            """SELECT 1 FROM positions WHERE strategy = ? AND symbol = ? AND session_date = ?
               AND NOT (status = 'canceled' AND qty = 0) LIMIT 1""",
            (strategy, symbol, session_date.isoformat()),
        ).fetchone()
        return row is not None

    def entries_count(self, session_date: date, style: str | None = None) -> int:
        sql = """SELECT COUNT(*) FROM positions WHERE session_date = ?
                 AND NOT (status = 'canceled' AND qty = 0)"""
        args: list[Any] = [session_date.isoformat()]
        if style:
            sql += " AND style = ?"
            args.append(style)
        return int(self._exec(sql, tuple(args)).fetchone()[0])

    def closed_trades(self, *, strategy: str | None = None, limit: int = 500,
                      since: date | None = None) -> list[Position]:
        sql = "SELECT * FROM positions WHERE status = 'closed' AND qty > 0"
        args: list[Any] = []
        if strategy:
            sql += " AND strategy = ?"
            args.append(strategy)
        if since:
            sql += " AND session_date >= ?"
            args.append(since.isoformat())
        sql += " ORDER BY closed_at DESC LIMIT ?"
        args.append(limit)
        return [Position(**dict(r)) for r in self._exec(sql, tuple(args)).fetchall()]

    # -------------------------------------------------------------- signals
    def record_signal(self, session_date: date, signal: dict, outcome: str, reason: str,
                      now: datetime | None = None) -> None:
        self._exec(
            """INSERT INTO signals (session_date, created_at, strategy, symbol, side, decision_ts,
               entry_ref, stop, target, score, outcome, reason)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(strategy, symbol, side, decision_ts) DO UPDATE SET
               outcome = excluded.outcome, reason = excluded.reason""",
            (session_date.isoformat(), iso(now or utcnow()), signal["strategy"], signal["symbol"],
             signal["side"], int(signal["decision_ts"]), float(signal["entry_ref"]), float(signal["stop"]),
             signal.get("target"), signal.get("score"), outcome, reason[:300]),
        )

    def signal_seen(self, strategy: str, symbol: str, side: str, decision_ts: int) -> bool:
        row = self._exec("SELECT 1 FROM signals WHERE strategy=? AND symbol=? AND side=? AND decision_ts=?",
                         (strategy, symbol, side, int(decision_ts))).fetchone()
        return row is not None

    def signals_for_session(self, session_date: date, limit: int = 200) -> list[dict]:
        rows = self._exec("SELECT * FROM signals WHERE session_date = ? ORDER BY id DESC LIMIT ?",
                          (session_date.isoformat(), limit)).fetchall()
        return [dict(r) for r in rows]

    # ---------------------------------------------------------------- daily
    def daily(self, session_date: date) -> dict | None:
        row = self._exec("SELECT * FROM daily WHERE session_date = ?", (session_date.isoformat(),)).fetchone()
        return dict(row) if row else None

    def upsert_daily(self, session_date: date, **fields: Any) -> None:
        existing = self.daily(session_date)
        fields["updated_at"] = iso(utcnow())
        if existing is None:
            cols = ["session_date", *fields]
            self._exec(f"INSERT INTO daily ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                       (session_date.isoformat(), *fields.values()))
        else:
            sets = ", ".join(f"{k} = ?" for k in fields)
            self._exec(f"UPDATE daily SET {sets} WHERE session_date = ?", (*fields.values(), session_date.isoformat()))

    def recent_daily(self, limit: int = 30) -> list[dict]:
        rows = self._exec("SELECT * FROM daily ORDER BY session_date DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    # --------------------------------------------------------------- events
    def event(self, level: str, kind: str, message: str) -> None:
        self._exec("INSERT INTO events (at, level, kind, message) VALUES (?, ?, ?, ?)",
                   (iso(utcnow()), level, kind, message[:1000]))
        if self.observer is not None:
            try:
                self.observer(level, kind, message)
            except Exception:  # an observer (the phone alerts) can never break the ledger
                pass

    def recent_events(self, limit: int = 50) -> list[dict]:
        rows = self._exec("SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    def prune(self, keep_days: int = 60) -> None:
        cutoff = iso(datetime.now(UTC) - timedelta(days=keep_days))
        self._exec("DELETE FROM events WHERE at < ?", (cutoff,))
        self._exec("DELETE FROM signals WHERE created_at < ?", (cutoff,))

    # ------------------------------------------------------------------- kv
    def kv_get(self, key: str, default: Any = None) -> Any:
        row = self._exec("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def kv_set(self, key: str, value: Any) -> None:
        self._exec(
            "INSERT INTO kv (key, value, updated_at) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET "
            "value = excluded.value, updated_at = excluded.updated_at",
            (key, json.dumps(value, sort_keys=True, default=str), iso(utcnow())),
        )
