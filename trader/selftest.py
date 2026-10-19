"""Offline end-to-end rehearsal of a full trading day.

Uses a fake clock, fake broker, and synthetic bars. It proves the plumbing
(signals -> sizing -> entry -> protection -> exits -> flat at the close)
without any network access. It proves nothing about profitability.
"""

from __future__ import annotations

import tempfile
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from trader.broker import FakeBroker
from trader.config import Settings
from trader.data import FakeMarketData
from trader.engine import Engine
from trader.sim import synthetic_daily, synthetic_day
from trader.timeutil import FakeClock, Session


@dataclass
class Rehearsal:
    engine: Engine
    broker: FakeBroker
    clock: FakeClock
    session: Session


def build(state_dir: Path, day: date = date(2026, 9, 23), *, equity: float = 30_000.0,
          patterns: dict[str, str] | None = None, step_seconds: float = 5.0,
          enabled: tuple[str, ...] | None = None, day_trading: bool = True) -> Rehearsal:
    patterns = patterns or {"AAA": "breakout_up", "BBB": "breakout_down", "CCC": "chop"}
    session = Session.regular(day)
    clock = FakeClock(session.open - timedelta(minutes=50))
    minute = {sym: synthetic_day(session, 100.0 + 10 * i, pat, seed=3 + i)
              for i, (sym, pat) in enumerate(patterns.items())}
    daily = {sym: synthetic_daily(sym, day - timedelta(days=1), start_price=80.0 + 10 * i, seed=5 + i)
             for i, sym in enumerate(patterns)}
    broker = FakeBroker(clock, equity)
    md = FakeMarketData(clock, minute, daily)
    # The rehearsal exercises the day-trading plumbing even while live day trading is off.
    settings = Settings(state_dir=state_dir, universe=tuple(patterns), dashboard_port=0,
                        enabled_strategies=enabled, day_trading=day_trading)
    engine = Engine(settings, broker, md, clock, nightly=lambda e, s: {"headline": "nightly skipped in rehearsal"})
    engine._rehearsal_minute = minute  # type: ignore[attr-defined]
    engine._rehearsal_step = step_seconds  # type: ignore[attr-defined]
    return Rehearsal(engine, broker, clock, session)


def run_day(r: Rehearsal, until_minutes_after_close: int = 25) -> None:
    minute: dict[str, list[tuple]] = r.engine._rehearsal_minute  # type: ignore[attr-defined]
    step = r.engine._rehearsal_step  # type: ignore[attr-defined]
    fed = {sym: 0 for sym in minute}
    end = r.session.close + timedelta(minutes=until_minutes_after_close)
    started = False
    while r.clock.now() < end:
        now_s = r.clock.now().timestamp()
        if not started and r.clock.now() >= r.session.open:
            r.broker.start_day()
            started = True
        for sym, rows in minute.items():
            while fed[sym] < len(rows) and rows[fed[sym]][0] + 60 <= now_s:
                _, o, h, low, c, _ = rows[fed[sym]]
                r.broker.on_bar(sym, o, h, low, c)
                fed[sym] += 1
        r.engine.tick()
        r.clock.sleep(step)


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        r = build(Path(tmp))
        run_day(r)
        ledger = r.engine.ledger
        rows = ledger.positions_for_session(r.session.day)
        closed = [p for p in rows if p.status == "closed" and p.qty > 0]
        still_active = ledger.active_positions()
        leftover = [p for p in r.broker.positions()]
        foreign = [o for o in r.broker.submitted if not str(o.get("client_order_id", "")).startswith("t5-")]
        protected = [o for o in r.broker.submitted if o.get("order_class") == "oco" or o.get("type") == "stop"]
        print(f"selftest: {len(rows)} entries, {len(closed)} closed trades, {len(protected)} protective orders, "
              f"{len(still_active)} still active, {len(leftover)} broker positions left")
        for p in closed:
            print(f"  {p.symbol} {p.side} {p.qty:g} {p.strategy}: {p.entry_price:.2f} -> {p.exit_price:.2f} "
                  f"({p.exit_reason}, {p.r_multiple:+.2f}R)")
        ok = bool(closed) and not still_active and not leftover and not foreign and bool(protected)
        print("SELFTEST_PASSED" if ok else "SELFTEST_FAILED")
        r.engine.ledger.close()
        return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
