"""The trading engine: one resilient loop driven by the official calendar.

Daily timeline (New York time, regular session 09:30-16:00):
    08:45  prepare: account, learned params/weights, daily history, assets
    09:30+ every minute: fetch new IEX bars for the universe (the swing check
           needs today's range), evaluate the intraday strategies when day
           trading is on, size and send entries; sync orders ~10 s
    15:40  last new intraday entries (20 minutes before the close)
    15:45  swing check: exits for swing positions, new swing entries
    15:55  flatten every intraday position (swing positions keep their stops)
    16:20  nightly study (backtests, parameter/weight selection, report)

Failure policy: an error affects only the step (or symbol) that raised it.
The loop logs it and carries on; nothing here ends the trading day except
the explicit daily-loss stop or an operator PAUSE file.
"""

from __future__ import annotations

import logging
import os
import signal as signals_module
from collections import deque
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Callable

import numpy as np

from trader import learning
from trader.alerts import Alerter, NullAlerter, build_tag, daily_summary_text
from trader.alpaca_rest import AlpacaError
from trader.broker import Broker
from trader.config import Settings
from trader.data import DailyBars, LiveBarStore, MarketData, atomic_write_json
from trader.execution import OrderManager
from trader.indicators import atr
from trader.ledger import Ledger
from trader.risk import AccountState, AssetInfo, Exposure, RiskManager
from trader.strategies import INTRADAY, LONG, SWING, DayContext, Signal
from trader.timeutil import NY, Session, epoch, iso

log = logging.getLogger(__name__)

PREPARE_MINUTES_BEFORE_OPEN = 45
NIGHTLY_MINUTES_AFTER_CLOSE = 20
ACCOUNT_REFRESH_SECONDS = 30
SYNC_SECONDS = 10
SYNC_SECONDS_URGENT = 3  # while an entry or exit is in flight
BAR_FETCH_OFFSET_SECONDS = 4
ERROR_DISPLAY_HOURS = 24  # one transient timeout must not be reported as "recent" forever
TICK_FAILURES_ALERT = 10
FETCH_FAILURES_ALERT = 5
RESTART_ALERTS_PER_DAY = 5
NIGHTLY_BUSY_MINUTES = 45  # status.json stays "fresh" for the heartbeat this long while the study blocks the loop


@dataclass
class DayState:
    session: Session
    store: LiveBarStore
    prepared: bool = False
    prepare_attempted_at: datetime | None = None
    contexts: dict[str, DayContext] = field(default_factory=dict)
    daily_adj: dict[str, DailyBars] = field(default_factory=dict)
    assets: dict[str, AssetInfo] = field(default_factory=dict)
    learned: dict = field(default_factory=dict)
    last_fetch_minute: int = -1
    swing_done: bool = False
    stale_checked: bool = False
    halted: bool = False
    halt_reason: str | None = None
    closed_out: bool = False
    pdt_noted: bool = False


class Engine:
    def __init__(self, settings: Settings, broker: Broker, market_data: MarketData, clock, *,
                 ledger: Ledger | None = None,
                 nightly: Callable[["Engine", Session], dict] | None = None,
                 alerter: Alerter | NullAlerter | None = None):
        self.s = settings
        self.broker = broker
        self.md = market_data
        self.clock = clock
        settings.state_dir.mkdir(parents=True, exist_ok=True)
        self.ledger = ledger or Ledger(settings.state_dir / "trader.sqlite3")
        self.alerts: Alerter | NullAlerter = alerter if alerter is not None else NullAlerter()
        if isinstance(self.alerts, Alerter):
            self.ledger.observer = self.alerts.on_ledger_event
        self.tick_failures = 0
        self.fetch_failures = 0
        self.risk = RiskManager(settings.risk)
        self.orders = OrderManager(broker, self.ledger, settings.risk, clock)
        self.nightly = nightly if nightly is not None else learning.nightly_for_engine
        self.calendar: dict[date, Session] = {}
        self.calendar_loaded_for: date | None = None
        self.day: DayState | None = None
        self.account: AccountState | None = None
        self.account_at: datetime | None = None
        self.last_sync_at: datetime | None = None
        self.broker_positions: list[dict] = []
        self.errors: deque[tuple[datetime, str]] = deque(maxlen=20)
        self.last_status_at: datetime | None = None
        self.running = True
        self.started_at = clock.now()
        self.nightly_attempts: dict[date, int] = {}
        self.latest_study: dict | None = None  # re-read after each nightly so status shows it at once
        self.busy_until: datetime | None = None  # set while the nightly study blocks the loop

    # ------------------------------------------------------------------ run
    def run(self) -> None:
        def stop(signum, frame):  # noqa: ARG001
            log.info("signal %s received; stopping after this tick", signum)
            self.running = False
        for sig in (signals_module.SIGTERM, signals_module.SIGINT):
            try:
                signals_module.signal(sig, stop)
            except (ValueError, OSError):
                pass
        log.info("engine started (paper only); universe=%d symbols", len(self.s.universe))
        self.ledger.event("info", "engine_started", f"universe {len(self.s.universe)} symbols")
        starts = self._count_start()
        if starts <= RESTART_ALERTS_PER_DAY:
            self.alerts.notify("started", f"started, paper only, {len(self.s.universe)} symbols{build_tag(os.environ)}")
        elif starts == RESTART_ALERTS_PER_DAY + 1:
            self.alerts.notify("restarts_muted", "The bot has restarted more than 5 times today; further restart "
                                                 "alerts are muted until tomorrow.")
        while self.running:
            self.tick()
            self.clock.sleep(self._sleep_seconds())
        self._write_status(self.clock.now(), force=True)
        if starts <= RESTART_ALERTS_PER_DAY:
            self.alerts.notify("stopped", "stopping (shutdown signal or exit).")
        self.alerts.flush(3.0)
        log.info("engine stopped")

    def _count_start(self) -> int:
        """This start's number today (New York date), kept in the ledger so a crash loop cannot flood the
        phone. A ledger problem never stops the engine: it then counts as the first start."""
        try:
            key = f"started_alerts:{self.clock.now().astimezone(NY).date().isoformat()}"
            count = int(self.ledger.kv_get(key, 0) or 0) + 1
            self.ledger.kv_set(key, count)
            return count
        except Exception as exc:
            log.warning("start count unavailable: %s", type(exc).__name__)
            return 1

    def _sleep_seconds(self) -> float:
        now = self.clock.now()
        session = self.day.session if self.day else None
        if session and session.open - timedelta(minutes=1) <= now < session.close + timedelta(minutes=1):
            return 2.0
        return 20.0

    def tick(self) -> None:
        now = self.clock.now()
        try:
            self._tick(now)
        except Exception as exc:  # the loop must survive anything
            log.exception("tick failed")
            self._error(f"tick: {type(exc).__name__}: {exc}")
            self.tick_failures += 1
            if self.tick_failures == TICK_FAILURES_ALERT:
                self.alerts.notify("engine_loop", "The trading loop has failed 10 times in a row. "
                                                  "It keeps retrying; check the worker log.")
        else:
            self.tick_failures = 0
        self._write_status(now)

    def _tick(self, now: datetime) -> None:
        session = self._session_for(now)
        self._catch_up_nightly(now)
        if session is None:
            return
        if self.day is None or self.day.session.day != session.day:
            self.day = DayState(session=session, store=LiveBarStore(session))
        if now < session.open - timedelta(minutes=PREPARE_MINUTES_BEFORE_OPEN):
            return
        if not self.day.prepared:
            self._prepare(now)
        if session.open <= now < session.close:
            self._trading_tick(now)
        elif now >= session.close:
            self._after_close(now)

    # ------------------------------------------------------------- calendar
    def _session_for(self, now: datetime) -> Session | None:
        today = now.astimezone(NY).date()
        if self.calendar_loaded_for != today:
            try:
                rows = self.broker.calendar(today - timedelta(days=12), today + timedelta(days=12))
                self.calendar = {s.day: s for s in (Session.from_calendar_row(r) for r in rows)}
                self.calendar_loaded_for = today
            except AlpacaError as exc:
                self._error(f"calendar: {exc}")
                if not self.calendar:
                    return None
        return self.calendar.get(today)

    def last_completed_session(self, now: datetime) -> Session | None:
        done = [s for s in self.calendar.values() if s.close <= now]
        return max(done, key=lambda s: s.close) if done else None

    # -------------------------------------------------------------- prepare
    def _prepare(self, now: datetime) -> None:
        day = self.day
        assert day is not None
        if day.prepare_attempted_at and (now - day.prepare_attempted_at).total_seconds() < 120:
            return
        day.prepare_attempted_at = now
        session = day.session
        log.info("preparing session %s", session.day)
        self._refresh_account(now, force=True)
        day.learned = learning.load_current(self.s.state_dir)
        start = session.day - timedelta(days=700)
        end = session.day - timedelta(days=1)
        raw = self._daily(start, end, "raw")
        day.daily_adj = self._daily(start, end, "all")
        for sym in self.s.universe:
            hist = raw.get(sym)
            if hist is None or len(hist) < 2:
                day.contexts[sym] = DayContext(session)
                continue
            hist = hist.before(session.day)
            daily_atr = atr(hist.h, hist.l, hist.c, 14)[-1] if len(hist) >= 15 else None
            day.contexts[sym] = DayContext(session, prev_close=float(hist.c[-1]),
                                           daily_atr=None if daily_atr is None or np.isnan(daily_atr) else float(daily_atr))
        for sym in self.s.universe:
            if sym in day.assets:
                continue
            try:
                day.assets[sym] = AssetInfo.from_alpaca(self.broker.asset(sym))
            except AlpacaError as exc:
                self._error(f"asset {sym}: {exc}")
        if self.account is not None:
            self.ledger.upsert_daily(session.day, start_equity=self.account.last_equity)
        self._sync(now, force=True)
        day.prepared = bool(raw) and len(day.assets) >= len(self.s.universe) // 2
        weights = {k: v.get("weight") for k, v in day.learned.get("strategies", {}).items()}
        self.ledger.event("info", "prepared", f"{session.day}: contexts {sum(1 for c in day.contexts.values() if c.prev_close)}"
                          f"/{len(self.s.universe)}, learned {day.learned.get('as_of', 'defaults')}, weights {weights}")

    def _daily(self, start: date, end: date, adjustment: str) -> dict[str, DailyBars]:
        for feed in (self.s.daily_feed, "iex"):
            try:
                return self.md.daily_bars(list(self.s.universe), start, end, feed, adjustment)
            except AlpacaError as exc:
                self._error(f"daily bars ({feed}, {adjustment}): {exc}")
        return {}

    # -------------------------------------------------------------- trading
    def _trading_tick(self, now: datetime) -> None:
        day = self.day
        assert day is not None
        session = day.session
        minute = session.minute_of(now)
        self._refresh_account(now)
        self._sync(now, urgent=any(p.status != "open" for p in self.ledger.active_positions()))
        self._check_daily_loss(now)
        if day.halted:
            self._flatten_intraday("daily_loss_stop")  # also catches entries that filled late
        if not day.stale_checked and minute >= 1:
            day.stale_checked = True
            self.orders.retry_stuck_exits()
            for pos in self.ledger.active_positions():
                if pos.style == "intraday" and pos.session_date < session.day.isoformat():
                    self.orders.begin_exit(pos, "stale_intraday")
        flatten_at = session.minutes - self.s.risk.flatten_minutes_before_close
        if minute >= flatten_at:
            self._flatten_intraday("eod")
        current_minute = int(epoch(now) // 60)
        if current_minute > day.last_fetch_minute and now.second >= BAR_FETCH_OFFSET_SECONDS:
            day.last_fetch_minute = current_minute
            self._fetch_bars(now)
            if self.s.day_trading and minute < session.minutes - self.s.risk.no_new_intraday_minutes_before_close:
                self._evaluate_intraday(now)
        swing_at = session.minutes - self.s.risk.swing_minutes_before_close
        if not day.swing_done and swing_at <= minute < flatten_at:
            day.swing_done = True
            self._evaluate_swing(now)

    def _refresh_account(self, now: datetime, force: bool = False) -> None:
        if not force and self.account_at and (now - self.account_at).total_seconds() < ACCOUNT_REFRESH_SECONDS:
            return
        try:
            self.account = AccountState.from_alpaca(self.broker.account())
            self.account_at = now
        except AlpacaError as exc:
            self._error(f"account: {exc}")

    def _sync(self, now: datetime, force: bool = False, urgent: bool = False) -> None:
        interval = SYNC_SECONDS_URGENT if urgent else SYNC_SECONDS
        if not force and self.last_sync_at and (now - self.last_sync_at).total_seconds() < interval:
            return
        self.last_sync_at = now
        self.orders.sync()
        try:
            self.broker_positions = self.broker.positions()
        except AlpacaError as exc:
            self._error(f"positions: {exc}")

    def _check_daily_loss(self, now: datetime) -> None:
        day = self.day
        if day is None or day.halted or self.account is None:
            return
        if self.risk.daily_loss_hit(self.account):
            day.halted = True
            day.halt_reason = (f"daily loss stop: equity {self.account.equity:,.2f} vs prior close "
                               f"{self.account.last_equity:,.2f} ({self.account.day_pnl_pct:+.2%})")
            self.ledger.upsert_daily(day.session.day, halted=1, halt_reason=day.halt_reason)
            self.ledger.event("warn", "halted", day.halt_reason)
            log.warning(day.halt_reason)
            self._flatten_intraday("daily_loss_stop")

    def _flatten_intraday(self, reason: str) -> None:
        for pos in self.ledger.active_positions():
            if pos.style == "intraday" and pos.status in ("pending", "open"):
                self.orders.begin_exit(pos, reason)

    def _fetch_bars(self, now: datetime) -> None:
        day = self.day
        assert day is not None
        latest = day.store.latest_ts()
        start = day.session.open if latest is None else max(
            day.session.open, datetime.fromtimestamp(latest - 180, now.tzinfo))
        try:
            rows = self.md.minute_bars(list(self.s.universe), start, None, self.s.live_feed)
        except AlpacaError as exc:
            self._error(f"bars: {exc}")
            self.fetch_failures += 1
            if self.fetch_failures == FETCH_FAILURES_ALERT:
                self.alerts.notify("market_data", "Market data has been unavailable for about 5 minutes "
                                                  "during the session.")
            return
        if self.fetch_failures >= FETCH_FAILURES_ALERT:
            self.alerts.notify("market_data_ok", "Market data is back.")
        self.fetch_failures = 0
        for sym, bars in rows.items():
            day.store.update(sym, bars, now)
            if bars:
                self.orders.last_prices[sym] = float(bars[-1][4])

    def _paused(self) -> bool:
        return (self.s.state_dir / "PAUSE").exists()

    def _enabled(self, name: str) -> bool:
        return self.s.enabled_strategies is None or name in self.s.enabled_strategies

    def _strategy_cfg(self, name: str) -> tuple[dict, float]:
        learned = (self.day.learned if self.day else {}).get("strategies", {}).get(name, {})
        strat = INTRADAY.get(name) or SWING[name]
        params = dict(strat.defaults)
        params.update(learned.get("params") or {})
        weight = float(learned.get("weight", strat.default_weight))
        return params, weight

    def _evaluate_intraday(self, now: datetime) -> None:
        day = self.day
        assert day is not None
        if self.account is not None and not self.risk.day_trading_allowed(self.account):
            if not day.pdt_noted:
                day.pdt_noted = True
                self.ledger.event("warn", "pdt_guard", "equity below the day-trading minimum; intraday entries paused")
            return
        now_s = now.timestamp()
        candidates: list[tuple[float, Signal]] = []
        for sym in self.s.universe:
            bars = day.store.day_bars(sym, now)
            if len(bars) == 0:
                continue
            ctx = day.contexts.get(sym) or DayContext(day.session)
            for name, strat in INTRADAY.items():
                if not self._enabled(name):
                    continue
                params, weight = self._strategy_cfg(name)
                view = bars if strat.timeframe == 1 else bars.resample(strat.timeframe).completed(now_s)
                try:
                    found = strat.signals(view, ctx, params)
                except Exception as exc:
                    self._error(f"{name} {sym}: {type(exc).__name__}: {exc}")
                    continue
                for sig in found:
                    if now_s - sig.decision_ts > self.s.risk.max_signal_age_seconds:
                        continue
                    if self.ledger.signal_seen(sig.strategy, sig.symbol, sig.side, sig.decision_ts):
                        continue
                    candidates.append((weight, sig))
        self._consider_all(candidates, now)

    def _evaluate_swing(self, now: datetime) -> None:
        day = self.day
        assert day is not None
        try:
            prices = self.md.latest_prices(list(self.s.universe), self.s.live_feed)
        except AlpacaError as exc:
            self._error(f"swing prices: {exc}")
            day.swing_done = False  # retry next tick
            return
        candidates: list[tuple[float, Signal]] = []
        active = self.ledger.active_positions()
        for sym in self.s.universe:
            hist = day.daily_adj.get(sym)
            bars = day.store.day_bars(sym, now)
            if hist is None or sym not in prices or len(bars) == 0:
                continue
            price = prices[sym][0]
            daily = hist.with_partial(day.session.day, float(bars.o[0]), max(float(bars.h.max()), price),
                                      min(float(bars.l.min()), price), price, float(bars.v.sum()))
            t = len(daily) - 1
            for pos in active:
                if pos.symbol != sym or pos.style != "swing" or pos.status != "open":
                    continue
                strat = SWING.get(pos.strategy)
                if strat is None:
                    continue
                params, _ = self._strategy_cfg(pos.strategy)
                entry_index = daily.index_of(date.fromisoformat(pos.session_date))
                if entry_index is None:
                    entry_index = max(0, t - 1)
                if entry_index < t and strat.should_exit(daily, t, pos.side, entry_index, params):
                    self.orders.begin_exit(pos, "rule")
            for name, strat in SWING.items():
                if not self._enabled(name):
                    continue
                params, weight = self._strategy_cfg(name)
                try:
                    entries = [e for e in strat.entries(daily, params) if e.index == t]
                except Exception as exc:
                    self._error(f"{name} {sym}: {type(exc).__name__}: {exc}")
                    continue
                for e in entries:
                    candidates.append((weight, Signal(
                        strategy=name, symbol=sym, side=e.side, style="swing", bar_ts=epoch(day.session.open),
                        decision_ts=int(now.timestamp()), entry_ref=price, stop=e.stop, target=e.target,
                        score=e.score, reason=e.reason)))
        self._consider_all(candidates, now, prices={k: v[0] for k, v in prices.items()})
        # Persisted so a restart after the check does not report it as missed.
        self.ledger.kv_set(f"swing_done:{day.session.day.isoformat()}", True)

    def _consider_all(self, candidates: list[tuple[float, Signal]], now: datetime,
                      prices: dict[str, float] | None = None) -> None:
        if not candidates:
            return
        candidates.sort(key=lambda ws: (-ws[0], -ws[1].score))
        if prices is None:
            try:
                prices = {k: v[0] for k, v in
                          self.md.latest_prices(sorted({s.symbol for _, s in candidates}), self.s.live_feed).items()}
            except AlpacaError as exc:
                self._error(f"quotes: {exc}")
                prices = {}
        for weight, sig in candidates:
            try:
                self._consider(sig, weight, prices.get(sig.symbol), now)
            except AlpacaError as exc:
                self._error(f"entry {sig.symbol}: {exc}")

    def _consider(self, sig: Signal, weight: float, price: float | None, now: datetime) -> None:
        day = self.day
        assert day is not None
        today = day.session.day
        record = lambda outcome, reason: self.ledger.record_signal(today, sig.to_dict(), outcome, reason, now)  # noqa: E731
        if day.halted:
            return record("rejected", day.halt_reason or "halted")
        if self._paused():
            return record("rejected", "paused by operator (PAUSE file)")
        if self.account is None:
            return record("rejected", "account unavailable")
        if self.ledger.has_traded(sig.strategy, sig.symbol, today):
            return record("rejected", "already traded this setup today")
        if price is None:
            price = self.orders.last_prices.get(sig.symbol)
        if price is None:
            return record("rejected", "no current price")
        long = sig.side == LONG
        if sig.target is not None:
            halfway = sig.entry_ref + 0.5 * (sig.target - sig.entry_ref)
            if (long and price >= halfway) or (not long and price <= halfway):
                return record("rejected", f"price {price:.2f} ran more than halfway to the target")
        exposures, busy = self._exposures()
        decision = self.risk.size(sig, price, self.account, exposures, day.assets.get(sig.symbol),
                                  weight=weight, entries_today=self.ledger.entries_count(today, sig.style),
                                  busy_symbols=busy)
        if not decision.approved:
            return record("rejected", decision.reason)
        pos = self.orders.submit_entry(sig, decision.qty, price, today, weight)
        if pos is None:
            return record("rejected", "entry order rejected by broker")
        record("submitted", f"{decision.qty} shares, risk ${decision.risk_dollars:,.0f}, notional ${decision.notional:,.0f}")

    def _exposures(self) -> tuple[list[Exposure], set[str]]:
        exposures: dict[str, float] = {}
        for p in self.broker_positions:
            try:
                exposures[p["symbol"]] = abs(float(p.get("market_value") or 0.0))
            except (TypeError, ValueError):
                exposures[p["symbol"]] = 0.0
        for pos in self.ledger.active_positions():
            if pos.symbol not in exposures:
                exposures[pos.symbol] = (pos.qty or pos.planned_qty) * (pos.entry_price or pos.entry_limit or 0.0)
        return [Exposure(s, n) for s, n in exposures.items()], set(exposures)

    # ----------------------------------------------------------- post close
    def _after_close(self, now: datetime) -> None:
        day = self.day
        assert day is not None
        if not day.closed_out:
            day.closed_out = True
            self._refresh_account(now, force=True)
            self._sync(now, force=True)
            if self.account is not None:
                self.ledger.upsert_daily(day.session.day, end_equity=self.account.equity,
                                         pnl=self.account.equity - self.account.last_equity)
            self.ledger.event("info", "session_closed", self._day_summary(day.session.day))
            session_day = day.session.day.isoformat()
            if not self.ledger.kv_get("swing_tracking_since"):
                # Builds before this one never recorded the check; start tracking without a false alarm.
                self.ledger.kv_set("swing_tracking_since", session_day)
            elif not self.ledger.kv_get(f"swing_done:{session_day}"):
                self.alerts.notify("swing_missed", "Today's end-of-day swing check did not run, so no swing exits "
                                                   "or entries were evaluated today.", key=session_day)

    def _catch_up_nightly(self, now: datetime) -> None:
        session = self.last_completed_session(now)
        if session is None or now < session.close + timedelta(minutes=NIGHTLY_MINUTES_AFTER_CLOSE):
            return
        today = self.calendar.get(now.astimezone(NY).date())
        if today is not None and today.open - timedelta(minutes=5) <= now < today.close:
            return  # never block the trading loop during market hours; run after the close
        record = self.ledger.daily(session.day) or {}
        if record.get("nightly_done"):
            return
        attempts = self.nightly_attempts.get(session.day, 0)
        if attempts >= 2:
            return
        self.nightly_attempts[session.day] = attempts + 1
        log.info("running nightly study for %s (attempt %d)", session.day, attempts + 1)
        ok = False
        try:
            # The study blocks this loop; mark the status busy first so the outside heartbeat keeps pinging.
            self.busy_until = self.clock.now() + timedelta(minutes=NIGHTLY_BUSY_MINUTES)
            self._write_status(now, force=True)
            try:
                summary = self.nightly(self, session)
            finally:
                self.busy_until = None
            self.ledger.upsert_daily(session.day, nightly_done=1)
            self.ledger.event("info", "nightly_done", summary.get("headline", "nightly complete"))
            self.latest_study = learning.load_current(self.s.state_dir)
            if self.day is not None and self.day.session.day > session.day:
                self.day.learned = learning.load_current(self.s.state_dir)  # use it today
            ok = True
        except Exception as exc:
            log.exception("nightly failed")
            self._error(f"nightly: {type(exc).__name__}: {exc}")
            self.ledger.event("error", "nightly_failed", f"{type(exc).__name__}: {exc}")
        if ok or attempts + 1 >= 2:
            self._send_daily_summary(session, study_ok=ok)

    def _send_daily_summary(self, session: Session, *, study_ok: bool) -> None:
        """One phone summary per session; a problem here never touches the study or the loop."""
        key = f"summary_sent:{session.day.isoformat()}"
        try:
            if self.ledger.kv_get(key):
                return
            # Exits are counted by the day they closed: swing positions usually opened on an earlier session.
            exits = [p for p in self.ledger.closed_trades(limit=500)
                     if p.closed_at and datetime.fromisoformat(p.closed_at.replace("Z", "+00:00")).astimezone(NY).date()
                     == session.day]
            text = daily_summary_text(session.day, entries=self.ledger.positions_for_session(session.day),
                                      exits=exits, holding=self.ledger.active_positions(),
                                      daily=self.ledger.daily(session.day),
                                      study=self.latest_study if study_ok else None, study_ok=study_ok)
            if self.alerts.notify("daily_summary", text, key=session.day.isoformat()):
                self.ledger.kv_set(key, True)
        except Exception as exc:
            log.warning("daily summary failed: %s", type(exc).__name__)

    def _day_summary(self, day: date) -> str:
        closed = [p for p in self.ledger.positions_for_session(day) if p.status == "closed" and p.qty > 0]
        pnl = sum(p.pnl or 0.0 for p in closed)
        return f"{day}: {len(closed)} closed trades, realized P&L {pnl:+.2f}"

    # --------------------------------------------------------------- status
    def _error(self, message: str) -> None:
        at = self.clock.now()
        stamp = at.astimezone(NY).strftime("%m-%d %H:%M:%S")
        self.errors.append((at, f"{stamp} {message}"[:300]))
        log.warning(message)

    def status(self, now: datetime) -> dict:
        day = self.day
        session = day.session if day else None
        today = session.day if session else now.astimezone(NY).date()
        if session is None:
            phase = "closed (no session today)"
        elif now < session.open:
            phase = "premarket"
        elif now < session.close:
            phase = "open"
        else:
            phase = "after close"
        positions = []
        for pos in self.ledger.active_positions():
            positions.append({"symbol": pos.symbol, "side": pos.side, "qty": pos.qty or pos.planned_qty,
                              "status": pos.status, "strategy": pos.strategy, "style": pos.style,
                              "entry": pos.entry_price or pos.entry_limit, "stop": pos.stop, "target": pos.target,
                              "last": self.orders.last_prices.get(pos.symbol), "opened": pos.opened_at,
                              "session_date": pos.session_date})
        bot_symbols = {p["symbol"] for p in positions}
        outside = [p["symbol"] for p in self.broker_positions if p.get("symbol") not in bot_symbols]
        today_rows = self.ledger.positions_for_session(today)
        closed = [p for p in today_rows if p.status == "closed" and p.qty > 0]
        signals = self.ledger.signals_for_session(today, limit=500)
        learned = day.learned if day else learning.load_current(self.s.state_dir)
        study = self.latest_study or learned  # tonight's study, even before tomorrow's prepare uses it
        research = study.get("research") or {}
        # now is the tick-start time; an error raised later in the same tick may be a few seconds newer.
        window = timedelta(hours=ERROR_DISPLAY_HOURS)
        recent_errors = [text for at, text in self.errors if now - at <= window][-8:]
        return {
            "updated_at": iso(now),
            "updated_at_ny": now.astimezone(NY).strftime("%Y-%m-%d %H:%M:%S %Z"),
            "mode": "PAPER",
            "phase": phase,
            "session": None if session is None else {"date": session.day.isoformat(),
                                                     "open": iso(session.open), "close": iso(session.close)},
            "account": None if self.account is None else {
                "equity": round(self.account.equity, 2), "last_equity": round(self.account.last_equity, 2),
                "day_pnl": round(self.account.day_pnl, 2), "day_pnl_pct": round(self.account.day_pnl_pct * 100, 3),
                "buying_power": round(self.account.buying_power, 2)},
            "halted": bool(day and day.halted), "halt_reason": day.halt_reason if day else None,
            "paused": self._paused(),
            "positions": positions,
            "positions_outside_bot": outside,
            "today": {"entries": sum(1 for p in today_rows if p.qty > 0 or p.status == "pending"),
                      "closed_trades": len(closed),
                      "realized_pnl": round(sum(p.pnl or 0.0 for p in closed), 2),
                      "wins": sum(1 for p in closed if (p.pnl or 0) > 0),
                      "signals": len(signals),
                      "signals_submitted": sum(1 for s in signals if s["outcome"] == "submitted")},
            "strategies": {name: {"weight": v.get("weight"), "params": v.get("params"), "note": v.get("note")}
                           for name, v in (learned.get("strategies") or {}).items()},
            "learned_as_of": learned.get("as_of"),
            "nightly": None if not study.get("as_of") else {
                "as_of": study.get("as_of"), "generated_at": study.get("generated_at"),
                "sessions": research.get("intraday_sessions"), "symbols": research.get("symbols"),
                "seconds": research.get("seconds"), "variants": research.get("variants_tested"),
                "coach": study.get("coach"), "ai_settings": study.get("ai_settings"),
                "scoreboard": study.get("scoreboard"), "lab": study.get("lab"),
                "weights": {k: v.get("weight") for k, v in (study.get("strategies") or {}).items()}},
            "universe": list(self.s.universe),
            "recent_errors": recent_errors,
            "started_at": iso(self.started_at),
            "busy_until": iso(self.busy_until),
        }

    def _write_status(self, now: datetime, force: bool = False) -> None:
        if not force and self.last_status_at and (now - self.last_status_at).total_seconds() < 10:
            return
        self.last_status_at = now
        try:
            atomic_write_json(self.s.state_dir / "status.json", self.status(now))
        except Exception as exc:  # status is best-effort
            log.warning("status write failed: %s", exc)
