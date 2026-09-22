"""Backtester for the intraday and swing strategies.

Conventions (kept identical to the live engine where it matters):
* an intraday signal is known when its bar closes; the fill is the next
  1-minute bar's open plus slippage (the engine sends a marketable limit a
  few seconds after the bar closes);
* the same chase guard as live: skip if price is already through the stop or
  more than halfway to the target;
* if a bar touches both stop and target, the stop is assumed first;
* intraday positions are flattened before the close; swing entries fill at
  the signal day's close and are protected by a stop from the next day;
* one trade per strategy/symbol/day;
* the same stop-distance limits as live, and P&L measured in basis points of
  equity under the live sizing rule (risk budget per trade, capped by the
  per-position notional limit). That is what a trade is worth in dollars;
  R multiples are reported for reference only.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from datetime import date

import numpy as np

from trader.data import DailyBars, DayBars
from trader.strategies.base import LONG, DayContext, IntradayStrategy, SwingStrategy


@dataclass(frozen=True)
class Costs:
    slippage_bps: float = 2.0  # entries, stops, and market exits (paper fills at the quote)
    fee_bps: float = 0.3  # regulatory fees etc. per round trip


@dataclass(frozen=True)
class Sizing:
    """Mirror of the live sizing rule, as fractions of equity."""

    risk_pct: float = 0.005
    max_position_pct: float = 0.15
    min_stop_bps: float = 15.0
    max_stop_bps: float = 1500.0

    def notional_fraction(self, price: float, stop: float) -> float:
        risk = abs(price - stop) / price
        return min(self.risk_pct / risk, self.max_position_pct) if risk > 0 else 0.0

    def stop_ok(self, price: float, stop: float) -> bool:
        bps = abs(price - stop) / price * 1e4 if price > 0 else 0.0
        return self.min_stop_bps <= bps <= self.max_stop_bps


@dataclass(frozen=True)
class TradeResult:
    strategy: str
    symbol: str
    side: str
    day: date
    entry_ts: int
    exit_ts: int
    entry_price: float
    exit_price: float
    stop: float
    target: float | None
    r: float
    ret_bps: float
    exit_reason: str
    equity_bps: float = 0.0  # P&L in basis points of equity under the live sizing rule

    def to_dict(self) -> dict:
        d = asdict(self)
        d["day"] = self.day.isoformat()
        return d


def _finish(strategy: str, symbol: str, side: str, day: date, entry_ts: int, exit_ts: int, fill: float,
            exit_price: float, stop: float, target: float | None, reason: str, costs: Costs,
            sizing: Sizing) -> TradeResult:
    risk = abs(fill - stop)
    move = (exit_price - fill) if side == LONG else (fill - exit_price)
    fee = fill * costs.fee_bps / 1e4
    r = (move - fee) / risk if risk > 0 else 0.0
    ret_bps = (move - fee) / fill * 1e4
    equity_bps = sizing.notional_fraction(fill, stop) * ret_bps
    return TradeResult(strategy, symbol, side, day, entry_ts, exit_ts, round(fill, 4), round(exit_price, 4),
                       stop, target, r, ret_bps, reason, equity_bps)


def simulate_intraday_day(strategy: IntradayStrategy, bars: DayBars, ctx: DayContext, params: dict,
                          costs: Costs = Costs(), *, flatten_minutes: int = 5,
                          no_entry_minutes: int = 20, max_signal_age: int = 150,
                          view: DayBars | None = None, sizing: Sizing = Sizing()) -> TradeResult | None:
    if len(bars) == 0:
        return None
    if view is None:
        view = bars.resample(strategy.timeframe) if strategy.timeframe != 1 else bars
    signals = strategy.signals(view, ctx, params)
    if not signals:
        return None
    slip = costs.slippage_bps / 1e4
    minute = bars.minute
    flatten_minute = ctx.session.minutes - flatten_minutes
    last_entry_minute = ctx.session.minutes - no_entry_minutes
    o, h, low, c = bars.o, bars.h, bars.l, bars.c
    for sig in signals:
        j = int(np.searchsorted(bars.ts, sig.decision_ts, side="left"))
        if j >= len(bars) or bars.ts[j] - sig.decision_ts > max_signal_age:
            continue
        if minute[j] >= last_entry_minute:
            continue
        long = sig.side == LONG
        fill = o[j] * (1 + slip) if long else o[j] * (1 - slip)
        if long and (fill <= sig.stop or (sig.target and fill >= sig.entry_ref + 0.5 * (sig.target - sig.entry_ref))):
            continue
        if not long and (fill >= sig.stop or (sig.target and fill <= sig.entry_ref - 0.5 * (sig.entry_ref - sig.target))):
            continue
        if not sizing.stop_ok(fill, sig.stop):
            continue
        exit_price, exit_ts, reason = float(c[-1]), int(bars.ts[-1]) + 60, "eod"
        for k in range(j, len(bars)):
            if minute[k] >= flatten_minute:
                exit_price = o[k] * (1 - slip) if long else o[k] * (1 + slip)
                exit_ts, reason = int(bars.ts[k]), "eod"
                break
            if long:
                if low[k] <= sig.stop:
                    base = min(o[k], sig.stop) if k > j else sig.stop
                    exit_price, exit_ts, reason = base * (1 - slip), int(bars.ts[k]) + 60, "stop"
                    break
                if sig.target is not None and h[k] >= sig.target:
                    base = max(o[k], sig.target) if k > j else sig.target
                    exit_price, exit_ts, reason = base, int(bars.ts[k]) + 60, "target"
                    break
            else:
                if h[k] >= sig.stop:
                    base = max(o[k], sig.stop) if k > j else sig.stop
                    exit_price, exit_ts, reason = base * (1 + slip), int(bars.ts[k]) + 60, "stop"
                    break
                if sig.target is not None and low[k] <= sig.target:
                    base = min(o[k], sig.target) if k > j else sig.target
                    exit_price, exit_ts, reason = base, int(bars.ts[k]) + 60, "target"
                    break
        else:
            exit_price = c[-1] * (1 - slip) if long else c[-1] * (1 + slip)
        return _finish(strategy.name, bars.symbol, sig.side, bars.session.day, int(bars.ts[j]), exit_ts,
                       float(fill), float(exit_price), sig.stop, sig.target, reason, costs, sizing)
    return None


def simulate_swing(strategy: SwingStrategy, daily: DailyBars, params: dict, start: int, stop_index: int,
                   costs: Costs = Costs(), sizing: Sizing = Sizing()) -> list[TradeResult]:
    """Simulate one symbol over daily indices [start, stop_index)."""
    entries = {e.index: e for e in strategy.entries(daily, params) if start <= e.index < stop_index}
    slip = costs.slippage_bps / 1e4
    o, h, low, c = daily.o, daily.h, daily.l, daily.c
    trades: list[TradeResult] = []
    pos = None  # (entry_index, side, fill, stop)
    for t in range(start, stop_index):
        if pos is not None:
            entry_index, side, fill, stop = pos
            long = side == LONG
            exit_price = None
            reason = ""
            if long and low[t] <= stop:
                exit_price, reason = min(o[t], stop) * (1 - slip), "stop"
            elif not long and h[t] >= stop:
                exit_price, reason = max(o[t], stop) * (1 + slip), "stop"
            elif strategy.should_exit(daily, t, side, entry_index, params):
                exit_price, reason = (c[t] * (1 - slip) if long else c[t] * (1 + slip)), "rule"
            if exit_price is not None:
                trades.append(_finish(strategy.name, daily.symbol, side, daily.day(entry_index),
                                      int(daily.days[entry_index]), int(daily.days[t]),
                                      fill, float(exit_price), stop, None, reason, costs, sizing))
                pos = None
            continue
        entry = entries.get(t)
        if entry is not None:
            fill = c[t] * (1 + slip) if entry.side == LONG else c[t] * (1 - slip)
            if sizing.stop_ok(fill, entry.stop):
                pos = (t, entry.side, float(fill), entry.stop)
    if pos is not None:
        entry_index, side, fill, stop = pos
        last = stop_index - 1
        trades.append(_finish(strategy.name, daily.symbol, side, daily.day(entry_index),
                              int(daily.days[entry_index]), int(daily.days[last]),
                              fill, float(c[last]), stop, None, "open", costs, sizing))
    return trades


def metrics(trades: list[TradeResult]) -> dict:
    """Per-trade statistics. ``exp_bps`` (mean P&L in basis points of equity
    under live sizing) is the primary number; R figures are informational."""
    n = len(trades)
    if n == 0:
        return {"trades": 0, "win_rate": None, "exp_bps": None, "total_bps": 0.0, "profit_factor": None,
                "max_drawdown_bps": 0.0, "t_stat": 0.0, "sharpe": None, "expectancy_r": None, "avg_ret_bps": None}
    eq = np.array([t.equity_bps for t in trades], dtype=np.float64)
    order = np.argsort([t.exit_ts for t in trades], kind="stable")
    curve = np.cumsum(eq[order])
    peak = np.maximum.accumulate(np.r_[0.0, curve])
    drawdown = float(np.max(peak[1:] - curve))
    gains = float(eq[eq > 0].sum())
    losses = float(-eq[eq < 0].sum())
    std = float(eq.std(ddof=1)) if n > 1 else 0.0
    daily: dict[date, float] = {}
    for t in trades:
        daily[t.day] = daily.get(t.day, 0.0) + t.equity_bps
    dvals = np.array(list(daily.values()))
    dstd = float(dvals.std(ddof=1)) if dvals.size > 2 else 0.0
    return {
        "trades": n,
        "win_rate": float((eq > 0).mean()),
        "exp_bps": float(eq.mean()),
        "total_bps": float(eq.sum()),
        "profit_factor": (gains / losses) if losses > 0 else None,
        "max_drawdown_bps": drawdown,
        "t_stat": float(eq.mean() / std * math.sqrt(n)) if std > 0 else 0.0,
        "sharpe": float(dvals.mean() / dstd * math.sqrt(252)) if dstd > 0 else None,
        "expectancy_r": float(np.mean([t.r for t in trades])),
        "avg_ret_bps": float(np.mean([t.ret_bps for t in trades])),
    }


def score(m: dict) -> float:
    """Ranking score: the t-statistic of per-trade equity P&L."""
    return float(m.get("t_stat") or 0.0) if m["trades"] else 0.0
