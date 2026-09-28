"""Long-history test of the swing strategies.

One question, answered with the bot's own rules: did the swing strategies make
money over many years, including falling markets, or only while the market
was rising?

Unlike the nightly study (which scores each symbol on its own), this replays
the strategies as one account: the same sizing rule, a limit on how many
positions can be open at once, the best-scored signals first, and the account
marked to market every day. The result is an equity curve that can be set
beside simply holding SPY over the same days.

It only reads daily bars and writes a report. It never trades and never
changes the bot's settings.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Callable

import numpy as np

from trader.backtest import Costs, Sizing, simulate_swing
from trader.data import BarCache, DailyBars, atomic_write_json
from trader.indicators import sma
from trader.strategies import LONG, SHORT, SWING, SwingEntry
from trader.timeutil import iso, utcnow

log = logging.getLogger(__name__)

ETFS = ("SPY", "QQQ", "IWM", "DIA", "XLF", "XLE")
WARMUP_BARS = 205  # the strategies need a 200-day average before their first signal
LONG_FEED = "long"  # cache folder for the long history (daily/long-all)
TRADING_DAYS = 252


@dataclass(frozen=True)
class SwingTrade:
    strategy: str
    symbol: str
    side: str
    entry_day: date
    exit_day: date
    entry_price: float
    exit_price: float
    exit_reason: str
    fraction: float  # position size as a fraction of the account when entered
    ret_bps: float  # return on the position after costs, in basis points
    equity_bps: float  # the same trade's effect on the account, in basis points


@dataclass
class _Held:
    strategy: str
    symbol: str
    side: str
    entry_index: int
    entry_day: int
    fill: float
    stop: float
    shares: float
    fraction: float
    equity_at_entry: float
    mark: float


@dataclass
class PortfolioResult:
    days: np.ndarray  # date ordinals
    equity: np.ndarray  # account value, starting at 1.0
    exposure: np.ndarray  # total position size as a fraction of the account, per day
    trades: list[SwingTrade]


def _index_on(bars: DailyBars, day: int) -> int | None:
    i = int(np.searchsorted(bars.days, day))
    return i if i < len(bars) and int(bars.days[i]) == day else None


def simulate_portfolio(daily: dict[str, DailyBars], params: dict[str, dict], calendar: np.ndarray, *,
                       max_positions: int = 5, max_entries_per_day: int = 5, max_gross: float = 0.90,
                       sides: tuple[str, ...] = (LONG, SHORT), costs: Costs = Costs(),
                       sizing: Sizing = Sizing(),
                       allow_day: Callable[[int], bool] | None = None) -> PortfolioResult:
    """Replay the swing strategies in ``params`` as one account over ``calendar``.

    Fill rules match ``simulate_swing``: entries at the day's close, stops at
    the stop (or the open, if the day opened through it), rule exits at the
    close, all with slippage. A position that exits by rule still occupies its
    slot that day, as it does live. ``allow_day`` can veto new entries on a day
    (exits always run).
    """
    slip = costs.slippage_bps / 1e4
    fee = costs.fee_bps / 1e4
    entries: dict[tuple[str, str], dict[int, SwingEntry]] = {}
    for name, p in params.items():
        strat = SWING[name]
        for sym, bars in daily.items():
            if len(bars) > WARMUP_BARS:
                found = {e.index: e for e in strat.entries(bars, p) if e.index >= WARMUP_BARS and e.side in sides}
                if found:
                    entries[(name, sym)] = found
    held: list[_Held] = []
    trades: list[SwingTrade] = []
    realized = 1.0
    equity = np.ones(len(calendar))
    exposure = np.zeros(len(calendar))

    def close(pos: _Held, price: float, day: int, reason: str) -> float:
        sign = 1.0 if pos.side == LONG else -1.0
        move = (price - pos.fill) * sign
        pnl = pos.shares * (move - pos.fill * fee)
        ret_bps = (move - pos.fill * fee) / pos.fill * 1e4
        trades.append(SwingTrade(pos.strategy, pos.symbol, pos.side, date.fromordinal(pos.entry_day),
                                 date.fromordinal(day), round(pos.fill, 4), round(price, 4), reason,
                                 pos.fraction, ret_bps, pnl / pos.equity_at_entry * 1e4))
        return pnl

    def value() -> float:
        return realized + sum(p.shares * (p.mark - p.fill) * (1.0 if p.side == LONG else -1.0) for p in held)

    for n, day in enumerate(int(d) for d in calendar):
        busy_today: set[str] = set()
        slots_used_by_exits = 0
        for pos in list(held):
            bars = daily[pos.symbol]
            t = _index_on(bars, day)
            if t is None:
                continue
            long = pos.side == LONG
            price, reason = None, ""
            if long and bars.l[t] <= pos.stop:
                price, reason = min(bars.o[t], pos.stop) * (1 - slip), "stop"
            elif not long and bars.h[t] >= pos.stop:
                price, reason = max(bars.o[t], pos.stop) * (1 + slip), "stop"
            elif SWING[pos.strategy].should_exit(bars, t, pos.side, pos.entry_index, params[pos.strategy]):
                price, reason = (bars.c[t] * (1 - slip) if long else bars.c[t] * (1 + slip)), "rule"
            if price is None:
                pos.mark = float(bars.c[t])
                continue
            realized += close(pos, float(price), day, reason)
            held.remove(pos)
            busy_today.add(pos.symbol)
            if reason == "rule":
                slots_used_by_exits += 1
        account = value()
        candidates: list[tuple[SwingEntry, str, str, int]] = []
        for (name, sym), found in (entries.items() if allow_day is None or allow_day(day) else ()):
            t = _index_on(daily[sym], day)
            if t is not None and t in found:
                candidates.append((found[t], name, sym, t))
        candidates.sort(key=lambda c: (-c[0].score, c[2], c[1]))
        taken = 0
        for entry, name, sym, t in candidates:
            if len(held) + slots_used_by_exits >= max_positions or taken >= max_entries_per_day:
                break
            if sym in busy_today or any(p.symbol == sym for p in held):
                continue
            bars = daily[sym]
            long = entry.side == LONG
            fill = float(bars.c[t] * (1 + slip) if long else bars.c[t] * (1 - slip))
            stop = float(entry.stop)
            if not sizing.stop_ok(fill, stop) or account <= 0:
                continue
            gross = sum(p.shares * p.mark for p in held) / account
            fraction = min(sizing.notional_fraction(fill, stop), max(max_gross - gross, 0.0))
            if fraction <= 0:
                continue
            held.append(_Held(name, sym, entry.side, t, day, fill, stop,
                              fraction * account / fill, fraction, account, float(bars.c[t])))
            taken += 1
        equity[n] = value()
        exposure[n] = sum(p.shares * p.mark for p in held) / equity[n] if equity[n] > 0 else 0.0
    if len(calendar):
        last = int(calendar[-1])
        for pos in list(held):
            realized += close(pos, pos.mark, last, "open")
        held.clear()
    return PortfolioResult(np.asarray(calendar, dtype=np.int64), equity, exposure, trades)


# ------------------------------------------------------------------ numbers
def max_drawdown(curve: np.ndarray) -> float:
    """Largest fall from a peak, as a positive fraction."""
    if len(curve) == 0:
        return 0.0
    peak = np.maximum.accumulate(curve)
    return float(np.max((peak - curve) / peak))


def curve_stats(days: np.ndarray, curve: np.ndarray) -> dict:
    if len(curve) < 2:
        return {"total_return": 0.0, "per_year": 0.0, "max_drawdown": 0.0, "sharpe": None, "years": 0.0}
    years = max((int(days[-1]) - int(days[0])) / 365.25, 1e-9)
    total = float(curve[-1] / curve[0] - 1.0)
    daily_ret = np.diff(curve) / curve[:-1]
    sd = float(daily_ret.std(ddof=1)) if len(daily_ret) > 2 else 0.0
    return {
        "total_return": total,
        "per_year": float((1.0 + total) ** (1.0 / years) - 1.0) if total > -1.0 else -1.0,
        "max_drawdown": max_drawdown(curve),
        "sharpe": float(daily_ret.mean() / sd * np.sqrt(TRADING_DAYS)) if sd > 0 else None,
        "years": years,
    }


def trade_stats(trades: list[SwingTrade]) -> dict:
    if not trades:
        return {"trades": 0, "win_rate": None, "equity_bps": None, "t_stat": None}
    eq = np.array([t.equity_bps for t in trades])
    sd = float(eq.std(ddof=1)) if len(eq) > 2 else 0.0
    return {"trades": len(eq), "win_rate": float((eq > 0).mean()), "equity_bps": float(eq.mean()),
            "t_stat": float(eq.mean() / (sd / np.sqrt(len(eq)))) if sd > 0 else None}


def window_return(days: np.ndarray, curve: np.ndarray, start: int, end: int) -> float | None:
    """Return from the close on/before ``start`` to the close on/before ``end``."""
    a = int(np.searchsorted(days, start, side="right")) - 1
    b = int(np.searchsorted(days, end, side="right")) - 1
    if a < 0 or b <= a:
        return None
    return float(curve[b] / curve[a] - 1.0)


def yearly_returns(days: np.ndarray, curve: np.ndarray) -> dict[int, float]:
    out: dict[int, float] = {}
    years = np.array([date.fromordinal(int(d)).year for d in days])
    for year in sorted(set(years.tolist())):
        idx = np.flatnonzero(years == year)
        first = idx[0] - 1 if idx[0] > 0 else idx[0]
        out[int(year)] = float(curve[idx[-1]] / curve[first] - 1.0)
    return out


def worst_falls(days: np.ndarray, closes: np.ndarray, count: int = 3, minimum: float = 0.10) -> list[dict]:
    """The largest separate peak-to-low falls in ``closes`` (each at least ``minimum``)."""
    found: list[dict] = []

    def search(lo: int, hi: int) -> None:
        if hi - lo < 2:
            return
        seg = closes[lo:hi]
        peak = np.maximum.accumulate(seg)
        dd = (peak - seg) / peak
        low = int(np.argmax(dd))
        if dd[low] < minimum:
            return
        top = int(np.argmax(seg[: low + 1]))
        after = np.flatnonzero(seg[low:] >= seg[top])
        recovered = low + int(after[0]) if after.size else len(seg) - 1
        found.append({"peak": int(days[lo + top]), "low": int(days[lo + low]), "fall": float(dd[low])})
        search(lo, lo + top)
        search(lo + recovered + 1, hi)

    search(0, len(closes))
    found.sort(key=lambda f: -f["fall"])
    return sorted(found[:count], key=lambda f: f["peak"])


# -------------------------------------------------------------------- data
def download(md, cache: BarCache, universe: list[str], start: date, end: date, feed: str) -> dict[str, DailyBars]:
    """Fetch split- and dividend-adjusted daily bars and keep them in the cache."""
    out: dict[str, DailyBars] = {}
    for f in (feed, "iex"):
        try:
            out = md.daily_bars(universe, start, end, f, "all")
            break
        except Exception as exc:  # fall back to the other feed, then to the cache
            log.warning("long-history download (%s) failed: %s", f, type(exc).__name__)
    for bars in out.values():
        if len(bars):
            cache.save_daily(LONG_FEED, bars, "all")
    return load_cached(cache, universe)


def load_cached(cache: BarCache, universe: list[str]) -> dict[str, DailyBars]:
    out = {}
    for sym in universe:
        bars = cache.load_daily(LONG_FEED, sym, "all")
        if bars is not None and len(bars):
            out[sym] = bars
    return out


# ------------------------------------------------------------------ report
def _per_symbol_stats(daily: dict[str, DailyBars], name: str, params: dict, costs: Costs) -> dict:
    eq: list[float] = []
    for bars in daily.values():
        if len(bars) > WARMUP_BARS:
            eq += [t.equity_bps for t in simulate_swing(SWING[name], bars, params, WARMUP_BARS, len(bars), costs)]
    if not eq:
        return {"trades": 0, "equity_bps": None}
    return {"trades": len(eq), "equity_bps": float(np.mean(eq))}


def scaled_curve(curve: np.ndarray, fraction: float) -> np.ndarray:
    """The curve of holding ``fraction`` of the account in the asset and the rest in cash."""
    if len(curve) < 2:
        return np.ones(len(curve))
    return np.r_[1.0, np.cumprod(1.0 + fraction * (np.diff(curve) / curve[:-1]))]


def run(daily: dict[str, DailyBars], current: dict[str, dict], *, benchmark: str = "SPY",
        max_positions: int = 5, costs: Costs = Costs(), weights: dict[str, float] | None = None) -> dict:
    """Every number in the report, as plain data."""
    spy = daily.get(benchmark)
    if spy is None or len(spy) <= WARMUP_BARS + 20:
        raise ValueError(f"not enough {benchmark} history for a long test")
    calendar = spy.days[WARMUP_BARS:]
    spy_close = spy.c[WARMUP_BARS:]
    spy_curve = spy_close / spy_close[0]
    trend = sma(spy.c, 200)
    rising = {int(d): bool(c > a) for d, c, a in zip(spy.days, spy.c, trend) if a == a}
    etfs = {s: b for s, b in daily.items() if s in ETFS}
    stocks = {s: b for s, b in daily.items() if s not in ETFS}
    defaults = {name: dict(SWING[name].defaults) for name in SWING}

    def portfolio(universe: dict[str, DailyBars], params: dict[str, dict], **kw) -> dict:
        res = simulate_portfolio(universe, params, calendar, costs=costs, **{"max_positions": max_positions, **kw})
        return {"curve": curve_stats(res.days, res.equity), "trades": trade_stats(res.trades),
                "average_exposure": float(res.exposure.mean()) if len(res.exposure) else 0.0,
                "days_invested": float((res.exposure > 0).mean()) if len(res.exposure) else 0.0,
                "_result": res}

    main = portfolio(daily, current)
    res: PortfolioResult = main["_result"]
    by_year_bot = yearly_returns(res.days, res.equity)
    by_year_spy = yearly_returns(calendar, spy_curve)
    trades_by_year: dict[int, int] = {}
    for t in res.trades:
        trades_by_year[t.exit_day.year] = trades_by_year.get(t.exit_day.year, 0) + 1
    falls = []
    for f in worst_falls(calendar, spy_close):
        falls.append({"from": date.fromordinal(f["peak"]).isoformat(), "to": date.fromordinal(f["low"]).isoformat(),
                      "spy": -f["fall"], "bot": window_return(res.days, res.equity, f["peak"], f["low"])})

    def split(trades: list[SwingTrade]) -> dict:
        return {
            "all": trade_stats(trades),
            "bought": trade_stats([t for t in trades if t.side == LONG]),
            "sold_short": trade_stats([t for t in trades if t.side == SHORT]),
            "market_rising": trade_stats([t for t in trades if rising.get(t.entry_day.toordinal(), True)]),
            "market_falling": trade_stats([t for t in trades if not rising.get(t.entry_day.toordinal(), True)]),
            "bought_market_rising": trade_stats([t for t in trades if t.side == LONG
                                                 and rising.get(t.entry_day.toordinal(), True)]),
            "bought_market_falling": trade_stats([t for t in trades if t.side == LONG
                                                  and not rising.get(t.entry_day.toordinal(), True)]),
            "etfs": trade_stats([t for t in trades if t.symbol in ETFS]),
            "stocks": trade_stats([t for t in trades if t.symbol not in ETFS]),
        }

    by_strategy = {}
    for name in current:
        by_strategy[name] = split([t for t in res.trades if t.strategy == name])
        grid = [dict(SWING[name].defaults)] + [p for p in SWING[name].grid if p != SWING[name].defaults]
        rows = [(_per_symbol_stats(daily, name, p, costs), p) for p in grid]
        rated = [(r["equity_bps"], p) for r, p in rows if r["trades"] >= 30 and r["equity_bps"] is not None]
        by_strategy[name]["settings"] = {
            "tested": len(rows),
            "profitable": sum(1 for v, _ in rated if v > 0),
            "worst_bps": min((v for v, _ in rated), default=None),
            "best_bps": max((v for v, _ in rated), default=None),
            "current": current[name],
            "current_bps": _per_symbol_stats(daily, name, current[name], costs)["equity_bps"],
        }

    def market_rising(day: int) -> bool:
        return rising.get(day, False)

    variants = {
        "current settings, all symbols": main,
        "ETFs only": portfolio(etfs, current),
        "individual stocks only": portfolio(stocks, current),
        "buying only (no short sales)": portfolio(daily, current, sides=(LONG,)),
        "ETFs only, buying only": portfolio(etfs, current, sides=(LONG,)),
        "buying only, and only while the market is rising": portfolio(daily, current, sides=(LONG,),
                                                                        allow_day=market_rising),
        "ETFs, buying only, only while the market is rising": portfolio(etfs, current, sides=(LONG,),
                                                                          allow_day=market_rising),
        "one position at a time": portfolio(daily, current, max_positions=1),
        "default settings": portfolio(daily, defaults),
    }
    for name in current:
        variants[f"{name} alone"] = portfolio(daily, {name: current[name]})
    table = {k: {kk: vv for kk, vv in v.items() if kk != "_result"} for k, v in variants.items()}
    for row in table.values():  # the fair comparison: the same share of money simply held in the benchmark
        row["benchmark_same_money"] = curve_stats(calendar, scaled_curve(spy_curve, row["average_exposure"]))
    first_bar = {s: b.day(0).isoformat() for s, b in daily.items()}
    late = sorted(s for s, b in daily.items() if int(b.days[0]) > int(spy.days[0]) + 30)
    return {
        "generated_at": iso(utcnow()),
        "benchmark": benchmark,
        "symbols": sorted(daily),
        "data_from": spy.day(0).isoformat(),
        "test_from": date.fromordinal(int(calendar[0])).isoformat(),
        "test_to": date.fromordinal(int(calendar[-1])).isoformat(),
        "max_positions": max_positions,
        "costs": {"slippage_bps": costs.slippage_bps, "fee_bps": costs.fee_bps},
        "current_settings": current,
        "benched_now": sorted(n for n in current if (weights or {}).get(n, 1.0) <= 0),
        "spy": curve_stats(calendar, spy_curve),
        "variants": table,
        "by_year": [{"year": y, "bot": by_year_bot.get(y), "spy": by_year_spy.get(y),
                     "trades": trades_by_year.get(y, 0)} for y in sorted(by_year_spy)],
        "market_falls": falls,
        "by_strategy": by_strategy,
        "all_trades": split(res.trades),
        "shorter_history": {s: first_bar[s] for s in late},
    }


def _pct(value, digits: int = 1) -> str:
    return "n/a" if value is None else f"{value * 100:+.{digits}f}%"


def _bps(value) -> str:
    return "n/a" if value is None else f"{value:+.2f} bp"


def _trades_row(label: str, s: dict, equity: float) -> str:
    if not s["trades"]:
        return f"| {label} | 0 | n/a | n/a | n/a |"
    dollars = s["equity_bps"] * equity / 1e4
    sure = "n/a" if s["t_stat"] is None else f"{s['t_stat']:+.1f}"
    return (f"| {label} | {s['trades']} | {s['win_rate'] * 100:.0f}% | {_bps(s['equity_bps'])} "
            f"(${dollars:+,.2f}) | {sure} |")


def render(doc: dict, equity: float = 30_000.0) -> str:
    main = doc["variants"]["current settings, all symbols"]
    spy = doc["spy"]
    same = main["benchmark_same_money"]
    years = main["curve"]["years"]
    benched = doc.get("benched_now") or []
    lines = [
        f"# Long-history test of the swing strategies — {doc['generated_at'][:10]}", "",
        f"Daily bars for {len(doc['symbols'])} symbols from {doc['data_from']}. The test runs from "
        f"{doc['test_from']} to {doc['test_to']} ({years:.1f} years), after the 200-day warm-up the strategies need.",
        f"It replays the swing strategies as one account with the bot's real sizing rule, at most "
        f"{doc['max_positions']} positions at once, and costs of {doc['costs']['slippage_bps']:g} bp slippage per "
        f"side plus {doc['costs']['fee_bps']:g} bp fees. 1 bp of ${equity:,.0f} is ${equity / 1e4:,.2f}.",
        "", "## Result", "",
        "| | per year | whole period | worst fall from a peak | money at work (average) |",
        "|---|---|---|---|---|",
        f"| Bot's swing strategies | {_pct(main['curve']['per_year'])} | {_pct(main['curve']['total_return'])} | "
        f"{_pct(-main['curve']['max_drawdown'])} | {main['average_exposure'] * 100:.0f}% |",
        f"| Holding {doc['benchmark']} with the same share of money | {_pct(same['per_year'])} | "
        f"{_pct(same['total_return'])} | {_pct(-same['max_drawdown'])} | {main['average_exposure'] * 100:.0f}% |",
        f"| Holding {doc['benchmark']} with all of it | {_pct(spy['per_year'])} | {_pct(spy['total_return'])} | "
        f"{_pct(-spy['max_drawdown'])} | 100% |",
        "",
        "The fair comparison is the middle row: the bot keeps part of the account in cash, so it is set "
        f"beside holding {doc['benchmark']} with the same share of the money.",
        "",
        f"The bot held a position on {main['days_invested'] * 100:.0f}% of days and made "
        f"{main['trades']['trades']} trades, about {main['trades']['trades'] / max(years, 1e-9) / 12:.1f} a month."
        + (f" Every swing strategy is included, also {', '.join(benched)}, which the nightly study has "
           "benched at the moment." if benched else ""),
        "", "## Year by year", "", f"| year | bot | holding {doc['benchmark']} | bot trades |", "|---|---|---|---|",
    ]
    for row in doc["by_year"]:
        lines.append(f"| {row['year']} | {_pct(row['bot'])} | {_pct(row['spy'])} | {row['trades']} |")
    lines += ["", f"## When the market fell ({doc['benchmark']}'s largest falls in the period)", ""]
    if doc["market_falls"]:
        lines += [f"| from | to | {doc['benchmark']} | bot |", "|---|---|---|---|"]
        for f in doc["market_falls"]:
            lines.append(f"| {f['from']} | {f['to']} | {_pct(f['spy'])} | {_pct(f['bot'])} |")
    else:
        lines.append("No fall of 10% or more in the period.")
    lines += ["", "## Where the results came from", "",
              "\"Market rising\" means SPY was above its 200-day average on the day the trade was entered. "
              "\"How sure\" is a t-statistic: above about 2 means the result is unlikely to be luck alone.", ""]
    for name, s in [("all swing trades", doc["all_trades"]), *doc["by_strategy"].items()]:
        lines += [f"### {name}", "", "| trades | count | winners | per trade | how sure |", "|---|---|---|---|---|",
                  _trades_row("all", s["all"], equity),
                  _trades_row("bought", s["bought"], equity),
                  _trades_row("sold short", s["sold_short"], equity),
                  _trades_row("entered while the market was rising", s["market_rising"], equity),
                  _trades_row("entered while the market was falling", s["market_falling"], equity),
                  _trades_row("bought while the market was falling", s["bought_market_falling"], equity),
                  _trades_row("ETFs", s["etfs"], equity),
                  _trades_row("individual stocks", s["stocks"], equity), ""]
        if "settings" in s:
            g = s["settings"]
            lines += [f"Settings: {g['profitable']} of {g['tested']} tested settings made money over the whole "
                      f"period (worst {_bps(g['worst_bps'])}, best {_bps(g['best_bps'])} per trade, each symbol on "
                      f"its own). The current setting made {_bps(g['current_bps'])}.", ""]
    lines += ["## Other ways to run it", "",
              "These are what-ifs, not what the bot does today. Each is set beside holding "
              f"{doc['benchmark']} with the same share of money. Picking the best row after the fact is "
              "exactly how backtests fool people, so treat a good row as a lead to test, not a result.", "",
              f"| version | per year | worst fall | same money in {doc['benchmark']}: per year | worst fall | "
              "trades | per trade | money at work |", "|---|---|---|---|---|---|---|---|"]
    for label, v in doc["variants"].items():
        b = v["benchmark_same_money"]
        lines.append(f"| {label} | {_pct(v['curve']['per_year'])} | {_pct(-v['curve']['max_drawdown'])} | "
                     f"{_pct(b['per_year'])} | {_pct(-b['max_drawdown'])} | "
                     f"{v['trades']['trades']} | {_bps(v['trades']['equity_bps'])} | "
                     f"{v['average_exposure'] * 100:.0f}% |")
    lines += ["", "## What this test cannot tell you", "",
              "- The individual stocks were chosen in 2026, knowing they had done well. That flatters every "
              "\"buy the dip\" result for stocks. The ETF rows do not have this problem."]
    if doc["shorter_history"]:
        late = ", ".join(f"{s} (from {d})" for s, d in sorted(doc["shorter_history"].items()))
        lines.append(f"- Some symbols have a shorter history: {late}.")
    lines += ["- Fills are simulated at the close with assumed costs. Real fills can be worse, and short sales "
              "also pay borrowing fees that are not counted here.",
              "- Live, swing entries share the position limit with open day trades at 15:45, so the bot may take "
              "fewer swing trades than this test.",
              "- The current settings were chosen using the most recent part of this same history.",
              "", "_Backtests are evidence, not a promise of future returns._", ""]
    return "\n".join(lines)


def run_and_write(state_dir: Path, daily: dict[str, DailyBars], current: dict[str, dict],
                  equity: float = 30_000.0, weights: dict[str, float] | None = None) -> tuple[dict, Path]:
    doc = run(daily, current, weights=weights)
    atomic_write_json(state_dir / "learning" / "history_test.json", doc)
    (state_dir / "reports").mkdir(parents=True, exist_ok=True)
    path = state_dir / "reports" / "history-test.md"
    path.write_text(render(doc, equity), encoding="utf-8")
    return doc, path


def default_start(years: int = 11) -> date:
    return utcnow().date() - timedelta(days=int(365.25 * years))
