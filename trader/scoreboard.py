"""The scoreboard: how the bot is really doing, measured three ways.

1. The account since the bot started, beside the same money simply held in
   SPY over the same days.
2. What each strategy has actually earned in paper trades.
3. Whether paper fills match what the backtest assumes. Every closed day
   trade is replayed through the backtester's fill rules on the same minute
   bars, using the signal the bot recorded, so the two can be compared trade
   by trade.

It reads the ledger and the bar cache and changes nothing.
"""

from __future__ import annotations

import logging
from datetime import date

import numpy as np

from trader.backtest import Costs, simulate_intraday_day
from trader.data import BarCache, DailyBars
from trader.strategies import LONG, DayContext, IntradayStrategy, Signal
from trader.timeutil import Session, iso, utcnow

log = logging.getLogger(__name__)

MAX_TRADES = 2000
BENCHMARK = "SPY"


class _Recorded(IntradayStrategy):
    """Stands in for a strategy: it returns the one signal the bot recorded."""

    name = "recorded"
    code = "rec"
    timeframe = 1
    defaults = {}
    grid = []
    bounds = {}

    def __init__(self, signal: Signal):
        self.recorded = signal

    def signals(self, bars, ctx, params):
        return [self.recorded]


def _signal_from(doc: dict) -> Signal | None:
    try:
        target = doc.get("target")
        return Signal(strategy=str(doc["strategy"]), symbol=str(doc["symbol"]), side=str(doc["side"]),
                      style=str(doc.get("style") or "intraday"), bar_ts=int(doc["bar_ts"]),
                      decision_ts=int(doc["decision_ts"]), entry_ref=float(doc["entry_ref"]),
                      stop=float(doc["stop"]), target=None if target is None else float(target),
                      score=float(doc.get("score") or 0.0), reason=str(doc.get("reason") or ""))
    except (KeyError, TypeError, ValueError):
        return None


def _mean(values: list[float]) -> float | None:
    return float(np.mean(values)) if values else None


def account_vs_benchmark(ledger, spy: DailyBars | None) -> dict | None:
    """The account's change since the bot's first session, and SPY's over the same days."""
    rows = sorted((r for r in ledger.recent_daily(1000) if r.get("start_equity")), key=lambda r: r["session_date"])
    if not rows:
        return None
    first = rows[0]
    ended = [r for r in rows if r.get("end_equity")]
    last = ended[-1] if ended else None
    start_equity = float(first["start_equity"])
    out = {
        "first_day": first["session_date"], "last_day": last["session_date"] if last else None,
        "sessions": len(ended), "start_equity": start_equity,
        "end_equity": float(last["end_equity"]) if last else None,
        "account_change": None, "account_return": None,
        "benchmark": BENCHMARK, "benchmark_return": None, "benchmark_change": None,
    }
    if last is None or start_equity <= 0:
        return out
    out["account_change"] = out["end_equity"] - start_equity
    out["account_return"] = out["end_equity"] / start_equity - 1.0
    if spy is not None and len(spy):
        before = spy.before(date.fromisoformat(first["session_date"]))
        upto = spy.before(date.fromordinal(date.fromisoformat(last["session_date"]).toordinal() + 1))
        covers_last = len(upto) and upto.day(len(upto) - 1).isoformat() == last["session_date"]
        if len(before) and covers_last:
            out["benchmark_return"] = float(upto.c[-1] / before.c[-1] - 1.0)
            out["benchmark_change"] = start_equity * out["benchmark_return"]
    return out


def by_strategy(trades: list, equity: float | None) -> list[dict]:
    groups: dict[str, list] = {}
    for t in trades:
        groups.setdefault(t.strategy, []).append(t)
    out = []
    for name, items in sorted(groups.items()):
        pnl = [float(t.pnl or 0.0) for t in items]
        out.append({
            "strategy": name, "trades": len(items), "winners": sum(1 for v in pnl if v > 0),
            "total": float(sum(pnl)), "per_trade": float(np.mean(pnl)),
            "per_trade_bps": float(np.mean(pnl)) / equity * 1e4 if equity else None,
        })
    return out


def fill_check(trades: list, cache: BarCache, sessions: dict[date, Session], feed: str,
               costs: Costs = Costs()) -> dict:
    """Replay each closed day trade through the backtester and compare it with the paper result.

    Returns are on the position (not the account), in basis points, so position
    size does not affect the comparison.
    """
    rows = []
    skipped = {"no minute bars": 0, "no recorded signal": 0, "backtest would not have entered": 0}
    for t in trades:
        if t.style != "intraday" or not t.entry_price or not t.qty or t.pnl is None:
            continue
        try:
            signal = _signal_from(t.signal)
        except ValueError:
            signal = None
        day = date.fromisoformat(t.session_date)
        session = sessions.get(day)
        bars = cache.load_minute(feed, t.symbol, session) if session is not None else None
        if signal is None:
            skipped["no recorded signal"] += 1
            continue
        if bars is None or len(bars) == 0 or session is None:
            skipped["no minute bars"] += 1
            continue
        model = simulate_intraday_day(_Recorded(signal), bars, DayContext(session), {}, costs, view=bars)
        if model is None:
            skipped["backtest would not have entered"] += 1
            continue
        sign = 1.0 if t.side == LONG else -1.0
        paper_bps = float(t.pnl) / (float(t.qty) * float(t.entry_price)) * 1e4
        rows.append({
            "day": t.session_date, "symbol": t.symbol, "strategy": t.strategy, "side": t.side,
            "paper_bps": paper_bps, "model_bps": float(model.ret_bps),
            # positive = the paper entry was worse (dearer to buy, cheaper to sell short) than the backtest's
            "entry_worse_bps": sign * (float(t.entry_price) - model.entry_price) / model.entry_price * 1e4,
            "paper_exit": t.exit_reason or "", "model_exit": model.exit_reason,
        })
    diffs = [r["paper_bps"] - r["model_bps"] for r in rows]
    sd = float(np.std(diffs, ddof=1)) if len(diffs) > 2 else 0.0
    return {
        "compared": len(rows),
        "paper_bps": _mean([r["paper_bps"] for r in rows]),
        "model_bps": _mean([r["model_bps"] for r in rows]),
        "difference_bps": _mean(diffs),
        "difference_t": float(np.mean(diffs) / (sd / np.sqrt(len(diffs)))) if sd > 0 else None,
        "entry_worse_bps": _mean([r["entry_worse_bps"] for r in rows]),
        "same_exit": sum(1 for r in rows if r["paper_exit"] == r["model_exit"]),
        "assumed_costs": {"slippage_bps": costs.slippage_bps, "fee_bps": costs.fee_bps},
        "skipped": {k: v for k, v in skipped.items() if v},
        "largest_gaps": sorted(rows, key=lambda r: -abs(r["paper_bps"] - r["model_bps"]))[:5],
    }


def build(ledger, cache: BarCache, feed: str, spy: DailyBars | None, sessions: list[Session] | None = None) -> dict:
    trades = ledger.closed_trades(limit=MAX_TRADES)
    account = account_vs_benchmark(ledger, spy)
    known = {s.day: s for s in (sessions if sessions is not None else cache.load_sessions())}
    return {
        "generated_at": iso(utcnow()),
        "account": account,
        "closed_trades": len(trades),
        "realized": float(sum(float(t.pnl or 0.0) for t in trades)),
        "by_strategy": by_strategy(trades, account["start_equity"] if account else None),
        "fills": fill_check(trades, cache, known, feed),
        "swing_trades_not_replayed": sum(1 for t in trades if t.style != "intraday"),
    }


def _money(value) -> str:
    return "n/a" if value is None else f"{'+' if value >= 0 else '-'}${abs(value):,.2f}"


def _pct(value) -> str:
    return "n/a" if value is None else f"{value * 100:+.2f}%"


def _bps(value) -> str:
    return "n/a" if value is None else f"{value:+.1f} bp"


def headline(board: dict) -> str:
    """One line for status displays."""
    a = board.get("account") or {}
    if a.get("account_return") is None:
        return "scoreboard: no finished session yet"
    text = f"since {a['first_day']}: account {_pct(a['account_return'])} ({_money(a['account_change'])})"
    if a.get("benchmark_return") is not None:
        text += f", {a['benchmark']} {_pct(a['benchmark_return'])}"
    return text + f"; {board.get('closed_trades', 0)} trades, realized {_money(board.get('realized'))}"


def render(board: dict) -> list[str]:
    """Plain-English lines for the nightly report."""
    lines = ["## Scoreboard", ""]
    a = board.get("account")
    if not a or a.get("account_return") is None:
        lines.append("No finished session yet.")
    else:
        lines += [f"Since the bot's first session ({a['first_day']}, {a['sessions']} sessions):", "",
                  "| | change | in dollars |", "|---|---|---|",
                  f"| The paper account | {_pct(a['account_return'])} | {_money(a['account_change'])} |"]
        if a.get("benchmark_return") is not None:
            lines.append(f"| The same money held in {a['benchmark']} | {_pct(a['benchmark_return'])} | "
                         f"{_money(a['benchmark_change'])} |")
        else:
            lines.append(f"| The same money held in {a['benchmark']} | n/a (no {a['benchmark']} bars for "
                         "these days yet) | n/a |")
        lines += ["", f"The bot's own closed trades add up to {_money(board['realized'])} over "
                      f"{board['closed_trades']} trades. The account figure also includes open positions and "
                      "anything else that happened in the account. The bot keeps most of the account in cash "
                      f"most of the time, so it rises and falls less than {a['benchmark']}; a few weeks of "
                      "results cannot show which is better."]
    if board.get("by_strategy"):
        lines += ["", "| strategy | paper trades | winners | total | per trade |", "|---|---|---|---|---|"]
        for s in board["by_strategy"]:
            per = _money(s["per_trade"]) + (f" ({s['per_trade_bps']:+.2f} bp)" if s["per_trade_bps"] is not None else "")
            lines.append(f"| {s['strategy']} | {s['trades']} | {s['winners']} | {_money(s['total'])} | {per} |")
    f = board.get("fills") or {}
    lines += ["", "### Do paper fills match the backtest?", ""]
    if not f.get("compared"):
        lines.append("No day trade could be replayed yet.")
    else:
        gap = f["difference_bps"]
        verdict = "about the same as" if abs(gap) < 1.0 else ("better than" if gap > 0 else "worse than")
        sure = "" if f["difference_t"] is None else f" (t {f['difference_t']:+.1f})"
        lines += [f"{f['compared']} closed day trades were replayed through the backtester on the same minute "
                  "bars, from the signal the bot recorded. Returns are on the position, in basis points "
                  "(1 bp = 0.01%).", "",
                  "| | per trade |", "|---|---|",
                  f"| Paper result | {_bps(f['paper_bps'])} |",
                  f"| Backtest's prediction for the same trades | {_bps(f['model_bps'])} |",
                  f"| Difference | {_bps(gap)}{sure} |",
                  "",
                  f"Paper was {verdict} the backtest predicted. Paper entries were on average "
                  f"{abs(f['entry_worse_bps'] or 0.0):.1f} bp "
                  f"{'worse' if (f['entry_worse_bps'] or 0) > 0 else 'better'} "
                  f"than the backtest's entry price, which already assumes {f['assumed_costs']['slippage_bps']:g} bp "
                  f"of slippage. {f['same_exit']} of {f['compared']} trades ended the same way (stop, target or "
                  "end of day) in both.",
                  "Paper fills are simulated by Alpaca and are usually kinder than real fills."]
    skipped = dict(f.get("skipped") or {})
    if board.get("swing_trades_not_replayed"):
        skipped["swing trades (not replayed)"] = board["swing_trades_not_replayed"]
    if skipped:
        lines += ["", "Not compared: " + "; ".join(f"{k} ({v})" for k, v in skipped.items()) + "."]
    return lines
