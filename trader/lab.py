"""Strategy lab: the test an AI-proposed recipe must pass before it can trade.

A recipe (trader/strategies/recipe.py) is replayed as one account over about
ten years of daily bars for the whole universe, with the bot's real sizing and
position limit (trader/history.py). The history is split in two:

* the **search period** (everything except the last two years): the AI sees
  these results, so they can guide its next idea;
* the **held-back period** (the last two years): the AI never sees these
  numbers, only whether the recipe passed.

To pass, a recipe must, in the search period, make at least 40 trades, be
clearly profitable (t-statistic of at least 2), beat holding SPY with the
same share of money, and also make money on the six ETFs alone (the stocks in
the universe were chosen in 2026 knowing they had done well, which flatters
buying them); and in the held-back period, make at least 10 trades, make money
per trade and again beat the same money held in SPY. A passing
recipe then trades at half size as a paper trial (trader/learning.py) until
the bot's own trades confirm it.

Every recipe tested is counted. With enough tries, about one in twenty can
pass by luck alone, which is why the paper trial exists.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import numpy as np

from trader import history
from trader.backtest import Costs
from trader.data import DailyBars

log = logging.getLogger(__name__)

RECIPE = "swing_recipe"
BENCHMARK = "SPY"
HELD_BACK_DAYS = 504  # about two years of sessions
MIN_ETF_TRADES = 10
MIN_SEARCH_DAYS = 750  # about three years of sessions after the warm-up
MIN_SEARCH_TRADES = 40
MIN_HELD_BACK_TRADES = 10
MIN_T_STAT = 2.0
HELD_BACK_FAILURE = "failed the held-back final two years"


@dataclass(frozen=True)
class LabData:
    daily: dict[str, DailyBars]
    search: np.ndarray  # date ordinals
    held_back: np.ndarray
    spy_close: dict[int, float]


def prepare(daily: dict[str, DailyBars]) -> LabData | None:
    """Split the long history into the search and held-back periods (None if too short)."""
    spy = daily.get(BENCHMARK)
    if spy is None or len(spy) < history.WARMUP_BARS + MIN_SEARCH_DAYS + HELD_BACK_DAYS:
        return None
    calendar = spy.days[history.WARMUP_BARS:]
    cut = len(calendar) - HELD_BACK_DAYS
    return LabData(daily, calendar[:cut], calendar[cut:],
                   {int(d): float(c) for d, c in zip(spy.days, spy.c)})


def _window(data: LabData, recipe: dict, calendar: np.ndarray, costs: Costs) -> dict:
    res = history.simulate_portfolio(data.daily, {RECIPE: recipe}, calendar, costs=costs)
    trades = history.trade_stats(res.trades)
    curve = history.curve_stats(res.days, res.equity)
    exposure = float(res.exposure.mean()) if len(res.exposure) else 0.0
    spy = np.array([data.spy_close[int(d)] for d in calendar])
    same = history.curve_stats(calendar, history.scaled_curve(spy / spy[0], exposure))
    return {
        "from": date.fromordinal(int(calendar[0])).isoformat(),
        "to": date.fromordinal(int(calendar[-1])).isoformat(),
        "trades": trades["trades"], "win_rate": trades["win_rate"], "equity_bps": trades["equity_bps"],
        "t_stat": trades["t_stat"], "per_year": curve["per_year"], "max_drawdown": curve["max_drawdown"],
        "money_at_work": exposure, "same_money_spy_per_year": same["per_year"],
    }


def evaluate(data: LabData, recipe: dict, costs: Costs = Costs()) -> dict:
    etfs = LabData({s: b for s, b in data.daily.items() if s in history.ETFS}, data.search, data.held_back,
                   data.spy_close)
    return {"search": _window(data, recipe, data.search, costs),
            "search_etfs": _window(etfs, recipe, data.search, costs),
            "held_back": _window(data, recipe, data.held_back, costs)}


def judge(result: dict) -> tuple[str | None, str | None]:
    """(None, None) if the recipe passed; else (reason for the owner, reason the AI may see)."""
    s, h = result["search"], result["held_back"]
    if s["trades"] < MIN_SEARCH_TRADES:
        reason = f"too few trades in the ten-year search period ({s['trades']}, needs {MIN_SEARCH_TRADES})"
        return reason, reason
    if (s["t_stat"] or 0.0) < MIN_T_STAT:
        reason = f"not clearly profitable in the search period (t {s['t_stat'] or 0.0:.1f}, needs {MIN_T_STAT:.1f})"
        return reason, reason
    if s["per_year"] <= s["same_money_spy_per_year"]:
        reason = (f"did not beat the same money held in SPY in the search period "
                  f"({s['per_year'] * 100:+.1f}% vs {s['same_money_spy_per_year'] * 100:+.1f}% a year)")
        return reason, reason
    e = result["search_etfs"]
    if e["trades"] < MIN_ETF_TRADES:
        reason = f"too few trades on the six ETFs alone in the search period ({e['trades']}, needs {MIN_ETF_TRADES})"
        return reason, reason
    if (e["equity_bps"] or 0.0) <= 0.0:
        reason = (f"did not make money on the six ETFs alone in the search period "
                  f"({e['equity_bps'] or 0.0:+.2f} bp per trade)")
        return reason, reason
    if h["trades"] < MIN_HELD_BACK_TRADES:
        return f"{HELD_BACK_FAILURE}: too few trades ({h['trades']})", HELD_BACK_FAILURE
    if (h["equity_bps"] or 0.0) <= 0.0:
        return f"{HELD_BACK_FAILURE}: lost money per trade", HELD_BACK_FAILURE
    if h["per_year"] <= h["same_money_spy_per_year"]:
        return (f"{HELD_BACK_FAILURE}: did not beat the same money held in SPY "
                f"({h['per_year'] * 100:+.1f}% vs {h['same_money_spy_per_year'] * 100:+.1f}% a year)",
                HELD_BACK_FAILURE)
    return None, None


def search_summary(result: dict) -> dict:
    """The part of a result the AI coach may see (never the held-back numbers)."""
    s = result["search"]
    out = {k: (round(v, 3) if isinstance(v, float) else v) for k, v in s.items()}
    e = result.get("search_etfs") or {}
    out["etf_trades"] = e.get("trades")
    out["etf_equity_bps"] = round(e["equity_bps"], 3) if isinstance(e.get("equity_bps"), float) else None
    return out


def load(md, cache, universe: list[str], end, feed: str, refresh: bool) -> LabData | None:
    """The long daily history, refreshed when asked; falls back to the cached copy."""
    try:
        if refresh:
            daily = history.download(md, cache, universe, history.default_start(), end, feed)
        else:
            daily = history.load_cached(cache, universe)
    except Exception as exc:  # the lab is optional: no long history means recipes wait
        log.warning("strategy lab history unavailable: %s", type(exc).__name__)
        daily = history.load_cached(cache, universe)
    return prepare(daily)
