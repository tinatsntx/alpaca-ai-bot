from __future__ import annotations

from typing import ClassVar

import numpy as np

from trader.indicators import atr, rolling_max, rolling_min, rsi, shift, sma
from trader.strategies.base import LONG, SHORT, Choice, Range, SwingEntry, SwingStrategy, valid_levels


class SwingRecipe(SwingStrategy):
    """A swing strategy assembled from fixed building blocks.

    A recipe is data: one value for each setting below, within its bounds. The
    code that turns a recipe into entries and exits is fixed and reviewed. The
    AI coach may propose recipes, but a recipe trades only after it passes the
    strategy lab's ten-year test (trader/lab.py) and then a half-size paper
    trial, so this slot is idle (weight 0) until then.
    """

    name = "swing_recipe"
    code = "rcp"
    description = ("Daily swing strategy built from building blocks (setup, trend filter, side, exit, ATR stop, "
                   "maximum hold); trades only recipes that passed the strategy lab")
    default_weight = 0.0
    defaults = {"setup": "rsi_dip", "setup_len": 2, "rsi_level": 10, "momentum_pct": 5.0, "trend_filter": "sma200",
                "side": "long", "exit": "ma_reclaim", "exit_len": 5, "stop_atr": 2.5, "max_hold": 7}
    grid = [dict(defaults)]  # recipes are judged by the strategy lab, not the nightly grid search
    bounds = {
        "setup": Choice(("rsi_dip", "channel_break", "ma_cross", "n_day_low", "momentum")),
        "setup_len": Range(2, 100, integer=True),
        "rsi_level": Range(2, 45, integer=True),
        "momentum_pct": Range(1.0, 40.0),
        "trend_filter": Choice(("none", "sma50", "sma200", "sma50_above_sma200")),
        "side": Choice(("long", "short", "both")),
        "exit": Choice(("ma_reclaim", "channel_exit", "rsi_recover", "time_only")),
        "exit_len": Range(2, 60, integer=True),
        "stop_atr": Range(1.0, 5.0),
        "max_hold": Range(2, 60, integer=True),
    }
    guide: ClassVar[dict[str, str]] = {
        "setup": ("rsi_dip: RSI(setup_len) below rsi_level to buy, above 100 - rsi_level to sell short. "
                  "channel_break: close breaks above the highest high (below the lowest low) of the previous "
                  "setup_len days. ma_cross: close crosses above (below) its setup_len-day average. n_day_low: "
                  "close is the lowest (highest) close of the previous setup_len days, a mean-reversion entry. "
                  "momentum: setup_len-day return crosses above +momentum_pct% (below -momentum_pct%)."),
        "trend_filter": ("Buys need, and short sales need the opposite of: none; close above its 50-day average "
                         "(sma50); close above its 200-day average (sma200); 50-day average above the 200-day "
                         "(sma50_above_sma200)."),
        "side": "long buys only, short sells short only, both does either.",
        "exit": ("ma_reclaim: exit when the close crosses back through its exit_len-day average (buys exit above "
                 "it). channel_exit: buys exit on a close below the lowest low of the previous exit_len days, "
                 "short sales above the highest high. rsi_recover: buys exit when RSI(exit_len) rises above 60, "
                 "short sales when it falls below 40. time_only: hold until max_hold days."),
        "stop_atr": "Protective stop this many 14-day ATRs from the entry, held at the broker.",
        "max_hold": "Always exit after this many trading days.",
    }
    RSI_EXIT_HISTORY = 250

    def entries(self, daily, params):
        c, h, low = daily.c, daily.h, daily.l
        n = len(c)
        if n < 2:
            return []
        length = int(params["setup_len"])
        a = atr(h, low, c, 14)
        with np.errstate(invalid="ignore", divide="ignore"):
            go_long, go_short, strength = self._setup(params, c, h, low, a, length)
            up, down = self._trend(params["trend_filter"], c)
        side = params["side"]
        allow_long = side in ("long", "both")
        allow_short = side in ("short", "both")
        mult = float(params["stop_atr"])
        out: list[SwingEntry] = []
        for t in range(n):
            if not a[t] > 0 or not np.isfinite(strength[t]):
                continue
            ct = float(c[t])
            if allow_long and go_long[t] and up[t]:
                stop = ct - mult * float(a[t])
                if valid_levels(LONG, ct, stop, None):
                    out.append(SwingEntry(t, LONG, float(stop), None, float(strength[t]),
                                          f"recipe {params['setup']} buy"))
            elif allow_short and go_short[t] and down[t]:
                stop = ct + mult * float(a[t])
                if valid_levels(SHORT, ct, stop, None):
                    out.append(SwingEntry(t, SHORT, float(stop), None, float(strength[t]),
                                          f"recipe {params['setup']} short sale"))
        return out

    @staticmethod
    def _setup(params, c, h, low, a, length):
        setup = params["setup"]
        prev_c = shift(c, 1)
        if setup == "rsi_dip":
            r = rsi(c, length)
            level = float(params["rsi_level"])
            return r < level, r > 100.0 - level, np.where(r < 50.0, level - r, r - (100.0 - level))
        if setup == "channel_break":
            hi = shift(rolling_max(h, length), 1)
            lo = shift(rolling_min(low, length), 1)
            go_long = (c > hi) & (prev_c <= shift(hi, 1))
            go_short = (c < lo) & (prev_c >= shift(lo, 1))
            return go_long, go_short, np.where(c > hi, (c - hi) / a, (lo - c) / a)
        if setup == "ma_cross":
            m = sma(c, length)
            prev_m = shift(m, 1)
            go_long = (c > m) & (prev_c <= prev_m)
            go_short = (c < m) & (prev_c >= prev_m)
            return go_long, go_short, np.abs(c - m) / a
        if setup == "n_day_low":
            lo = shift(rolling_min(c, length), 1)
            hi = shift(rolling_max(c, length), 1)
            return c < lo, c > hi, np.where(c < lo, (lo - c) / a, (c - hi) / a)
        if setup == "momentum":
            ret = c / shift(c, length) - 1.0
            prev = shift(ret, 1)
            pct = float(params["momentum_pct"]) / 100.0
            go_long = (ret > pct) & (prev <= pct)
            go_short = (ret < -pct) & (prev >= -pct)
            return go_long, go_short, np.abs(ret) * 100.0
        raise ValueError(f"unknown recipe setup {setup!r}")

    @staticmethod
    def _trend(kind, c):
        if kind == "none":
            ones = np.ones(len(c), dtype=bool)
            return ones, ones
        fast, slow = sma(c, 50), sma(c, 200)
        if kind == "sma50":
            return c > fast, c < fast
        if kind == "sma200":
            return c > slow, c < slow
        if kind == "sma50_above_sma200":
            return fast > slow, fast < slow
        raise ValueError(f"unknown recipe trend filter {kind!r}")

    def should_exit(self, daily, t, side, entry_index, params):
        if t - entry_index >= self.max_hold(params):
            return True
        rule = params["exit"]
        length = int(params["exit_len"])
        c = daily.c
        long = side == LONG
        if rule == "time_only":
            return False
        if rule == "ma_reclaim":
            if t + 1 < length:
                return False
            avg = float(np.mean(c[t + 1 - length:t + 1]))
            return bool(c[t] > avg) if long else bool(c[t] < avg)
        if rule == "channel_exit":
            if t < length:
                return False
            if long:
                return bool(c[t] < float(np.min(daily.l[t - length:t])))
            return bool(c[t] > float(np.max(daily.h[t - length:t])))
        if rule == "rsi_recover":
            r = rsi(c[max(0, t + 1 - self.RSI_EXIT_HISTORY):t + 1], length)[-1]
            if not np.isfinite(r):
                return False
            return bool(r > 60.0) if long else bool(r < 40.0)
        raise ValueError(f"unknown recipe exit {rule!r}")
