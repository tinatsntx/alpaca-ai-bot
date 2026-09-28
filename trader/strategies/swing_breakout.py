from __future__ import annotations

import numpy as np

from trader.indicators import atr, rolling_max, rolling_min, shift, sma
from trader.strategies.base import LONG, SHORT, Range, SwingEntry, SwingStrategy, valid_levels


class SwingBreakout(SwingStrategy):
    """Daily channel (Donchian) breakout in the direction of the trend."""

    name = "swing_breakout"
    code = "dbo"
    description = "Daily 20/55-day channel breakout aligned with the 50/200-day trend; exit on a shorter channel break"
    defaults = {"lookback": 20, "exit_lookback": 10, "stop_atr": 2.0}
    grid = [
        {"lookback": lb, "exit_lookback": el, "stop_atr": sa}
        for lb in (20, 55) for el in (10, 20) for sa in (2.0, 3.0)
    ]
    bounds = {"lookback": Range(10, 100, integer=True), "exit_lookback": Range(5, 50, integer=True),
              "stop_atr": Range(1.0, 5.0)}
    MAX_HOLD = 30

    def entries(self, daily, params):
        c, h, low = daily.c, daily.h, daily.l
        lb = int(params["lookback"])
        upper = shift(rolling_max(h, lb), 1)
        lower = shift(rolling_min(low, lb), 1)
        fast = sma(c, 50)
        slow = sma(c, 200)
        a = atr(h, low, c, 14)
        mult = float(params["stop_atr"])
        out = []
        valid = ~np.isnan(upper) & ~np.isnan(slow) & ~np.isnan(a)
        for t in np.flatnonzero(valid):
            if t == 0:
                continue
            ct = float(c[t])
            if ct > upper[t] and c[t - 1] <= upper[t - 1] and ct > fast[t] > slow[t]:
                stop = ct - mult * a[t]
                if valid_levels(LONG, ct, stop, None):
                    out.append(SwingEntry(int(t), LONG, float(stop), None, float((ct - upper[t]) / a[t]),
                                          f"close above {lb}-day high in an up-trend"))
            elif ct < lower[t] and c[t - 1] >= lower[t - 1] and ct < fast[t] < slow[t]:
                stop = ct + mult * a[t]
                if valid_levels(SHORT, ct, stop, None):
                    out.append(SwingEntry(int(t), SHORT, float(stop), None, float((lower[t] - ct) / a[t]),
                                          f"close below {lb}-day low in a down-trend"))
        return out

    def max_hold(self, params):
        return self.MAX_HOLD

    def should_exit(self, daily, t, side, entry_index, params):
        if t - entry_index >= self.MAX_HOLD:
            return True
        el = int(params["exit_lookback"])
        if t < el + 1:
            return False
        if side == LONG:
            return daily.c[t] < float(np.min(daily.l[t - el:t]))
        return daily.c[t] > float(np.max(daily.h[t - el:t]))
