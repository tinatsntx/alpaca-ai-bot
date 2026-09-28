from __future__ import annotations

import numpy as np

from trader.indicators import atr, rsi, sma
from trader.strategies.base import LONG, SHORT, Range, SwingEntry, SwingStrategy, valid_levels


class SwingRsi2(SwingStrategy):
    """Short-term pullback within the long-term trend (Connors-style RSI(2))."""

    name = "swing_rsi2"
    code = "rs2"
    description = "Daily RSI(2) pullback in the direction of the 200-day trend; exit on a close back through the short average"
    defaults = {"rsi_entry": 10, "exit_sma": 5, "max_hold": 7}
    grid = [
        {"rsi_entry": r, "exit_sma": e, "max_hold": mh}
        for r in (5, 10, 15) for e in (5, 10) for mh in (5, 10)
    ]
    bounds = {"rsi_entry": Range(2, 30, integer=True), "exit_sma": Range(3, 20, integer=True),
              "max_hold": Range(3, 20, integer=True)}
    STOP_ATR = 2.5

    def entries(self, daily, params):
        c, h, low = daily.c, daily.h, daily.l
        trend = sma(c, 200)
        r2 = rsi(c, 2)
        a = atr(h, low, c, 14)
        threshold = float(params["rsi_entry"])
        out = []
        for t in np.flatnonzero(~np.isnan(trend) & ~np.isnan(r2) & ~np.isnan(a)):
            ct = float(c[t])
            if ct > trend[t] and r2[t] < threshold:
                stop = ct - self.STOP_ATR * a[t]
                if valid_levels(LONG, ct, stop, None):
                    out.append(SwingEntry(int(t), LONG, float(stop), None, float(threshold - r2[t]),
                                          f"RSI(2) {r2[t]:.1f} above 200-day average"))
            elif ct < trend[t] and r2[t] > 100.0 - threshold:
                stop = ct + self.STOP_ATR * a[t]
                if valid_levels(SHORT, ct, stop, None):
                    out.append(SwingEntry(int(t), SHORT, float(stop), None, float(r2[t] - (100 - threshold)),
                                          f"RSI(2) {r2[t]:.1f} below 200-day average"))
        return out

    def should_exit(self, daily, t, side, entry_index, params):
        if t - entry_index >= self.max_hold(params):
            return True
        avg = sma(daily.c[: t + 1], int(params["exit_sma"]))[-1]
        if avg != avg:
            return False
        return daily.c[t] > avg if side == LONG else daily.c[t] < avg
