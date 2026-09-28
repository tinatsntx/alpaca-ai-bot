from __future__ import annotations

import numpy as np

from trader.indicators import vwap
from trader.strategies.base import LONG, SHORT, Choice, IntradayStrategy, Range, valid_levels


class LateDayMomentum(IntradayStrategy):
    """Intraday momentum: the first half-hour's move (from the prior close)
    tends to continue into the last half hour. Enter 30 minutes before the
    close in that direction; the engine flattens it before the bell."""

    name = "late_momentum"
    code = "ldm"
    timeframe = 1
    description = "First-half-hour direction continued into the last half hour"
    defaults = {"threshold_bps": 30, "confirm_vwap": True}
    grid = [{"threshold_bps": t, "confirm_vwap": cv} for t in (15, 30, 50) for cv in (True, False)]
    bounds = {"threshold_bps": Range(5, 100, integer=True), "confirm_vwap": Choice((True, False))}
    STOP_ATR_FRACTION = 0.25

    def signals(self, bars, ctx, params):
        if ctx.prev_close is None or not ctx.daily_atr or len(bars) < 60:
            return []
        minute = bars.minute
        first = int(np.searchsorted(minute, 30, side="left"))
        if first < 20:
            return []
        p30 = float(bars.c[first - 1])
        r1 = p30 / ctx.prev_close - 1.0
        threshold = float(params["threshold_bps"]) / 1e4
        entry_minute = ctx.session.minutes - 31  # bar that closes 30 minutes before the bell
        window = np.flatnonzero((minute >= entry_minute - 4) & (minute <= entry_minute))
        if window.size == 0:
            return []
        i = int(window[-1])
        c = float(bars.c[i])
        vw = vwap(bars.h[: i + 1], bars.l[: i + 1], bars.c[: i + 1], bars.v[: i + 1])[-1]
        stop_dist = self.STOP_ATR_FRACTION * float(ctx.daily_atr)
        if r1 > threshold and c > ctx.prev_close and (not params["confirm_vwap"] or c > vw):
            stop = c - stop_dist
            if valid_levels(LONG, c, stop, None):
                return [self._signal(bars, i, LONG, stop, None, r1 * 1e4 / 10.0,
                                     f"first half hour +{r1 * 1e4:.0f} bps")]
        if r1 < -threshold and c < ctx.prev_close and (not params["confirm_vwap"] or c < vw):
            stop = c + stop_dist
            if valid_levels(SHORT, c, stop, None):
                return [self._signal(bars, i, SHORT, stop, None, -r1 * 1e4 / 10.0,
                                     f"first half hour {r1 * 1e4:.0f} bps")]
        return []
