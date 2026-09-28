from __future__ import annotations

from trader.indicators import ema, sma, vwap
from trader.strategies.base import LONG, SHORT, IntradayStrategy, Range, valid_levels


class VwapPullback(IntradayStrategy):
    """Trend-day pullback to VWAP/EMA, entered when price resumes the trend."""

    name = "vwap_pullback"
    code = "vwp"
    timeframe = 5
    description = "5-minute trend pullback to VWAP / EMA, entered on resumption"
    defaults = {"target_r": 2.0, "band_bps": 20}
    grid = [{"target_r": tr, "band_bps": b} for tr in (1.5, 2.0, 2.5) for b in (10, 20, 35)]
    bounds = {"target_r": Range(1.0, 4.0), "band_bps": Range(5, 60, integer=True)}
    FIRST_BAR = 6  # >= 30 minutes after the open
    LAST_ENTRY_MINUTE = 330  # 15:00 New York on a regular session

    def signals(self, bars, ctx, params):
        n = len(bars)
        if n <= self.FIRST_BAR:
            return []
        c, h, low, v = bars.c, bars.h, bars.l, bars.v
        vw = vwap(h, low, c, v)
        fast = ema(c, 5, warmup=False)
        slow = ema(c, 12, warmup=False)
        rng = sma(h - low, 6)
        band = float(params["band_bps"]) / 1e4
        target_r = float(params["target_r"])
        last_entry = min(self.LAST_ENTRY_MINUTE, ctx.session.minutes - 60)
        minute = bars.minute
        out = []
        for i in range(self.FIRST_BAR, n):
            if minute[i] + bars.tf_minutes > last_entry:
                break
            if rng[i] != rng[i]:  # NaN
                continue
            ci = float(c[i])
            zone_prev = max(vw[i - 1], slow[i - 1])
            if fast[i] > slow[i] and ci > vw[i] and slow[i] >= slow[i - 2]:
                touched = min(low[i - 1], low[i - 2]) <= zone_prev * (1 + band)
                if touched and ci > h[i - 1]:
                    stop = min(low[i], low[i - 1], low[i - 2]) - 0.1 * rng[i]
                    target = ci + target_r * (ci - stop)
                    if valid_levels(LONG, ci, stop, target):
                        out.append(self._signal(bars, i, LONG, stop, target, 1.0 + (ci - vw[i]) / ci * 100,
                                                "resumed up-trend after VWAP/EMA pullback"))
            zone_prev_s = min(vw[i - 1], slow[i - 1])
            if fast[i] < slow[i] and ci < vw[i] and slow[i] <= slow[i - 2]:
                touched = max(h[i - 1], h[i - 2]) >= zone_prev_s * (1 - band)
                if touched and ci < low[i - 1]:
                    stop = max(h[i], h[i - 1], h[i - 2]) + 0.1 * rng[i]
                    target = ci - target_r * (stop - ci)
                    if valid_levels(SHORT, ci, stop, target):
                        out.append(self._signal(bars, i, SHORT, stop, target, 1.0 + (vw[i] - ci) / ci * 100,
                                                "resumed down-trend after VWAP/EMA pullback"))
        return out
