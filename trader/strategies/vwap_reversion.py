from __future__ import annotations

from trader.indicators import expanding_std, rsi, sma, vwap
from trader.strategies.base import LONG, SHORT, IntradayStrategy, Range, valid_levels


class VwapReversion(IntradayStrategy):
    """Fade an overextended move away from VWAP once it starts to turn back."""

    name = "vwap_reversion"
    code = "vwr"
    timeframe = 5
    description = "5-minute stretch beyond VWAP bands, entered on the first turn back, target VWAP"
    defaults = {"band_k": 2.0, "stop_atr": 1.25}
    grid = [{"band_k": k, "stop_atr": s} for k in (1.75, 2.0, 2.5) for s in (1.0, 1.5)]
    bounds = {"band_k": Range(1.25, 3.5), "stop_atr": Range(0.5, 3.0)}
    FIRST_BAR = 6
    LAST_ENTRY_MINUTE = 315  # 14:45 New York on a regular session
    TREND_DAY_LIMIT = 0.025

    def signals(self, bars, ctx, params):
        n = len(bars)
        if n <= self.FIRST_BAR:
            return []
        c, h, low, v = bars.c, bars.h, bars.l, bars.v
        vw = vwap(h, low, c, v)
        dev = c - vw
        sd = expanding_std(dev, 6)
        r = rsi(c, 7)
        rng = sma(h - low, 6)
        k = float(params["band_k"])
        stop_mult = float(params["stop_atr"])
        day_open = float(bars.o[0])
        last_entry = min(self.LAST_ENTRY_MINUTE, ctx.session.minutes - 75)
        minute = bars.minute
        out = []
        for i in range(self.FIRST_BAR, n):
            if minute[i] + bars.tf_minutes > last_entry:
                break
            if sd[i - 1] != sd[i - 1] or rng[i] != rng[i] or r[i - 1] != r[i - 1] or sd[i - 1] <= 0:
                continue
            ci = float(c[i])
            if abs(ci / day_open - 1.0) > self.TREND_DAY_LIMIT:
                continue
            if c[i - 1] < vw[i - 1] - k * sd[i - 1] and ci > c[i - 1] and ci < vw[i] and r[i - 1] < 35:
                target = float(vw[i])
                stop = min(low[i - 1], low[i]) - stop_mult * rng[i]
                if valid_levels(LONG, ci, stop, target) and (target - ci) >= 0.8 * (ci - stop):
                    out.append(self._signal(bars, i, LONG, stop, target, (vw[i - 1] - c[i - 1]) / sd[i - 1],
                                            "stretched below VWAP band, turning up"))
            if c[i - 1] > vw[i - 1] + k * sd[i - 1] and ci < c[i - 1] and ci > vw[i] and r[i - 1] > 65:
                target = float(vw[i])
                stop = max(h[i - 1], h[i]) + stop_mult * rng[i]
                if valid_levels(SHORT, ci, stop, target) and (ci - target) >= 0.8 * (stop - ci):
                    out.append(self._signal(bars, i, SHORT, stop, target, (c[i - 1] - vw[i - 1]) / sd[i - 1],
                                            "stretched above VWAP band, turning down"))
        return out
