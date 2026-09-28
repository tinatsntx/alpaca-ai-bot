from __future__ import annotations

import numpy as np

from trader.strategies.base import LONG, SHORT, Choice, IntradayStrategy, Range, valid_levels


class OpeningRangeBreakout(IntradayStrategy):
    """First volume-confirmed close beyond the first 15/30 minutes' high (long)
    or low (short), skipped if price has already run too far past the level."""

    name = "orb"
    code = "orb"
    timeframe = 1
    description = "Opening-range breakout, long above the range high / short below the range low"
    defaults = {"range_minutes": 15, "target_r": 2.0, "stop_mode": "mid", "vol_mult": 1.2}
    grid = [
        {"range_minutes": rm, "target_r": tr, "stop_mode": sm, "vol_mult": 1.2}
        for rm in (15, 30) for tr in (1.5, 2.0, 3.0) for sm in ("mid", "range")
    ]
    bounds = {"range_minutes": Range(5, 60, integer=True), "target_r": Range(1.0, 4.0),
              "stop_mode": Choice(("mid", "range")), "vol_mult": Range(0.8, 3.0)}
    LAST_ENTRY_MINUTE = 120
    MAX_CHASE_RANGE = 0.5  # skip if the close is already more than half a range beyond the level

    def signals(self, bars, ctx, params):
        rm = int(params["range_minutes"])
        minute = bars.minute
        n_range = int(np.searchsorted(minute, rm, side="left"))
        if n_range < max(3, int(0.6 * rm)) or len(bars) <= n_range:
            return []
        orh = float(bars.h[:n_range].max())
        orl = float(bars.l[:n_range].min())
        mid = (orh + orl) / 2.0
        width_bps = (orh - orl) / mid * 1e4
        if not (10.0 <= width_bps <= 300.0):
            return []
        base_vol = float(np.median(bars.v[:n_range]))
        target_r = float(params["target_r"])
        chase_limit = self.MAX_CHASE_RANGE * (orh - orl)
        out = []
        took_long = took_short = False
        for i in range(n_range, len(bars)):
            if minute[i] >= self.LAST_ENTRY_MINUTE:
                break
            c = float(bars.c[i])
            ratio = float(bars.v[i]) / base_vol if base_vol > 0 else 1.0
            if ratio < float(params["vol_mult"]) and base_vol > 0:
                continue
            if not took_long and orh < c <= orh + chase_limit:
                stop = mid if params["stop_mode"] == "mid" else orl
                target = c + target_r * (c - stop)
                if valid_levels(LONG, c, stop, target):
                    out.append(self._signal(bars, i, LONG, stop, target, min(ratio, 5.0),
                                            f"close {c:.2f} > range high {orh:.2f}"))
                took_long = True
            if not took_short and orl - chase_limit <= c < orl:
                stop = mid if params["stop_mode"] == "mid" else orh
                target = c - target_r * (stop - c)
                if valid_levels(SHORT, c, stop, target):
                    out.append(self._signal(bars, i, SHORT, stop, target, min(ratio, 5.0),
                                            f"close {c:.2f} < range low {orl:.2f}"))
                took_short = True
            if took_long and took_short:
                break
        return out
