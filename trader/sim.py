"""Synthetic market data for tests and the offline selftest.

Synthetic data proves mechanics only; it says nothing about strategy edge.
"""

from __future__ import annotations

import math
import random
from datetime import date, timedelta

import numpy as np

from trader.data import DailyBars
from trader.timeutil import Session, epoch


def synthetic_day(session: Session, base: float, pattern: str = "breakout_up", *, seed: int = 7,
                  volume: float = 20_000.0) -> list[tuple]:
    """1-minute bars (epoch, o, h, l, c, v) for one regular session.

    Patterns: "breakout_up" / "breakout_down" (a tight 30-minute range, then a
    high-volume break that trends), "chop" (mean-reverting noise).
    """
    rng = random.Random(seed)
    rows = []
    price = base
    open_s = epoch(session.open)
    direction = {"breakout_up": 1, "breakout_down": -1}.get(pattern, 0)
    for m in range(session.minutes):
        if m < 30:
            drift, noise, vol = 0.0, 0.0004, volume
        elif direction and m < 150:
            drift, noise, vol = direction * 0.0009, 0.0003, volume * (3.0 if m < 40 else 1.5)
        else:
            drift, noise, vol = -0.02 * (price / base - 1.0) / 30 if not direction else 0.0, 0.0004, volume
        o = price
        c = max(0.5, o * (1 + drift + rng.gauss(0, noise)))
        if m < 30:  # keep the opening range tight around the base
            c = base * (1 + max(-0.002, min(0.002, (c / base - 1))))
        h = max(o, c) * (1 + abs(rng.gauss(0, noise / 2)))
        low = min(o, c) * (1 - abs(rng.gauss(0, noise / 2)))
        rows.append((open_s + 60 * m, round(o, 4), round(h, 4), round(low, 4), round(c, 4), float(int(vol))))
        price = c
    return rows


def synthetic_daily(symbol: str, end: date, n: int = 320, start_price: float = 100.0, drift: float = 0.0006,
                    vol: float = 0.012, seed: int = 11) -> DailyBars:
    rng = random.Random(seed)
    days, o, h, low, c, v = [], [], [], [], [], []
    price = start_price
    d = end - timedelta(days=int(n * 1.5))
    while len(days) < n:
        d += timedelta(days=1)
        if d.weekday() >= 5 or d > end:
            if d > end:
                break
            continue
        op = price
        cl = op * math.exp(drift + rng.gauss(0, vol))
        hi = max(op, cl) * (1 + abs(rng.gauss(0, vol / 3)))
        lo = min(op, cl) * (1 - abs(rng.gauss(0, vol / 3)))
        days.append(d.toordinal())
        o.append(op)
        h.append(hi)
        low.append(lo)
        c.append(cl)
        v.append(1e6)
        price = cl
    return DailyBars(symbol, np.array(days, dtype=np.int64), np.array(o), np.array(h), np.array(low),
                     np.array(c), np.array(v))
