import random
from datetime import date

import numpy as np

from trader.data import DayBars
from trader.sim import synthetic_day
from trader.timeutil import Session, epoch

DAY = date(2026, 9, 23)
SESSION = Session.regular(DAY)


def bars_from(rows, symbol="AAA", session=SESSION) -> DayBars:
    return DayBars.from_tuples(symbol, session, rows)


def pattern_bars(pattern="breakout_up", base=100.0, seed=3, symbol="AAA") -> DayBars:
    return bars_from(synthetic_day(SESSION, base, pattern, seed=seed), symbol)


def random_walk_bars(seed=1, base=100.0, vol=0.0008, symbol="AAA", session=SESSION) -> DayBars:
    rng = random.Random(seed)
    rows, price = [], base
    for m in range(session.minutes):
        o = price
        c = o * (1 + rng.gauss(0, vol))
        h = max(o, c) * (1 + abs(rng.gauss(0, vol / 2)))
        low = min(o, c) * (1 - abs(rng.gauss(0, vol / 2)))
        rows.append((epoch(session.open) + 60 * m, o, h, low, c, float(rng.randint(1000, 50000))))
        price = c
    return bars_from(rows, symbol, session)


def flat_rows(n, price=100.0, session=SESSION, start_minute=0):
    return [(epoch(session.open) + 60 * (start_minute + m), price, price + 0.05, price - 0.05, price, 1000.0)
            for m in range(n)]


def arr(*values):
    return np.array(values, dtype=np.float64)
