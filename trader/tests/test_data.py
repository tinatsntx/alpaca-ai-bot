import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np

from trader.data import BarCache, DailyBars, LiveBarStore
from trader.indicators import atr, ema, rsi, sma, vwap
from trader.tests.helpers import SESSION, bars_from, flat_rows, random_walk_bars
from trader.timeutil import UTC, Session, epoch, parse_ts


class TimeTests(unittest.TestCase):
    def test_parse_nanosecond_timestamps(self):
        dt = parse_ts("2026-09-22T17:25:00.873136042Z")
        self.assertEqual(dt, datetime(2026, 9, 22, 17, 25, 0, 873136, tzinfo=UTC))

    def test_calendar_row_is_new_york_time(self):
        s = Session.from_calendar_row({"date": "2026-09-22", "open": "09:30", "close": "16:00"})
        self.assertEqual(s.open, datetime(2026, 9, 22, 13, 30, tzinfo=UTC))
        self.assertEqual(s.minutes, 390)
        half = Session.from_calendar_row({"date": "2026-11-27", "open": "09:30", "close": "13:00"})
        self.assertEqual(half.minutes, 210)


class BarTests(unittest.TestCase):
    def test_revisions_overwrite_and_outside_session_bars_drop(self):
        rows = flat_rows(3)
        revised = (rows[1][0], 101.0, 101.5, 100.5, 101.2, 5000.0)
        pre = (epoch(SESSION.open) - 60, 99.0, 99.0, 99.0, 99.0, 1.0)
        bars = bars_from([pre] + rows + [revised])
        self.assertEqual(len(bars), 3)
        self.assertEqual(bars.c[1], 101.2)

    def test_gaps_are_tolerated(self):
        rows = flat_rows(10)
        del rows[4]
        bars = bars_from(rows)
        self.assertEqual(len(bars), 9)
        five = bars.resample(5)
        self.assertEqual(len(five), 2)
        self.assertEqual(five.v[0], 4000.0)

    def test_resample_ohlc(self):
        bars = random_walk_bars()
        five = bars.resample(5)
        self.assertEqual(five.o[0], bars.o[0])
        self.assertEqual(five.c[0], bars.c[4])
        self.assertAlmostEqual(five.h[0], bars.h[:5].max())
        self.assertAlmostEqual(five.l[0], bars.l[:5].min())

    def test_completed_hides_unfinished_bars(self):
        bars = random_walk_bars().resample(5)
        at = SESSION.open + timedelta(minutes=12)
        self.assertEqual(len(bars.completed(at.timestamp())), 2)

    def test_live_store_latest_wins(self):
        store = LiveBarStore(SESSION)
        rows = flat_rows(3)
        store.update("AAA", rows, SESSION.open)
        store.update("AAA", [(rows[2][0], 1, 2, 0.5, 1.5, 10.0)], SESSION.open)
        now = SESSION.open + timedelta(minutes=3)
        self.assertEqual(store.day_bars("AAA", now).c[2], 1.5)
        self.assertEqual(len(store.day_bars("AAA", SESSION.open + timedelta(minutes=2))), 2)

    def test_cache_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            cache = BarCache(Path(tmp))
            bars = random_walk_bars()
            cache.save_minute("iex", bars)
            back = cache.load_minute("iex", "AAA", SESSION)
            assert back is not None
            np.testing.assert_array_equal(back.c, bars.c)
            daily = DailyBars("AAA", np.array([1, 2]), np.ones(2), np.ones(2), np.ones(2), np.ones(2), np.ones(2))
            cache.save_daily("daily", daily, "raw")
            loaded = cache.load_daily("daily", "AAA", "raw")
            assert loaded is not None
            self.assertEqual(len(loaded), 2)
            cache.save_sessions([SESSION])
            self.assertEqual(cache.load_sessions()[0], SESSION)


class IndicatorTests(unittest.TestCase):
    def test_indicators_are_causal(self):
        bars = random_walk_bars(seed=9)
        full = {
            "ema": ema(bars.c, 10), "sma": sma(bars.c, 10), "rsi": rsi(bars.c, 7),
            "atr": atr(bars.h, bars.l, bars.c, 14), "vwap": vwap(bars.h, bars.l, bars.c, bars.v),
        }
        for n in (20, 57, 200):
            part = bars.upto(n)
            np.testing.assert_allclose(ema(part.c, 10), full["ema"][:n], equal_nan=True)
            np.testing.assert_allclose(sma(part.c, 10), full["sma"][:n], equal_nan=True)
            np.testing.assert_allclose(rsi(part.c, 7), full["rsi"][:n], equal_nan=True)
            np.testing.assert_allclose(atr(part.h, part.l, part.c, 14), full["atr"][:n], equal_nan=True)
            np.testing.assert_allclose(vwap(part.h, part.l, part.c, part.v), full["vwap"][:n])

    def test_rsi_extremes(self):
        up = np.arange(1, 30, dtype=float)
        self.assertEqual(rsi(up, 2)[-1], 100.0)
        self.assertLess(rsi(up[::-1].copy(), 2)[-1], 1.0)


if __name__ == "__main__":
    unittest.main()
