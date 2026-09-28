import tempfile
import unittest
from datetime import date
from pathlib import Path

import numpy as np

from trader import history
from trader.backtest import Costs, simulate_swing
from trader.data import BarCache, DailyBars
from trader.history import (
    WARMUP_BARS,
    curve_stats,
    max_drawdown,
    scaled_curve,
    simulate_portfolio,
    window_return,
    worst_falls,
    yearly_returns,
)
from trader.sim import synthetic_daily
from trader.strategies import LONG, SWING

END = date(2026, 9, 25)
RSI = {"swing_rsi2": dict(SWING["swing_rsi2"].defaults)}
BOTH = {name: dict(SWING[name].defaults) for name in SWING}


def market(n: int = 900) -> dict[str, DailyBars]:
    names = ("SPY", "QQQ", "AAA", "BBB", "CCC", "DDD", "EEE", "FFF")
    return {s: synthetic_daily(s, END, n=n, start_price=50 + 10 * i, drift=0.0004, vol=0.015, seed=3 + i)
            for i, s in enumerate(names)}


class PortfolioTests(unittest.TestCase):
    def test_one_symbol_with_room_matches_the_per_symbol_backtest(self):
        bars = market()["AAA"]
        calendar = bars.days[WARMUP_BARS:]
        res = simulate_portfolio({"AAA": bars}, RSI, calendar, max_positions=50)
        expected = simulate_swing(SWING["swing_rsi2"], bars, RSI["swing_rsi2"], WARMUP_BARS, len(bars), Costs())
        self.assertGreater(len(expected), 5)
        self.assertEqual(len(res.trades), len(expected))
        for mine, theirs in zip(res.trades, expected):
            self.assertEqual((mine.side, mine.entry_day.toordinal(), mine.exit_day.toordinal(), mine.exit_reason),
                             (theirs.side, theirs.entry_ts, theirs.exit_ts, theirs.exit_reason))
            self.assertAlmostEqual(mine.entry_price, theirs.entry_price, places=3)
            self.assertAlmostEqual(mine.exit_price, theirs.exit_price, places=3)
            self.assertAlmostEqual(mine.ret_bps, theirs.ret_bps, places=2)

    def test_never_holds_more_than_the_position_limit_or_a_symbol_twice(self):
        daily = market()
        calendar = daily["SPY"].days[WARMUP_BARS:]
        res = simulate_portfolio(daily, BOTH, calendar, max_positions=2)
        self.assertGreater(len(res.trades), 20)
        for day in calendar:
            open_now = [t for t in res.trades if t.entry_day.toordinal() <= day < t.exit_day.toordinal()]
            self.assertLessEqual(len(open_now), 2)
            self.assertEqual(len({t.symbol for t in open_now}), len(open_now))
        unlimited = simulate_portfolio(daily, BOTH, calendar, max_positions=50)
        self.assertGreater(len(unlimited.trades), len(res.trades))

    def test_account_value_adds_up_to_the_trades(self):
        daily = market()
        calendar = daily["SPY"].days[WARMUP_BARS:]
        res = simulate_portfolio(daily, BOTH, calendar)
        self.assertAlmostEqual(res.equity[0], 1.0, places=2)
        # Every trade's P&L is a fraction of the account when it was entered, so the
        # final value is close to (not exactly) one plus the sum of those fractions.
        total = sum(t.equity_bps for t in res.trades) / 1e4
        self.assertAlmostEqual(res.equity[-1] - 1.0, total, delta=0.05 + 0.2 * abs(total))
        self.assertTrue(np.all(res.exposure <= 0.90 + 1e-9))
        self.assertTrue(np.all(res.exposure >= 0))

    def test_buying_only_and_entry_veto(self):
        daily = market()
        calendar = daily["SPY"].days[WARMUP_BARS:]
        bought = simulate_portfolio(daily, BOTH, calendar, sides=(LONG,))
        self.assertTrue(bought.trades and all(t.side == LONG for t in bought.trades))
        cutoff = int(calendar[len(calendar) // 2])
        early = simulate_portfolio(daily, BOTH, calendar, allow_day=lambda d: d < cutoff)
        self.assertTrue(early.trades and all(t.entry_day.toordinal() < cutoff for t in early.trades))

    def test_costs_reduce_the_result(self):
        daily = market()
        calendar = daily["SPY"].days[WARMUP_BARS:]
        free = simulate_portfolio(daily, BOTH, calendar, costs=Costs(0.0, 0.0))
        paid = simulate_portfolio(daily, BOTH, calendar, costs=Costs(10.0, 2.0))
        self.assertGreater(free.equity[-1], paid.equity[-1])

    def test_later_bars_do_not_change_earlier_results(self):
        daily = market()
        cut = 700
        shorter = {s: b.slice(0, cut) for s, b in daily.items()}
        full = simulate_portfolio(daily, BOTH, daily["SPY"].days[WARMUP_BARS:])
        part = simulate_portfolio(shorter, BOTH, shorter["SPY"].days[WARMUP_BARS:])
        last_day = int(shorter["SPY"].days[-1])
        done = [t for t in part.trades if t.exit_reason != "open"]
        self.assertGreater(len(done), 10)
        self.assertEqual(done, [t for t in full.trades if t.exit_day.toordinal() <= last_day][:len(done)])
        np.testing.assert_allclose(part.equity[:-1], full.equity[:len(part.equity) - 1], rtol=1e-12)


class NumberTests(unittest.TestCase):
    def test_drawdown_and_yearly_returns(self):
        curve = np.array([1.0, 1.2, 0.9, 1.1, 1.5])
        self.assertAlmostEqual(max_drawdown(curve), 0.25)
        days = np.array([date(2024, 12, 30).toordinal(), date(2024, 12, 31).toordinal(),
                         date(2025, 1, 2).toordinal(), date(2025, 6, 30).toordinal(),
                         date(2025, 12, 31).toordinal()])
        by_year = yearly_returns(days, curve)
        self.assertAlmostEqual(by_year[2024], 0.2)
        self.assertAlmostEqual(by_year[2025], 1.5 / 1.2 - 1)
        self.assertAlmostEqual((1 + by_year[2024]) * (1 + by_year[2025]), 1.5)
        self.assertAlmostEqual(window_return(days, curve, int(days[1]), int(days[2])) or 0.0, 0.9 / 1.2 - 1)
        self.assertIsNone(window_return(days, curve, int(days[0]) - 5, int(days[0]) - 1))

    def test_finds_the_largest_separate_falls(self):
        closes = np.array([100, 110, 80, 90, 120, 125, 60, 130, 129, 128], dtype=float)
        days = np.arange(len(closes)) + 739000
        falls = worst_falls(days, closes, count=3)
        self.assertEqual([(f["peak"] - 739000, f["low"] - 739000) for f in falls], [(1, 2), (5, 6)])
        self.assertAlmostEqual(falls[1]["fall"], 1 - 60 / 125)
        self.assertEqual(worst_falls(days, np.linspace(100, 200, len(days))), [])

    def test_holding_part_of_the_money_scales_the_daily_moves(self):
        curve = np.array([1.0, 1.1, 0.99])
        half = scaled_curve(curve, 0.5)
        self.assertAlmostEqual(half[1], 1.05)
        self.assertAlmostEqual(half[2], 1.05 * (1 - 0.05))
        np.testing.assert_allclose(scaled_curve(curve, 1.0), curve)
        stats = curve_stats(np.array([1, 2, 3]) + 739000, curve)
        self.assertAlmostEqual(stats["total_return"], -0.01)


class ReportTests(unittest.TestCase):
    def test_report_has_the_comparison_and_the_caveats(self):
        daily = market()
        with tempfile.TemporaryDirectory() as tmp:
            doc, path = history.run_and_write(Path(tmp), daily, BOTH, weights={"swing_breakout": 0.0})
            text = path.read_text(encoding="utf-8")
            self.assertTrue((Path(tmp) / "learning" / "history_test.json").is_file())
        self.assertEqual(doc["benched_now"], ["swing_breakout"])
        main = doc["variants"]["current settings, all symbols"]
        self.assertLess(main["benchmark_same_money"]["max_drawdown"], doc["spy"]["max_drawdown"] + 1e-9)
        for needle in ("Holding SPY with the same share of money", "## Year by year", "## When the market fell",
                       "buying only (no short sales)", "chosen in 2026", "not a promise", "swing_breakout, which"):
            self.assertIn(needle, text)
        years = [row["year"] for row in doc["by_year"]]
        self.assertEqual(years, sorted(years))

    def test_needs_enough_benchmark_history(self):
        with self.assertRaises(ValueError):
            history.run({"SPY": synthetic_daily("SPY", END, n=150)}, BOTH)
        with self.assertRaises(ValueError):
            history.run({"AAA": synthetic_daily("AAA", END, n=900)}, BOTH)

    def test_download_keeps_bars_in_the_cache_and_survives_a_failed_feed(self):
        daily = market(400)

        class Source:
            calls: list[str] = []

            def daily_bars(self, symbols, start, end, feed, adjustment="all"):
                self.calls.append(feed)
                if feed == "sip":
                    raise RuntimeError("feed not available")
                return {s: daily[s] for s in symbols}

        with tempfile.TemporaryDirectory() as tmp:
            cache = BarCache(Path(tmp))
            got = history.download(Source(), cache, ["SPY", "AAA"], date(2016, 1, 1), END, "sip")
            self.assertEqual(Source.calls, ["sip", "iex"])
            self.assertEqual(sorted(got), ["AAA", "SPY"])
            np.testing.assert_allclose(history.load_cached(cache, ["SPY"])["SPY"].c, daily["SPY"].c)
            self.assertEqual(history.load_cached(cache, ["ZZZ"]), {})


if __name__ == "__main__":
    unittest.main()
