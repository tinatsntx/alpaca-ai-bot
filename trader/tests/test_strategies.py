import unittest
from datetime import date, timedelta

from trader.sim import synthetic_daily
from trader.strategies import INTRADAY, LONG, SHORT, SWING, DayContext
from trader.tests.helpers import SESSION, pattern_bars, random_walk_bars


def ctx():
    return DayContext(SESSION, prev_close=99.5, daily_atr=2.0)


class IntradayStrategyTests(unittest.TestCase):
    def test_orb_long_on_breakout_up_and_short_on_breakout_down(self):
        orb = INTRADAY["orb"]
        params = dict(orb.defaults, range_minutes=30)  # the synthetic days hold a 30-minute range
        up = [s for s in orb.signals(pattern_bars("breakout_up"), ctx(), params) if s.side == LONG]
        self.assertEqual(len(up), 1)
        self.assertLess(up[0].stop, up[0].entry_ref)
        assert up[0].target is not None
        self.assertGreater(up[0].target, up[0].entry_ref)
        down = [s for s in orb.signals(pattern_bars("breakout_down"), ctx(), params) if s.side == SHORT]
        self.assertEqual(len(down), 1)
        self.assertGreater(down[0].stop, down[0].entry_ref)

    def test_every_intraday_strategy_is_causal(self):
        """A signal found on the full day is found identically on a day that
        ends right after that signal's bar (no look-ahead)."""
        for seed in range(6):
            for bars in (random_walk_bars(seed=seed), pattern_bars("breakout_up", seed=seed),
                         pattern_bars("breakout_down", seed=seed)):
                for name, strat in INTRADAY.items():
                    for params in [strat.defaults] + strat.grid[:3]:
                        view = bars.resample(strat.timeframe) if strat.timeframe != 1 else bars
                        full = strat.signals(view, ctx(), params)
                        for sig in full:
                            n = int((view.ts <= sig.bar_ts).sum())
                            again = strat.signals(view.upto(n), ctx(), params)
                            self.assertIn(sig, again, f"{name} {params} look-ahead at {sig.bar_ts}")

    def test_signals_are_known_only_after_their_bar_closes(self):
        for name, strat in INTRADAY.items():
            view = pattern_bars("breakout_up")
            view = view.resample(strat.timeframe) if strat.timeframe != 1 else view
            for sig in strat.signals(view, ctx(), strat.defaults):
                self.assertEqual(sig.decision_ts, sig.bar_ts + strat.timeframe * 60, name)

    def test_late_momentum_needs_context(self):
        strat = INTRADAY["late_momentum"]
        self.assertEqual(strat.signals(pattern_bars(), DayContext(SESSION), strat.defaults), [])

    def test_too_little_data_means_no_signal_not_an_error(self):
        short_day = random_walk_bars().upto(3)
        for strat in INTRADAY.values():
            view = short_day.resample(strat.timeframe) if strat.timeframe != 1 else short_day
            self.assertEqual(strat.signals(view, ctx(), strat.defaults), [])


class SwingStrategyTests(unittest.TestCase):
    def test_swing_entries_are_causal(self):
        for seed in range(4):
            daily = synthetic_daily("AAA", date(2026, 9, 22), n=330, seed=seed, drift=0.0004 * (seed - 1))
            for name, strat in SWING.items():
                full = strat.entries(daily, strat.defaults)
                for e in full[:10]:
                    again = strat.entries(daily.slice(0, e.index + 1), strat.defaults)
                    self.assertIn(e, again, name)

    def test_rsi2_exit_after_max_hold(self):
        strat = SWING["swing_rsi2"]
        daily = synthetic_daily("AAA", date(2026, 9, 22), n=260)
        self.assertTrue(strat.should_exit(daily, 250, LONG, 250 - strat.max_hold(strat.defaults), strat.defaults))

    def test_with_partial_today_row(self):
        daily = synthetic_daily("AAA", date(2026, 9, 21), n=260)
        today = date(2026, 9, 22)
        d = daily.with_partial(today, 1, 2, 0.5, 1.5, 100)
        self.assertEqual(d.day(len(d) - 1), today)
        self.assertEqual(len(d), len(daily) + 1)
        again = d.with_partial(today, 1, 2, 0.5, 1.7, 100)
        self.assertEqual(len(again), len(d))
        self.assertEqual(again.c[-1], 1.7)
        self.assertEqual(daily.before(today + timedelta(days=1)).days[-1], daily.days[-1])


if __name__ == "__main__":
    unittest.main()
