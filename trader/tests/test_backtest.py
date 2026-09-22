import unittest
from dataclasses import replace

import numpy as np

from trader.backtest import Costs, Sizing, TradeResult, metrics, simulate_intraday_day
from trader.strategies import LONG
from trader.strategies.base import DayContext, IntradayStrategy
from trader.tests.helpers import SESSION, bars_from, random_walk_bars
from trader.timeutil import epoch


class OneShot(IntradayStrategy):
    name = "orb"
    code = "orb"
    timeframe = 1
    defaults: dict = {}
    grid: list = []

    def __init__(self, i, side=LONG, risk_bps=30, target_r=2.0):
        self.i, self.side, self.risk_bps, self.target_r = i, side, risk_bps, target_r

    def signals(self, bars, ctx, params):
        if len(bars) <= self.i:
            return []
        c = float(bars.c[self.i])
        risk = c * self.risk_bps / 1e4
        sign = 1 if self.side == LONG else -1
        return [self._signal(bars, self.i, self.side, c - sign * risk, c + sign * self.target_r * risk, 1, "t")]


def rows_with(prices):
    """1-minute bars where each entry is (o, h, l, c)."""
    base = epoch(SESSION.open)
    return [(base + 60 * k, o, h, low, c, 1000.0) for k, (o, h, low, c) in enumerate(prices)]


WINNER = [(100, 100, 100, 100)] * 21 + [(100, 100.7, 99.9, 100.6)] + [(100.6,) * 4] * 5


class SimulatorTests(unittest.TestCase):
    def setUp(self):
        self.ctx = DayContext(SESSION, 100.0, 2.0)
        self.zero = Costs(0.0, 0.0)

    def sim(self, prices, strategy=None, costs=None) -> TradeResult:
        trade = simulate_intraday_day(strategy or OneShot(20), bars_from(rows_with(prices)), self.ctx, {},
                                      costs or self.zero)
        assert trade is not None
        return trade

    def test_target_hit(self):
        trade = self.sim(WINNER)
        self.assertEqual(trade.exit_reason, "target")
        self.assertAlmostEqual(trade.r, 2.0, places=6)

    def test_stop_assumed_before_target_in_the_same_bar(self):
        trade = self.sim([(100, 100, 100, 100)] * 21 + [(100, 100.9, 99.5, 100.2)])
        self.assertEqual(trade.exit_reason, "stop")
        self.assertAlmostEqual(trade.r, -1.0, places=6)

    def test_flattened_before_the_close(self):
        trade = self.sim([(100, 100.01, 99.99, 100)] * SESSION.minutes)
        self.assertEqual(trade.exit_reason, "eod")
        self.assertEqual((trade.exit_ts - epoch(SESSION.open)) // 60, SESSION.minutes - 5)

    def test_costs_reduce_results(self):
        gross = self.sim(WINNER)
        net = self.sim(WINNER, costs=Costs(2.0, 0.3))
        self.assertLess(net.equity_bps, gross.equity_bps)

    def test_equity_bps_uses_live_sizing(self):
        sizing = Sizing()
        # a 30 bp stop is capped by the 15% notional limit
        self.assertAlmostEqual(sizing.notional_fraction(100.0, 99.7), 0.15)
        # a 10% stop is sized by the 0.5% risk budget
        self.assertAlmostEqual(sizing.notional_fraction(100.0, 90.0), 0.05)
        trade = self.sim(WINNER)
        self.assertAlmostEqual(trade.equity_bps, 0.15 * trade.ret_bps)

    def test_stop_too_close_is_skipped_like_live(self):
        prices = [(100, 100, 100, 100)] * 30
        self.assertIsNone(simulate_intraday_day(OneShot(20, risk_bps=5), bars_from(rows_with(prices)),
                                                self.ctx, {}, self.zero))

    def test_random_entries_have_no_edge_on_a_random_walk(self):
        results = []
        for seed in range(80):
            bars = random_walk_bars(seed=seed)
            side = LONG if seed % 2 else "short"
            trade = simulate_intraday_day(OneShot(40 + seed % 50, side=side), bars, self.ctx, {}, self.zero)
            if trade is not None:
                results.append(trade)
        m = metrics(results)
        self.assertGreater(m["trades"], 60)
        self.assertLess(abs(m["t_stat"]), 2.5)

    def test_metrics_empty_and_basic(self):
        self.assertEqual(metrics([])["trades"], 0)
        trade = self.sim(WINNER)
        loss = replace(trade, equity_bps=-trade.equity_bps, r=-1.0)
        m = metrics([trade, loss])
        self.assertEqual(m["trades"], 2)
        self.assertAlmostEqual(m["exp_bps"], 0.0)
        self.assertTrue(np.isfinite(m["max_drawdown_bps"]))


if __name__ == "__main__":
    unittest.main()
