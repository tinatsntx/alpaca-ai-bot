import unittest

from trader.config import RiskConfig
from trader.risk import AccountState, AssetInfo, Exposure, RiskManager
from trader.strategies import LONG, SHORT, Signal

ACCOUNT = AccountState(equity=30_000.0, last_equity=30_000.0, buying_power=120_000.0, shorting_enabled=True)
ETB = AssetInfo(tradable=True, shortable=True, easy_to_borrow=True)


def sig(side=LONG, entry=100.0, stop=99.0, style="intraday", symbol="AAA"):
    return Signal("orb", symbol, side, style, 0, 60, entry, stop, None)


class SizingTests(unittest.TestCase):
    def setUp(self):
        self.risk = RiskManager(RiskConfig())

    def test_moderate_profile_values(self):
        cfg = RiskConfig()
        self.assertEqual((cfg.risk_per_trade_pct, cfg.max_position_pct, cfg.max_positions, cfg.daily_loss_stop_pct),
                         (0.005, 0.15, 5, 0.02))

    def test_notional_cap_binds_for_tight_stops(self):
        d = self.risk.size(sig(), 100.0, ACCOUNT, [], ETB)
        self.assertTrue(d.approved)
        self.assertEqual(d.qty, 45)  # 15% of 30,000 / 100

    def test_risk_budget_binds_for_wide_stops(self):
        d = self.risk.size(sig(stop=90.0, style="swing"), 100.0, ACCOUNT, [], ETB)
        self.assertEqual(d.qty, 15)  # 0.5% of 30,000 = 150 / 10 per share
        self.assertAlmostEqual(d.risk_dollars, 150.0)

    def test_weight_shrinks_but_never_grows_size(self):
        half = self.risk.size(sig(), 100.0, ACCOUNT, [], ETB, weight=0.5)
        more = self.risk.size(sig(), 100.0, ACCOUNT, [], ETB, weight=1.5)
        self.assertEqual(half.qty, 22)
        self.assertEqual(more.qty, 45)
        self.assertFalse(self.risk.size(sig(), 100.0, ACCOUNT, [], ETB, weight=0.0).approved)

    def test_max_positions_and_busy_symbol(self):
        full = [Exposure(f"S{i}", 1000.0) for i in range(5)]
        self.assertIn("max 5", self.risk.size(sig(), 100.0, ACCOUNT, full, ETB).reason)
        four = full[:4]
        self.assertIn("swing", self.risk.size(sig(), 100.0, ACCOUNT, four, ETB).reason)
        self.assertTrue(self.risk.size(sig(stop=90.0, style="swing"), 100.0, ACCOUNT, four, ETB).approved)
        busy = self.risk.size(sig(), 100.0, ACCOUNT, [], ETB, busy_symbols={"AAA"})
        self.assertFalse(busy.approved)

    def test_gross_exposure_cap(self):
        heavy = [Exposure("X", 26_500.0)]
        d = self.risk.size(sig(), 100.0, ACCOUNT, heavy, ETB)
        self.assertEqual(d.qty, 5)  # (0.9 * 30,000 - 26,500) / 100

    def test_shorts_need_easy_to_borrow(self):
        self.assertTrue(self.risk.size(sig(SHORT, stop=101.0), 100.0, ACCOUNT, [], ETB).approved)
        hard = AssetInfo(tradable=True, shortable=True, easy_to_borrow=False)
        self.assertFalse(self.risk.size(sig(SHORT, stop=101.0), 100.0, ACCOUNT, [], hard).approved)
        no_short = RiskManager(RiskConfig(allow_short=False))
        self.assertFalse(no_short.size(sig(SHORT, stop=101.0), 100.0, ACCOUNT, [], ETB).approved)

    def test_pdt_guard_blocks_day_trades_only(self):
        small = AccountState(equity=25_000.0, last_equity=25_000.0, buying_power=100_000.0)
        self.assertIn("PDT", self.risk.size(sig(), 100.0, small, [], ETB).reason)
        self.assertTrue(self.risk.size(sig(stop=90.0, style="swing"), 100.0, small, [], ETB).approved)

    def test_stop_distance_limits_and_price_through_stop(self):
        self.assertFalse(self.risk.size(sig(stop=99.95), 100.0, ACCOUNT, [], ETB).approved)
        self.assertIn("through the stop", self.risk.size(sig(stop=99.0), 98.9, ACCOUNT, [], ETB).reason)

    def test_daily_loss_stop(self):
        down = AccountState(equity=29_390.0, last_equity=30_000.0, buying_power=1.0)
        self.assertTrue(self.risk.daily_loss_hit(down))
        self.assertFalse(self.risk.daily_loss_hit(ACCOUNT))

    def test_daily_entry_limit(self):
        self.assertFalse(self.risk.size(sig(), 100.0, ACCOUNT, [], ETB, entries_today=20).approved)


if __name__ == "__main__":
    unittest.main()
