import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path

import numpy as np

from trader import scoreboard
from trader.backtest import Costs, simulate_intraday_day
from trader.broker import FakeBroker
from trader.config import Settings
from trader.data import BarCache, DailyBars, DayBars, FakeMarketData
from trader.learning import learning_dir, load_current, run_nightly
from trader.ledger import Ledger
from trader.sim import synthetic_daily, synthetic_day
from trader.strategies import INTRADAY, DayContext
from trader.timeutil import FakeClock, Session

DAY = date(2026, 9, 22)
SESSION = Session.regular(DAY)


def day_bars(symbol: str = "AAA", pattern: str = "breakout_up", seed: int = 5) -> DayBars:
    return DayBars.from_tuples(symbol, SESSION, synthetic_day(SESSION, 100.0, pattern, seed=seed))


def first_trade(bars: DayBars):
    """A real signal from a real strategy on these bars, and the backtest's trade for it."""
    for strat in INTRADAY.values():
        view = bars.resample(strat.timeframe) if strat.timeframe != 1 else bars
        for sig in strat.signals(view, DayContext(SESSION, prev_close=99.0, daily_atr=2.0), strat.defaults):
            model = simulate_intraday_day(scoreboard._Recorded(sig), bars, DayContext(SESSION), {}, Costs(),
                                          view=bars)
            if model is not None:
                return sig, model
    raise AssertionError("the synthetic day produced no tradable signal")


def record(ledger: Ledger, sig, *, entry: float, exit_price: float, reason: str, qty: float = 10,
           style: str = "intraday", day: date = DAY, cid: str = "t5-1") -> None:
    sign = 1.0 if sig.side == "long" else -1.0
    pos = ledger.add_pending(symbol=sig.symbol, side=sig.side, strategy=sig.strategy, style=style,
                             planned_qty=qty, entry_cid=cid, entry_limit=entry, stop=sig.stop, target=sig.target,
                             session_date=day, weight=1.0, signal=sig.to_dict())
    ledger.update(pos, status="closed", qty=qty, entry_price=entry, exit_price=exit_price, exit_reason=reason,
                  pnl=sign * (exit_price - entry) * qty, closed_at=f"{day.isoformat()}T19:00:00Z")


class Case(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state = Path(self.tmp.name)
        self.ledger = Ledger(self.state / "t.sqlite3")
        self.addCleanup(self.ledger.close)
        self.cache = BarCache(self.state / "cache")


class FillCheckTests(Case):
    def test_a_paper_trade_that_matches_the_backtest_shows_no_gap(self):
        bars = day_bars()
        self.cache.save_minute("iex", bars)
        sig, model = first_trade(bars)
        record(self.ledger, sig, entry=model.entry_price, exit_price=model.exit_price, reason=model.exit_reason)
        check = scoreboard.fill_check(self.ledger.closed_trades(), self.cache, {DAY: SESSION}, "iex")
        self.assertEqual((check["compared"], check["same_exit"]), (1, 1))
        self.assertAlmostEqual(check["entry_worse_bps"], 0.0, places=6)
        # The backtest also charges its assumed fee; paper P&L in the ledger has none.
        self.assertAlmostEqual(check["difference_bps"], Costs().fee_bps, places=2)

    def test_a_worse_paper_entry_is_measured_against_the_backtest(self):
        bars = day_bars()
        self.cache.save_minute("iex", bars)
        sig, model = first_trade(bars)
        sign = 1.0 if sig.side == "long" else -1.0
        worse = model.entry_price * (1 + sign * 5 / 1e4)  # 5 bp worse than the backtest's fill
        record(self.ledger, sig, entry=worse, exit_price=model.exit_price, reason="eod")
        check = scoreboard.fill_check(self.ledger.closed_trades(), self.cache, {DAY: SESSION}, "iex")
        self.assertAlmostEqual(check["entry_worse_bps"], 5.0, places=3)
        self.assertLess(check["difference_bps"], -4.0)
        self.assertEqual(check["largest_gaps"][0]["symbol"], "AAA")
        board = scoreboard.build(self.ledger, self.cache, "iex", None, [SESSION])
        self.assertIn("on average 5.0 bp worse than", "\n".join(scoreboard.render(board)))
        board["fills"]["entry_worse_bps"] = -0.3
        self.assertIn("on average 0.3 bp better than", "\n".join(scoreboard.render(board)))

    def test_trades_that_cannot_be_replayed_are_counted_not_guessed(self):
        bars = day_bars()
        sig, model = first_trade(bars)
        record(self.ledger, sig, entry=model.entry_price, exit_price=model.exit_price, reason="stop", cid="a")
        record(self.ledger, sig, entry=model.entry_price, exit_price=model.exit_price, reason="rule",
               style="swing", cid="b")
        pos = self.ledger.add_pending(symbol="AAA", side="long", strategy="orb", style="intraday", planned_qty=1,
                                      entry_cid="c", entry_limit=1.0, stop=0.9, target=None, session_date=DAY,
                                      weight=1.0, signal={})
        self.ledger.update(pos, status="closed", qty=1, entry_price=1.0, exit_price=1.0, pnl=0.0,
                           closed_at="2026-09-22T19:00:00Z")
        check = scoreboard.fill_check(self.ledger.closed_trades(), self.cache, {DAY: SESSION}, "iex")
        self.assertEqual(check["compared"], 0)
        self.assertEqual(check["skipped"], {"no minute bars": 1, "no recorded signal": 1})
        self.assertIsNone(check["difference_bps"])
        board = scoreboard.build(self.ledger, self.cache, "iex", None, [SESSION])
        self.assertEqual(board["swing_trades_not_replayed"], 1)
        text = "\n".join(scoreboard.render(board))
        self.assertIn("No day trade could be replayed yet.", text)
        self.assertIn("swing trades (not replayed) (1)", text)


class AccountTests(Case):
    def spy(self) -> DailyBars:
        days = [date(2026, 9, 21), date(2026, 9, 22), date(2026, 9, 23), date(2026, 9, 24)]
        closes = np.array([100.0, 101.0, 99.0, 102.0])
        return DailyBars("SPY", np.array([d.toordinal() for d in days]), closes, closes, closes, closes,
                         np.ones(4))

    def test_account_change_beside_the_same_money_in_spy(self):
        self.ledger.upsert_daily(date(2026, 9, 22), start_equity=30_000.0, end_equity=29_950.0)
        self.ledger.upsert_daily(date(2026, 9, 23), start_equity=29_950.0, end_equity=30_060.0)
        self.ledger.upsert_daily(date(2026, 9, 24), start_equity=30_060.0)  # still open
        a = scoreboard.account_vs_benchmark(self.ledger, self.spy())
        assert a is not None
        self.assertEqual((a["first_day"], a["last_day"], a["sessions"]), ("2026-09-22", "2026-09-23", 2))
        self.assertAlmostEqual(a["account_change"], 60.0)
        self.assertAlmostEqual(a["account_return"], 60.0 / 30_000.0)
        self.assertAlmostEqual(a["benchmark_return"], 99.0 / 100.0 - 1)  # prior close 9/21 to the close on 9/23
        self.assertAlmostEqual(a["benchmark_change"], -300.0)

    def test_missing_benchmark_bars_are_reported_as_unknown(self):
        self.ledger.upsert_daily(date(2026, 9, 25), start_equity=30_000.0, end_equity=30_100.0)
        a = scoreboard.account_vs_benchmark(self.ledger, self.spy())  # SPY bars end on 9/24
        assert a is not None
        self.assertIsNone(a["benchmark_return"])
        self.assertIsNone(scoreboard.account_vs_benchmark(self.ledger, None)["benchmark_return"])  # type: ignore[index]
        board = {"account": a, "closed_trades": 0, "realized": 0.0, "by_strategy": [], "fills": {}}
        self.assertIn("n/a (no SPY bars", "\n".join(scoreboard.render(board)))

    def test_no_sessions_yet(self):
        self.assertIsNone(scoreboard.account_vs_benchmark(self.ledger, self.spy()))
        board = scoreboard.build(self.ledger, self.cache, "iex", self.spy(), [])
        self.assertEqual(scoreboard.headline(board), "scoreboard: no finished session yet")
        self.assertIn("No finished session yet.", scoreboard.render(board))

    def test_results_by_strategy_and_headline(self):
        self.ledger.upsert_daily(date(2026, 9, 22), start_equity=30_000.0, end_equity=30_030.0)
        bars = day_bars()
        sig, model = first_trade(bars)
        record(self.ledger, sig, entry=100.0, exit_price=101.0 if sig.side == "long" else 99.0, reason="target",
               cid="w")
        record(self.ledger, sig, entry=100.0, exit_price=99.5 if sig.side == "long" else 100.5, reason="stop",
               cid="l")
        board = scoreboard.build(self.ledger, self.cache, "iex", self.spy(), [SESSION])
        row = board["by_strategy"][0]
        self.assertEqual((row["strategy"], row["trades"], row["winners"]), (sig.strategy, 2, 1))
        self.assertAlmostEqual(row["total"], 5.0)
        self.assertAlmostEqual(row["per_trade_bps"], 2.5 / 30_000.0 * 1e4)
        self.assertEqual(scoreboard.headline(board),
                         "since 2026-09-22: account +0.10% (+$30.00), SPY +1.00%; 2 trades, realized +$5.00")
        json.dumps(board)  # everything in it can be written to disk


class NightlyTests(unittest.TestCase):
    def test_the_nightly_report_carries_the_scoreboard_and_survives_its_failure(self):
        from unittest import mock
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            clock = FakeClock(SESSION.close + timedelta(hours=1))
            broker = FakeBroker(clock)
            symbols = ("AAA", "SPY")
            sessions = [Session.from_calendar_row(r) for r in broker.calendar(DAY - timedelta(days=45), DAY)]
            minute = {s: [] for s in symbols}
            for i, sess in enumerate(sessions):
                for j, s in enumerate(symbols):
                    minute[s].extend(synthetic_day(sess, 100 + 5 * j, ("breakout_up", "chop")[(i + j) % 2],
                                                   seed=i * 7 + j))
            daily = {s: synthetic_daily(s, DAY, n=480, seed=j) for j, s in enumerate(symbols)}
            settings = Settings(state_dir=state, universe=symbols, intraday_research_days=30,
                                intraday_test_days=10, dashboard_port=0)
            ledger = Ledger(state / "t.sqlite3")
            try:
                ledger.upsert_daily(DAY, start_equity=30_000.0, end_equity=30_045.0)
                run_nightly(settings, FakeMarketData(clock, minute, daily), broker, ledger, SESSION)
                report = (state / "reports" / "latest.md").read_text(encoding="utf-8")
                self.assertIn("## Scoreboard", report)
                self.assertIn("The same money held in SPY", report)
                self.assertLess(report.index("## Scoreboard"), report.index("## What it studied"))
                self.assertTrue((learning_dir(state) / "scoreboard.json").is_file())
                self.assertIn("account +0.15% (+$45.00)", load_current(state)["scoreboard"])
                with mock.patch("trader.scoreboard.build", side_effect=RuntimeError("boom")):
                    run_nightly(settings, FakeMarketData(clock, minute, daily), broker, ledger, SESSION)
                report = (state / "reports" / "latest.md").read_text(encoding="utf-8")
                self.assertNotIn("## Scoreboard", report)
                self.assertIn("## What it studied", report)
                self.assertIsNone(load_current(state)["scoreboard"])
            finally:
                ledger.close()


if __name__ == "__main__":
    unittest.main()
