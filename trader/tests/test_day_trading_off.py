"""The owner turned day trading off (2026-10-19): no day trades, swing trading and the nightly study carry on."""

import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path

from trader import selftest
from trader.broker import FakeBroker
from trader.config import Settings, load_settings
from trader.data import FakeMarketData
from trader.learning import load_current, run_nightly
from trader.ledger import Ledger
from trader.sim import synthetic_daily, synthetic_day
from trader.strategies import INTRADAY
from trader.timeutil import FakeClock, Session

DAY = date(2026, 9, 22)


class SettingTests(unittest.TestCase):
    def test_off_unless_the_owner_turns_it_back_on(self):
        env = {"ALPACA_API_KEY": "PK1", "ALPACA_SECRET_KEY": "x"}
        self.assertFalse(load_settings(env_file=Path("/nonexistent"), environ=env).day_trading)
        self.assertFalse(Settings(state_dir=Path(".")).day_trading)
        on = load_settings(env_file=Path("/nonexistent"), environ={**env, "TRADER_DAY_TRADING": "on"})
        self.assertTrue(on.day_trading)


class EngineTests(unittest.TestCase):
    def test_a_full_day_places_no_day_trades(self):
        with tempfile.TemporaryDirectory() as tmp:
            on = selftest.build(Path(tmp) / "on", step_seconds=10.0)
            selftest.run_day(on)
            on_entries = [p for p in on.engine.ledger.positions_for_session(on.session.day) if p.style == "intraday"]
            self.assertTrue(on_entries)  # the same day does trade when day trading is on
            off = selftest.build(Path(tmp) / "off", step_seconds=10.0, day_trading=False)
            selftest.run_day(off)
            rows = off.engine.ledger.positions_for_session(off.session.day)
            self.assertEqual([p for p in rows if p.style == "intraday"], [])
            self.assertFalse([o for o in off.broker.submitted if "-vwr-" in str(o.get("client_order_id"))])
            self.assertTrue(off.engine.day and off.engine.day.swing_done)  # the 15:45 swing check still runs
            on.engine.ledger.close()
            off.engine.ledger.close()


class NightlyTests(unittest.TestCase):
    def test_intraday_strategies_are_studied_but_off_and_the_coach_is_told(self):
        class Coach:
            memory: dict | None = None

            def review(self, session, results, ledger, memory=None):
                Coach.memory = memory
                current = {k: str(v) for k, v in results["orb"]["params"].items()}
                return {"notes": "", "model": "gpt-6.1-sol", "effort": "high", "output_tokens": 10,
                        "proposals": [{"strategy": "orb", "settings": {**current, "range_minutes": "20"},
                                       "why": "try"}]}

        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            clock = FakeClock(Session.regular(DAY).close + timedelta(hours=1))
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
                run_nightly(settings, FakeMarketData(clock, minute, daily), broker, ledger, Session.regular(DAY),
                            coach=Coach())
            finally:
                ledger.close()
            strategies = load_current(state)["strategies"]
            for name in INTRADAY:
                self.assertEqual(strategies[name]["weight"], 0.0, name)
                self.assertIn("day trading is turned off by the owner", strategies[name]["note"])
                self.assertIn("recent backtest", strategies[name]["note"])  # the evidence is still reported
            report = (state / "reports" / "latest.md").read_text(encoding="utf-8")
            self.assertIn("not tried: day trading is turned off by the owner", report)
            self.assertIn("does not trade because day trading is turned off by the owner", report)
            assert Coach.memory is not None
            self.assertIn("Propose only swing settings", Coach.memory["notice"])


if __name__ == "__main__":
    unittest.main()
