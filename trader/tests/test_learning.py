import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path

from trader.broker import FakeBroker
from trader.config import Settings
from trader.data import FakeMarketData
from trader.learning import compute_weight, learning_dir, load_current, run_nightly
from trader.ledger import Ledger
from trader.sim import synthetic_daily, synthetic_day
from trader.timeutil import FakeClock, Session


class WeightTests(unittest.TestCase):
    def test_no_evidence_is_neutral(self):
        self.assertEqual(compute_weight({"trades": 0, "exp_bps": None}, 0, 0.0)[0], 1.0)

    def test_losing_with_evidence_is_benched(self):
        weight, _, status = compute_weight({"trades": 200, "exp_bps": -1.5}, 0, 0.0)
        self.assertEqual((weight, status), (0.0, "benched"))

    def test_small_samples_are_shrunk_not_benched(self):
        weight, _, status = compute_weight({"trades": 8, "exp_bps": -5.0}, 0, 0.0)
        self.assertGreater(weight, 0.0)
        self.assertNotEqual(status, "benched")

    def test_winners_are_favored_but_capped(self):
        weight, _, status = compute_weight({"trades": 300, "exp_bps": 5.0}, 0, 0.0)
        self.assertEqual((weight, status), (1.5, "favored"))

    def test_paper_results_count_double(self):
        base = compute_weight({"trades": 50, "exp_bps": 0.5}, 0, 0.0)[1]
        with_live = compute_weight({"trades": 50, "exp_bps": 0.5}, 25, -2.0)[1]
        self.assertLess(with_live, base)


class LoadCurrentTests(unittest.TestCase):
    def test_sanitizes_unknown_params_and_weights(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            learning_dir(state).mkdir()
            (learning_dir(state) / "current.json").write_text(json.dumps({
                "as_of": "2026-09-22",
                "strategies": {
                    "orb": {"params": {"range_minutes": 7}, "weight": 99},
                    "vwap_reversion": {"params": {"band_k": 2.5, "stop_atr": 1.5}, "weight": 0.4},
                    "made_up": {"params": {}, "weight": 1}}}))
            doc = load_current(state)
            self.assertEqual(doc["strategies"]["orb"]["params"]["range_minutes"], 15)
            self.assertEqual(doc["strategies"]["orb"]["weight"], 1.5)
            self.assertEqual(doc["strategies"]["vwap_reversion"]["params"], {"band_k": 2.5, "stop_atr": 1.5})
            self.assertNotIn("made_up", doc["strategies"])

    def test_missing_or_corrupt_file_means_defaults(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(load_current(Path(tmp))["strategies"], {})
            learning_dir(Path(tmp)).mkdir()
            (learning_dir(Path(tmp)) / "current.json").write_text("{not json")
            self.assertEqual(load_current(Path(tmp))["strategies"], {})


class NightlyTests(unittest.TestCase):
    def test_nightly_study_runs_offline_and_writes_settings_and_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            last = date(2026, 9, 22)
            clock = FakeClock(Session.regular(last).close + timedelta(hours=1))
            broker = FakeBroker(clock)
            symbols = ("AAA", "BBB", "CCC", "SPY")
            sessions = [Session.from_calendar_row(r) for r in broker.calendar(last - timedelta(days=45), last)]
            minute = {s: [] for s in symbols}
            for i, sess in enumerate(sessions):
                for j, s in enumerate(symbols):
                    pattern = ("breakout_up", "breakout_down", "chop")[(i + j) % 3]
                    minute[s].extend(synthetic_day(sess, 100 + 5 * j, pattern, seed=i * 7 + j))
            daily = {s: synthetic_daily(s, last, n=480, seed=j) for j, s in enumerate(symbols)}
            md = FakeMarketData(clock, minute, daily)
            settings = Settings(state_dir=state, universe=symbols, intraday_research_days=30, intraday_test_days=10,
                                swing_research_days=200, swing_test_days=60, dashboard_port=0)
            ledger = Ledger(state / "t.sqlite3")
            summary = run_nightly(settings, md, broker, ledger, Session.regular(last))
            ledger.close()
            current = load_current(state)
            self.assertEqual(current["as_of"], last.isoformat())
            self.assertEqual(set(current["strategies"]), {"orb", "vwap_pullback", "vwap_reversion", "late_momentum",
                                                          "swing_rsi2", "swing_breakout", "swing_recipe"})
            self.assertEqual(current["strategies"]["swing_recipe"]["weight"], 0.0)  # idle until a recipe passes
            self.assertEqual(current["lab"], {"tested": 0, "passed": 0})
            self.assertEqual(current["coach"], {"status": "not run", "proposals": 0, "adopted": 0, "notes": "",
                                                "outcomes": []})
            self.assertEqual(current["ai_settings"], {"trial": 0, "proven": 0, "retired": 0})
            self.assertEqual(current["research"]["symbols"], 4)
            self.assertGreater(current["research"]["variants_tested"], 6)
            self.assertTrue(current["generated_at"].endswith("Z"))
            report = (state / "reports" / "latest.md").read_text(encoding="utf-8")
            self.assertIn("## What it studied", report)
            self.assertIn("weights", summary["headline"])
            # a second night reuses the cache instead of downloading everything again
            calls = md.calls
            ledger = Ledger(state / "t.sqlite3")
            run_nightly(settings, md, broker, ledger, Session.regular(last))
            ledger.close()
            self.assertEqual(md.calls, calls)

    def test_coach_proposals_are_checked_by_the_backtest(self):
        class FakeCoach:
            def review(self, session, results, ledger, memory=None):
                current = {k: str(v) for k, v in results["orb"]["params"].items()}
                new = {**current, "range_minutes": "20", "target_r": "2.25"}  # not in the declared grid
                return {"notes": "test notes", "model": "gpt-6-sol", "effort": "high", "output_tokens": 1234,
                        "proposals": [{"strategy": "orb", "settings": current, "why": "keep"},
                                      {"strategy": "orb", "settings": new, "why": "try"},
                                      {"strategy": "orb", "settings": {**current, "range_minutes": "999"},
                                       "why": "bad"}]}

        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            last = date(2026, 9, 22)
            clock = FakeClock(Session.regular(last).close + timedelta(hours=1))
            broker = FakeBroker(clock)
            symbols = ("AAA", "SPY")
            sessions = [Session.from_calendar_row(r) for r in broker.calendar(last - timedelta(days=45), last)]
            minute = {s: [] for s in symbols}
            for i, sess in enumerate(sessions):
                for j, s in enumerate(symbols):
                    minute[s].extend(synthetic_day(sess, 100 + 5 * j, ("breakout_up", "chop")[(i + j) % 2],
                                                   seed=i * 7 + j))
            daily = {s: synthetic_daily(s, last, n=480, seed=j) for j, s in enumerate(symbols)}
            settings = Settings(state_dir=state, universe=symbols, intraday_research_days=30,
                                intraday_test_days=10, dashboard_port=0, day_trading=True)
            ledger = Ledger(state / "t.sqlite3")
            run_nightly(settings, FakeMarketData(clock, minute, daily), broker, ledger, Session.regular(last),
                        coach=FakeCoach())
            ledger.close()
            report = (state / "reports" / "latest.md").read_text(encoding="utf-8")
            self.assertIn("gpt-6-sol, reasoning high, 1,234 output tokens", report)
            self.assertIn("test notes", report)
            self.assertIn("agrees with the current setting", report)
            self.assertIn("invalid: missing a setting or outside the allowed bounds", report)
            coach = load_current(state)["coach"]
            self.assertEqual((coach["status"], coach["proposals"]),
                             ("ok (gpt-6-sol, reasoning high, 1,234 output tokens)", 3))
            self.assertTrue("adopted for a half-size paper trial" in report or "rejected by the backtest" in report)


if __name__ == "__main__":
    unittest.main()
