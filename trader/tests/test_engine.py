import json
import tempfile
import unittest
from pathlib import Path

from trader import selftest
from trader.learning import learning_dir, load_current
from trader.timeutil import NY


class EngineRehearsalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)  # runs last, after the ledger is closed
        self.state = Path(self.tmp.name)

    def run_day(self, **kwargs):
        r = selftest.build(self.state, step_seconds=10.0, **kwargs)
        selftest.run_day(r)
        self.addCleanup(r.engine.ledger.close)
        return r

    def test_full_day_trades_protects_and_ends_flat(self):
        r = self.run_day()
        rows = r.engine.ledger.positions_for_session(r.session.day)
        closed = [p for p in rows if p.status == "closed" and p.qty > 0]
        self.assertGreaterEqual(len(closed), 2)
        self.assertEqual(r.engine.ledger.active_positions(), [])
        self.assertEqual(r.broker.positions(), [])
        cids = [o["client_order_id"] for o in r.broker.submitted]
        self.assertTrue(all(c.startswith("t5-") for c in cids))
        entries = [o for o in r.broker.submitted if o["client_order_id"].endswith("-e")]
        for e in entries:
            prefix = e["client_order_id"][:-1]
            self.assertTrue(any(o["client_order_id"].startswith(prefix + "p") for o in r.broker.submitted),
                            "every filled entry gets a protective order")
        status = json.loads((self.state / "status.json").read_text())
        self.assertEqual(status["mode"], "PAPER")
        self.assertEqual(status["phase"], "after close")

    def test_status_reports_the_latest_nightly_study(self):
        r = self.run_day()
        status = json.loads((self.state / "status.json").read_text())
        self.assertIsNone(status["nightly"])  # the rehearsal skips the study itself
        self.assertIsNotNone(r.engine.latest_study)  # but the engine re-read the settings after it
        learning_dir(self.state).mkdir(parents=True, exist_ok=True)
        (learning_dir(self.state) / "current.json").write_text(json.dumps({
            "as_of": "2026-09-23", "generated_at": "2026-09-23T20:20:51Z",
            "strategies": {"orb": {"params": {}, "weight": 0.0, "note": ""}},
            "research": {"intraday_sessions": 120, "symbols": 30, "seconds": 49.6, "variants_tested": 55,
                         "cache": {"errors": ["x"]}},
            "coach": {"status": "ok (gpt-6-sol, reasoning high, 10 output tokens)", "proposals": 1}}))
        r.engine.latest_study = load_current(self.state)
        nightly = r.engine.status(r.clock.now())["nightly"]
        self.assertEqual((nightly["as_of"], nightly["sessions"], nightly["seconds"]), ("2026-09-23", 120, 49.6))
        self.assertEqual((nightly["weights"], nightly["variants"]), ({"orb": 0.0}, 55))
        self.assertEqual(nightly["coach"]["proposals"], 1)
        self.assertNotIn("cache", json.dumps(nightly))

    def test_intraday_positions_are_flat_before_the_close(self):
        r = self.run_day()
        close = r.session.close.isoformat()
        for p in r.engine.ledger.positions_for_session(r.session.day):
            if p.style == "intraday" and p.closed_at:
                self.assertLess(p.closed_at.replace("Z", "+00:00"), close)

    def test_pause_file_blocks_new_entries(self):
        (self.state / "PAUSE").write_text("paused")
        r = self.run_day()
        self.assertEqual([o for o in r.broker.submitted if o["client_order_id"].endswith("-e")], [])
        signals = r.engine.ledger.signals_for_session(r.session.day)
        self.assertTrue(signals and all("PAUSE" in s["reason"] for s in signals))

    def test_benched_strategy_does_not_trade(self):
        learning_dir(self.state).mkdir(parents=True)
        (learning_dir(self.state) / "current.json").write_text(json.dumps({
            "as_of": "2026-09-22", "strategies": {"orb": {"params": {"range_minutes": 15, "target_r": 2.0,
                                                                        "stop_mode": "mid", "vol_mult": 1.2},
                                                             "weight": 0.0}}}))
        r = self.run_day()
        self.assertFalse(any("-orb-" in o["client_order_id"] for o in r.broker.submitted))

    def test_daily_loss_stop_halts_new_entries(self):
        r = selftest.build(self.state, step_seconds=10.0)
        self.addCleanup(r.engine.ledger.close)
        r.broker.start_day = lambda: None
        r.broker.last_equity = 31_000.0  # equity 30,000 is -3.2% versus the prior close
        selftest.run_day(r)
        assert r.engine.day is not None
        self.assertTrue(r.engine.day.halted)
        self.assertEqual([o for o in r.broker.submitted if o["client_order_id"].endswith("-e")], [])

    def test_errors_in_one_step_do_not_stop_the_day(self):
        r = selftest.build(self.state, step_seconds=10.0)
        self.addCleanup(r.engine.ledger.close)
        original = r.engine.md.minute_bars
        calls = {"n": 0}

        def flaky(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] % 3 == 0:
                from trader.alpaca_rest import AlpacaError
                raise AlpacaError("temporary data outage", transient=True)
            return original(*args, **kwargs)

        r.engine.md.minute_bars = flaky
        selftest.run_day(r)
        closed = [p for p in r.engine.ledger.positions_for_session(r.session.day) if p.status == "closed"]
        self.assertTrue(closed)
        self.assertTrue(any("temporary data outage" in e for _, e in r.engine.errors))

    def test_old_errors_age_out_of_status(self):
        r = selftest.build(self.state)
        self.addCleanup(r.engine.ledger.close)
        tick_start = r.clock.now()
        r.clock.sleep(3)
        r.engine._error("bars: network ReadTimeout")  # raised a few seconds after the tick started
        self.assertEqual(len(r.engine.status(tick_start)["recent_errors"]), 1)
        self.assertIn("bars: network ReadTimeout", r.engine.status(r.clock.now())["recent_errors"][0])
        r.clock.sleep(24 * 3600 + 1)
        self.assertEqual(r.engine.status(r.clock.now())["recent_errors"], [])
        r.engine._error("quotes: newer failure")
        recent = r.engine.status(r.clock.now())["recent_errors"]
        self.assertEqual(len(recent), 1)
        self.assertIn("quotes: newer failure", recent[0])
        self.assertTrue(recent[0].startswith(r.clock.now().astimezone(NY).strftime("%m-%d %H:%M:%S ")))


if __name__ == "__main__":
    unittest.main()
