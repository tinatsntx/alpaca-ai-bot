import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace

from trader.coach import Coach, CoachError
from trader.config import ConfigError, Settings, load_settings
from trader.ledger import Ledger
from trader.strategies import INTRADAY
from trader.timeutil import Session


class FakeResponses:
    def __init__(self, payload: dict | None, status: str = "completed"):
        self.payload, self.status, self.calls = payload, status, []

    def create(self, **kwargs):
        self.calls.append(kwargs)
        text = json.dumps(self.payload) if self.payload is not None else ""
        return SimpleNamespace(status=self.status, output_text=text,
                               usage=SimpleNamespace(input_tokens=1200, output_tokens=5400))


def results():
    return {"orb": {"params": INTRADAY["orb"].defaults, "train": {"trades": 40, "exp_bps": -1.0},
                    "test": {"trades": 20, "exp_bps": -1.2}, "live_trades": 0, "live_exp_bps": 0.0,
                    "weight": 0.0, "status": "benched",
                    "grid": [{"params": INTRADAY["orb"].grid[0], "train_trades": 40, "train_exp_bps": -1.0,
                              "score": -2.1},
                             {"params": INTRADAY["orb"].grid[1], "train_trades": 3, "train_exp_bps": 4.0,
                              "score": -1e9}]}}


class CoachTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.ledger = Ledger(Path(self.tmp.name) / "t.sqlite3")
        self.addCleanup(self.ledger.close)
        self.session = Session.regular(date(2026, 9, 22))

    def coach(self, responses):
        return Coach("sk-test", "gpt-6.1-sol", "high", client=SimpleNamespace(responses=responses))

    def test_requests_gpt61_sol_at_high_effort_with_strict_json(self):
        fake = FakeResponses({"notes": "Breakouts are failing in chop.",
                              "proposals": [{"strategy": "orb", "why": "wider range",
                                             "settings": [{"name": "range_minutes", "value": "20"},
                                                          {"name": "target_r", "value": "2.5"}]}]})
        review = self.coach(fake).review(self.session, results(), self.ledger)
        call = fake.calls[0]
        self.assertEqual(call["model"], "gpt-6.1-sol")
        self.assertEqual(call["reasoning"], {"effort": "high"})
        self.assertGreaterEqual(call["max_output_tokens"], 32_000)
        self.assertTrue(call["text"]["format"]["strict"])
        self.assertIs(call["store"], False)
        self.assertEqual(call["tools"], [])
        assert review is not None
        self.assertEqual(review["proposals"][0]["settings"], {"range_minutes": "20", "target_r": "2.5"})
        self.assertEqual((review["model"], review["effort"], review["output_tokens"]), ("gpt-6.1-sol", "high", 5400))

    def test_prompt_shows_every_tested_setting_bounds_and_earlier_findings(self):
        fake = FakeResponses({"notes": "", "proposals": []})
        found = {"orb": [{"params": INTRADAY["orb"].defaults, "status": "retired", "added": "2026-09-20",
                          "paper_trades": 15, "paper_exp_bps": -0.8, "why": "x", "note": "lost"}]}
        rejected = {"orb": [{"params": INTRADAY["orb"].grid[2], "night": "2026-09-21", "reason": "worse"}]}
        self.coach(fake).review(self.session, results(), self.ledger,
                                memory={"ai_variants": found, "rejected": rejected})
        sent = json.loads(fake.calls[0]["input"])["strategies"]["orb"]
        self.assertEqual(sent["bounds"]["range_minutes"], {"min": 5, "max": 60, "whole_number": True})
        self.assertEqual(sent["bounds"]["stop_mode"], {"choices": ["mid", "range"]})
        tested = sent["settings_tested_tonight_on_older_sessions"]
        self.assertEqual([row["t_stat"] for row in tested], [-2.1, None])  # too few trades is unrated, not -1e9
        self.assertEqual(sent["settings_found_on_earlier_nights"][0]["status"], "retired")
        self.assertEqual(sent["rejected_recently"][0]["reason"], "worse")
        self.assertEqual(sent["status"], "benched")

    def test_prompt_carries_numbers_not_secrets(self):
        fake = FakeResponses({"notes": "", "proposals": []})
        self.coach(fake).review(self.session, results(), self.ledger)
        sent = fake.calls[0]["input"]
        for secret in ("sk-test", "ALPACA", "account"):
            self.assertNotIn(secret, sent)

    def test_the_owner_notice_reaches_the_prompt(self):
        fake = FakeResponses({"notes": "", "proposals": []})
        self.coach(fake).review(self.session, results(), self.ledger, memory={"notice": "Day trading is off."})
        self.assertEqual(json.loads(fake.calls[0]["input"])["owner_notice"], "Day trading is off.")
        fake = FakeResponses({"notes": "", "proposals": []})
        self.coach(fake).review(self.session, results(), self.ledger)
        self.assertNotIn("owner_notice", json.loads(fake.calls[0]["input"]))

    def test_incomplete_response_is_an_error_not_a_decision(self):
        fake = FakeResponses(None, status="incomplete")
        with self.assertRaises(CoachError):
            self.coach(fake).review(self.session, results(), self.ledger)

    def test_unknown_effort_is_rejected(self):
        with self.assertRaises(ValueError):
            Coach("sk-test", "gpt-6.1-sol", "extreme", client=object())

    def test_settings_default_to_gpt61_sol_high(self):
        env = {"ALPACA_API_KEY": "PK1", "ALPACA_SECRET_KEY": "x", "OPENAI_API_KEY": "sk-x"}
        s = load_settings(env_file=Path("/nonexistent"), environ=env)
        self.assertEqual((s.coach_model, s.coach_effort), ("gpt-6.1-sol", "high"))
        defaults = Settings(state_dir=Path(self.tmp.name))
        self.assertEqual((defaults.coach_model, defaults.coach_effort), (s.coach_model, s.coach_effort))
        with self.assertRaises(ConfigError):
            load_settings(env_file=Path("/nonexistent"), environ={**env, "TRADER_COACH_EFFORT": "turbo"})
        self.assertEqual(s.openai_api_key, "sk-x")
        no_key = load_settings(env_file=Path("/nonexistent"), environ={"ALPACA_API_KEY": "PK1", "ALPACA_SECRET_KEY": "x"})
        self.assertIsNone(Coach.from_settings(no_key))


if __name__ == "__main__":
    unittest.main()
