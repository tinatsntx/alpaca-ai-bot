import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace

from trader.coach import Coach, CoachError
from trader.config import ConfigError, load_settings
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
                    "weight": 0.0}}


class CoachTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.ledger = Ledger(Path(self.tmp.name) / "t.sqlite3")
        self.addCleanup(self.ledger.close)
        self.session = Session.regular(date(2026, 9, 22))

    def coach(self, responses):
        return Coach("sk-test", "gpt-6-luna", "max", client=SimpleNamespace(responses=responses))

    def test_requests_gpt6_luna_at_max_effort_with_strict_json(self):
        fake = FakeResponses({"notes": "Breakouts are failing in chop.",
                              "proposals": [{"strategy": "orb", "grid_index": 3, "why": "wider range"}]})
        review = self.coach(fake).review(self.session, results(), self.ledger)
        call = fake.calls[0]
        self.assertEqual(call["model"], "gpt-6-luna")
        self.assertEqual(call["reasoning"], {"effort": "max"})
        self.assertGreaterEqual(call["max_output_tokens"], 32_000)
        self.assertTrue(call["text"]["format"]["strict"])
        self.assertIs(call["store"], False)
        self.assertEqual(call["tools"], [])
        assert review is not None
        self.assertEqual(review["proposals"][0]["grid_index"], 3)
        self.assertEqual((review["model"], review["effort"], review["output_tokens"]), ("gpt-6-luna", "max", 5400))

    def test_prompt_carries_numbers_not_secrets(self):
        fake = FakeResponses({"notes": "", "proposals": []})
        self.coach(fake).review(self.session, results(), self.ledger)
        sent = fake.calls[0]["input"]
        for secret in ("sk-test", "ALPACA", "account"):
            self.assertNotIn(secret, sent)

    def test_incomplete_response_is_an_error_not_a_decision(self):
        fake = FakeResponses(None, status="incomplete")
        with self.assertRaises(CoachError):
            self.coach(fake).review(self.session, results(), self.ledger)

    def test_unknown_effort_is_rejected(self):
        with self.assertRaises(ValueError):
            Coach("sk-test", "gpt-6-luna", "extreme", client=object())

    def test_settings_default_to_gpt6_luna_max(self):
        env = {"ALPACA_API_KEY": "PK1", "ALPACA_SECRET_KEY": "x", "OPENAI_API_KEY": "sk-x"}
        s = load_settings(env_file=Path("/nonexistent"), environ=env)
        self.assertEqual((s.coach_model, s.coach_effort), ("gpt-6-luna", "max"))
        with self.assertRaises(ConfigError):
            load_settings(env_file=Path("/nonexistent"), environ={**env, "TRADER_COACH_EFFORT": "turbo"})
        self.assertEqual(s.openai_api_key, "sk-x")
        no_key = load_settings(env_file=Path("/nonexistent"), environ={"ALPACA_API_KEY": "PK1", "ALPACA_SECRET_KEY": "x"})
        self.assertIsNone(Coach.from_settings(no_key))


if __name__ == "__main__":
    unittest.main()
