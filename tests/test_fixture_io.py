from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from alpaca_bot.fixture_io import load_replay_fixture
from alpaca_bot.replay import ReplayError


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests" / "fixtures" / "replay_session.json"


class FixtureLoaderTests(unittest.TestCase):
    def test_checked_in_fixture_replays_deterministically(self) -> None:
        first = load_replay_fixture(FIXTURE)
        first_result = first.engine.run(first.events, context=first.context, seed=first.seed)
        second = load_replay_fixture(FIXTURE)
        second_result = second.engine.run(second.events, context=second.context, seed=second.seed)
        self.assertEqual(first_result.result_hash, second_result.result_hash)
        self.assertEqual(1, len(first_result.candidates))
        self.assertEqual(1, len(first_result.risk_decisions))
        self.assertTrue(first_result.risk_decisions[0].approved)
        self.assertEqual("CONTEXT_GATED_ORB_FROZEN_V1", first.context.model_id)
        self.assertEqual(1, len(first_result.intents))
        self.assertEqual(1, len(first_result.executions))

    def test_unknown_fixture_key_is_rejected(self) -> None:
        document = json.loads(FIXTURE.read_text(encoding="utf-8"))
        document["surprise"] = True
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bad.json"
            path.write_text(json.dumps(document), encoding="utf-8")
            with self.assertRaises(ReplayError):
                load_replay_fixture(path)

    def test_delayed_feed_is_rejected(self) -> None:
        document = json.loads(FIXTURE.read_text(encoding="utf-8"))
        document["feed"] = "delayed_sip"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bad.json"
            path.write_text(json.dumps(document), encoding="utf-8")
            with self.assertRaises(Exception):
                load_replay_fixture(path)

    def test_fixture_symbol_is_bound_into_offline_risk_authority(self) -> None:
        document = json.loads(FIXTURE.read_text(encoding="utf-8").replace("SPY", "QQQ"))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "qqq.json"
            path.write_text(json.dumps(document), encoding="utf-8")
            loaded = load_replay_fixture(path)
            result = loaded.engine.run(loaded.events, context=loaded.context, seed=loaded.seed)
        self.assertEqual("QQQ", loaded.engine.risk_snapshot.allowlisted_symbol)
        self.assertEqual(1, len(result.risk_decisions))
        self.assertNotIn("symbol_not_allowed", result.risk_decisions[0].reason_codes)


if __name__ == "__main__":
    unittest.main()
