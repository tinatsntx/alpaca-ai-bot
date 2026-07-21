from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from alpaca_bot.run_manifest import ManifestError, RunManifest, full_sha256


class RunManifestTests(unittest.TestCase):
    def _manifest(self, **changes) -> RunManifest:
        start = datetime(2026, 7, 20, 14, 0, tzinfo=timezone.utc)
        values = {
            "run_id": "run_fixture_001",
            "run_label": "historical_replay",
            "started_at_utc": start,
            "deadline_at_utc": start + timedelta(minutes=5),
            "code_hash": "code-v4",
            "config_hash": "config-v4",
            "risk_policy_hash": "risk-v4",
            "strategy_id": "orb",
            "strategy_version": "4.0",
            "feature_version": "4.0",
            "model_id": "NO_TRADE",
            "model_hash": "NO_TRADE",
            "feed": "iex",
            "cost_model_version": "base-v1",
            "sentiment_version": "shadow-v1",
            "prompt_hash": "no-provider",
            "scheduler_version": "4.0",
            "random_seed": 7,
            "assumptions": {"regular_hours": True},
        }
        values.update(changes)
        return RunManifest(**values)

    def test_hashes_are_canonical_full_sha256(self) -> None:
        manifest = self._manifest()
        self.assertEqual(64, len(manifest.config_hash))
        self.assertEqual(full_sha256("config-v4"), manifest.config_hash)
        self.assertEqual(64, len(manifest.manifest_sha256))

    def test_only_seven_run_labels_are_allowed(self) -> None:
        with self.assertRaises(ManifestError):
            self._manifest(run_label="paper")

    def test_sensitive_assumption_key_is_rejected(self) -> None:
        with self.assertRaises(ManifestError):
            self._manifest(assumptions={"api_key": "value"})

    def test_atomic_round_trip_is_deterministic(self) -> None:
        manifest = self._manifest()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "run.json"
            manifest.write_atomic(path)
            first = path.read_bytes()
            manifest.write_atomic(path)
            self.assertEqual(first, path.read_bytes())
            decoded = json.loads(first)
            self.assertEqual(manifest.manifest_sha256, decoded["manifest_sha256"])


if __name__ == "__main__":
    unittest.main()
