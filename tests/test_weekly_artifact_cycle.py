from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from alpaca_bot.evaluation_runner import load_latest_evaluation
from tests.test_automated_research import (
    _prepare_weekly_plan,
    _weekly_success_payload,
)


UTC = timezone.utc


class WeeklyArtifactCycleTests(unittest.TestCase):
    def test_publish_independently_reverify_and_reuse_same_input_cache(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = root / "state"
            fixtures = state / "research" / "fixtures"
            fixtures.mkdir(parents=True)
            coordinator, plan, _, _ = _prepare_weekly_plan(state, fixtures)
            payload = _weekly_success_payload(state, plan)
            weekly_at = datetime(2026, 7, 5, 12, tzinfo=UTC)

            first = coordinator.verify_outcome(
                plan,
                return_code=0,
                payload=payload,
                scheduled_for_utc=weekly_at,
            )
            independently_loaded = load_latest_evaluation(state)
            pointer_before = independently_loaded.latest_pointer_path.read_bytes()
            artifact_before = independently_loaded.artifact_path.read_bytes()
            artifact_files_before = tuple(
                sorted(
                    independently_loaded.artifact_path.parent.glob(
                        "evaluation-bundle-*.json"
                    )
                )
            )

            with patch(
                "alpaca_bot.evaluation_runner.build_evaluation_bundle",
                side_effect=AssertionError("same-input cache was not reused"),
            ):
                second = coordinator.verify_outcome(
                    plan,
                    return_code=0,
                    payload=payload,
                    scheduled_for_utc=weekly_at,
                )
            independently_reloaded = load_latest_evaluation(state)
            pointer_after = independently_reloaded.latest_pointer_path.read_bytes()
            artifact_after = independently_reloaded.artifact_path.read_bytes()
            artifact_files_after = tuple(
                sorted(
                    independently_reloaded.artifact_path.parent.glob(
                        "evaluation-bundle-*.json"
                    )
                )
            )

        self.assertEqual(first, second)
        self.assertEqual(
            first.evaluation_artifact_sha256,
            independently_loaded.artifact_sha256,
        )
        self.assertEqual(
            first.evaluation_bundle_sha256,
            independently_loaded.bundle_sha256,
        )
        self.assertEqual(
            independently_loaded.artifact_sha256,
            independently_reloaded.artifact_sha256,
        )
        self.assertEqual(
            pointer_before,
            pointer_after,
        )
        self.assertEqual(
            artifact_before,
            artifact_after,
        )
        self.assertEqual(
            artifact_files_before,
            artifact_files_after,
        )
        self.assertEqual("FAIL_TO_ADVANCE", independently_reloaded.gate_result)


if __name__ == "__main__":
    unittest.main()
