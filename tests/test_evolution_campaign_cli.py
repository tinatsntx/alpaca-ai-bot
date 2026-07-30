from __future__ import annotations

from contextlib import redirect_stdout
from datetime import UTC, datetime
import io
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
from typing import cast
import unittest
from unittest.mock import patch

from alpaca_bot.evolution.cli import main, run_demo
from alpaca_bot.evolution.demo_data import build_demo_episodes


class EvolutionCampaignCliTests(unittest.TestCase):
    def test_same_bot_module_runs_arena_and_persists_immutable_campaign(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = io.StringIO()
            with redirect_stdout(output):
                exit_code = main(
                    [
                        "demo",
                        "--archive",
                        directory,
                        "--population",
                        "5",
                        "--survivors",
                        "2",
                        "--generations",
                        "2",
                        "--worlds",
                        "3",
                        "--workers",
                        "2",
                        "--seed",
                        "456",
                    ]
                )
            payload = json.loads(output.getvalue())
            self.assertEqual(0, exit_code)
            self.assertEqual("GENERATION_COMPLETED", payload["status"])
            self.assertEqual("CAMPAIGN_COMPLETED", payload["campaign_status"])
            self.assertEqual(2, payload["generation"])
            self.assertEqual(30, payload["total_season_evaluations"])
            self.assertEqual("SYNTHETIC", payload["source_mode"])
            self.assertEqual(
                "SYNTHETIC_MECHANICS_ONLY_NO_EDGE_CLAIM",
                payload["evidence_classification"],
            )
            self.assertEqual(
                "SIMULATION_MECHANICS_ONLY_NO_EDGE_CLAIM",
                payload["arena_evidence_classification"],
            )
            self.assertFalse(payload["holdout_access"])
            self.assertFalse(payload["holdout_bars_exposed"])
            self.assertFalse(payload["automatic_promotion"])
            self.assertEqual("SHADOW_ONLY", payload["adaptive_authority"])
            self.assertEqual(0, payload["orders_submitted"])
            self.assertEqual(
                payload["champion_total_gross_pnl_cents"]
                - payload["champion_total_trading_cost_cents"],
                payload[
                    "champion_total_after_cost_pretax_net_pnl_cents"
                ],
            )
            campaign_path = Path(payload["campaign_archive"])
            self.assertTrue(campaign_path.is_file())
            campaign = json.loads(campaign_path.read_text(encoding="utf-8"))
            self.assertEqual(payload["campaign_sha256"], campaign["campaign_sha256"])
            self.assertFalse(campaign["holdout_access"])
            self.assertEqual(2, len(campaign["generations"]))
            self.assertTrue(
                (
                    Path(directory)
                    / "generations"
                    / "generation-0002.json"
                ).is_file()
            )

    def test_historical_mode_requires_explicit_timezone_aware_as_of(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = io.StringIO()
            with redirect_stdout(output):
                exit_code = main(
                    [
                        "demo",
                        "--archive",
                        directory,
                        "--fixture-root",
                        directory,
                    ]
                )
            payload = json.loads(output.getvalue())
            self.assertEqual(2, exit_code)
            self.assertEqual("FAILED_SAFE", payload["status"])
            self.assertIn("explicit --as-of", payload["message"])

            output = io.StringIO()
            with redirect_stdout(output):
                exit_code = main(
                    [
                        "demo",
                        "--archive",
                        directory,
                        "--fixture-root",
                        directory,
                        "--as-of",
                        "2026-07-30T12:00:00",
                    ]
                )
            payload = json.loads(output.getvalue())
            self.assertEqual(2, exit_code)
            self.assertIn("timezone offset", payload["message"])

    def test_historical_summary_exposes_only_sealed_holdout_commitment(self) -> None:
        episodes = tuple(
            item
            for item in build_demo_episodes()
            if item.split in {"train", "validation"}
        )
        historical = SimpleNamespace(
            episodes=episodes,
            metadata=SimpleNamespace(
                dataset_manifest_sha256="1" * 64,
                inventory_sha256="2" * 64,
            ),
            sealed_holdout=SimpleNamespace(
                commitment_sha256="3" * 64,
                state="SEALED_UNTIL_EXPERIMENT_CLOSE",
            ),
        )
        with tempfile.TemporaryDirectory() as directory, patch(
            "alpaca_bot.evolution.cli.load_verified_historical_episodes",
            return_value=historical,
        ):
            payload = run_demo(
                archive_root=Path(directory),
                population_size=3,
                survivor_count=1,
                generation_count=1,
                world_count=1,
                fixture_root=Path(directory),
                as_of_utc=datetime(2026, 7, 30, tzinfo=UTC),
            )
            self.assertEqual(
                "VERIFIED_HISTORICAL_IEX_RECONSTRUCTION",
                payload["source_mode"],
            )
            self.assertEqual("3" * 64, payload["sealed_holdout_commitment_sha256"])
            self.assertFalse(payload["holdout_access"])
            self.assertFalse(payload["holdout_bars_exposed"])
            archived = Path(cast(str, payload["campaign_archive"])).read_text(
                encoding="utf-8"
            )
            self.assertNotIn("holdout-reversal", archived)
            self.assertNotIn("holdout-trend", archived)
            self.assertNotIn('"split":"holdout"', archived)

    def test_campaign_retry_is_immutable_and_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            arguments = {
                "archive_root": Path(directory),
                "population_size": 4,
                "survivor_count": 2,
                "generation_count": 2,
                "world_count": 2,
                "workers": 3,
                "seed": 991,
            }
            first = run_demo(**arguments)
            second = run_demo(**arguments)
            self.assertEqual(first["campaign_sha256"], second["campaign_sha256"])
            self.assertEqual(first["campaign_archive"], second["campaign_archive"])
            self.assertEqual(
                first["completed_generations"],
                second["completed_generations"],
            )


if __name__ == "__main__":
    unittest.main()
