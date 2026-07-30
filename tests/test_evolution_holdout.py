from __future__ import annotations

import ast
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot.evolution import real_data
from alpaca_bot.evolution.campaign import (
    CampaignConfig,
    run_market_evolution_campaign,
)
from alpaca_bot.evolution.costs import TradingCostSchedule
from alpaca_bot.evolution.domain import StrategyGenome, canonical_json, content_sha256
from alpaca_bot.evolution.holdout import (
    ExperimentCloseReceipt,
    HoldoutFinalizationError,
    create_experiment_close_receipt,
    finalize_champion_holdout,
    write_experiment_close_receipt,
)
from alpaca_bot.evolution.real_data import load_verified_historical_episodes
from alpaca_bot.evolution.worlds import WorldGenerationConfig
from tests.test_evolution_real_data import _capture_session


AS_OF = datetime(2026, 7, 20, tzinfo=UTC)


def _changed_receipt(
    receipt: ExperimentCloseReceipt,
    **changes: str,
) -> ExperimentCloseReceipt:
    material = receipt.payload_without_identity()
    material.update(changes)
    digest = content_sha256(material)
    return ExperimentCloseReceipt(
        receipt_id=f"experiment-close-{digest[:20]}",
        dataset_manifest_sha256=str(
            material["dataset_manifest_sha256"]
        ),
        sealed_holdout_commitment_sha256=str(
            material["sealed_holdout_commitment_sha256"]
        ),
        inventory_sha256=str(material["inventory_sha256"]),
        split_policy_version=str(material["split_policy_version"]),
        frozen_campaign_sha256=str(material["frozen_campaign_sha256"]),
        frozen_campaign_source_episode_set_sha256=str(
            material["frozen_campaign_source_episode_set_sha256"]
        ),
        frozen_champion_genome_id=str(
            material["frozen_champion_genome_id"]
        ),
        frozen_champion_sha256=str(material["frozen_champion_sha256"]),
        receipt_sha256=digest,
    )


class ChampionHoldoutTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        cls.fixture_root = Path(cls.temporary.name) / "fixtures"
        cls.fixture_root.mkdir()
        for day in range(1, 11):
            for symbol in ("DIA", "IWM", "QQQ", "SPY"):
                _capture_session(
                    cls.fixture_root,
                    date(2026, 7, day),
                    symbol,
                )
        cls.dataset = load_verified_historical_episodes(
            cls.fixture_root,
            as_of_utc=AS_OF,
        )
        cls.campaign = run_market_evolution_campaign(
            (StrategyGenome(),),
            cls.dataset.episodes,
            config=CampaignConfig(
                generations=1,
                population_size=3,
                survivor_count=1,
                world_count=2,
                seed=101,
                workers=2,
            ),
            world_config=WorldGenerationConfig(
                as_of_utc=AS_OF,
                seed=202,
                world_count=2,
            ),
        )
        champion_id = (
            cls.campaign.generations[-1].arena.champion_genome_id
        )
        cls.champion = next(
            item
            for item in cls.campaign.generations[-1].population
            if item.genome_id == champion_id
        )
        cls.receipt = create_experiment_close_receipt(
            cls.dataset,
            cls.campaign,
            cls.champion,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def test_normal_population_load_never_constructs_holdout_episode(self) -> None:
        original = real_data._episode_from_fixture
        accessed: list[tuple[date, str]] = []

        def proxy(verified, *, split):
            accessed.append((verified.session_date, split))
            return original(verified, split=split)

        with patch.object(real_data, "_episode_from_fixture", side_effect=proxy):
            loaded = load_verified_historical_episodes(
                self.fixture_root,
                as_of_utc=AS_OF,
            )

        self.assertTrue(accessed)
        self.assertNotIn((date(2026, 7, 10), "holdout"), accessed)
        self.assertTrue(all(split in {"train", "validation"} for _, split in accessed))
        self.assertFalse(
            any(episode.split == "holdout" for episode in loaded.episodes)
        )
        self.assertFalse(
            any(source.sealed for source in loaded.metadata.sources)
        )
        self.assertFalse(hasattr(loaded.sealed_holdout, "bars"))

    def test_valid_post_close_evaluation_is_champion_only_and_fully_costed(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt_path = root / "close-receipt.json"
            output_path = root / "final-holdout.json"
            self.assertEqual(
                receipt_path.resolve(),
                write_experiment_close_receipt(
                    receipt_path,
                    self.receipt,
                ),
            )
            result = finalize_champion_holdout(
                self.fixture_root,
                dataset=self.dataset,
                campaign=self.campaign,
                champion=self.champion,
                receipt=self.receipt,
                cost_schedule=TradingCostSchedule(
                    version="FINAL_HOLDOUT_TEST_V1",
                    commission_bps_per_side=3,
                    spread_slippage_bps_per_side=7,
                    operating_cost_allocation_cents_per_round_trip=19,
                ),
                output_path=output_path,
            )

            self.assertTrue(output_path.is_file())
            self.assertEqual(
                self.champion.genome_id,
                result.frozen_champion_genome_id,
            )
            self.assertEqual(4, result.holdout_episode_count)
            self.assertEqual("holdout", result.metrics.split)
            self.assertEqual(
                result.metrics.gross_pnl_cents
                - result.metrics.total_trading_cost_cents,
                result.metrics.net_pnl_cents,
            )
            self.assertEqual(
                "HISTORICAL_RECONSTRUCTION_ONLY_NO_EDGE_CLAIM",
                result.evidence_classification,
            )
            self.assertEqual(
                "FINAL_DIAGNOSTIC_ONLY",
                result.diagnostic_authority,
            )
            self.assertEqual("NONE", result.adaptive_authority)
            self.assertFalse(result.automatic_promotion)
            self.assertEqual(0, result.broker_clients_constructed)
            self.assertEqual(0, result.orders_submitted)
            top_level = result.to_payload()
            self.assertFalse(
                {
                    "survivors",
                    "parents",
                    "mutations",
                    "promotion",
                }
                & set(top_level)
            )
            self.assertNotIn("after_tax", canonical_json(top_level))

    def test_receipt_rejects_different_dataset_campaign_commitment_or_champion(
        self,
    ) -> None:
        mismatches = (
            {"dataset_manifest_sha256": "1" * 64},
            {"frozen_campaign_sha256": "2" * 64},
            {"sealed_holdout_commitment_sha256": "3" * 64},
        )
        for index, changes in enumerate(mismatches):
            with self.subTest(changes=changes), tempfile.TemporaryDirectory() as temporary:
                with self.assertRaisesRegex(
                    HoldoutFinalizationError,
                    "receipt differs",
                ):
                    finalize_champion_holdout(
                        self.fixture_root,
                        dataset=self.dataset,
                        campaign=self.campaign,
                        champion=self.champion,
                        receipt=_changed_receipt(self.receipt, **changes),
                        cost_schedule=TradingCostSchedule(),
                        output_path=Path(temporary) / f"mismatch-{index}.json",
                    )

        with tempfile.TemporaryDirectory() as temporary:
            with self.assertRaisesRegex(
                HoldoutFinalizationError,
                "champion",
            ):
                finalize_champion_holdout(
                    self.fixture_root,
                    dataset=self.dataset,
                    campaign=self.campaign,
                    champion=StrategyGenome(opening_range_bars=2),
                    receipt=self.receipt,
                    cost_schedule=TradingCostSchedule(),
                    output_path=Path(temporary) / "wrong-champion.json",
                )

    def test_tampering_and_repeated_conflicting_writes_reject(self) -> None:
        with self.assertRaisesRegex(HoldoutFinalizationError, "content hash"):
            replace(self.receipt, frozen_campaign_sha256="4" * 64)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt_path = root / "receipt.json"
            write_experiment_close_receipt(receipt_path, self.receipt)
            write_experiment_close_receipt(receipt_path, self.receipt)
            with self.assertRaisesRegex(
                HoldoutFinalizationError,
                "conflicting",
            ):
                write_experiment_close_receipt(
                    receipt_path,
                    _changed_receipt(
                        self.receipt,
                        frozen_campaign_sha256="5" * 64,
                    ),
                )

            output_path = root / "final.json"
            finalize_champion_holdout(
                self.fixture_root,
                dataset=self.dataset,
                campaign=self.campaign,
                champion=self.champion,
                receipt=self.receipt,
                cost_schedule=TradingCostSchedule(),
                output_path=output_path,
            )
            with self.assertRaisesRegex(
                HoldoutFinalizationError,
                "repeated evaluation",
            ):
                finalize_champion_holdout(
                    self.fixture_root,
                    dataset=self.dataset,
                    campaign=self.campaign,
                    champion=self.champion,
                    receipt=self.receipt,
                    cost_schedule=TradingCostSchedule(),
                    output_path=output_path,
                )

    def test_missing_current_inventory_rejects_before_unlock(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            copied = root / "fixtures"
            shutil.copytree(self.fixture_root, copied)
            first_fixture = next(copied.glob("*.replay.json"))
            first_fixture.unlink()
            with self.assertRaisesRegex(
                HoldoutFinalizationError,
                "inventory verification failed",
            ):
                finalize_champion_holdout(
                    copied,
                    dataset=self.dataset,
                    campaign=self.campaign,
                    champion=self.champion,
                    receipt=self.receipt,
                    cost_schedule=TradingCostSchedule(),
                    output_path=root / "missing.json",
                )

    def test_holdout_module_has_no_external_or_adaptive_authority(self) -> None:
        source_path = (
            Path(__file__).resolve().parents[1]
            / "alpaca_bot"
            / "evolution"
            / "holdout.py"
        )
        source = source_path.read_text(encoding="utf-8")
        tree = ast.parse(source)
        forbidden_imports = {
            "alpaca",
            "http",
            "httpx",
            "os",
            "requests",
            "socket",
            "subprocess",
            "urllib",
        }
        imported_roots: set[str] = set()
        called_names: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported_roots.update(
                    alias.name.split(".", 1)[0] for alias in node.names
                )
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported_roots.add(node.module.split(".", 1)[0])
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    called_names.add(node.func.id)
                elif isinstance(node.func, ast.Attribute):
                    called_names.add(node.func.attr)
        self.assertFalse(forbidden_imports & imported_roots)
        self.assertFalse(
            {
                "submit_order",
                "cancel_order",
                "promote",
                "mutate_genome",
                "crossover_genomes",
                "run_market_evolution_campaign",
            }
            & called_names
        )


if __name__ == "__main__":
    unittest.main()
