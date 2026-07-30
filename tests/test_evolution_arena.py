from __future__ import annotations

import ast
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
import unittest

from alpaca_bot.evolution.arena import (
    ArenaConfig,
    MarketArenaError,
    evaluate_market_arena,
)
from alpaca_bot.evolution.demo_data import build_demo_episodes
from alpaca_bot.evolution.domain import StrategyGenome, canonical_json
from alpaca_bot.evolution.worlds import WorldGenerationConfig, build_market_worlds


def source_episodes():
    return tuple(
        episode
        for episode in build_demo_episodes()
        if episode.split in {"train", "validation"}
    )


def worlds():
    return build_market_worlds(
        source_episodes(),
        config=WorldGenerationConfig(
            as_of_utc=datetime(2026, 2, 1, tzinfo=UTC),
            seed=77,
            world_count=8,
            gap_probability_bps=2_000,
            shock_probability_bps=1_500,
        ),
    )


def candidates() -> tuple[StrategyGenome, ...]:
    return (
        StrategyGenome(),
        StrategyGenome(
            entry_style="retest",
            opening_range_bars=4,
            retest_tolerance_bps=25,
        ),
        StrategyGenome(
            opening_range_bars=3,
            breakout_buffer_bps=25,
            stop_loss_bps=150,
            take_profit_bps=350,
        ),
        StrategyGenome(
            opening_range_bars=7,
            cooldown_bars=2,
            risk_fraction_bps=75,
        ),
    )


class MarketArenaTests(unittest.TestCase):
    def test_parallel_and_serial_results_are_byte_identical(self) -> None:
        world_set = worlds()
        serial = evaluate_market_arena(
            candidates(),
            world_set,
            config=ArenaConfig(survivor_count=3, workers=1),
        )
        parallel = evaluate_market_arena(
            tuple(reversed(candidates())),
            world_set,
            config=ArenaConfig(survivor_count=3, workers=4),
        )
        self.assertEqual(serial.to_payload(), parallel.to_payload())
        self.assertEqual(
            canonical_json(serial.to_payload()),
            canonical_json(parallel.to_payload()),
        )
        self.assertEqual(serial.arena_sha256, parallel.arena_sha256)

    def test_each_candidate_runs_reset_seasons_with_after_cost_pretax_profit(self) -> None:
        world_set = worlds()
        record = evaluate_market_arena(
            candidates(),
            world_set,
            config=ArenaConfig(survivor_count=3, workers=2),
        )
        self.assertEqual(len(candidates()), len(record.candidate_results))
        for result in record.candidate_results:
            self.assertEqual(len(world_set.worlds), len(result.seasons))
            for season in result.seasons:
                self.assertEqual(
                    season.train_gross_pnl_cents - season.train_cost_cents,
                    season.train_net_pnl_cents,
                )
                self.assertEqual(
                    season.validation_gross_pnl_cents
                    - season.validation_cost_cents,
                    season.validation_net_pnl_cents,
                )
                self.assertEqual(
                    season.train_net_pnl_cents
                    + season.validation_net_pnl_cents,
                    season.pre_tax_net_profit_cents,
                )
        payload = canonical_json(record.to_payload())
        self.assertNotIn("after_tax", payload)
        self.assertIn('"tax_estimate_included":false', payload)

    def test_preserves_one_performance_champion_and_novelty_survivors(self) -> None:
        record = evaluate_market_arena(
            candidates(),
            worlds(),
            config=ArenaConfig(survivor_count=3, workers=3),
        )
        champions = tuple(
            item
            for item in record.survivors
            if item.role == "PERFORMANCE_CHAMPION"
        )
        novelty = tuple(
            item for item in record.survivors if item.role == "NOVELTY_SURVIVOR"
        )
        self.assertEqual(1, len(champions))
        self.assertEqual(record.champion_genome_id, champions[0].genome_id)
        self.assertEqual(2, len(novelty))
        self.assertEqual(
            "SIMULATION_MECHANICS_ONLY_NO_EDGE_CLAIM",
            record.evidence_classification,
        )
        self.assertEqual("SHADOW_ONLY", record.adaptive_authority)
        self.assertFalse(record.automatic_promotion)
        self.assertEqual(0, record.broker_clients_constructed)
        self.assertEqual(0, record.orders_submitted)

    def test_no_trade_failures_share_a_structured_signature(self) -> None:
        result = evaluate_market_arena(
            (StrategyGenome(opening_range_bars=60),),
            worlds(),
            config=ArenaConfig(survivor_count=1, workers=2),
        )
        seasons = result.candidate_results[0].seasons
        self.assertTrue(
            all("NO_TRADES" in season.failure_signature.codes for season in seasons)
        )
        self.assertEqual(
            1,
            len(
                {
                    season.failure_signature.signature_sha256
                    for season in seasons
                }
            ),
        )

    def test_population_evaluation_and_survivor_bounds_reject(self) -> None:
        world_set = worlds()
        with self.assertRaisesRegex(MarketArenaError, "season evaluation count"):
            evaluate_market_arena(
                candidates(),
                world_set,
                config=ArenaConfig(
                    survivor_count=2,
                    maximum_season_evaluations=5,
                ),
            )
        with self.assertRaisesRegex(MarketArenaError, "survivor_count"):
            evaluate_market_arena(
                candidates()[:2],
                world_set,
                config=ArenaConfig(survivor_count=3),
            )
        with self.assertRaisesRegex(MarketArenaError, "duplicated"):
            evaluate_market_arena(
                (candidates()[0], candidates()[0]),
                world_set,
                config=ArenaConfig(survivor_count=1),
            )

    def test_immutable_arena_hash_is_enforced(self) -> None:
        record = evaluate_market_arena(
            candidates(),
            worlds(),
            config=ArenaConfig(survivor_count=2),
        )
        with self.assertRaisesRegex(MarketArenaError, "content hash"):
            replace(record, arena_sha256="0" * 64)
        with self.assertRaisesRegex(MarketArenaError, "content hash"):
            replace(
                record.candidate_results[0],
                candidate_result_sha256="0" * 64,
            )

    def test_arena_module_has_no_external_authority_imports(self) -> None:
        source = (
            Path(__file__).resolve().parents[1]
            / "alpaca_bot"
            / "evolution"
            / "arena.py"
        )
        forbidden = {
            "alpaca",
            "alpaca_bot",
            "git",
            "github",
            "http",
            "httpx",
            "os",
            "requests",
            "socket",
            "subprocess",
            "urllib",
        }
        observed: set[str] = set()
        for node in ast.walk(ast.parse(source.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                observed.update(alias.name.split(".", 1)[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                observed.add(node.module.split(".", 1)[0])
        self.assertFalse(forbidden & observed, forbidden & observed)


if __name__ == "__main__":
    unittest.main()
