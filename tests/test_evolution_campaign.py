from __future__ import annotations

import ast
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
import unittest

from alpaca_bot.evolution.campaign import (
    MAX_CAMPAIGN_GENERATIONS,
    MAX_CAMPAIGN_TOTAL_SEASON_EVALUATIONS,
    CampaignConfig,
    EvolutionCampaignError,
    crossover_genomes,
    run_market_evolution_campaign,
)
from alpaca_bot.evolution.demo_data import build_demo_episodes
from alpaca_bot.evolution.domain import StrategyGenome, canonical_json
from alpaca_bot.evolution.worlds import WorldGenerationConfig


def source_episodes():
    return tuple(
        item
        for item in build_demo_episodes()
        if item.split in {"train", "validation"}
    )


def world_config() -> WorldGenerationConfig:
    return WorldGenerationConfig(
        as_of_utc=datetime(2026, 2, 1, tzinfo=UTC),
        seed=99,
        world_count=2,
        gap_probability_bps=1_500,
        shock_probability_bps=1_000,
    )


def seeds() -> tuple[StrategyGenome, ...]:
    return (
        StrategyGenome(),
        StrategyGenome(
            entry_style="retest",
            opening_range_bars=8,
            breakout_buffer_bps=40,
            retest_tolerance_bps=30,
            stop_loss_bps=150,
            take_profit_bps=350,
            max_hold_bars=12,
            cooldown_bars=3,
            risk_fraction_bps=175,
            leverage_bps=15_000,
        ),
    )


class EvolutionCampaignTests(unittest.TestCase):
    def test_multi_generation_survivors_become_complete_next_ancestry(self) -> None:
        result = run_market_evolution_campaign(
            seeds(),
            source_episodes(),
            config=CampaignConfig(
                generations=3,
                population_size=5,
                survivor_count=2,
                world_count=2,
                seed=702,
                workers=2,
            ),
            world_config=world_config(),
        )
        self.assertEqual(3, len(result.generations))
        self.assertEqual(30, result.total_season_evaluations)
        for prior, current in zip(result.generations, result.generations[1:]):
            self.assertEqual(
                prior.survivor_genome_ids,
                current.parent_genome_ids,
            )
            parent_ids = set(current.parent_genome_ids)
            for lineage in current.lineage:
                self.assertTrue(set(lineage.parent_genome_ids) <= parent_ids)
        self.assertEqual(
            result.generations[-1].survivor_genome_ids,
            result.final_survivor_genome_ids,
        )
        self.assertEqual(
            3,
            len(
                {
                    generation.world_set.world_set_sha256
                    for generation in result.generations
                }
            ),
        )

    def test_crossover_inherits_traits_from_both_parents_deterministically(self) -> None:
        first, second = seeds()
        child, events = crossover_genomes(first, second, seed=1234)
        repeated, repeated_events = crossover_genomes(
            second,
            first,
            seed=1234,
        )
        self.assertEqual(child, repeated)
        self.assertEqual(events, repeated_events)
        sources = {item.source_parent_genome_id for item in events}
        self.assertEqual({first.genome_id, second.genome_id}, sources)
        for event in events:
            parent = first if event.source_parent_genome_id == first.genome_id else second
            self.assertEqual(getattr(parent, event.field), event.value)
            self.assertEqual(getattr(child, event.field), event.value)
        self.assertEqual(1, child.schema_version)

    def test_serial_parallel_input_order_and_retry_are_identical(self) -> None:
        base = CampaignConfig(
            generations=2,
            population_size=5,
            survivor_count=2,
            world_count=2,
            seed=808,
            workers=1,
        )
        serial = run_market_evolution_campaign(
            seeds(),
            source_episodes(),
            config=base,
            world_config=world_config(),
        )
        parallel = run_market_evolution_campaign(
            tuple(reversed(seeds())),
            tuple(reversed(source_episodes())),
            config=replace(base, workers=4),
            world_config=world_config(),
        )
        retry = run_market_evolution_campaign(
            seeds(),
            source_episodes(),
            config=base,
            world_config=world_config(),
        )
        self.assertEqual(serial.to_payload(), parallel.to_payload())
        self.assertEqual(serial.to_payload(), retry.to_payload())
        self.assertEqual(
            canonical_json(serial.to_payload()),
            canonical_json(parallel.to_payload()),
        )
        self.assertEqual(serial.campaign_sha256, parallel.campaign_sha256)

    def test_structured_failure_memory_accumulates_across_generations(self) -> None:
        result = run_market_evolution_campaign(
            (StrategyGenome(opening_range_bars=60),),
            source_episodes(),
            config=CampaignConfig(
                generations=3,
                population_size=1,
                survivor_count=1,
                world_count=2,
                seed=42,
            ),
            world_config=world_config(),
        )
        self.assertEqual(1, len(result.failure_memory))
        memory = result.failure_memory[0]
        self.assertIn("NO_TRADES", memory.signature.codes)
        self.assertEqual(6, memory.count)
        self.assertEqual(1, memory.first_seen_generation)
        self.assertEqual(3, memory.last_seen_generation)
        counts = [
            generation.cumulative_failure_memory[0].count
            for generation in result.generations
        ]
        self.assertEqual([2, 4, 6], counts)

    def test_bounds_and_holdout_access_reject_before_campaign(self) -> None:
        with self.assertRaises(EvolutionCampaignError):
            CampaignConfig(generations=MAX_CAMPAIGN_GENERATIONS + 1)
        with self.assertRaisesRegex(
            EvolutionCampaignError,
            "configured total bound",
        ):
            CampaignConfig(
                generations=2,
                population_size=10,
                survivor_count=1,
                world_count=10,
                maximum_total_season_evaluations=199,
            )
        with self.assertRaises(EvolutionCampaignError):
            CampaignConfig(
                generations=1,
                population_size=1_001,
                survivor_count=1,
                world_count=1_000,
                maximum_total_season_evaluations=(
                    MAX_CAMPAIGN_TOTAL_SEASON_EVALUATIONS
                ),
            )
        with self.assertRaisesRegex(EvolutionCampaignError, "holdout"):
            run_market_evolution_campaign(
                seeds(),
                build_demo_episodes(),
                config=CampaignConfig(
                    generations=1,
                    population_size=2,
                    survivor_count=1,
                    world_count=1,
                ),
                world_config=world_config(),
            )

    def test_campaign_has_no_external_or_promotion_authority(self) -> None:
        result = run_market_evolution_campaign(
            seeds(),
            source_episodes(),
            config=CampaignConfig(
                generations=1,
                population_size=3,
                survivor_count=1,
                world_count=1,
            ),
            world_config=world_config(),
        )
        self.assertEqual(
            "SIMULATION_MECHANICS_ONLY_NO_EDGE_CLAIM",
            result.evidence_classification,
        )
        self.assertEqual("SHADOW_ONLY", result.adaptive_authority)
        self.assertFalse(result.automatic_promotion)
        self.assertEqual(0, result.broker_clients_constructed)
        self.assertEqual(0, result.orders_submitted)
        self.assertEqual(0, result.network_calls)
        self.assertEqual(0, result.environment_reads)
        self.assertEqual(0, result.source_writes)
        self.assertEqual(0, result.github_writes)
        self.assertEqual("NONE", result.runtime_source_authority)
        payload = canonical_json(result.to_payload())
        self.assertIn('"holdout_access":false', payload)

        source = (
            Path(__file__).resolve().parents[1]
            / "alpaca_bot"
            / "evolution"
            / "campaign.py"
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
