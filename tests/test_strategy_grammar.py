from __future__ import annotations

from copy import deepcopy
from datetime import UTC, datetime
import hashlib
from pathlib import Path
import random
import tempfile
import unittest

from alpaca_bot.evolution.campaign import CampaignConfig, run_market_evolution_campaign
from alpaca_bot.evolution.demo_data import build_demo_episodes
from alpaca_bot.evolution.domain import Bar, StrategyGenome
from alpaca_bot.evolution.evaluator import EvaluationConfig, evaluate_split
from alpaca_bot.evolution.grammar import (
    GrammarGenome,
    GrammarSearchPrior,
    StrategyGrammarArtifact,
    default_grammar_genome,
    grammar_from_strategy_genome,
    load_grammar_artifact,
    mutate_grammar_genome,
    publish_grammar_artifact,
)
from alpaca_bot.evolution.grammar_interpreter import (
    EvaluationBudget,
    GrammarInterpreterError,
    MAX_GRAMMAR_NODES,
    MAX_INDICATOR_WINDOW,
    SealedGrammarInterpreter,
)
from alpaca_bot.evolution.worlds import WorldGenerationConfig


class StrategyGrammarArtifactTests(unittest.TestCase):
    def test_round_trip_is_immutable_schema_versioned_and_content_addressed(self) -> None:
        artifact = default_grammar_genome().artifact
        restored = StrategyGrammarArtifact.from_payload(artifact.to_payload())
        self.assertEqual(artifact.to_payload(), restored.to_payload())
        self.assertEqual(artifact.artifact_id, restored.artifact_id)
        self.assertEqual("strategy-grammar-v1", restored.schema_version)
        self.assertEqual("STRATEGY_GRAMMAR", restored.artifact_kind)
        self.assertEqual(
            "ARENA_ENTRY_ONLY",
            restored.to_payload()["authority"]["adaptive_authority"],
        )
        with tempfile.TemporaryDirectory() as temporary:
            path = publish_grammar_artifact(Path(temporary), artifact)
            self.assertEqual(
                path.stem,
                hashlib.sha256(path.read_bytes()).hexdigest(),
            )
            self.assertEqual(artifact.to_payload(), load_grammar_artifact(path).to_payload())

    def test_interpreter_enforces_depth_size_complexity_and_risk_caps(self) -> None:
        interpreter = SealedGrammarInterpreter()
        base = default_grammar_genome().artifact.semantic_payload()

        too_deep = deepcopy(base)
        condition = too_deep["entry"]["condition"]
        for _ in range(10):
            condition = {"node": "NOT", "child": condition}
        too_deep["entry"]["condition"] = condition
        with self.assertRaisesRegex(GrammarInterpreterError, "depth"):
            interpreter.compile(
                GrammarGenome(StrategyGrammarArtifact(grammar=too_deep))
            )

        too_many = deepcopy(base)
        comparison = too_many["entry"]["condition"]
        too_many["entry"]["condition"] = {
            "node": "ALL",
            "children": [deepcopy(comparison) for _ in range(MAX_GRAMMAR_NODES)],
        }
        with self.assertRaisesRegex(GrammarInterpreterError, "node count|complexity"):
            interpreter.compile(
                GrammarGenome(StrategyGrammarArtifact(grammar=too_many))
            )

        too_large = deepcopy(base)
        too_large["entry"]["condition"] = {
            "node": "ALL",
            "children": [deepcopy(comparison) for _ in range(2_000)],
        }
        with self.assertRaisesRegex(GrammarInterpreterError, "artifact exceeds"):
            interpreter.compile(
                GrammarGenome(StrategyGrammarArtifact(grammar=too_large))
            )

        too_complex = deepcopy(base)
        expensive_comparison = {
            "node": "COMPARE",
            "operator": "GTE",
            "left": {"node": "BAR_VALUE", "field": "close", "lag": 0},
            "right": {
                "node": "ROLLING_MEAN",
                "field": "close",
                "window": MAX_INDICATOR_WINDOW,
                "lag": 0,
            },
        }
        too_complex["entry"]["condition"] = {
            "node": "ALL",
            "children": [deepcopy(expensive_comparison) for _ in range(9)],
        }
        with self.assertRaisesRegex(GrammarInterpreterError, "complexity"):
            interpreter.compile(
                GrammarGenome(StrategyGrammarArtifact(grammar=too_complex))
            )

        too_wide = deepcopy(base)
        too_wide["entry"]["condition"] = {
            "node": "COMPARE",
            "operator": "GTE",
            "left": {"node": "BAR_VALUE", "field": "close", "lag": 0},
            "right": {
                "node": "ROLLING_MEAN",
                "field": "close",
                "window": MAX_INDICATOR_WINDOW + 1,
                "lag": 0,
            },
        }
        with self.assertRaisesRegex(GrammarInterpreterError, "window"):
            interpreter.compile(
                GrammarGenome(StrategyGrammarArtifact(grammar=too_wide))
            )

        unsafe_sizing = deepcopy(base)
        unsafe_sizing["sizing"]["risk_fraction_bps"] = 10_001
        with self.assertRaisesRegex(GrammarInterpreterError, "risk_fraction"):
            interpreter.compile(
                GrammarGenome(StrategyGrammarArtifact(grammar=unsafe_sizing))
            )

    def test_evaluation_cost_budget_is_sealed_outside_the_artifact(self) -> None:
        program = SealedGrammarInterpreter().compile(default_grammar_genome())
        bars = build_demo_episodes()[0].bars
        with self.assertRaisesRegex(GrammarInterpreterError, "cost budget"):
            program.entry_reference_price(
                bars,
                program.warmup_bars,
                budget=EvaluationBudget(remaining_steps=1),
            )
        self.assertNotIn("evaluation_budget", program.genome.to_payload())
        self.assertNotIn("maximum_depth", program.genome.to_payload())


class GrammarInterpreterParityTests(unittest.TestCase):
    def test_causal_timing_matches_registered_parameter_strategy_on_same_fixture(self) -> None:
        registered = StrategyGenome()
        grammar = grammar_from_strategy_genome(registered)
        episodes = build_demo_episodes()
        for split in ("train", "validation", "holdout"):
            with self.subTest(split=split):
                parameter_metrics = evaluate_split(
                    registered,
                    episodes,
                    split=split,  # type: ignore[arg-type]
                    config=EvaluationConfig(),
                )
                grammar_metrics = evaluate_split(
                    grammar,
                    episodes,
                    split=split,  # type: ignore[arg-type]
                    config=EvaluationConfig(),
                )
                self.assertEqual(parameter_metrics.to_payload(), grammar_metrics.to_payload())

        program = SealedGrammarInterpreter().compile(grammar)
        original = episodes[0].bars
        decision_index = program.warmup_bars
        changed_future = list(original)
        future = changed_future[-1]
        changed_future[-1] = Bar(
            observed_at_utc=future.observed_at_utc,
            open=future.open * 10,
            high=future.high * 10,
            low=future.low * 10,
            close=future.close * 10,
            volume=future.volume * 10,
        )
        first = program.entry_reference_price(
            original,
            decision_index,
            budget=EvaluationBudget(),
        )
        second = program.entry_reference_price(
            tuple(changed_future),
            decision_index,
            budget=EvaluationBudget(),
        )
        self.assertEqual(first, second)

    def test_campaign_mutates_grammar_genomes_under_bounded_search_prior(self) -> None:
        source = tuple(
            episode
            for episode in build_demo_episodes()
            if episode.split in {"train", "validation"}
        )
        result = run_market_evolution_campaign(
            (default_grammar_genome(),),
            source,
            config=CampaignConfig(
                generations=1,
                population_size=4,
                survivor_count=2,
                world_count=2,
                seed=808,
                grammar_search_prior=GrammarSearchPrior(
                    compose_filter_weight=10_000,
                    tune_entry_weight=1,
                    mutate_exit_weight=1,
                    mutate_stop_weight=1,
                    mutate_sizing_weight=1,
                ),
            ),
            world_config=WorldGenerationConfig(
                as_of_utc=datetime(2026, 2, 1, tzinfo=UTC),
                seed=44,
                world_count=2,
            ),
        )
        generation = result.generations[0]
        self.assertTrue(all(isinstance(item, GrammarGenome) for item in generation.population))
        self.assertTrue(any(item.mutation_events for item in generation.lineage))
        self.assertEqual(0, generation.arena.orders_submitted)
        self.assertEqual("NONE", generation.arena.runtime_source_authority)

    def test_composition_mutation_remains_interpreter_bounded(self) -> None:
        prior = GrammarSearchPrior(
            compose_filter_weight=10_000,
            tune_entry_weight=1,
            mutate_exit_weight=1,
            mutate_stop_weight=1,
            mutate_sizing_weight=1,
        )
        children = []
        for seed in range(32):
            child, _ = mutate_grammar_genome(
                default_grammar_genome(),
                rng=random.Random(seed),
                search_prior=prior,
            )
            children.append(child)
            SealedGrammarInterpreter().compile(child)
        self.assertTrue(
            any(
                child.artifact.semantic_payload()["entry"]["condition"]["node"]
                in {"ALL", "ANY"}
                for child in children
            )
        )


if __name__ == "__main__":
    unittest.main()
