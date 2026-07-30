from __future__ import annotations

import ast
from contextlib import redirect_stdout
from dataclasses import replace
import io
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.static_guard import scan_file
from alpaca_bot.evolution.archive import EvolutionArchive
from alpaca_bot.evolution.cli import main as evolution_main
from alpaca_bot.evolution.demo_data import build_demo_episodes
from alpaca_bot.evolution.domain import Bar, Episode, EvolutionContractError, StrategyGenome
from alpaca_bot.evolution.engine import EvolutionConfig, EvolutionEngine


class EngineAndArchiveTests(unittest.TestCase):
    def test_generation_is_deterministic_and_idempotent(self) -> None:
        config = EvolutionConfig(population_size=10, survivor_count=3, seed=99)
        engine = EvolutionEngine(config)
        with tempfile.TemporaryDirectory() as first_dir, tempfile.TemporaryDirectory() as second_dir:
            first_archive = EvolutionArchive(Path(first_dir))
            second_archive = EvolutionArchive(Path(second_dir))
            first = engine.run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=build_demo_episodes(),
                archive=first_archive,
            )
            second = engine.run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=build_demo_episodes(),
                archive=second_archive,
            )
            repeated = engine.run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=build_demo_episodes(),
                archive=first_archive,
            )
            self.assertEqual(first.to_payload(), second.to_payload())
            self.assertEqual(first.to_payload(), repeated.to_payload())
            self.assertEqual(10, first.population_size)
            self.assertEqual(3, first.survivor_count)
            self.assertTrue(
                (
                    Path(first_dir)
                    / "episode-sets"
                    / f"{first.episode_set_sha256}.json"
                ).is_file()
            )

    def test_episode_input_order_cannot_change_generation(self) -> None:
        config = EvolutionConfig(population_size=8, survivor_count=3, seed=77)
        engine = EvolutionEngine(config)
        episodes = build_demo_episodes()
        with tempfile.TemporaryDirectory() as first_dir, tempfile.TemporaryDirectory() as second_dir:
            first = engine.run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=episodes,
                archive=EvolutionArchive(Path(first_dir)),
            )
            second = engine.run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=tuple(reversed(episodes)),
                archive=EvolutionArchive(Path(second_dir)),
            )
        self.assertEqual(first.to_payload(), second.to_payload())

    def test_duplicate_episode_ids_are_rejected(self) -> None:
        episodes = build_demo_episodes()
        duplicate = Episode(
            episode_id=episodes[0].episode_id,
            split="holdout",
            bars=episodes[-1].bars,
        )
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(EvolutionContractError):
                EvolutionEngine(
                    EvolutionConfig(population_size=8, survivor_count=3)
                ).run_generation(
                    generation=1,
                    parents=(StrategyGenome(),),
                    episodes=(*episodes[:-1], duplicate),
                    archive=EvolutionArchive(Path(directory)),
                )

    def test_holdout_changes_cannot_change_survivor_selection(self) -> None:
        config = EvolutionConfig(population_size=10, survivor_count=4, seed=91)
        engine = EvolutionEngine(config)
        episodes = build_demo_episodes()
        altered: list[Episode] = []
        for episode in episodes:
            if episode.split != "holdout":
                altered.append(episode)
                continue
            altered.append(
                Episode(
                    episode_id=episode.episode_id,
                    split=episode.split,
                    bars=tuple(
                        Bar(
                            observed_at_utc=bar.observed_at_utc,
                            open=bar.open * 1.731,
                            high=bar.high * 1.731,
                            low=bar.low * 1.731,
                            close=bar.close * 1.731,
                            volume=bar.volume,
                        )
                        for bar in episode.bars
                    ),
                )
            )
        with tempfile.TemporaryDirectory() as first_dir, tempfile.TemporaryDirectory() as second_dir:
            first = engine.run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=episodes,
                archive=EvolutionArchive(Path(first_dir)),
            )
            second = engine.run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=tuple(altered),
                archive=EvolutionArchive(Path(second_dir)),
            )
        self.assertNotEqual(first.episode_set_sha256, second.episode_set_sha256)
        self.assertTrue(
            all(
                evaluation.episode_set_sha256 == first.episode_set_sha256
                for evaluation in first.candidate_evaluations
            )
        )
        self.assertNotEqual(
            {
                evaluation.evaluation_sha256
                for evaluation in first.candidate_evaluations
            },
            {
                evaluation.evaluation_sha256
                for evaluation in second.candidate_evaluations
            },
        )
        self.assertEqual(first.survivor_genome_ids, second.survivor_genome_ids)
        self.assertEqual(first.survivor_selections, second.survivor_selections)

    def test_survivors_become_next_generation_parents(self) -> None:
        config = EvolutionConfig(population_size=8, survivor_count=3, seed=123)
        engine = EvolutionEngine(config)
        with tempfile.TemporaryDirectory() as directory:
            archive = EvolutionArchive(Path(directory))
            first = engine.run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=build_demo_episodes(),
                archive=archive,
            )
            parents = tuple(
                archive.read_genome(genome_id)
                for genome_id in first.survivor_genome_ids
            )
            second = engine.run_generation(
                generation=2,
                parents=parents,
                episodes=build_demo_episodes(),
                archive=archive,
            )
            first_survivors = set(first.survivor_genome_ids)
            mutated_parent_ids = {
                evaluation.parent_genome_id
                for evaluation in second.candidate_evaluations
                if evaluation.parent_genome_id is not None
            }
            self.assertTrue(mutated_parent_ids)
            self.assertLessEqual(mutated_parent_ids, first_survivors)
            self.assertTrue(
                (Path(directory) / "generations" / "generation-0002.json").is_file()
            )

    def test_archive_rejects_conflicting_immutable_write(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            archive = EvolutionArchive(Path(directory))
            genome = StrategyGenome()
            path = archive.write_genome(genome)
            path.write_text('{"tampered":true}\n', encoding="utf-8")
            with self.assertRaises(EvolutionContractError):
                archive.write_genome(genome)

    def test_archive_detects_tampered_generation_and_leaves_no_temp_files(self) -> None:
        config = EvolutionConfig(population_size=8, survivor_count=3, seed=17)
        with tempfile.TemporaryDirectory() as directory:
            archive = EvolutionArchive(Path(directory))
            record = EvolutionEngine(config).run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=build_demo_episodes(),
                archive=archive,
            )
            self.assertEqual(record.to_payload(), archive.read_generation(1))
            generation_path = (
                Path(directory) / "generations" / "generation-0001.json"
            )
            payload = json.loads(generation_path.read_text(encoding="utf-8"))
            payload["seed"] = 999
            generation_path.write_text(
                json.dumps(payload, sort_keys=True),
                encoding="utf-8",
            )
            with self.assertRaises(EvolutionContractError):
                archive.read_generation(1)
            self.assertFalse(tuple(Path(directory).rglob("*.tmp")))

    def test_evaluation_and_generation_hashes_are_enforced_on_construction(self) -> None:
        config = EvolutionConfig(population_size=8, survivor_count=3, seed=19)
        with tempfile.TemporaryDirectory() as directory:
            record = EvolutionEngine(config).run_generation(
                generation=1,
                parents=(StrategyGenome(),),
                episodes=build_demo_episodes(),
                archive=EvolutionArchive(Path(directory)),
            )
        evaluation = record.candidate_evaluations[0]
        with self.assertRaises(EvolutionContractError):
            replace(
                evaluation,
                selection_score=evaluation.selection_score + 1.0,
            )
        with self.assertRaises(EvolutionContractError):
            replace(record, generation_sha256="0" * 64)

    def test_phase_one_source_has_no_network_broker_or_process_imports(self) -> None:
        root = Path(__file__).resolve().parents[1] / "alpaca_bot" / "evolution"
        forbidden_roots = {
            "alpaca",
            "alpaca_bot",
            "http",
            "httpx",
            "requests",
            "socket",
            "subprocess",
            "urllib",
        }
        observed: set[str] = set()
        for source in sorted(root.glob("*.py")):
            tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    observed.update(alias.name.split(".", 1)[0] for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    observed.add(node.module.split(".", 1)[0])
        self.assertFalse(forbidden_roots & observed, forbidden_roots & observed)
        findings = tuple(
            finding
            for source in sorted(root.glob("*.py"))
            for finding in scan_file(source)
        )
        self.assertFalse(findings, findings)

    def test_integrated_same_bot_evolution_module_runs_without_orders(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = io.StringIO()
            with redirect_stdout(output):
                exit_code = evolution_main(
                    [
                        "demo",
                        "--archive",
                        directory,
                        "--population",
                        "8",
                        "--survivors",
                        "3",
                        "--generations",
                        "2",
                        "--seed",
                        "123",
                    ]
                )
            payload = json.loads(output.getvalue())
            self.assertEqual(0, exit_code)
            self.assertEqual("GENERATION_COMPLETED", payload["status"])
            self.assertEqual(2, payload["generation"])
            self.assertEqual(0, payload["broker_clients_constructed"])
            self.assertEqual(0, payload["orders_submitted"])
            self.assertFalse(payload["source_code_modified_at_runtime"])
            self.assertEqual("SHADOW_ONLY", payload["adaptive_authority"])
            self.assertEqual("NONE", payload["paper_order_authority"])
            self.assertEqual(
                "STRUCTURALLY_FORBIDDEN",
                payload["live_money_authority"],
            )
            self.assertEqual("NONE", payload["runtime_source_authority"])
            self.assertEqual(
                "SYNTHETIC_MECHANICS_ONLY_NO_EDGE_CLAIM",
                payload["evidence_classification"],
            )
            self.assertTrue(
                (
                    Path(directory)
                    / "generations"
                    / "generation-0002.json"
                ).is_file()
            )


if __name__ == "__main__":
    unittest.main()
