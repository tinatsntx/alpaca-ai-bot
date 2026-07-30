from __future__ import annotations

from dataclasses import dataclass
import math
import random
from typing import Sequence

from .archive import EvolutionArchive
from .domain import (
    CandidateEvaluation,
    Episode,
    EvolutionContractError,
    GenerationRecord,
    MutationEvent,
    StrategyGenome,
    SurvivorSelection,
    content_sha256,
    require_int,
)
from .evaluator import EvaluationConfig, evaluate_candidate
from .mutation import mutate_genome


@dataclass(frozen=True, slots=True)
class EvolutionConfig:
    population_size: int = 12
    survivor_count: int = 3
    seed: int = 20260730
    evaluation: EvaluationConfig = EvaluationConfig()

    def __post_init__(self) -> None:
        population_size = require_int(self.population_size, field="population_size")
        survivor_count = require_int(self.survivor_count, field="survivor_count")
        require_int(self.seed, field="seed")
        if not isinstance(self.evaluation, EvaluationConfig):
            raise EvolutionContractError("evaluation must be EvaluationConfig")
        if not 2 <= population_size <= 500:
            raise EvolutionContractError("population_size must be between 2 and 500")
        if not 1 <= survivor_count < population_size:
            raise EvolutionContractError(
                "survivor_count must be positive and smaller than population_size"
            )


class EvolutionEngine:
    def __init__(self, config: EvolutionConfig) -> None:
        self._config = config

    def _population(
        self,
        parents: Sequence[StrategyGenome],
        *,
        generation: int,
    ) -> tuple[tuple[StrategyGenome, str | None, tuple[MutationEvent, ...]], ...]:
        generation_value = require_int(generation, field="generation")
        if generation_value < 1:
            raise EvolutionContractError("generation must be at least one")
        if not parents:
            raise EvolutionContractError("at least one parent genome is required")
        unique_parents = {parent.genome_id: parent for parent in parents}
        ordered_parents = tuple(unique_parents[key] for key in sorted(unique_parents))
        rng = random.Random(f"{self._config.seed}:{generation_value}")
        population: list[tuple[StrategyGenome, str | None, tuple[MutationEvent, ...]]] = [
            (parent, None, ()) for parent in ordered_parents[: self._config.population_size]
        ]
        seen = {genome.genome_id for genome, _, _ in population}
        attempts = 0
        while len(population) < self._config.population_size:
            attempts += 1
            if attempts > self._config.population_size * 100:
                raise EvolutionContractError("unable to create a unique bounded population")
            parent = rng.choice(ordered_parents)
            child, events = mutate_genome(parent, rng=rng)
            if child.genome_id in seen:
                continue
            seen.add(child.genome_id)
            population.append((child, parent.genome_id, events))
        return tuple(population)

    def run_generation(
        self,
        *,
        generation: int,
        parents: Sequence[StrategyGenome],
        episodes: Sequence[Episode],
        archive: EvolutionArchive,
    ) -> GenerationRecord:
        generation_value = require_int(generation, field="generation")
        if generation_value < 1:
            raise EvolutionContractError("generation must be at least one")
        episode_ids = tuple(episode.episode_id for episode in episodes)
        if len(episode_ids) != len(set(episode_ids)):
            raise EvolutionContractError("episode IDs must be unique across the episode set")
        ordered_episodes = tuple(sorted(episodes, key=lambda item: item.episode_id))
        if {episode.split for episode in ordered_episodes} != {
            "train",
            "validation",
            "holdout",
        }:
            raise EvolutionContractError("episodes must cover train, validation, and holdout")
        episode_set_sha256 = content_sha256(
            [episode.to_payload() for episode in ordered_episodes]
        )
        archived_episode_set_sha256, _ = archive.write_episode_set(ordered_episodes)
        if archived_episode_set_sha256 != episode_set_sha256:
            raise EvolutionContractError("archived episode set lost its source binding")
        population = self._population(parents, generation=generation_value)
        evaluations: list[CandidateEvaluation] = []
        for genome, parent_id, mutations in population:
            archive.write_genome(genome)
            evaluation = evaluate_candidate(
                genome,
                ordered_episodes,
                parent_genome_id=parent_id,
                mutations=mutations,
                config=self._config.evaluation,
            )
            if evaluation.episode_set_sha256 != episode_set_sha256:
                raise EvolutionContractError(
                    "candidate evaluation lost episode-set source binding"
                )
            archive.write_evaluation(evaluation)
            if any(
                metrics.blown_up
                for metrics in (
                    evaluation.train,
                    evaluation.validation,
                    evaluation.holdout,
                )
            ):
                archive.write_death(evaluation)
            evaluations.append(evaluation)

        ranked = sorted(
            evaluations,
            key=lambda item: (-item.selection_score, item.genome_id),
        )
        eligible = tuple(item for item in ranked if item.status == "ELIGIBLE")
        if not eligible:
            raise EvolutionContractError("the entire population blew up; no survivor exists")
        genomes_by_id = {genome.genome_id: genome for genome, _, _ in population}
        novelty_by_id = _novelty_scores(eligible, genomes_by_id)
        selections: list[SurvivorSelection] = [
            SurvivorSelection(
                genome_id=eligible[0].genome_id,
                role="PERFORMANCE_CHAMPION",
                selection_score=eligible[0].selection_score,
                novelty_score=novelty_by_id[eligible[0].genome_id],
            )
        ]
        remaining = [item for item in eligible[1:] if item.genome_id != eligible[0].genome_id]
        remaining.sort(
            key=lambda item: (
                -novelty_by_id[item.genome_id],
                -item.selection_score,
                item.genome_id,
            )
        )
        for item in remaining[: self._config.survivor_count - 1]:
            selections.append(
                SurvivorSelection(
                    genome_id=item.genome_id,
                    role="NOVELTY_SURVIVOR",
                    selection_score=item.selection_score,
                    novelty_score=novelty_by_id[item.genome_id],
                )
            )
        survivors = tuple(selection.genome_id for selection in selections)
        deaths = tuple(
            sorted(
                item.genome_id
                for item in evaluations
                if any(
                    metrics.blown_up
                    for metrics in (item.train, item.validation, item.holdout)
                )
            )
        )
        ordered_evaluations = tuple(
            sorted(evaluations, key=lambda item: item.genome_id)
        )
        selection_policy = (
            "one_performance_champion_then_behavioral_novelty_survivors;"
            "train_validation_only"
        )
        holdout_policy = "diagnostic_only_never_used_for_selection"
        evidence_classification = "SYNTHETIC_MECHANICS_ONLY_NO_EDGE_CLAIM"
        adaptive_authority = "SHADOW_ONLY"
        paper_order_authority = "NONE"
        live_money_authority = "STRUCTURALLY_FORBIDDEN"
        runtime_source_authority = "NONE"
        base_payload: dict[str, object] = {
            "generation": generation_value,
            "seed": self._config.seed,
            "population_size": len(population),
            "survivor_count": len(survivors),
            "episode_set_sha256": episode_set_sha256,
            "candidate_evaluations": [
                evaluation.to_payload() for evaluation in ordered_evaluations
            ],
            "survivor_genome_ids": list(survivors),
            "survivor_selections": [
                selection.to_payload() for selection in selections
            ],
            "champion_genome_id": survivors[0],
            "death_genome_ids": list(deaths),
            "selection_policy": selection_policy,
            "holdout_policy": holdout_policy,
            "evidence_classification": evidence_classification,
            "adaptive_authority": adaptive_authority,
            "paper_order_authority": paper_order_authority,
            "live_money_authority": live_money_authority,
            "runtime_source_authority": runtime_source_authority,
        }
        record = GenerationRecord(
            generation=generation_value,
            seed=self._config.seed,
            population_size=len(population),
            survivor_count=len(survivors),
            episode_set_sha256=episode_set_sha256,
            candidate_evaluations=ordered_evaluations,
            survivor_genome_ids=survivors,
            survivor_selections=tuple(selections),
            champion_genome_id=survivors[0],
            death_genome_ids=deaths,
            selection_policy=selection_policy,
            holdout_policy=holdout_policy,
            evidence_classification=evidence_classification,
            adaptive_authority=adaptive_authority,
            paper_order_authority=paper_order_authority,
            live_money_authority=live_money_authority,
            runtime_source_authority=runtime_source_authority,
            generation_sha256=content_sha256(base_payload),
        )
        archive.write_generation(record)
        return record


def _behavior_vector(
    evaluation: object,
    genome: StrategyGenome,
) -> tuple[float, ...]:
    from .domain import CandidateEvaluation

    if not isinstance(evaluation, CandidateEvaluation):
        raise TypeError("evaluation must be CandidateEvaluation")
    trades = (*evaluation.train.trades, *evaluation.validation.trades)
    average_hold = (
        sum(trade.exit_index - trade.entry_index for trade in trades) / len(trades)
        if trades
        else 0.0
    )
    return (
        1.0 if genome.entry_style == "retest" else 0.0,
        genome.opening_range_bars / 60.0,
        genome.breakout_buffer_bps / 500.0,
        genome.stop_loss_bps / 5_000.0,
        genome.take_profit_bps / 10_000.0,
        genome.risk_fraction_bps / 10_000.0,
        genome.leverage_bps / 40_000.0,
        min(1.0, average_hold / 50.0),
        min(1.0, evaluation.validation.trade_count / 20.0),
        math.tanh(evaluation.validation.return_pct / 20.0),
        min(1.0, evaluation.validation.max_drawdown_pct / 100.0),
    )


def _novelty_scores(
    evaluations: Sequence[object],
    genomes_by_id: dict[str, StrategyGenome],
) -> dict[str, float]:
    from .domain import CandidateEvaluation

    typed = tuple(
        item
        for item in evaluations
        if isinstance(item, CandidateEvaluation)
    )
    if len(typed) != len(evaluations):
        raise TypeError("evaluations must contain CandidateEvaluation values")
    vectors = {
        item.genome_id: _behavior_vector(item, genomes_by_id[item.genome_id])
        for item in typed
    }
    scores: dict[str, float] = {}
    for genome_id, vector in vectors.items():
        distances = sorted(
            math.dist(vector, other_vector)
            for other_id, other_vector in vectors.items()
            if other_id != genome_id
        )
        neighbor_count = min(3, len(distances))
        scores[genome_id] = (
            sum(distances[:neighbor_count]) / neighbor_count
            if neighbor_count
            else 0.0
        )
    return scores
