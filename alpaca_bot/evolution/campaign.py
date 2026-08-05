"""Deterministic, multi-generation breeding for the market evolution arena.

The campaign is an in-memory, offline simulation. It may breed and mutate
parameter or grammar genomes, but it has no authority to inspect holdout data,
reach a broker or network, read the environment, modify source, use GitHub, or
promote a survivor.
"""

from __future__ import annotations

from dataclasses import dataclass, field, fields, replace
import random
from typing import Literal, Sequence

from .arena import (
    MAX_ARENA_POPULATION,
    MAX_ARENA_SEASON_EVALUATIONS,
    MAX_ARENA_SURVIVORS,
    MAX_ARENA_WORKERS,
    MAX_ARENA_WORLDS,
    ArenaConfig,
    FailureSignature,
    MarketArenaRecord,
    evaluate_market_arena,
)
from .costs import TradingCostSchedule
from .domain import (
    Episode,
    EvolutionContractError,
    MutationEvent,
    StrategyGenome,
    content_sha256,
    require_identifier,
    require_int,
    require_sha256,
)
from .grammar import (
    ArenaGenome,
    GrammarGenome,
    GrammarSearchPrior,
    is_arena_genome,
    mutate_grammar_genome,
)
from .mutation import mutate_genome
from .worlds import (
    WORLD_EVIDENCE_CLASSIFICATION,
    MarketWorldSet,
    WorldGenerationConfig,
    build_market_worlds,
)


CAMPAIGN_SCHEMA_VERSION = "MARKET_EVOLUTION_CAMPAIGN_V2"
BREEDING_CONTRACT = "DETERMINISTIC_FAMILY_SAFE_BOUNDED_MUTATION_V2"
MAX_CAMPAIGN_GENERATIONS = 1_000
MAX_CAMPAIGN_TOTAL_SEASON_EVALUATIONS = 10_000_000
MAX_UNIQUE_CHILD_ATTEMPTS_PER_SLOT = 256
_GENOME_FIELDS = tuple(
    field.name
    for field in fields(StrategyGenome)
    if field.name != "schema_version"
)


class EvolutionCampaignError(EvolutionContractError):
    """Campaign input or immutable output violated the offline contract."""


def _bounded_int(
    value: object,
    *,
    field_name: str,
    minimum: int,
    maximum: int,
) -> int:
    result = require_int(value, field=field_name)
    if not minimum <= result <= maximum:
        raise EvolutionCampaignError(
            f"{field_name} must be between {minimum} and {maximum}"
        )
    return result


def _derived_seed(*parts: object) -> int:
    return int(content_sha256(list(parts))[:16], 16) % (2**63)


@dataclass(frozen=True, slots=True)
class CampaignConfig:
    """Bounded semantic campaign settings.

    ``workers`` changes scheduling only and is intentionally excluded from
    campaign identity.
    """

    generations: int = 3
    population_size: int = 24
    survivor_count: int = 6
    world_count: int = 12
    seed: int = 20260730
    workers: int = 1
    starting_equity: float = 100_000.0
    blowup_drawdown_pct: float = 95.0
    grammar_search_prior: GrammarSearchPrior = field(
        default_factory=GrammarSearchPrior
    )
    maximum_total_season_evaluations: int = (
        MAX_CAMPAIGN_TOTAL_SEASON_EVALUATIONS
    )

    def __post_init__(self) -> None:
        _bounded_int(
            self.generations,
            field_name="generations",
            minimum=1,
            maximum=MAX_CAMPAIGN_GENERATIONS,
        )
        _bounded_int(
            self.population_size,
            field_name="population_size",
            minimum=1,
            maximum=MAX_ARENA_POPULATION,
        )
        _bounded_int(
            self.survivor_count,
            field_name="survivor_count",
            minimum=1,
            maximum=MAX_ARENA_SURVIVORS,
        )
        _bounded_int(
            self.world_count,
            field_name="world_count",
            minimum=1,
            maximum=MAX_ARENA_WORLDS,
        )
        _bounded_int(
            self.seed,
            field_name="seed",
            minimum=0,
            maximum=(2**63) - 1,
        )
        _bounded_int(
            self.workers,
            field_name="workers",
            minimum=1,
            maximum=MAX_ARENA_WORKERS,
        )
        _bounded_int(
            self.maximum_total_season_evaluations,
            field_name="maximum_total_season_evaluations",
            minimum=1,
            maximum=MAX_CAMPAIGN_TOTAL_SEASON_EVALUATIONS,
        )
        if self.survivor_count > self.population_size:
            raise EvolutionCampaignError(
                "survivor_count cannot exceed population_size"
            )
        per_generation = self.population_size * self.world_count
        if per_generation > MAX_ARENA_SEASON_EVALUATIONS:
            raise EvolutionCampaignError(
                "per-generation season evaluations exceed the arena bound"
            )
        total = self.generations * per_generation
        if total > self.maximum_total_season_evaluations:
            raise EvolutionCampaignError(
                "campaign season evaluations exceed the configured total bound"
            )
        if not isinstance(self.grammar_search_prior, GrammarSearchPrior):
            raise EvolutionCampaignError(
                "grammar_search_prior must be a bounded GrammarSearchPrior"
            )
        # ArenaConfig owns the canonical validation for these numeric controls.
        ArenaConfig(
            survivor_count=self.survivor_count,
            workers=self.workers,
            starting_equity=self.starting_equity,
            blowup_drawdown_pct=self.blowup_drawdown_pct,
        )

    @property
    def total_season_evaluations(self) -> int:
        return self.generations * self.population_size * self.world_count

    def semantic_payload(self) -> dict[str, object]:
        return {
            "schema_version": CAMPAIGN_SCHEMA_VERSION,
            "breeding_contract": BREEDING_CONTRACT,
            "generations": self.generations,
            "population_size": self.population_size,
            "survivor_count": self.survivor_count,
            "world_count": self.world_count,
            "seed": self.seed,
            "starting_equity": round(float(self.starting_equity), 8),
            "blowup_drawdown_pct": round(float(self.blowup_drawdown_pct), 8),
            "maximum_total_season_evaluations": (
                self.maximum_total_season_evaluations
            ),
            "grammar_search_prior": self.grammar_search_prior.to_payload(),
        }


@dataclass(frozen=True, slots=True)
class CrossoverEvent:
    """One inherited genome field and its exact source parent."""

    field: str
    source_parent_genome_id: str
    value: object

    def __post_init__(self) -> None:
        if self.field not in _GENOME_FIELDS:
            raise EvolutionCampaignError("crossover field is not evolvable")
        require_identifier(
            self.source_parent_genome_id,
            field="source_parent_genome_id",
        )

    def to_payload(self) -> dict[str, object]:
        return {
            "field": self.field,
            "source_parent_genome_id": self.source_parent_genome_id,
            "value": self.value,
        }


def crossover_genomes(
    first: StrategyGenome,
    second: StrategyGenome,
    *,
    seed: int,
) -> tuple[StrategyGenome, tuple[CrossoverEvent, ...]]:
    """Deterministically combine two parents without changing contract fields."""

    if not isinstance(first, StrategyGenome) or not isinstance(
        second, StrategyGenome
    ):
        raise EvolutionCampaignError("crossover parents must be StrategyGenome")
    _bounded_int(seed, field_name="crossover seed", minimum=0, maximum=(2**63) - 1)
    parents = tuple(sorted((first, second), key=lambda item: item.genome_id))
    left, right = parents
    rng = random.Random(
        _derived_seed(
            CAMPAIGN_SCHEMA_VERSION,
            BREEDING_CONTRACT,
            seed,
            left.genome_id,
            right.genome_id,
        )
    )
    differing = [
        field
        for field in _GENOME_FIELDS
        if getattr(left, field) != getattr(right, field)
    ]
    forced_sources: dict[str, StrategyGenome] = {}
    if differing:
        shuffled = sorted(differing)
        rng.shuffle(shuffled)
        forced_sources[shuffled[0]] = left
        if len(shuffled) > 1:
            forced_sources[shuffled[1]] = right

    values: dict[str, object] = {}
    events: list[CrossoverEvent] = []
    for genome_field in _GENOME_FIELDS:
        source = forced_sources.get(genome_field)
        if source is None:
            source = parents[rng.randrange(2)]
        value = getattr(source, genome_field)
        values[genome_field] = value
        events.append(
            CrossoverEvent(
                field=genome_field,
                source_parent_genome_id=source.genome_id,
                value=value,
            )
        )
    child = StrategyGenome.from_payload(values)
    return child, tuple(events)


BirthKind = Literal["SEED", "ELITE_CARRY", "MUTATION", "CROSSOVER_MUTATION"]


@dataclass(frozen=True, slots=True)
class CandidateLineage:
    """Complete birth record for one candidate in one generation."""

    generation: int
    genome_id: str
    birth_kind: BirthKind
    parent_genome_ids: tuple[str, ...]
    crossover_events: tuple[CrossoverEvent, ...]
    mutation_events: tuple[MutationEvent, ...]
    lineage_sha256: str

    def __post_init__(self) -> None:
        _bounded_int(
            self.generation,
            field_name="lineage generation",
            minimum=1,
            maximum=MAX_CAMPAIGN_GENERATIONS,
        )
        require_identifier(self.genome_id, field="lineage genome_id")
        if self.birth_kind not in {
            "SEED",
            "ELITE_CARRY",
            "MUTATION",
            "CROSSOVER_MUTATION",
        }:
            raise EvolutionCampaignError("lineage birth_kind is invalid")
        if (
            not isinstance(self.parent_genome_ids, tuple)
            or any(
                require_identifier(item, field="parent genome_id") != item
                for item in self.parent_genome_ids
            )
            or tuple(sorted(self.parent_genome_ids)) != self.parent_genome_ids
            or len(set(self.parent_genome_ids)) != len(self.parent_genome_ids)
        ):
            raise EvolutionCampaignError("lineage parent IDs are invalid")
        if not isinstance(self.crossover_events, tuple) or any(
            not isinstance(item, CrossoverEvent)
            for item in self.crossover_events
        ):
            raise EvolutionCampaignError("lineage crossover events are invalid")
        if not isinstance(self.mutation_events, tuple) or any(
            not isinstance(item, MutationEvent) for item in self.mutation_events
        ):
            raise EvolutionCampaignError("lineage mutation events are invalid")
        expected_parent_counts = {
            "SEED": 0,
            "ELITE_CARRY": 1,
            "MUTATION": 1,
            "CROSSOVER_MUTATION": 2,
        }
        if len(self.parent_genome_ids) != expected_parent_counts[self.birth_kind]:
            raise EvolutionCampaignError("lineage parent count is invalid")
        if self.birth_kind == "CROSSOVER_MUTATION":
            if len(self.crossover_events) != len(_GENOME_FIELDS):
                raise EvolutionCampaignError(
                    "crossover lineage must record every evolvable field"
                )
            if not self.mutation_events:
                raise EvolutionCampaignError(
                    "crossover lineage must include bounded mutation"
                )
        elif self.crossover_events:
            raise EvolutionCampaignError(
                "non-crossover lineage cannot include crossover events"
            )
        if self.birth_kind == "MUTATION" and not self.mutation_events:
            raise EvolutionCampaignError("mutation lineage must record mutations")
        if self.birth_kind in {"SEED", "ELITE_CARRY"} and self.mutation_events:
            raise EvolutionCampaignError(
                "seed and elite lineage cannot record mutations"
            )
        require_sha256(self.lineage_sha256, field="lineage_sha256")
        if self.lineage_sha256 != content_sha256(self.payload_without_hash()):
            raise EvolutionCampaignError("lineage content hash mismatch")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "generation": self.generation,
            "genome_id": self.genome_id,
            "birth_kind": self.birth_kind,
            "parent_genome_ids": list(self.parent_genome_ids),
            "crossover_events": [
                item.to_payload() for item in self.crossover_events
            ],
            "mutation_events": [
                item.to_payload() for item in self.mutation_events
            ],
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["lineage_sha256"] = self.lineage_sha256
        return payload


def _lineage(
    *,
    generation: int,
    genome: ArenaGenome,
    birth_kind: BirthKind,
    parent_genome_ids: tuple[str, ...] = (),
    crossover_events: tuple[CrossoverEvent, ...] = (),
    mutation_events: tuple[MutationEvent, ...] = (),
) -> CandidateLineage:
    parent_ids = tuple(sorted(parent_genome_ids))
    material = {
        "generation": generation,
        "genome_id": genome.genome_id,
        "birth_kind": birth_kind,
        "parent_genome_ids": list(parent_ids),
        "crossover_events": [
            item.to_payload() for item in crossover_events
        ],
        "mutation_events": [item.to_payload() for item in mutation_events],
    }
    return CandidateLineage(
        generation=generation,
        genome_id=genome.genome_id,
        birth_kind=birth_kind,
        parent_genome_ids=parent_ids,
        crossover_events=crossover_events,
        mutation_events=mutation_events,
        lineage_sha256=content_sha256(material),
    )


@dataclass(frozen=True, slots=True)
class FailureMemory:
    """Cumulative count for one content-addressed structured failure."""

    signature: FailureSignature
    count: int
    first_seen_generation: int
    last_seen_generation: int

    def __post_init__(self) -> None:
        if not isinstance(self.signature, FailureSignature):
            raise EvolutionCampaignError("failure memory signature is invalid")
        _bounded_int(
            self.count,
            field_name="failure memory count",
            minimum=1,
            maximum=MAX_CAMPAIGN_TOTAL_SEASON_EVALUATIONS,
        )
        first = _bounded_int(
            self.first_seen_generation,
            field_name="first_seen_generation",
            minimum=1,
            maximum=MAX_CAMPAIGN_GENERATIONS,
        )
        last = _bounded_int(
            self.last_seen_generation,
            field_name="last_seen_generation",
            minimum=1,
            maximum=MAX_CAMPAIGN_GENERATIONS,
        )
        if first > last:
            raise EvolutionCampaignError("failure memory generation range is invalid")
        if self.signature.codes == ("NONE",):
            raise EvolutionCampaignError("successful seasons are not failure memory")

    def to_payload(self) -> dict[str, object]:
        return {
            "signature": self.signature.to_payload(),
            "count": self.count,
            "first_seen_generation": self.first_seen_generation,
            "last_seen_generation": self.last_seen_generation,
        }


@dataclass(frozen=True, slots=True)
class CampaignGeneration:
    generation: int
    parent_genome_ids: tuple[str, ...]
    population: tuple[ArenaGenome, ...]
    lineage: tuple[CandidateLineage, ...]
    world_set: MarketWorldSet
    arena: MarketArenaRecord
    cumulative_failure_memory: tuple[FailureMemory, ...]
    generation_sha256: str

    def __post_init__(self) -> None:
        _bounded_int(
            self.generation,
            field_name="campaign generation",
            minimum=1,
            maximum=MAX_CAMPAIGN_GENERATIONS,
        )
        if not self.population or any(
            not is_arena_genome(item) for item in self.population
        ):
            raise EvolutionCampaignError("generation population is invalid")
        population_ids = tuple(item.genome_id for item in self.population)
        if population_ids != tuple(sorted(population_ids)):
            raise EvolutionCampaignError("generation population must be sorted")
        if len(set(population_ids)) != len(population_ids):
            raise EvolutionCampaignError("generation population must be unique")
        if tuple(item.genome_id for item in self.lineage) != population_ids:
            raise EvolutionCampaignError(
                "generation lineage must match sorted population"
            )
        if len(set(self.parent_genome_ids)) != len(self.parent_genome_ids):
            raise EvolutionCampaignError("generation parents must be unique")
        if not isinstance(self.world_set, MarketWorldSet):
            raise EvolutionCampaignError("generation world set is invalid")
        if not isinstance(self.arena, MarketArenaRecord):
            raise EvolutionCampaignError("generation arena is invalid")
        if self.arena.world_set_sha256 != self.world_set.world_set_sha256:
            raise EvolutionCampaignError("generation lost arena/world binding")
        if {
            item.genome_id for item in self.arena.candidate_results
        } != set(population_ids):
            raise EvolutionCampaignError("arena population differs from generation")
        memory_hashes = tuple(
            item.signature.signature_sha256
            for item in self.cumulative_failure_memory
        )
        if memory_hashes != tuple(sorted(memory_hashes)):
            raise EvolutionCampaignError("failure memory must be sorted")
        require_sha256(self.generation_sha256, field="generation_sha256")
        if self.generation_sha256 != content_sha256(self.payload_without_hash()):
            raise EvolutionCampaignError("campaign generation hash mismatch")

    @property
    def survivor_genome_ids(self) -> tuple[str, ...]:
        return tuple(item.genome_id for item in self.arena.survivors)

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "generation": self.generation,
            "parent_genome_ids": list(self.parent_genome_ids),
            "population": [item.to_payload() for item in self.population],
            "lineage": [item.to_payload() for item in self.lineage],
            "world_set": self.world_set.to_payload(),
            "arena": self.arena.to_payload(),
            "cumulative_failure_memory": [
                item.to_payload() for item in self.cumulative_failure_memory
            ],
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["generation_sha256"] = self.generation_sha256
        return payload


@dataclass(frozen=True, slots=True)
class MarketEvolutionCampaign:
    config: CampaignConfig
    source_episode_set_sha256: str
    seed_genome_ids: tuple[str, ...]
    generations: tuple[CampaignGeneration, ...]
    final_survivor_genome_ids: tuple[str, ...]
    total_season_evaluations: int
    campaign_sha256: str
    evidence_classification: str = WORLD_EVIDENCE_CLASSIFICATION
    adaptive_authority: str = "SHADOW_ONLY"
    automatic_promotion: bool = False
    broker_clients_constructed: int = 0
    orders_submitted: int = 0
    network_calls: int = 0
    environment_reads: int = 0
    source_writes: int = 0
    github_writes: int = 0
    runtime_source_authority: str = "NONE"

    def __post_init__(self) -> None:
        if not isinstance(self.config, CampaignConfig):
            raise EvolutionCampaignError("campaign config is invalid")
        require_sha256(
            self.source_episode_set_sha256,
            field="source_episode_set_sha256",
        )
        if (
            not isinstance(self.generations, tuple)
            or len(self.generations) != self.config.generations
            or any(
                not isinstance(item, CampaignGeneration)
                for item in self.generations
            )
        ):
            raise EvolutionCampaignError("campaign generations are invalid")
        expected_numbers = tuple(range(1, self.config.generations + 1))
        if tuple(item.generation for item in self.generations) != expected_numbers:
            raise EvolutionCampaignError("campaign generations are not contiguous")
        if (
            self.final_survivor_genome_ids
            != self.generations[-1].survivor_genome_ids
        ):
            raise EvolutionCampaignError("final survivors differ from final arena")
        if self.total_season_evaluations != (
            self.config.generations
            * self.config.population_size
            * self.config.world_count
        ):
            raise EvolutionCampaignError("campaign evaluation count is invalid")
        if (
            self.evidence_classification != WORLD_EVIDENCE_CLASSIFICATION
            or self.adaptive_authority != "SHADOW_ONLY"
            or self.automatic_promotion is not False
            or self.runtime_source_authority != "NONE"
        ):
            raise EvolutionCampaignError("campaign exceeds shadow authority")
        if any(
            value != 0
            for value in (
                self.broker_clients_constructed,
                self.orders_submitted,
                self.network_calls,
                self.environment_reads,
                self.source_writes,
                self.github_writes,
            )
        ):
            raise EvolutionCampaignError("campaign exceeds offline authority")
        require_sha256(self.campaign_sha256, field="campaign_sha256")
        if self.campaign_sha256 != content_sha256(self.payload_without_hash()):
            raise EvolutionCampaignError("campaign content hash mismatch")

    @property
    def failure_memory(self) -> tuple[FailureMemory, ...]:
        return self.generations[-1].cumulative_failure_memory

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "schema_version": CAMPAIGN_SCHEMA_VERSION,
            "breeding_contract": BREEDING_CONTRACT,
            "semantic_config": self.config.semantic_payload(),
            "source_episode_set_sha256": self.source_episode_set_sha256,
            "seed_genome_ids": list(self.seed_genome_ids),
            "generations": [item.to_payload() for item in self.generations],
            "final_survivor_genome_ids": list(
                self.final_survivor_genome_ids
            ),
            "total_season_evaluations": self.total_season_evaluations,
            "evidence_classification": self.evidence_classification,
            "adaptive_authority": self.adaptive_authority,
            "automatic_promotion": self.automatic_promotion,
            "broker_clients_constructed": self.broker_clients_constructed,
            "orders_submitted": self.orders_submitted,
            "network_calls": self.network_calls,
            "environment_reads": self.environment_reads,
            "source_writes": self.source_writes,
            "github_writes": self.github_writes,
            "runtime_source_authority": self.runtime_source_authority,
            "worker_count_excluded_from_identity": True,
            "holdout_access": False,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["campaign_sha256"] = self.campaign_sha256
        return payload


def _breed_population(
    parents: tuple[ArenaGenome, ...],
    *,
    generation: int,
    config: CampaignConfig,
    seed_population: bool,
) -> tuple[tuple[ArenaGenome, ...], tuple[CandidateLineage, ...]]:
    if len(parents) > config.population_size:
        raise EvolutionCampaignError(
            "parent population exceeds configured population_size"
        )
    population: dict[str, ArenaGenome] = {
        item.genome_id: item for item in parents
    }
    lineage_by_id: dict[str, CandidateLineage] = {
        item.genome_id: _lineage(
            generation=generation,
            genome=item,
            birth_kind="SEED" if seed_population else "ELITE_CARRY",
            parent_genome_ids=() if seed_population else (item.genome_id,),
        )
        for item in parents
    }
    ordered_parents = tuple(sorted(parents, key=lambda item: item.genome_id))
    slot = len(population)
    while len(population) < config.population_size:
        accepted = False
        for attempt in range(MAX_UNIQUE_CHILD_ATTEMPTS_PER_SLOT):
            rng = random.Random(
                _derived_seed(
                    CAMPAIGN_SCHEMA_VERSION,
                    config.seed,
                    generation,
                    slot,
                    attempt,
                    [item.genome_id for item in ordered_parents],
                )
            )
            if len(ordered_parents) == 1:
                parent = ordered_parents[0]
                if isinstance(parent, GrammarGenome):
                    child, mutations = mutate_grammar_genome(
                        parent,
                        rng=rng,
                        search_prior=config.grammar_search_prior,
                    )
                else:
                    child, mutations = mutate_genome(parent, rng=rng)
                parent_ids = (parent.genome_id,)
                crossover_events: tuple[CrossoverEvent, ...] = ()
                birth_kind: BirthKind = "MUTATION"
            else:
                first_index, second_index = sorted(
                    rng.sample(range(len(ordered_parents)), k=2)
                )
                selected = (
                    ordered_parents[first_index],
                    ordered_parents[second_index],
                )
                if isinstance(selected[0], StrategyGenome) and isinstance(
                    selected[1], StrategyGenome
                ):
                    first = selected[0]
                    second = selected[1]
                    crossover_seed = rng.randrange(2**63)
                    crossed, crossover_events = crossover_genomes(
                        first,
                        second,
                        seed=crossover_seed,
                    )
                    child, mutations = mutate_genome(crossed, rng=rng)
                    parent_ids = tuple(item.genome_id for item in selected)
                    birth_kind = "CROSSOVER_MUTATION"
                else:
                    parent = selected[rng.randrange(2)]
                    if isinstance(parent, GrammarGenome):
                        child, mutations = mutate_grammar_genome(
                            parent,
                            rng=rng,
                            search_prior=config.grammar_search_prior,
                        )
                    else:
                        child, mutations = mutate_genome(parent, rng=rng)
                    parent_ids = (parent.genome_id,)
                    crossover_events = ()
                    birth_kind = "MUTATION"
            if child.genome_id in population:
                continue
            population[child.genome_id] = child
            lineage_by_id[child.genome_id] = _lineage(
                generation=generation,
                genome=child,
                birth_kind=birth_kind,
                parent_genome_ids=parent_ids,
                crossover_events=crossover_events,
                mutation_events=mutations,
            )
            accepted = True
            slot += 1
            break
        if not accepted:
            raise EvolutionCampaignError(
                "unable to create a unique bounded campaign population"
            )
    ordered_population = tuple(
        sorted(population.values(), key=lambda item: item.genome_id)
    )
    return (
        ordered_population,
        tuple(lineage_by_id[item.genome_id] for item in ordered_population),
    )


def _updated_failure_memory(
    existing: dict[str, FailureMemory],
    arena: MarketArenaRecord,
    *,
    generation: int,
) -> dict[str, FailureMemory]:
    updated = dict(existing)
    observed: dict[str, tuple[FailureSignature, int]] = {}
    for candidate in arena.candidate_results:
        for season in candidate.seasons:
            signature = season.failure_signature
            if signature.codes == ("NONE",):
                continue
            prior = observed.get(signature.signature_sha256)
            observed[signature.signature_sha256] = (
                signature,
                1 if prior is None else prior[1] + 1,
            )
    for signature_hash, (signature, count) in observed.items():
        prior = updated.get(signature_hash)
        updated[signature_hash] = FailureMemory(
            signature=signature,
            count=count if prior is None else prior.count + count,
            first_seen_generation=(
                generation if prior is None else prior.first_seen_generation
            ),
            last_seen_generation=generation,
        )
    return updated


def run_market_evolution_campaign(
    seed_genomes: Sequence[ArenaGenome],
    source_episodes: Sequence[Episode],
    *,
    config: CampaignConfig,
    world_config: WorldGenerationConfig,
    base_cost_schedule: TradingCostSchedule | None = None,
) -> MarketEvolutionCampaign:
    """Run a pure, deterministic breeding campaign over TRAIN+VALIDATION."""

    if not isinstance(config, CampaignConfig):
        raise EvolutionCampaignError("config must be CampaignConfig")
    if not isinstance(world_config, WorldGenerationConfig):
        raise EvolutionCampaignError(
            "world_config must be WorldGenerationConfig"
        )
    if any(not is_arena_genome(item) for item in seed_genomes):
        raise EvolutionCampaignError("seed genomes contain an invalid item")
    seeds = tuple(sorted(seed_genomes, key=lambda item: item.genome_id))
    if not seeds:
        raise EvolutionCampaignError("seed genomes cannot be empty")
    seed_ids = tuple(item.genome_id for item in seeds)
    if len(seed_ids) != len(set(seed_ids)):
        raise EvolutionCampaignError("seed genome IDs are duplicated")
    if len(seeds) > config.population_size:
        raise EvolutionCampaignError(
            "seed genome count exceeds configured population_size"
        )
    if any(not isinstance(item, Episode) for item in source_episodes):
        raise EvolutionCampaignError("source episodes contain an invalid item")
    episodes = tuple(sorted(source_episodes, key=lambda item: item.episode_id))
    if not episodes:
        raise EvolutionCampaignError("source episodes cannot be empty")
    if any(item.split == "holdout" for item in episodes):
        raise EvolutionCampaignError("holdout access is forbidden in campaigns")
    if {item.split for item in episodes} != {"train", "validation"}:
        raise EvolutionCampaignError(
            "campaign sources must cover train and validation"
        )

    parents = seeds
    failure_memory: dict[str, FailureMemory] = {}
    generation_records: list[CampaignGeneration] = []
    source_episode_set_sha256: str | None = None
    arena_config = ArenaConfig(
        survivor_count=config.survivor_count,
        workers=config.workers,
        starting_equity=config.starting_equity,
        blowup_drawdown_pct=config.blowup_drawdown_pct,
        maximum_population=config.population_size,
        maximum_worlds=config.world_count,
        maximum_season_evaluations=(
            config.population_size * config.world_count
        ),
    )

    for generation in range(1, config.generations + 1):
        population, lineage = _breed_population(
            parents,
            generation=generation,
            config=config,
            seed_population=generation == 1,
        )
        generation_world_config = replace(
            world_config,
            seed=_derived_seed(
                CAMPAIGN_SCHEMA_VERSION,
                config.seed,
                generation,
                [item.genome_id for item in parents],
            ),
            world_count=config.world_count,
        )
        world_set = build_market_worlds(
            episodes,
            config=generation_world_config,
            base_cost_schedule=base_cost_schedule,
        )
        if source_episode_set_sha256 is None:
            source_episode_set_sha256 = world_set.source_episode_set_sha256
        elif source_episode_set_sha256 != world_set.source_episode_set_sha256:
            raise EvolutionCampaignError(
                "campaign source episode binding changed between generations"
            )
        arena = evaluate_market_arena(
            population,
            world_set,
            config=arena_config,
        )
        failure_memory = _updated_failure_memory(
            failure_memory,
            arena,
            generation=generation,
        )
        material = {
            "generation": generation,
            "parent_genome_ids": [item.genome_id for item in parents],
            "population": [item.to_payload() for item in population],
            "lineage": [item.to_payload() for item in lineage],
            "world_set": world_set.to_payload(),
            "arena": arena.to_payload(),
            "cumulative_failure_memory": [
                item.to_payload()
                for _, item in sorted(failure_memory.items())
            ],
        }
        record = CampaignGeneration(
            generation=generation,
            parent_genome_ids=tuple(item.genome_id for item in parents),
            population=population,
            lineage=lineage,
            world_set=world_set,
            arena=arena,
            cumulative_failure_memory=tuple(
                item for _, item in sorted(failure_memory.items())
            ),
            generation_sha256=content_sha256(material),
        )
        generation_records.append(record)
        population_by_id = {item.genome_id: item for item in population}
        parents = tuple(
            population_by_id[item.genome_id] for item in arena.survivors
        )

    if source_episode_set_sha256 is None:
        raise EvolutionCampaignError("campaign did not produce a world set")
    final_survivors = generation_records[-1].survivor_genome_ids
    material = {
        "schema_version": CAMPAIGN_SCHEMA_VERSION,
        "breeding_contract": BREEDING_CONTRACT,
        "semantic_config": config.semantic_payload(),
        "source_episode_set_sha256": source_episode_set_sha256,
        "seed_genome_ids": list(seed_ids),
        "generations": [item.to_payload() for item in generation_records],
        "final_survivor_genome_ids": list(final_survivors),
        "total_season_evaluations": config.total_season_evaluations,
        "evidence_classification": WORLD_EVIDENCE_CLASSIFICATION,
        "adaptive_authority": "SHADOW_ONLY",
        "automatic_promotion": False,
        "broker_clients_constructed": 0,
        "orders_submitted": 0,
        "network_calls": 0,
        "environment_reads": 0,
        "source_writes": 0,
        "github_writes": 0,
        "runtime_source_authority": "NONE",
        "worker_count_excluded_from_identity": True,
        "holdout_access": False,
    }
    return MarketEvolutionCampaign(
        config=config,
        source_episode_set_sha256=source_episode_set_sha256,
        seed_genome_ids=seed_ids,
        generations=tuple(generation_records),
        final_survivor_genome_ids=final_survivors,
        total_season_evaluations=config.total_season_evaluations,
        campaign_sha256=content_sha256(material),
    )
