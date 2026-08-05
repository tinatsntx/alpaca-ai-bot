"""Bounded, deterministic parallel evaluation across simulated market worlds."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
import math
from typing import Literal, Sequence

from .costs import money_to_cents
from .domain import (
    EvolutionContractError,
    StrategyGenome,
    content_sha256,
    require_finite,
    require_identifier,
    require_int,
    require_sha256,
)
from .evaluator import EvaluationConfig, evaluate_split
from .grammar import (
    ArenaGenome,
    GrammarGenome,
    grammar_distance_bps,
    is_arena_genome,
)
from .worlds import (
    MarketWorld,
    MarketWorldSet,
    WORLD_EVIDENCE_CLASSIFICATION,
)


ARENA_SCHEMA_VERSION = "MARKET_EVOLUTION_ARENA_V2"
ARENA_FITNESS_CONTRACT = "ROBUST_PRETAX_AFTER_COST_FITNESS_V1"
MAX_ARENA_POPULATION = 4_096
MAX_ARENA_WORLDS = 4_096
MAX_ARENA_SEASON_EVALUATIONS = 1_000_000
MAX_ARENA_SURVIVORS = 256
MAX_ARENA_WORKERS = 32


class MarketArenaError(EvolutionContractError):
    """Market-arena input or immutable result violated its fixed contract."""


def _round_decimal(value: Decimal) -> int:
    return int(value.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _round_div(numerator: int, denominator: int) -> int:
    if denominator <= 0:
        raise MarketArenaError("deterministic division denominator must be positive")
    return _round_decimal(Decimal(numerator) / Decimal(denominator))


def _ratio_bps(numerator: int, denominator: int) -> int:
    return _round_div(numerator * 10_000, denominator)


def _drawdown_bps(value_pct: float) -> int:
    return _round_decimal(Decimal(str(value_pct)) * Decimal(100))


@dataclass(frozen=True, slots=True)
class ArenaConfig:
    """Bounded execution controls; worker count is excluded from result identity."""

    survivor_count: int = 3
    workers: int = 1
    starting_equity: float = 100_000.0
    blowup_drawdown_pct: float = 95.0
    maximum_population: int = MAX_ARENA_POPULATION
    maximum_worlds: int = MAX_ARENA_WORLDS
    maximum_season_evaluations: int = MAX_ARENA_SEASON_EVALUATIONS

    def __post_init__(self) -> None:
        for name, value, minimum, maximum in (
            ("survivor_count", self.survivor_count, 1, MAX_ARENA_SURVIVORS),
            ("workers", self.workers, 1, MAX_ARENA_WORKERS),
            (
                "maximum_population",
                self.maximum_population,
                1,
                MAX_ARENA_POPULATION,
            ),
            ("maximum_worlds", self.maximum_worlds, 1, MAX_ARENA_WORLDS),
            (
                "maximum_season_evaluations",
                self.maximum_season_evaluations,
                1,
                MAX_ARENA_SEASON_EVALUATIONS,
            ),
        ):
            result = require_int(value, field=name)
            if not minimum <= result <= maximum:
                raise MarketArenaError(
                    f"{name} must be between {minimum} and {maximum}"
                )
        if (
            isinstance(self.starting_equity, bool)
            or not isinstance(self.starting_equity, (float, int))
            or not math.isfinite(self.starting_equity)
            or self.starting_equity <= 0
        ):
            raise MarketArenaError("starting_equity must be positive and finite")
        drawdown = require_finite(
            self.blowup_drawdown_pct,
            field="blowup_drawdown_pct",
        )
        if not 0 < drawdown <= 100:
            raise MarketArenaError("blowup_drawdown_pct must be in (0, 100]")

    def semantic_payload(self) -> dict[str, object]:
        """Return only result-affecting values, excluding worker count."""

        return {
            "schema_version": ARENA_SCHEMA_VERSION,
            "fitness_contract": ARENA_FITNESS_CONTRACT,
            "survivor_count": self.survivor_count,
            "starting_equity": round(float(self.starting_equity), 8),
            "blowup_drawdown_pct": round(float(self.blowup_drawdown_pct), 8),
        }


FailureCode = Literal[
    "NONE",
    "NO_TRADES",
    "TRAIN_BLOWUP",
    "VALIDATION_BLOWUP",
]


@dataclass(frozen=True, slots=True)
class FailureSignature:
    """Shared structured failure identity without exception text or hidden state."""

    codes: tuple[FailureCode, ...]
    train_trade_count: int
    validation_trade_count: int
    maximum_drawdown_bucket_bps: int
    signature_sha256: str

    def __post_init__(self) -> None:
        allowed = {
            "NONE",
            "NO_TRADES",
            "TRAIN_BLOWUP",
            "VALIDATION_BLOWUP",
        }
        if (
            not isinstance(self.codes, tuple)
            or not self.codes
            or any(code not in allowed for code in self.codes)
            or tuple(sorted(self.codes)) != self.codes
            or len(set(self.codes)) != len(self.codes)
        ):
            raise MarketArenaError("failure signature codes are invalid")
        if "NONE" in self.codes and self.codes != ("NONE",):
            raise MarketArenaError("NONE cannot accompany a failure code")
        for name in ("train_trade_count", "validation_trade_count"):
            if require_int(getattr(self, name), field=name) < 0:
                raise MarketArenaError("failure trade count cannot be negative")
        drawdown = require_int(
            self.maximum_drawdown_bucket_bps,
            field="maximum_drawdown_bucket_bps",
        )
        if not 0 <= drawdown <= 10_000:
            raise MarketArenaError("failure drawdown bucket is invalid")
        require_sha256(self.signature_sha256, field="signature_sha256")
        if self.signature_sha256 != content_sha256(self.payload_without_hash()):
            raise MarketArenaError("failure signature content hash mismatch")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "codes": list(self.codes),
            "train_trade_count": self.train_trade_count,
            "validation_trade_count": self.validation_trade_count,
            "maximum_drawdown_bucket_bps": self.maximum_drawdown_bucket_bps,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["signature_sha256"] = self.signature_sha256
        return payload


@dataclass(frozen=True, slots=True)
class ArenaSeasonResult:
    """One independently reset candidate/world season."""

    season_id: str
    genome_id: str
    world_id: str
    world_sha256: str
    arena_contract_sha256: str
    train_gross_pnl_cents: int
    validation_gross_pnl_cents: int
    train_cost_cents: int
    validation_cost_cents: int
    train_net_pnl_cents: int
    validation_net_pnl_cents: int
    pre_tax_net_profit_cents: int
    maximum_drawdown_bps: int
    train_trade_count: int
    validation_trade_count: int
    survived: bool
    failure_signature: FailureSignature
    season_sha256: str

    def __post_init__(self) -> None:
        require_identifier(self.season_id, field="season_id")
        require_identifier(self.genome_id, field="genome_id")
        require_identifier(self.world_id, field="world_id")
        require_sha256(self.world_sha256, field="world_sha256")
        require_sha256(self.arena_contract_sha256, field="arena_contract_sha256")
        require_sha256(self.season_sha256, field="season_sha256")
        for name in (
            "train_gross_pnl_cents",
            "validation_gross_pnl_cents",
            "train_cost_cents",
            "validation_cost_cents",
            "train_net_pnl_cents",
            "validation_net_pnl_cents",
            "pre_tax_net_profit_cents",
            "maximum_drawdown_bps",
            "train_trade_count",
            "validation_trade_count",
        ):
            require_int(getattr(self, name), field=name)
        if self.train_cost_cents < 0 or self.validation_cost_cents < 0:
            raise MarketArenaError("season trading costs cannot be negative")
        if not 0 <= self.maximum_drawdown_bps <= 10_000:
            raise MarketArenaError("season drawdown is invalid")
        if self.train_trade_count < 0 or self.validation_trade_count < 0:
            raise MarketArenaError("season trade count is invalid")
        if type(self.survived) is not bool:
            raise MarketArenaError("season survived must be boolean")
        if not isinstance(self.failure_signature, FailureSignature):
            raise MarketArenaError("season failure signature is invalid")
        if (
            self.train_net_pnl_cents
            != self.train_gross_pnl_cents - self.train_cost_cents
            or self.validation_net_pnl_cents
            != self.validation_gross_pnl_cents - self.validation_cost_cents
            or self.pre_tax_net_profit_cents
            != self.train_net_pnl_cents + self.validation_net_pnl_cents
        ):
            raise MarketArenaError("season gross-cost-net identity is invalid")
        expected_hash = content_sha256(self.payload_without_identity())
        if self.season_sha256 != expected_hash:
            raise MarketArenaError("season content hash mismatch")
        if self.season_id != f"season-{expected_hash[:20]}":
            raise MarketArenaError("season ID is not content-addressed")

    def payload_without_identity(self) -> dict[str, object]:
        return {
            "schema_version": ARENA_SCHEMA_VERSION,
            "genome_id": self.genome_id,
            "world_id": self.world_id,
            "world_sha256": self.world_sha256,
            "arena_contract_sha256": self.arena_contract_sha256,
            "train_gross_pnl_cents": self.train_gross_pnl_cents,
            "validation_gross_pnl_cents": self.validation_gross_pnl_cents,
            "train_cost_cents": self.train_cost_cents,
            "validation_cost_cents": self.validation_cost_cents,
            "train_net_pnl_cents": self.train_net_pnl_cents,
            "validation_net_pnl_cents": self.validation_net_pnl_cents,
            "pre_tax_net_profit_cents": self.pre_tax_net_profit_cents,
            "maximum_drawdown_bps": self.maximum_drawdown_bps,
            "train_trade_count": self.train_trade_count,
            "validation_trade_count": self.validation_trade_count,
            "survived": self.survived,
            "failure_signature": self.failure_signature.to_payload(),
            "tax_estimate_included": False,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_identity()
        payload["season_id"] = self.season_id
        payload["season_sha256"] = self.season_sha256
        return payload


@dataclass(frozen=True, slots=True)
class ArenaCandidateResult:
    """Robust aggregate fitness across every independently reset world."""

    genome_id: str
    world_set_sha256: str
    arena_contract_sha256: str
    seasons: tuple[ArenaSeasonResult, ...]
    mean_net_profit_cents: int
    median_net_profit_cents: int
    worst_tail_mean_net_profit_cents: int
    mean_net_return_bps: int
    median_net_return_bps: int
    worst_tail_return_bps: int
    mean_drawdown_bps: int
    worst_drawdown_bps: int
    survival_rate_bps: int
    positive_season_rate_bps: int
    consistency_bps: int
    robust_fitness: int
    candidate_result_sha256: str
    fitness_contract: str = ARENA_FITNESS_CONTRACT

    def __post_init__(self) -> None:
        require_identifier(self.genome_id, field="arena genome_id")
        require_sha256(self.world_set_sha256, field="world_set_sha256")
        require_sha256(self.arena_contract_sha256, field="arena_contract_sha256")
        require_sha256(
            self.candidate_result_sha256,
            field="candidate_result_sha256",
        )
        if (
            not isinstance(self.seasons, tuple)
            or not self.seasons
            or any(not isinstance(item, ArenaSeasonResult) for item in self.seasons)
        ):
            raise MarketArenaError("candidate seasons must be a nonempty tuple")
        if any(item.genome_id != self.genome_id for item in self.seasons):
            raise MarketArenaError("candidate season genome binding differs")
        world_ids = tuple(item.world_id for item in self.seasons)
        if len(set(world_ids)) != len(world_ids):
            raise MarketArenaError("candidate has duplicate world seasons")
        for name in (
            "mean_net_profit_cents",
            "median_net_profit_cents",
            "worst_tail_mean_net_profit_cents",
            "mean_net_return_bps",
            "median_net_return_bps",
            "worst_tail_return_bps",
            "mean_drawdown_bps",
            "worst_drawdown_bps",
            "survival_rate_bps",
            "positive_season_rate_bps",
            "consistency_bps",
            "robust_fitness",
        ):
            require_int(getattr(self, name), field=name)
        for name in (
            "mean_drawdown_bps",
            "worst_drawdown_bps",
            "survival_rate_bps",
            "positive_season_rate_bps",
            "consistency_bps",
        ):
            if not 0 <= getattr(self, name) <= 10_000:
                raise MarketArenaError(f"{name} must be between 0 and 10000")
        if self.fitness_contract != ARENA_FITNESS_CONTRACT:
            raise MarketArenaError("arena fitness contract is unsupported")
        if self.candidate_result_sha256 != content_sha256(
            self.payload_without_hash()
        ):
            raise MarketArenaError("candidate arena result content hash mismatch")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "schema_version": ARENA_SCHEMA_VERSION,
            "genome_id": self.genome_id,
            "world_set_sha256": self.world_set_sha256,
            "arena_contract_sha256": self.arena_contract_sha256,
            "seasons": [
                item.to_payload()
                for item in sorted(self.seasons, key=lambda value: value.world_id)
            ],
            "mean_net_profit_cents": self.mean_net_profit_cents,
            "median_net_profit_cents": self.median_net_profit_cents,
            "worst_tail_mean_net_profit_cents": (
                self.worst_tail_mean_net_profit_cents
            ),
            "mean_net_return_bps": self.mean_net_return_bps,
            "median_net_return_bps": self.median_net_return_bps,
            "worst_tail_return_bps": self.worst_tail_return_bps,
            "mean_drawdown_bps": self.mean_drawdown_bps,
            "worst_drawdown_bps": self.worst_drawdown_bps,
            "survival_rate_bps": self.survival_rate_bps,
            "positive_season_rate_bps": self.positive_season_rate_bps,
            "consistency_bps": self.consistency_bps,
            "robust_fitness": self.robust_fitness,
            "fitness_contract": self.fitness_contract,
            "tax_estimate_included": False,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["candidate_result_sha256"] = self.candidate_result_sha256
        return payload


@dataclass(frozen=True, slots=True)
class ArenaSurvivor:
    genome_id: str
    role: Literal["PERFORMANCE_CHAMPION", "NOVELTY_SURVIVOR"]
    robust_fitness: int
    novelty_score_bps: int

    def __post_init__(self) -> None:
        require_identifier(self.genome_id, field="survivor genome_id")
        if self.role not in ("PERFORMANCE_CHAMPION", "NOVELTY_SURVIVOR"):
            raise MarketArenaError("arena survivor role is invalid")
        require_int(self.robust_fitness, field="survivor robust_fitness")
        novelty = require_int(
            self.novelty_score_bps,
            field="survivor novelty_score_bps",
        )
        if novelty < 0:
            raise MarketArenaError("survivor novelty score cannot be negative")

    def to_payload(self) -> dict[str, object]:
        return {
            "genome_id": self.genome_id,
            "role": self.role,
            "robust_fitness": self.robust_fitness,
            "novelty_score_bps": self.novelty_score_bps,
        }


@dataclass(frozen=True, slots=True)
class MarketArenaRecord:
    """Immutable arena result with no execution or promotion authority."""

    world_set_sha256: str
    arena_contract_sha256: str
    candidate_results: tuple[ArenaCandidateResult, ...]
    survivors: tuple[ArenaSurvivor, ...]
    champion_genome_id: str
    arena_sha256: str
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
        require_sha256(self.world_set_sha256, field="world_set_sha256")
        require_sha256(self.arena_contract_sha256, field="arena_contract_sha256")
        require_identifier(self.champion_genome_id, field="champion_genome_id")
        require_sha256(self.arena_sha256, field="arena_sha256")
        if (
            not isinstance(self.candidate_results, tuple)
            or not self.candidate_results
            or any(
                not isinstance(item, ArenaCandidateResult)
                for item in self.candidate_results
            )
        ):
            raise MarketArenaError("arena candidate results are invalid")
        if (
            not isinstance(self.survivors, tuple)
            or not self.survivors
            or any(not isinstance(item, ArenaSurvivor) for item in self.survivors)
        ):
            raise MarketArenaError("arena survivors are invalid")
        champion_roles = tuple(
            item
            for item in self.survivors
            if item.role == "PERFORMANCE_CHAMPION"
        )
        if (
            len(champion_roles) != 1
            or champion_roles[0].genome_id != self.champion_genome_id
        ):
            raise MarketArenaError("arena must preserve exactly one champion")
        candidate_ids = {item.genome_id for item in self.candidate_results}
        survivor_ids = tuple(item.genome_id for item in self.survivors)
        if (
            not set(survivor_ids) <= candidate_ids
            or len(set(survivor_ids)) != len(survivor_ids)
        ):
            raise MarketArenaError("arena survivors differ from candidate population")
        if (
            self.evidence_classification != WORLD_EVIDENCE_CLASSIFICATION
            or self.adaptive_authority != "SHADOW_ONLY"
            or self.automatic_promotion is not False
            or self.runtime_source_authority != "NONE"
        ):
            raise MarketArenaError("arena record exceeds shadow authority")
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
            raise MarketArenaError("arena record exceeds offline authority")
        if self.arena_sha256 != content_sha256(self.payload_without_hash()):
            raise MarketArenaError("arena record content hash mismatch")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "schema_version": ARENA_SCHEMA_VERSION,
            "fitness_contract": ARENA_FITNESS_CONTRACT,
            "world_set_sha256": self.world_set_sha256,
            "arena_contract_sha256": self.arena_contract_sha256,
            "candidate_results": [
                item.to_payload()
                for item in sorted(
                    self.candidate_results,
                    key=lambda value: value.genome_id,
                )
            ],
            "survivors": [item.to_payload() for item in self.survivors],
            "champion_genome_id": self.champion_genome_id,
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
            "tax_estimate_included": False,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["arena_sha256"] = self.arena_sha256
        return payload


def _failure_signature(
    *,
    train_blown_up: bool,
    validation_blown_up: bool,
    train_trade_count: int,
    validation_trade_count: int,
    maximum_drawdown_bps: int,
) -> FailureSignature:
    codes: list[FailureCode] = []
    if train_blown_up:
        codes.append("TRAIN_BLOWUP")
    if validation_blown_up:
        codes.append("VALIDATION_BLOWUP")
    if train_trade_count + validation_trade_count == 0:
        codes.append("NO_TRADES")
    if not codes:
        codes.append("NONE")
    ordered_codes = tuple(sorted(codes))
    drawdown_bucket = min(10_000, (maximum_drawdown_bps // 500) * 500)
    payload = {
        "codes": list(ordered_codes),
        "train_trade_count": train_trade_count,
        "validation_trade_count": validation_trade_count,
        "maximum_drawdown_bucket_bps": drawdown_bucket,
    }
    return FailureSignature(
        codes=ordered_codes,
        train_trade_count=train_trade_count,
        validation_trade_count=validation_trade_count,
        maximum_drawdown_bucket_bps=drawdown_bucket,
        signature_sha256=content_sha256(payload),
    )


def _evaluate_season(
    genome: ArenaGenome,
    world: MarketWorld,
    *,
    arena_contract_sha256: str,
    config: ArenaConfig,
) -> ArenaSeasonResult:
    evaluation_config = EvaluationConfig(
        starting_equity=config.starting_equity,
        cost_schedule=world.cost_schedule,
        blowup_drawdown_pct=config.blowup_drawdown_pct,
        minimum_validation_trades=0,
    )
    train = evaluate_split(
        genome,
        world.episodes,
        split="train",
        config=evaluation_config,
    )
    validation = evaluate_split(
        genome,
        world.episodes,
        split="validation",
        config=evaluation_config,
    )
    maximum_drawdown = max(
        _drawdown_bps(train.max_drawdown_pct),
        _drawdown_bps(validation.max_drawdown_pct),
    )
    signature = _failure_signature(
        train_blown_up=train.blown_up,
        validation_blown_up=validation.blown_up,
        train_trade_count=train.trade_count,
        validation_trade_count=validation.trade_count,
        maximum_drawdown_bps=maximum_drawdown,
    )
    payload = {
        "schema_version": ARENA_SCHEMA_VERSION,
        "genome_id": genome.genome_id,
        "world_id": world.world_id,
        "world_sha256": world.world_sha256,
        "arena_contract_sha256": arena_contract_sha256,
        "train_gross_pnl_cents": train.gross_pnl_cents,
        "validation_gross_pnl_cents": validation.gross_pnl_cents,
        "train_cost_cents": train.total_trading_cost_cents,
        "validation_cost_cents": validation.total_trading_cost_cents,
        "train_net_pnl_cents": train.net_pnl_cents,
        "validation_net_pnl_cents": validation.net_pnl_cents,
        "pre_tax_net_profit_cents": train.net_pnl_cents + validation.net_pnl_cents,
        "maximum_drawdown_bps": maximum_drawdown,
        "train_trade_count": train.trade_count,
        "validation_trade_count": validation.trade_count,
        "survived": not train.blown_up and not validation.blown_up,
        "failure_signature": signature.to_payload(),
        "tax_estimate_included": False,
    }
    season_hash = content_sha256(payload)
    return ArenaSeasonResult(
        season_id=f"season-{season_hash[:20]}",
        genome_id=genome.genome_id,
        world_id=world.world_id,
        world_sha256=world.world_sha256,
        arena_contract_sha256=arena_contract_sha256,
        train_gross_pnl_cents=train.gross_pnl_cents,
        validation_gross_pnl_cents=validation.gross_pnl_cents,
        train_cost_cents=train.total_trading_cost_cents,
        validation_cost_cents=validation.total_trading_cost_cents,
        train_net_pnl_cents=train.net_pnl_cents,
        validation_net_pnl_cents=validation.net_pnl_cents,
        pre_tax_net_profit_cents=(
            train.net_pnl_cents + validation.net_pnl_cents
        ),
        maximum_drawdown_bps=maximum_drawdown,
        train_trade_count=train.trade_count,
        validation_trade_count=validation.trade_count,
        survived=not train.blown_up and not validation.blown_up,
        failure_signature=signature,
        season_sha256=season_hash,
    )


def _median(values: Sequence[int]) -> int:
    ordered = sorted(values)
    midpoint = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[midpoint]
    return _round_div(ordered[midpoint - 1] + ordered[midpoint], 2)


def _aggregate_candidate(
    genome: ArenaGenome,
    seasons: Sequence[ArenaSeasonResult],
    *,
    world_set_sha256: str,
    arena_contract_sha256: str,
    starting_equity_cents: int,
) -> ArenaCandidateResult:
    ordered = tuple(sorted(seasons, key=lambda item: item.world_id))
    profits = tuple(item.pre_tax_net_profit_cents for item in ordered)
    return_bps = tuple(
        _ratio_bps(value, starting_equity_cents) for value in profits
    )
    mean_profit = _round_div(sum(profits), len(profits))
    median_profit = _median(profits)
    tail_count = max(1, (len(profits) + 9) // 10)
    tail_profit = _round_div(sum(sorted(profits)[:tail_count]), tail_count)
    mean_return = _round_div(sum(return_bps), len(return_bps))
    median_return = _median(return_bps)
    tail_return = _round_div(sum(sorted(return_bps)[:tail_count]), tail_count)
    mean_drawdown = _round_div(
        sum(item.maximum_drawdown_bps for item in ordered),
        len(ordered),
    )
    worst_drawdown = max(item.maximum_drawdown_bps for item in ordered)
    survival_rate = _ratio_bps(
        sum(1 for item in ordered if item.survived),
        len(ordered),
    )
    positive_rate = _ratio_bps(
        sum(1 for value in profits if value > 0),
        len(ordered),
    )
    mean_absolute_deviation = _round_div(
        sum(abs(value - median_return) for value in return_bps),
        len(return_bps),
    )
    consistency = max(0, 10_000 - mean_absolute_deviation)
    robust_fitness = (
        mean_return
        + (2 * median_return)
        + (2 * tail_return)
        - mean_drawdown
        - worst_drawdown
        + survival_rate
        + consistency
        + (positive_rate // 2)
    )
    payload = {
        "schema_version": ARENA_SCHEMA_VERSION,
        "genome_id": genome.genome_id,
        "world_set_sha256": world_set_sha256,
        "arena_contract_sha256": arena_contract_sha256,
        "seasons": [item.to_payload() for item in ordered],
        "mean_net_profit_cents": mean_profit,
        "median_net_profit_cents": median_profit,
        "worst_tail_mean_net_profit_cents": tail_profit,
        "mean_net_return_bps": mean_return,
        "median_net_return_bps": median_return,
        "worst_tail_return_bps": tail_return,
        "mean_drawdown_bps": mean_drawdown,
        "worst_drawdown_bps": worst_drawdown,
        "survival_rate_bps": survival_rate,
        "positive_season_rate_bps": positive_rate,
        "consistency_bps": consistency,
        "robust_fitness": robust_fitness,
        "fitness_contract": ARENA_FITNESS_CONTRACT,
        "tax_estimate_included": False,
    }
    result_hash = content_sha256(payload)
    return ArenaCandidateResult(
        genome_id=genome.genome_id,
        world_set_sha256=world_set_sha256,
        arena_contract_sha256=arena_contract_sha256,
        seasons=ordered,
        mean_net_profit_cents=mean_profit,
        median_net_profit_cents=median_profit,
        worst_tail_mean_net_profit_cents=tail_profit,
        mean_net_return_bps=mean_return,
        median_net_return_bps=median_return,
        worst_tail_return_bps=tail_return,
        mean_drawdown_bps=mean_drawdown,
        worst_drawdown_bps=worst_drawdown,
        survival_rate_bps=survival_rate,
        positive_season_rate_bps=positive_rate,
        consistency_bps=consistency,
        robust_fitness=robust_fitness,
        candidate_result_sha256=result_hash,
    )


_GENOME_NUMERIC_BOUNDS: dict[str, tuple[int, int]] = {
    "opening_range_bars": (2, 60),
    "breakout_buffer_bps": (0, 500),
    "retest_tolerance_bps": (0, 500),
    "stop_loss_bps": (10, 5_000),
    "take_profit_bps": (10, 10_000),
    "max_hold_bars": (1, 200),
    "cooldown_bars": (0, 100),
    "risk_fraction_bps": (1, 10_000),
    "leverage_bps": (10_000, 40_000),
}


def _genome_distance_bps(first: ArenaGenome, second: ArenaGenome) -> int:
    if isinstance(first, GrammarGenome) and isinstance(second, GrammarGenome):
        return grammar_distance_bps(first, second)
    if type(first) is not type(second):
        return 10_000
    if not isinstance(first, StrategyGenome) or not isinstance(second, StrategyGenome):
        raise MarketArenaError("arena genome family is invalid")
    components = [10_000 if first.entry_style != second.entry_style else 0]
    for field, (lower, upper) in _GENOME_NUMERIC_BOUNDS.items():
        components.append(
            _ratio_bps(
                abs(getattr(first, field) - getattr(second, field)),
                upper - lower,
            )
        )
    return _round_div(sum(components), len(components))


def _novelty_scores(genomes: Sequence[ArenaGenome]) -> dict[str, int]:
    ordered = tuple(sorted(genomes, key=lambda item: item.genome_id))
    if len(ordered) == 1:
        return {ordered[0].genome_id: 0}
    return {
        genome.genome_id: _round_div(
            sum(
                _genome_distance_bps(genome, other)
                for other in ordered
                if other.genome_id != genome.genome_id
            ),
            len(ordered) - 1,
        )
        for genome in ordered
    }


def evaluate_market_arena(
    genomes: Sequence[ArenaGenome],
    world_set: MarketWorldSet,
    *,
    config: ArenaConfig | None = None,
) -> MarketArenaRecord:
    """Evaluate candidates across every world with deterministic parallelism."""

    arena_config = config or ArenaConfig()
    if not isinstance(arena_config, ArenaConfig):
        raise MarketArenaError("config must be ArenaConfig")
    if not isinstance(world_set, MarketWorldSet):
        raise MarketArenaError("world_set must be MarketWorldSet")
    if any(not is_arena_genome(item) for item in genomes):
        raise MarketArenaError("arena candidates contain an invalid item")
    candidates = tuple(sorted(genomes, key=lambda item: item.genome_id))
    if not candidates:
        raise MarketArenaError("arena candidates cannot be empty")
    candidate_ids = tuple(item.genome_id for item in candidates)
    if len(candidate_ids) != len(set(candidate_ids)):
        raise MarketArenaError("arena candidate genome IDs are duplicated")
    if len(candidates) > arena_config.maximum_population:
        raise MarketArenaError("arena population exceeds its configured bound")
    worlds = tuple(sorted(world_set.worlds, key=lambda item: item.world_id))
    if len(worlds) > arena_config.maximum_worlds:
        raise MarketArenaError("arena world count exceeds its configured bound")
    evaluation_count = len(candidates) * len(worlds)
    if evaluation_count > arena_config.maximum_season_evaluations:
        raise MarketArenaError("arena season evaluation count exceeds its fixed bound")
    if arena_config.survivor_count > len(candidates):
        raise MarketArenaError("survivor_count exceeds the candidate population")

    arena_contract_sha256 = content_sha256(
        {
            "semantic_config": arena_config.semantic_payload(),
            "world_set_sha256": world_set.world_set_sha256,
        }
    )
    tasks = tuple((candidate, world) for candidate in candidates for world in worlds)

    def run_task(task: tuple[ArenaGenome, MarketWorld]) -> ArenaSeasonResult:
        candidate, world = task
        return _evaluate_season(
            candidate,
            world,
            arena_contract_sha256=arena_contract_sha256,
            config=arena_config,
        )

    if arena_config.workers == 1:
        season_results = tuple(run_task(task) for task in tasks)
    else:
        with ThreadPoolExecutor(max_workers=arena_config.workers) as executor:
            season_results = tuple(executor.map(run_task, tasks))

    by_candidate: dict[str, list[ArenaSeasonResult]] = {
        candidate.genome_id: [] for candidate in candidates
    }
    for result in season_results:
        by_candidate[result.genome_id].append(result)
    starting_equity_cents = money_to_cents(arena_config.starting_equity)
    candidate_results = tuple(
        _aggregate_candidate(
            candidate,
            by_candidate[candidate.genome_id],
            world_set_sha256=world_set.world_set_sha256,
            arena_contract_sha256=arena_contract_sha256,
            starting_equity_cents=starting_equity_cents,
        )
        for candidate in candidates
    )
    ranked = sorted(
        candidate_results,
        key=lambda item: (-item.robust_fitness, item.genome_id),
    )
    novelty = _novelty_scores(candidates)
    champion = ranked[0]
    survivors = [
        ArenaSurvivor(
            genome_id=champion.genome_id,
            role="PERFORMANCE_CHAMPION",
            robust_fitness=champion.robust_fitness,
            novelty_score_bps=novelty[champion.genome_id],
        )
    ]
    remaining = sorted(
        ranked[1:],
        key=lambda item: (
            -novelty[item.genome_id],
            -item.robust_fitness,
            item.genome_id,
        ),
    )
    survivors.extend(
        ArenaSurvivor(
            genome_id=item.genome_id,
            role="NOVELTY_SURVIVOR",
            robust_fitness=item.robust_fitness,
            novelty_score_bps=novelty[item.genome_id],
        )
        for item in remaining[: arena_config.survivor_count - 1]
    )
    survivor_tuple = tuple(survivors)
    payload = {
        "schema_version": ARENA_SCHEMA_VERSION,
        "fitness_contract": ARENA_FITNESS_CONTRACT,
        "world_set_sha256": world_set.world_set_sha256,
        "arena_contract_sha256": arena_contract_sha256,
        "candidate_results": [
            item.to_payload()
            for item in sorted(candidate_results, key=lambda value: value.genome_id)
        ],
        "survivors": [item.to_payload() for item in survivor_tuple],
        "champion_genome_id": champion.genome_id,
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
        "tax_estimate_included": False,
    }
    return MarketArenaRecord(
        world_set_sha256=world_set.world_set_sha256,
        arena_contract_sha256=arena_contract_sha256,
        candidate_results=candidate_results,
        survivors=survivor_tuple,
        champion_genome_id=champion.genome_id,
        arena_sha256=content_sha256(payload),
    )


__all__ = [
    "ARENA_FITNESS_CONTRACT",
    "ARENA_SCHEMA_VERSION",
    "ArenaCandidateResult",
    "ArenaConfig",
    "ArenaSeasonResult",
    "ArenaSurvivor",
    "FailureSignature",
    "MAX_ARENA_POPULATION",
    "MAX_ARENA_SEASON_EVALUATIONS",
    "MAX_ARENA_SURVIVORS",
    "MAX_ARENA_WORKERS",
    "MAX_ARENA_WORLDS",
    "MarketArenaError",
    "MarketArenaRecord",
    "evaluate_market_arena",
]
