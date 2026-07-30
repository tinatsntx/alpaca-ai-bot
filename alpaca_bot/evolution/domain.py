from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from hashlib import sha256
import json
import math
import re
from typing import Any, Literal, Mapping

from .costs import AnnualAfterTaxEstimate, TradingCostBreakdown


_IDENTIFIER = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
SplitName = Literal["train", "validation", "holdout"]
EntryStyle = Literal["breakout", "retest"]


class EvolutionContractError(ValueError):
    """Raised when an evolution artifact violates a deterministic contract."""


def canonical_json(value: object) -> str:
    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise EvolutionContractError("value is not canonical JSON") from exc


def content_sha256(value: object) -> str:
    return sha256(canonical_json(value).encode("utf-8")).hexdigest()


def require_identifier(value: str, *, field: str) -> str:
    if not isinstance(value, str):
        raise EvolutionContractError(f"{field} must be a string")
    if _IDENTIFIER.fullmatch(value) is None:
        raise EvolutionContractError(f"{field} must be a lowercase stable identifier")
    return value


def require_sha256(value: str, *, field: str) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise EvolutionContractError(f"{field} must be a lowercase SHA-256")
    return value


def require_int(value: object, *, field: str) -> int:
    if type(value) is not int:
        raise EvolutionContractError(f"{field} must be an integer")
    return value


def require_finite(value: float | int, *, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (float, int)):
        raise EvolutionContractError(f"{field} must be numeric")
    result = float(value)
    if not math.isfinite(result):
        raise EvolutionContractError(f"{field} must be finite")
    return result


@dataclass(frozen=True, slots=True)
class StrategyGenome:
    entry_style: EntryStyle = "breakout"
    opening_range_bars: int = 5
    breakout_buffer_bps: int = 10
    retest_tolerance_bps: int = 15
    stop_loss_bps: int = 100
    take_profit_bps: int = 200
    max_hold_bars: int = 8
    cooldown_bars: int = 0
    risk_fraction_bps: int = 100
    leverage_bps: int = 10_000
    schema_version: int = 1

    def __post_init__(self) -> None:
        require_int(self.schema_version, field="schema_version")
        if self.schema_version != 1:
            raise EvolutionContractError("unsupported genome schema_version")
        if self.entry_style not in ("breakout", "retest"):
            raise EvolutionContractError("entry_style must be breakout or retest")
        bounds = {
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
        for field, (lower, upper) in bounds.items():
            value = require_int(getattr(self, field), field=field)
            if not lower <= value <= upper:
                raise EvolutionContractError(f"{field} must be between {lower} and {upper}")

    @property
    def genome_id(self) -> str:
        return f"genome-{content_sha256(self.to_payload())[:20]}"

    def to_payload(self) -> dict[str, object]:
        return asdict(self)

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> StrategyGenome:
        allowed = {field.name for field in cls.__dataclass_fields__.values()}
        unknown = sorted(set(payload) - allowed)
        if unknown:
            raise EvolutionContractError(f"unknown genome fields: {unknown}")
        return cls(**dict(payload))


@dataclass(frozen=True, slots=True)
class Bar:
    observed_at_utc: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int

    def __post_init__(self) -> None:
        if not isinstance(self.observed_at_utc, datetime):
            raise EvolutionContractError("bar timestamp must be a datetime")
        if self.observed_at_utc.tzinfo is None:
            raise EvolutionContractError("bar timestamp must be timezone-aware")
        object.__setattr__(self, "observed_at_utc", self.observed_at_utc.astimezone(UTC))
        for field in ("open", "high", "low", "close"):
            value = require_finite(getattr(self, field), field=f"bar.{field}")
            if value <= 0:
                raise EvolutionContractError(f"bar.{field} must be positive")
            object.__setattr__(self, field, value)
        if self.high < max(self.open, self.close) or self.low > min(self.open, self.close):
            raise EvolutionContractError("bar OHLC ordering is invalid")
        if self.low > self.high:
            raise EvolutionContractError("bar low cannot exceed high")
        volume = require_int(self.volume, field="bar.volume")
        if volume < 0:
            raise EvolutionContractError("bar volume must be a non-negative integer")

    def to_payload(self) -> dict[str, object]:
        return {
            "observed_at_utc": self.observed_at_utc.isoformat().replace("+00:00", "Z"),
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
        }


@dataclass(frozen=True, slots=True)
class Episode:
    episode_id: str
    split: SplitName
    bars: tuple[Bar, ...]

    def __post_init__(self) -> None:
        require_identifier(self.episode_id, field="episode_id")
        if self.split not in ("train", "validation", "holdout"):
            raise EvolutionContractError("episode split is invalid")
        if not isinstance(self.bars, tuple) or not all(
            isinstance(bar, Bar) for bar in self.bars
        ):
            raise EvolutionContractError("episode bars must be an immutable Bar tuple")
        if len(self.bars) < 4:
            raise EvolutionContractError("episode must contain at least four bars")
        timestamps = [bar.observed_at_utc for bar in self.bars]
        if timestamps != sorted(timestamps) or len(timestamps) != len(set(timestamps)):
            raise EvolutionContractError("episode bars must be strictly chronological")

    @property
    def episode_sha256(self) -> str:
        return content_sha256(self.to_payload())

    def to_payload(self) -> dict[str, object]:
        return {
            "episode_id": self.episode_id,
            "split": self.split,
            "bars": [bar.to_payload() for bar in self.bars],
        }


@dataclass(frozen=True, slots=True)
class MutationEvent:
    field: str
    before: object
    after: object
    operator: str

    def __post_init__(self) -> None:
        require_identifier(self.field, field="mutation field")
        require_identifier(self.operator, field="mutation operator")
        if self.before == self.after:
            raise EvolutionContractError("mutation must change a value")

    def to_payload(self) -> dict[str, object]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class TradeResult:
    episode_id: str
    entry_index: int
    exit_index: int
    entry_price: float
    exit_price: float
    quantity: int
    gross_pnl_cents: int
    costs: TradingCostBreakdown
    net_pnl_cents: int
    exit_reason: str

    def __post_init__(self) -> None:
        require_identifier(self.episode_id, field="trade episode_id")
        entry_index = require_int(self.entry_index, field="trade entry_index")
        exit_index = require_int(self.exit_index, field="trade exit_index")
        if entry_index < 0 or exit_index < entry_index:
            raise EvolutionContractError("trade indices are invalid")
        if require_finite(self.entry_price, field="trade entry_price") <= 0:
            raise EvolutionContractError("trade entry_price must be positive")
        if require_finite(self.exit_price, field="trade exit_price") <= 0:
            raise EvolutionContractError("trade exit_price must be positive")
        if require_int(self.quantity, field="trade quantity") <= 0:
            raise EvolutionContractError("trade quantity must be positive")
        if not isinstance(self.costs, TradingCostBreakdown):
            raise EvolutionContractError("trade costs must be TradingCostBreakdown")
        for field in ("gross_pnl_cents", "net_pnl_cents"):
            value = require_int(getattr(self, field), field=f"trade {field}")
            if isinstance(value, bool):
                raise EvolutionContractError(f"trade {field} must be an integer")
        if self.net_pnl_cents != self.gross_pnl_cents - self.costs.total_trading_cost_cents:
            raise EvolutionContractError("trade gross-cost-net identity is invalid")
        if self.exit_reason not in {"STOP", "TARGET", "MAX_HOLD", "SESSION_END"}:
            raise EvolutionContractError("trade exit_reason is invalid")

    @property
    def gross_pnl(self) -> float:
        return self.gross_pnl_cents / 100.0

    @property
    def net_pnl(self) -> float:
        return self.net_pnl_cents / 100.0

    @property
    def pnl(self) -> float:
        """Compatibility alias for the fully loaded, pre-tax net PnL."""

        return self.net_pnl

    def to_payload(self) -> dict[str, object]:
        return {
            "episode_id": self.episode_id,
            "entry_index": self.entry_index,
            "exit_index": self.exit_index,
            "entry_price": round(self.entry_price, 8),
            "exit_price": round(self.exit_price, 8),
            "quantity": self.quantity,
            "gross_pnl_cents": self.gross_pnl_cents,
            "gross_pnl": round(self.gross_pnl, 8),
            "costs": self.costs.to_payload(),
            "net_pnl_cents": self.net_pnl_cents,
            "net_pnl": round(self.net_pnl, 8),
            "pnl": round(self.pnl, 8),
            "exit_reason": self.exit_reason,
        }


@dataclass(frozen=True, slots=True)
class SplitMetrics:
    split: SplitName
    starting_equity: float
    ending_equity: float
    return_pct: float
    max_drawdown_pct: float
    trade_count: int
    win_rate_pct: float
    blown_up: bool
    trades: tuple[TradeResult, ...]
    gross_pnl_cents: int
    commission_cents: int
    spread_slippage_cents: int
    sell_regulatory_fee_cents: int
    sell_taf_fee_cents: int
    sell_cat_fee_cents: int
    operating_cost_allocation_cents: int
    total_trading_cost_cents: int
    net_pnl_cents: int

    def __post_init__(self) -> None:
        if self.split not in ("train", "validation", "holdout"):
            raise EvolutionContractError("split metrics split is invalid")
        if require_finite(self.starting_equity, field="starting_equity") <= 0:
            raise EvolutionContractError("starting_equity must be positive")
        if require_finite(self.ending_equity, field="ending_equity") < 0:
            raise EvolutionContractError("ending_equity cannot be negative")
        require_finite(self.return_pct, field="return_pct")
        drawdown = require_finite(
            self.max_drawdown_pct,
            field="max_drawdown_pct",
        )
        if not 0 <= drawdown <= 100:
            raise EvolutionContractError("max_drawdown_pct must be between 0 and 100")
        trade_count = require_int(self.trade_count, field="trade_count")
        if trade_count < 0:
            raise EvolutionContractError("trade_count cannot be negative")
        win_rate = require_finite(self.win_rate_pct, field="win_rate_pct")
        if not 0 <= win_rate <= 100:
            raise EvolutionContractError("win_rate_pct must be between 0 and 100")
        if type(self.blown_up) is not bool:
            raise EvolutionContractError("blown_up must be boolean")
        if not isinstance(self.trades, tuple) or not all(
            isinstance(trade, TradeResult) for trade in self.trades
        ):
            raise EvolutionContractError("trades must be an immutable TradeResult tuple")
        if trade_count != len(self.trades):
            raise EvolutionContractError("trade_count must match trades")
        cost_fields = (
            "gross_pnl_cents",
            "commission_cents",
            "spread_slippage_cents",
            "sell_regulatory_fee_cents",
            "sell_taf_fee_cents",
            "sell_cat_fee_cents",
            "operating_cost_allocation_cents",
            "total_trading_cost_cents",
            "net_pnl_cents",
        )
        for field in cost_fields:
            require_int(getattr(self, field), field=f"split {field}")
        expected_costs = (
            self.commission_cents
            + self.spread_slippage_cents
            + self.sell_regulatory_fee_cents
            + self.sell_taf_fee_cents
            + self.sell_cat_fee_cents
            + self.operating_cost_allocation_cents
        )
        if self.total_trading_cost_cents != expected_costs:
            raise EvolutionContractError("split itemized costs do not equal total costs")
        if self.net_pnl_cents != self.gross_pnl_cents - self.total_trading_cost_cents:
            raise EvolutionContractError("split gross-cost-net identity is invalid")
        if self.gross_pnl_cents != sum(trade.gross_pnl_cents for trade in self.trades):
            raise EvolutionContractError("split gross PnL does not match trades")
        if self.net_pnl_cents != sum(trade.net_pnl_cents for trade in self.trades):
            raise EvolutionContractError("split net PnL does not match trades")

    def to_payload(self) -> dict[str, object]:
        return {
            "split": self.split,
            "starting_equity": round(self.starting_equity, 8),
            "ending_equity": round(self.ending_equity, 8),
            "return_pct": round(self.return_pct, 8),
            "max_drawdown_pct": round(self.max_drawdown_pct, 8),
            "trade_count": self.trade_count,
            "win_rate_pct": round(self.win_rate_pct, 8),
            "blown_up": self.blown_up,
            "gross_pnl_cents": self.gross_pnl_cents,
            "commission_cents": self.commission_cents,
            "spread_slippage_cents": self.spread_slippage_cents,
            "sell_regulatory_fee_cents": self.sell_regulatory_fee_cents,
            "sell_taf_fee_cents": self.sell_taf_fee_cents,
            "sell_cat_fee_cents": self.sell_cat_fee_cents,
            "operating_cost_allocation_cents": self.operating_cost_allocation_cents,
            "total_trading_cost_cents": self.total_trading_cost_cents,
            "net_pnl_cents": self.net_pnl_cents,
            "trades": [trade.to_payload() for trade in self.trades],
        }


@dataclass(frozen=True, slots=True)
class CandidateEvaluation:
    genome_id: str
    parent_genome_id: str | None
    mutations: tuple[MutationEvent, ...]
    episode_set_sha256: str
    train: SplitMetrics
    validation: SplitMetrics
    holdout: SplitMetrics
    selection_score: float
    selection_score_excludes_holdout: bool
    annual_after_tax_estimate: AnnualAfterTaxEstimate
    status: Literal["ELIGIBLE", "BLOWN_UP"]
    evaluation_sha256: str

    def __post_init__(self) -> None:
        require_identifier(self.genome_id, field="genome_id")
        if self.parent_genome_id is not None:
            require_identifier(self.parent_genome_id, field="parent_genome_id")
        require_sha256(self.episode_set_sha256, field="episode_set_sha256")
        if not isinstance(self.mutations, tuple) or not all(
            isinstance(mutation, MutationEvent) for mutation in self.mutations
        ):
            raise EvolutionContractError(
                "candidate mutations must be an immutable MutationEvent tuple"
            )
        if self.selection_score_excludes_holdout is not True:
            raise EvolutionContractError("holdout must be excluded from survivor selection")
        if not isinstance(self.annual_after_tax_estimate, AnnualAfterTaxEstimate):
            raise EvolutionContractError("annual_after_tax_estimate must remain reporting only")
        require_finite(self.selection_score, field="selection_score")
        if self.status not in ("ELIGIBLE", "BLOWN_UP"):
            raise EvolutionContractError("candidate status is invalid")
        expected_status = (
            "BLOWN_UP" if self.train.blown_up or self.validation.blown_up else "ELIGIBLE"
        )
        if self.status != expected_status:
            raise EvolutionContractError(
                "candidate status must depend only on train and validation ruin"
            )
        if (self.train.split, self.validation.split, self.holdout.split) != (
            "train",
            "validation",
            "holdout",
        ):
            raise EvolutionContractError("candidate metrics are assigned to the wrong split")
        require_sha256(self.evaluation_sha256, field="evaluation_sha256")
        if self.evaluation_sha256 != content_sha256(self.payload_without_hash()):
            raise EvolutionContractError("candidate evaluation content hash mismatch")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "genome_id": self.genome_id,
            "parent_genome_id": self.parent_genome_id,
            "mutations": [mutation.to_payload() for mutation in self.mutations],
            "episode_set_sha256": self.episode_set_sha256,
            "train": self.train.to_payload(),
            "validation": self.validation.to_payload(),
            "holdout": self.holdout.to_payload(),
            "selection_score": round(self.selection_score, 8),
            "selection_score_excludes_holdout": self.selection_score_excludes_holdout,
            "annual_after_tax_estimate": self.annual_after_tax_estimate.to_payload(),
            "status": self.status,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["evaluation_sha256"] = self.evaluation_sha256
        return payload


@dataclass(frozen=True, slots=True)
class SurvivorSelection:
    genome_id: str
    role: Literal["PERFORMANCE_CHAMPION", "NOVELTY_SURVIVOR"]
    selection_score: float
    novelty_score: float

    def __post_init__(self) -> None:
        require_identifier(self.genome_id, field="survivor genome_id")
        if self.role not in ("PERFORMANCE_CHAMPION", "NOVELTY_SURVIVOR"):
            raise EvolutionContractError("survivor role is invalid")
        require_finite(self.selection_score, field="survivor selection_score")
        if require_finite(self.novelty_score, field="survivor novelty_score") < 0:
            raise EvolutionContractError("novelty_score cannot be negative")

    def to_payload(self) -> dict[str, object]:
        return {
            "genome_id": self.genome_id,
            "role": self.role,
            "selection_score": round(self.selection_score, 8),
            "novelty_score": round(self.novelty_score, 8),
        }


@dataclass(frozen=True, slots=True)
class GenerationRecord:
    generation: int
    seed: int
    population_size: int
    survivor_count: int
    episode_set_sha256: str
    candidate_evaluations: tuple[CandidateEvaluation, ...]
    survivor_genome_ids: tuple[str, ...]
    survivor_selections: tuple[SurvivorSelection, ...]
    champion_genome_id: str
    death_genome_ids: tuple[str, ...]
    selection_policy: str
    holdout_policy: str
    evidence_classification: Literal["SYNTHETIC_MECHANICS_ONLY_NO_EDGE_CLAIM"]
    adaptive_authority: Literal["SHADOW_ONLY"]
    paper_order_authority: Literal["NONE"]
    live_money_authority: Literal["STRUCTURALLY_FORBIDDEN"]
    runtime_source_authority: Literal["NONE"]
    generation_sha256: str

    def __post_init__(self) -> None:
        generation = require_int(self.generation, field="generation")
        if generation < 1:
            raise EvolutionContractError("generation must be at least one")
        require_int(self.seed, field="seed")
        population_size = require_int(self.population_size, field="population_size")
        survivor_count = require_int(self.survivor_count, field="survivor_count")
        tuple_fields = (
            ("candidate_evaluations", self.candidate_evaluations),
            ("survivor_genome_ids", self.survivor_genome_ids),
            ("survivor_selections", self.survivor_selections),
            ("death_genome_ids", self.death_genome_ids),
        )
        if any(not isinstance(value, tuple) for _, value in tuple_fields):
            raise EvolutionContractError("generation collections must be immutable tuples")
        if population_size != len(self.candidate_evaluations):
            raise EvolutionContractError("population_size must match candidate evaluations")
        evaluation_ids = tuple(
            evaluation.genome_id for evaluation in self.candidate_evaluations
        )
        if len(evaluation_ids) != len(set(evaluation_ids)):
            raise EvolutionContractError("candidate genome IDs must be unique")
        if survivor_count != len(self.survivor_genome_ids):
            raise EvolutionContractError("survivor_count must match survivor IDs")
        if not self.survivor_genome_ids:
            raise EvolutionContractError("generation must retain at least one survivor")
        if len(self.survivor_genome_ids) != len(set(self.survivor_genome_ids)):
            raise EvolutionContractError("survivor genome IDs must be unique")
        if not set(self.survivor_genome_ids).issubset(evaluation_ids):
            raise EvolutionContractError("survivors must belong to the evaluated population")
        selection_ids = tuple(
            selection.genome_id for selection in self.survivor_selections
        )
        if selection_ids != self.survivor_genome_ids:
            raise EvolutionContractError("survivor selections must match survivor ID order")
        if self.survivor_selections[0].role != "PERFORMANCE_CHAMPION":
            raise EvolutionContractError("first survivor must be the performance champion")
        if any(
            selection.role != "NOVELTY_SURVIVOR"
            for selection in self.survivor_selections[1:]
        ):
            raise EvolutionContractError("non-champion survivors must be novelty survivors")
        if self.champion_genome_id != self.survivor_genome_ids[0]:
            raise EvolutionContractError("champion must be the first survivor")
        if tuple(sorted(set(self.death_genome_ids))) != self.death_genome_ids:
            raise EvolutionContractError("death genome IDs must be sorted and unique")
        if not set(self.death_genome_ids).issubset(evaluation_ids):
            raise EvolutionContractError("death genome IDs must belong to the population")
        evaluations_by_id = {
            evaluation.genome_id: evaluation
            for evaluation in self.candidate_evaluations
        }
        expected_deaths = tuple(
            sorted(
                genome_id
                for genome_id, evaluation in evaluations_by_id.items()
                if any(
                    metrics.blown_up
                    for metrics in (
                        evaluation.train,
                        evaluation.validation,
                        evaluation.holdout,
                    )
                )
            )
        )
        if self.death_genome_ids != expected_deaths:
            raise EvolutionContractError("death genome IDs do not match ruin evidence")
        if self.evidence_classification != "SYNTHETIC_MECHANICS_ONLY_NO_EDGE_CLAIM":
            raise EvolutionContractError(
                "evolution evidence must remain synthetic mechanics only"
            )
        if self.adaptive_authority != "SHADOW_ONLY":
            raise EvolutionContractError("evolved candidates must remain shadow-only")
        if self.paper_order_authority != "NONE":
            raise EvolutionContractError("evolution cannot receive paper-order authority")
        if self.live_money_authority != "STRUCTURALLY_FORBIDDEN":
            raise EvolutionContractError("live-money authority must be structurally forbidden")
        if self.runtime_source_authority != "NONE":
            raise EvolutionContractError("runtime source authority must remain absent")
        require_sha256(self.episode_set_sha256, field="episode_set_sha256")
        if any(
            evaluation.episode_set_sha256 != self.episode_set_sha256
            for evaluation in self.candidate_evaluations
        ):
            raise EvolutionContractError(
                "candidate evaluations must bind to the generation episode set"
            )
        require_sha256(self.generation_sha256, field="generation_sha256")
        if self.generation_sha256 != content_sha256(self.payload_without_hash()):
            raise EvolutionContractError("generation content hash mismatch")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "generation": self.generation,
            "seed": self.seed,
            "population_size": self.population_size,
            "survivor_count": self.survivor_count,
            "episode_set_sha256": self.episode_set_sha256,
            "candidate_evaluations": [
                evaluation.to_payload() for evaluation in self.candidate_evaluations
            ],
            "survivor_genome_ids": list(self.survivor_genome_ids),
            "survivor_selections": [
                selection.to_payload() for selection in self.survivor_selections
            ],
            "champion_genome_id": self.champion_genome_id,
            "death_genome_ids": list(self.death_genome_ids),
            "selection_policy": self.selection_policy,
            "holdout_policy": self.holdout_policy,
            "evidence_classification": self.evidence_classification,
            "adaptive_authority": self.adaptive_authority,
            "paper_order_authority": self.paper_order_authority,
            "live_money_authority": self.live_money_authority,
            "runtime_source_authority": self.runtime_source_authority,
        }

    def to_payload(self) -> dict[str, object]:
        payload = self.payload_without_hash()
        payload["generation_sha256"] = self.generation_sha256
        return payload
