from __future__ import annotations

from dataclasses import dataclass, field
import math
from typing import Iterable, Sequence

from .costs import (
    AnnualTaxEstimateScenario,
    TradingCostSchedule,
    adverse_execution_prices,
    estimate_annual_after_tax,
    estimate_round_trip_costs,
    money_to_cents,
)
from .domain import (
    CandidateEvaluation,
    Episode,
    EvolutionContractError,
    MutationEvent,
    SplitMetrics,
    SplitName,
    StrategyGenome,
    TradeResult,
    content_sha256,
    require_int,
)
from .grammar import ArenaGenome, GrammarGenome, is_arena_genome
from .grammar_interpreter import EvaluationBudget, SealedGrammarInterpreter


@dataclass(frozen=True, slots=True)
class EvaluationConfig:
    starting_equity: float = 100_000.0
    cost_schedule: TradingCostSchedule = field(default_factory=TradingCostSchedule)
    annual_tax_scenario: AnnualTaxEstimateScenario = field(
        default_factory=AnnualTaxEstimateScenario
    )
    blowup_drawdown_pct: float = 95.0
    minimum_validation_trades: int = 1

    def __post_init__(self) -> None:
        if (
            isinstance(self.starting_equity, bool)
            or not isinstance(self.starting_equity, (float, int))
            or not math.isfinite(self.starting_equity)
            or self.starting_equity <= 0
        ):
            raise EvolutionContractError("starting_equity must be positive and finite")
        if not isinstance(self.cost_schedule, TradingCostSchedule):
            raise EvolutionContractError("cost_schedule must be TradingCostSchedule")
        if not isinstance(self.annual_tax_scenario, AnnualTaxEstimateScenario):
            raise EvolutionContractError(
                "annual_tax_scenario must be AnnualTaxEstimateScenario"
            )
        if (
            isinstance(self.blowup_drawdown_pct, bool)
            or not isinstance(self.blowup_drawdown_pct, (float, int))
            or not math.isfinite(self.blowup_drawdown_pct)
            or not 0 < self.blowup_drawdown_pct <= 100
        ):
            raise EvolutionContractError("blowup_drawdown_pct must be in (0, 100]")
        minimum_trades = require_int(
            self.minimum_validation_trades,
            field="minimum_validation_trades",
        )
        if minimum_trades < 0:
            raise EvolutionContractError("minimum_validation_trades cannot be negative")


@dataclass(frozen=True, slots=True)
class _EpisodeOutcome:
    ending_equity: float
    peak_equity: float
    max_drawdown_pct: float
    trades: tuple[TradeResult, ...]
    blown_up: bool


def _bps_multiplier(bps: int) -> float:
    return float(bps) / 10_000.0


def _drawdown_pct(*, peak: float, current: float) -> float:
    if peak <= 0:
        return 100.0
    return max(0.0, (peak - current) / peak * 100.0)


def _evaluate_episode(
    genome: ArenaGenome,
    episode: Episode,
    *,
    starting_equity: float,
    starting_peak: float,
    config: EvaluationConfig,
) -> _EpisodeOutcome:
    bars = episode.bars
    if starting_peak < starting_equity:
        raise EvolutionContractError("starting_peak cannot be below starting_equity")
    inherited_drawdown = _drawdown_pct(
        peak=starting_peak,
        current=starting_equity,
    )
    grammar_program = (
        SealedGrammarInterpreter().compile(genome)
        if isinstance(genome, GrammarGenome)
        else None
    )
    if isinstance(genome, StrategyGenome):
        warmup_bars = genome.opening_range_bars
    else:
        if grammar_program is None:
            raise EvolutionContractError("grammar interpreter did not compile")
        warmup_bars = grammar_program.warmup_bars
    if warmup_bars >= len(bars) - 1:
        return _EpisodeOutcome(
            ending_equity=starting_equity,
            peak_equity=starting_peak,
            max_drawdown_pct=inherited_drawdown,
            trades=(),
            blown_up=inherited_drawdown >= config.blowup_drawdown_pct,
        )

    equity = starting_equity
    peak = starting_peak
    maximum_drawdown = inherited_drawdown
    trades: list[TradeResult] = []
    if isinstance(genome, StrategyGenome):
        range_bars = bars[: genome.opening_range_bars]
        range_high = max(bar.high for bar in range_bars)
        threshold = range_high * (1.0 + _bps_multiplier(genome.breakout_buffer_bps))
        retest_ceiling = threshold * (
            1.0 + _bps_multiplier(genome.retest_tolerance_bps)
        )
        stop_loss_bps = genome.stop_loss_bps
        take_profit_bps = genome.take_profit_bps
        max_hold_bars = genome.max_hold_bars
        cooldown_bars = genome.cooldown_bars
        risk_fraction_bps = genome.risk_fraction_bps
        leverage_bps = genome.leverage_bps
    else:
        if grammar_program is None:
            raise EvolutionContractError("grammar interpreter did not compile")
        threshold = 0.0
        retest_ceiling = 0.0
        stop_loss_bps = grammar_program.stop_loss_bps
        take_profit_bps = grammar_program.take_profit_bps
        max_hold_bars = grammar_program.max_hold_bars
        cooldown_bars = grammar_program.cooldown_bars
        risk_fraction_bps = grammar_program.risk_fraction_bps
        leverage_bps = grammar_program.leverage_bps
    breakout_armed = False
    cooldown_until = warmup_bars
    index = warmup_bars
    grammar_budget = EvaluationBudget()

    while index < len(bars) and equity > 0:
        bar = bars[index]
        if index < cooldown_until:
            index += 1
            continue

        entry_price: float | None = None
        if isinstance(genome, GrammarGenome):
            if grammar_program is None:
                raise EvolutionContractError("grammar interpreter did not compile")
            entry_price = grammar_program.entry_reference_price(
                bars,
                index,
                budget=grammar_budget,
            )
        elif genome.entry_style == "breakout":
            if bar.high >= threshold and bar.close >= threshold:
                entry_price = max(threshold, bar.close)
        else:
            if not breakout_armed and bar.high >= threshold:
                breakout_armed = True
                index += 1
                continue
            if breakout_armed and bar.low <= retest_ceiling and bar.close >= threshold:
                entry_price = bar.close

        if entry_price is None:
            index += 1
            continue

        entry_reference_price = entry_price
        entry_price, _ = adverse_execution_prices(
            entry_reference_price=entry_reference_price,
            exit_reference_price=entry_reference_price,
            schedule=config.cost_schedule,
        )
        per_share_risk = entry_price * _bps_multiplier(stop_loss_bps)
        if per_share_risk <= 0:
            raise EvolutionContractError("computed per-share risk must be positive")
        risk_budget = equity * _bps_multiplier(risk_fraction_bps)
        leverage_cap = _bps_multiplier(leverage_bps)
        risk_quantity = math.floor(risk_budget / per_share_risk)
        notional_quantity = math.floor((equity * leverage_cap) / entry_price)
        quantity = max(0, min(risk_quantity, notional_quantity))
        if quantity == 0:
            index += 1
            continue

        stop_price = entry_price * (1.0 - _bps_multiplier(stop_loss_bps))
        target_price = entry_price * (1.0 + _bps_multiplier(take_profit_bps))
        exit_index = min(len(bars) - 1, index + max_hold_bars)
        exit_price = bars[exit_index].close
        exit_reason = "MAX_HOLD"

        for candidate_index in range(index + 1, exit_index + 1):
            candidate_bar = bars[candidate_index]
            if candidate_bar.low <= stop_price:
                exit_index = candidate_index
                exit_price = min(stop_price, candidate_bar.open)
                exit_reason = "STOP"
                break
            if candidate_bar.high >= target_price:
                exit_index = candidate_index
                exit_price = target_price
                exit_reason = "TARGET"
                break
        if exit_index == len(bars) - 1 and exit_reason == "MAX_HOLD":
            exit_reason = "SESSION_END"

        exit_reference_price = exit_price
        _, exit_price = adverse_execution_prices(
            entry_reference_price=exit_reference_price,
            exit_reference_price=exit_reference_price,
            schedule=config.cost_schedule,
        )
        costs = estimate_round_trip_costs(
            quantity=quantity,
            entry_reference_price=entry_reference_price,
            exit_reference_price=exit_reference_price,
            entry_execution_price=entry_price,
            exit_execution_price=exit_price,
            schedule=config.cost_schedule,
        )
        gross_pnl_cents = money_to_cents(
            quantity * (exit_reference_price - entry_reference_price)
        )
        net_pnl_cents = gross_pnl_cents - costs.total_trading_cost_cents
        pnl = net_pnl_cents / 100.0
        equity = max(0.0, equity + pnl)
        peak = max(peak, equity)
        maximum_drawdown = max(
            maximum_drawdown,
            _drawdown_pct(peak=peak, current=equity),
        )
        trades.append(
            TradeResult(
                episode_id=episode.episode_id,
                entry_index=index,
                exit_index=exit_index,
                entry_price=entry_price,
                exit_price=exit_price,
                quantity=quantity,
                gross_pnl_cents=gross_pnl_cents,
                costs=costs,
                net_pnl_cents=net_pnl_cents,
                exit_reason=exit_reason,
            )
        )
        if maximum_drawdown >= config.blowup_drawdown_pct or equity <= 0:
            return _EpisodeOutcome(
                ending_equity=equity,
                peak_equity=peak,
                max_drawdown_pct=maximum_drawdown,
                trades=tuple(trades),
                blown_up=True,
            )
        cooldown_until = exit_index + cooldown_bars + 1
        index = exit_index + 1
        breakout_armed = False

    return _EpisodeOutcome(
        ending_equity=equity,
        peak_equity=peak,
        max_drawdown_pct=maximum_drawdown,
        trades=tuple(trades),
        blown_up=False,
    )


def evaluate_split(
    genome: ArenaGenome,
    episodes: Sequence[Episode],
    *,
    split: SplitName,
    config: EvaluationConfig,
) -> SplitMetrics:
    if not is_arena_genome(genome):
        raise EvolutionContractError("evaluation genome is invalid")
    selected = tuple(
        sorted(
            (episode for episode in episodes if episode.split == split),
            key=lambda episode: episode.episode_id,
        )
    )
    if not selected:
        raise EvolutionContractError(f"no episodes supplied for split {split}")
    equity = config.starting_equity
    peak = equity
    maximum_drawdown = 0.0
    trades: list[TradeResult] = []
    blown_up = False

    for episode in selected:
        outcome = _evaluate_episode(
            genome,
            episode,
            starting_equity=equity,
            starting_peak=peak,
            config=config,
        )
        equity = outcome.ending_equity
        peak = max(peak, outcome.peak_equity)
        maximum_drawdown = max(
            maximum_drawdown,
            outcome.max_drawdown_pct,
            _drawdown_pct(peak=peak, current=equity),
        )
        trades.extend(outcome.trades)
        if outcome.blown_up:
            blown_up = True
            break

    gross_pnl_cents = sum(trade.gross_pnl_cents for trade in trades)
    commission_cents = sum(trade.costs.commission_cents for trade in trades)
    spread_slippage_cents = sum(
        trade.costs.spread_slippage_cents for trade in trades
    )
    sell_regulatory_fee_cents = sum(
        trade.costs.sell_regulatory_fee_cents for trade in trades
    )
    sell_taf_fee_cents = sum(trade.costs.sell_taf_fee_cents for trade in trades)
    sell_cat_fee_cents = sum(trade.costs.sell_cat_fee_cents for trade in trades)
    operating_cost_allocation_cents = sum(
        trade.costs.operating_cost_allocation_cents for trade in trades
    )
    total_trading_cost_cents = sum(
        trade.costs.total_trading_cost_cents for trade in trades
    )
    net_pnl_cents = sum(trade.net_pnl_cents for trade in trades)
    winners = sum(1 for trade in trades if trade.net_pnl_cents > 0)
    return SplitMetrics(
        split=split,
        starting_equity=config.starting_equity,
        ending_equity=equity,
        return_pct=(equity / config.starting_equity - 1.0) * 100.0,
        max_drawdown_pct=maximum_drawdown,
        trade_count=len(trades),
        win_rate_pct=(winners / len(trades) * 100.0) if trades else 0.0,
        blown_up=blown_up,
        trades=tuple(trades),
        gross_pnl_cents=gross_pnl_cents,
        commission_cents=commission_cents,
        spread_slippage_cents=spread_slippage_cents,
        sell_regulatory_fee_cents=sell_regulatory_fee_cents,
        sell_taf_fee_cents=sell_taf_fee_cents,
        sell_cat_fee_cents=sell_cat_fee_cents,
        operating_cost_allocation_cents=operating_cost_allocation_cents,
        total_trading_cost_cents=total_trading_cost_cents,
        net_pnl_cents=net_pnl_cents,
    )


def selection_score(
    train: SplitMetrics,
    validation: SplitMetrics,
    *,
    minimum_validation_trades: int,
) -> float:
    """Score candidates without consulting holdout evidence."""

    if train.blown_up or validation.blown_up:
        return -1_000_000.0
    stability_gap = abs(train.return_pct - validation.return_pct)
    trade_shortfall = max(0, minimum_validation_trades - validation.trade_count)
    return (
        validation.return_pct
        - (1.75 * validation.max_drawdown_pct)
        + (0.20 * train.return_pct)
        - (0.35 * stability_gap)
        - (25.0 * trade_shortfall)
    )


def evaluate_candidate(
    genome: ArenaGenome,
    episodes: Sequence[Episode],
    *,
    parent_genome_id: str | None,
    mutations: Iterable[MutationEvent],
    config: EvaluationConfig,
) -> CandidateEvaluation:
    episode_ids = tuple(episode.episode_id for episode in episodes)
    if len(episode_ids) != len(set(episode_ids)):
        raise EvolutionContractError("episode IDs must be unique across the episode set")
    ordered_episodes = tuple(sorted(episodes, key=lambda episode: episode.episode_id))
    episode_set_sha256 = content_sha256(
        [episode.to_payload() for episode in ordered_episodes]
    )
    train = evaluate_split(genome, ordered_episodes, split="train", config=config)
    validation = evaluate_split(
        genome,
        ordered_episodes,
        split="validation",
        config=config,
    )
    holdout = evaluate_split(genome, ordered_episodes, split="holdout", config=config)
    score = selection_score(
        train,
        validation,
        minimum_validation_trades=config.minimum_validation_trades,
    )
    # Holdout is diagnostic only. Even a holdout ruin cannot change selection status.
    status = "BLOWN_UP" if train.blown_up or validation.blown_up else "ELIGIBLE"
    mutation_tuple = tuple(mutations)
    annual_after_tax_estimate = estimate_annual_after_tax(config.annual_tax_scenario)
    base_payload = {
        "genome_id": genome.genome_id,
        "parent_genome_id": parent_genome_id,
        "mutations": [mutation.to_payload() for mutation in mutation_tuple],
        "episode_set_sha256": episode_set_sha256,
        "train": train.to_payload(),
        "validation": validation.to_payload(),
        "holdout": holdout.to_payload(),
        "selection_score": round(score, 8),
        "selection_score_excludes_holdout": True,
        "annual_after_tax_estimate": annual_after_tax_estimate.to_payload(),
        "status": status,
    }
    return CandidateEvaluation(
        genome_id=genome.genome_id,
        parent_genome_id=parent_genome_id,
        mutations=mutation_tuple,
        episode_set_sha256=episode_set_sha256,
        train=train,
        validation=validation,
        holdout=holdout,
        selection_score=score,
        selection_score_excludes_holdout=True,
        annual_after_tax_estimate=annual_after_tax_estimate,
        status=status,
        evaluation_sha256=content_sha256(base_payload),
    )
