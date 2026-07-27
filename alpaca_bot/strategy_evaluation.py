"""Pure, broker-free orchestration for comparable strategy research arms.

The loaded replay fixture is the immutable source of the exact frozen V1
strategy.  Research may evaluate that strategy and its registered price-only
parent, but it may not substitute one for the other or relabel either arm.
"""

from __future__ import annotations

from dataclasses import dataclass

from .data import canonical_sha256
from .domain import TradeCandidate
from .fixture_io import LoadedReplay
from .replay import ExecutionScenario, ReplayClock, ReplayEngine, ReplayResult
from .strategy import (
    OpeningRangeMomentumStrategy,
    PriceOnlyOpeningRangeStrategy,
    StrategyContext,
)
from .strategy_v2_candidate import (
    MODEL_ID as V2_MODEL_ID,
    STRATEGY_ID as V2_STRATEGY_ID,
    STRATEGY_VERSION as V2_STRATEGY_VERSION,
    default_strategy_v2,
)


CONTEXT_STRATEGY_ID = "ORB_30M_EXPIRY_5M_V1"
CONTEXT_STRATEGY_VERSION = "FROZEN_V1"
CONTEXT_MODEL_ID = "CONTEXT_GATED_ORB_FROZEN_V1"
CONTEXT_EVALUATION_ARM_ID = "CONTEXT_GATED_ORB_FROZEN_V1"
PRICE_ONLY_MODEL_ID = "PRICE_ONLY_CONTROL_V1"
PRICE_ONLY_EVALUATION_ARM_ID = "PRICE_ONLY_ORB_30M_EXPIRY_5M_BASELINE_V1"
V2_EVALUATION_ARM_ID = "ORB_ATR_EXIT_V2_RESEARCH_ARM"


class StrategyParityError(ValueError):
    """Raised when one immutable journal cannot prove exact arm identity."""


@dataclass(frozen=True, slots=True)
class StrategyArmIdentity:
    evaluation_arm_id: str
    model_id: str
    strategy_id: str
    strategy_version: str
    strategy_config_sha256: str
    source_config_sha256: str
    journal_sha256: str
    opportunity_ids: tuple[str, ...]
    opportunity_sha256s: tuple[str, ...]
    opportunity_set_sha256: str
    parity_checks: tuple[str, ...]

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class StrategyArmReplay:
    identity: StrategyArmIdentity
    result: ReplayResult


def candidate_opportunity_sha256(candidate: TradeCandidate) -> str:
    """Hash the complete immutable opportunity, not merely its display ID."""

    return canonical_sha256(candidate)


def _source_config_sha256(loaded: LoadedReplay) -> str:
    hashes = {event.config_hash for event in loaded.events}
    if len(hashes) != 1:
        raise StrategyParityError("fixture events do not share one source config hash")
    value = next(iter(hashes))
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise StrategyParityError("fixture source config hash is malformed")
    return value


def _require_frozen_context_source(loaded: LoadedReplay) -> OpeningRangeMomentumStrategy:
    strategy = loaded.engine.strategy
    if not isinstance(strategy, OpeningRangeMomentumStrategy) or isinstance(
        strategy, PriceOnlyOpeningRangeStrategy
    ):
        raise StrategyParityError("fixture does not construct the context-gated strategy")
    config = strategy.config
    if (
        config.strategy_id != CONTEXT_STRATEGY_ID
        or config.strategy_version != CONTEXT_STRATEGY_VERSION
    ):
        raise StrategyParityError("fixture strategy is not frozen Strategy V1")
    if loaded.context.model_id != CONTEXT_MODEL_ID:
        raise StrategyParityError("fixture model identity is not context-gated V1")
    if config.expected_feed is not loaded.engine.expected_feed:
        raise StrategyParityError("fixture strategy and replay feed differ")
    _source_config_sha256(loaded)
    return strategy


def _evaluate_arm(
    loaded: LoadedReplay,
    scenario: ExecutionScenario,
    *,
    strategy: OpeningRangeMomentumStrategy,
    evaluation_arm_id: str,
    model_id: str,
) -> StrategyArmReplay:
    context = StrategyContext(
        loaded.context.run_id,
        loaded.context.correlation_id,
        model_id,
    )
    result = ReplayEngine(
        strategy=strategy,
        expected_feed=loaded.engine.expected_feed,
        scenario=scenario,
        clock=ReplayClock(loaded.events[0].available_at),
        risk_snapshot=loaded.engine.risk_snapshot,
    ).run(loaded.events, context=context, seed=loaded.seed)
    config_hash = canonical_sha256(strategy.config)
    opportunity_ids = tuple(candidate.stable_id for candidate in result.candidates)
    opportunity_hashes = tuple(
        candidate_opportunity_sha256(candidate) for candidate in result.candidates
    )
    for candidate in result.candidates:
        if (
            candidate.strategy_id != strategy.config.strategy_id
            or candidate.strategy_version != strategy.config.strategy_version
            or candidate.model_id != model_id
        ):
            raise StrategyParityError("candidate identity differs from its strategy arm")
    identity = StrategyArmIdentity(
        evaluation_arm_id=evaluation_arm_id,
        model_id=model_id,
        strategy_id=strategy.config.strategy_id,
        strategy_version=strategy.config.strategy_version,
        strategy_config_sha256=config_hash,
        source_config_sha256=_source_config_sha256(loaded),
        journal_sha256=result.journal_hash,
        opportunity_ids=opportunity_ids,
        opportunity_sha256s=opportunity_hashes,
        opportunity_set_sha256=canonical_sha256(opportunity_hashes),
        parity_checks=(
            "immutable_source_journal",
            "single_source_config_hash",
            "exact_strategy_and_model_identity",
            "strategy_config_content_hash",
            "candidate_identity_matches_arm",
            "opportunity_content_hashes",
        ),
    )
    return StrategyArmReplay(identity, result)


def evaluate_context_arm(
    loaded: LoadedReplay, scenario: ExecutionScenario
) -> StrategyArmReplay:
    """Evaluate the exact context-gated strategy constructed by the fixture."""

    strategy = _require_frozen_context_source(loaded)
    return _evaluate_arm(
        loaded,
        scenario,
        strategy=strategy,
        evaluation_arm_id=CONTEXT_EVALUATION_ARM_ID,
        model_id=CONTEXT_MODEL_ID,
    )


def evaluate_price_only_arm(
    loaded: LoadedReplay, scenario: ExecutionScenario
) -> StrategyArmReplay:
    """Evaluate the registered parent as a separately identified baseline."""

    context_strategy = _require_frozen_context_source(loaded)
    strategy = PriceOnlyOpeningRangeStrategy(
        context_strategy.config,
        context_strategy.calendar,
    )
    return _evaluate_arm(
        loaded,
        scenario,
        strategy=strategy,
        evaluation_arm_id=PRICE_ONLY_EVALUATION_ARM_ID,
        model_id=PRICE_ONLY_MODEL_ID,
    )


def evaluate_v2_candidate_arm(
    loaded: LoadedReplay, scenario: ExecutionScenario
) -> StrategyArmReplay:
    """Evaluate the preregistered V2 candidate with no selection authority."""

    context_strategy = _require_frozen_context_source(loaded)
    strategy = default_strategy_v2(
        expected_feed=context_strategy.config.expected_feed,
        calendar=context_strategy.calendar,
        universe=context_strategy.config.universe,
    )
    if (
        strategy.config.strategy_id != V2_STRATEGY_ID
        or strategy.config.strategy_version != V2_STRATEGY_VERSION
    ):
        raise StrategyParityError("Strategy V2 preregistration identity changed")
    return _evaluate_arm(
        loaded,
        scenario,
        strategy=strategy,
        evaluation_arm_id=V2_EVALUATION_ARM_ID,
        model_id=V2_MODEL_ID,
    )


def require_arm_identity_parity(
    reference: StrategyArmIdentity, observed: StrategyArmIdentity
) -> None:
    """Require one arm's strategy and opportunities to survive a rerun exactly."""

    if reference != observed:
        raise StrategyParityError(
            "strategy/config/journal/opportunity identity changed across evaluations"
        )


__all__ = [
    "CONTEXT_EVALUATION_ARM_ID",
    "CONTEXT_MODEL_ID",
    "CONTEXT_STRATEGY_ID",
    "CONTEXT_STRATEGY_VERSION",
    "PRICE_ONLY_EVALUATION_ARM_ID",
    "PRICE_ONLY_MODEL_ID",
    "V2_EVALUATION_ARM_ID",
    "V2_MODEL_ID",
    "V2_STRATEGY_ID",
    "V2_STRATEGY_VERSION",
    "StrategyArmIdentity",
    "StrategyArmReplay",
    "StrategyParityError",
    "candidate_opportunity_sha256",
    "evaluate_context_arm",
    "evaluate_price_only_arm",
    "evaluate_v2_candidate_arm",
    "require_arm_identity_parity",
]
