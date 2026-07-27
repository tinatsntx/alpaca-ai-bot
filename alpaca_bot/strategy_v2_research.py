"""Synthetic walk-forward mechanics for the preregistered Strategy V2 arm.

The harness is intentionally offline and research-only.  It uses the existing
append-before-metrics ledger and standard evaluation-bundle builder; it has no
provider, broker, executor, registry-promotion, or runtime-selection authority.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
from pathlib import Path
from typing import Callable, Sequence

from .data import canonical_sha256, require_utc
from .evaluation_bundle import EvaluationBundle, build_evaluation_bundle
from .fixture_io import LoadedReplay
from .learning import (
    AppendOnlyTrialRegistry,
    ResearchPlan,
    TrialSpec,
    TrialStatus,
)
from .replay import SCENARIOS
from .strategy_v2_candidate import (
    ATR_FEATURE_VERSION,
    EDGE_CLAIM,
    EXECUTION_AUTHORITY,
    STRATEGY_ID,
    default_strategy_v2,
)
from .strategy_evaluation import (
    V2_EVALUATION_ARM_ID,
    evaluate_v2_candidate_arm,
)


UTC = timezone.utc
EVIDENCE_CLASSIFICATION = "SYNTHETIC_MECHANICS_ONLY"
REQUIRED_COST_SCENARIOS = ("base", "stressed", "severe")
PURGE = timedelta(minutes=30)
EMBARGO = timedelta(minutes=30)


class StrategyV2ResearchError(ValueError):
    """The synthetic walk-forward plan violated its preregistration."""


def _window(
    value: tuple[datetime, datetime],
    name: str,
) -> tuple[datetime, datetime]:
    start = require_utc(value[0], f"{name}_start")
    end = require_utc(value[1], f"{name}_end")
    if start >= end:
        raise StrategyV2ResearchError(f"{name} must have positive duration")
    return start, end


@dataclass(frozen=True, slots=True)
class V2WalkForwardFold:
    fold_id: str
    training_window: tuple[datetime, datetime]
    oos_window: tuple[datetime, datetime]
    sessions: tuple[LoadedReplay, ...]

    def __post_init__(self) -> None:
        if not self.fold_id or len(self.fold_id) > 64:
            raise StrategyV2ResearchError("fold_id must be nonblank and bounded")
        object.__setattr__(
            self,
            "training_window",
            _window(self.training_window, "training_window"),
        )
        object.__setattr__(self, "oos_window", _window(self.oos_window, "oos_window"))
        sessions = tuple(self.sessions)
        if not sessions:
            raise StrategyV2ResearchError("every fold requires OOS sessions")
        if len({session.fixture_sha256 for session in sessions}) != len(sessions):
            raise StrategyV2ResearchError("a fold cannot repeat an immutable fixture")
        start, end = self.oos_window
        for session in sessions:
            if not all(start <= event.available_at < end for event in session.events):
                raise StrategyV2ResearchError(
                    "fold fixture events must remain inside its OOS window"
                )
        object.__setattr__(self, "sessions", sessions)


@dataclass(frozen=True, slots=True)
class V2FoldScenarioResult:
    fold_id: str
    scenario_id: str
    fixture_sha256s: tuple[str, ...]
    arm_identity_sha256s: tuple[str, ...]
    candidate_count: int
    no_trade_count: int
    evidence_classification: str = EVIDENCE_CLASSIFICATION
    edge_claim: str = EDGE_CLAIM
    execution_authority: str = EXECUTION_AUTHORITY

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class V2WalkForwardReport:
    trial_id: str
    preregistration_sha256: str
    bundle: EvaluationBundle
    fold_results: tuple[V2FoldScenarioResult, ...]
    ledger_path: Path
    evidence_classification: str = EVIDENCE_CLASSIFICATION
    edge_claim: str = EDGE_CLAIM
    execution_authority: str = EXECUTION_AUTHORITY

    @property
    def report_sha256(self) -> str:
        return canonical_sha256(
            {
                "trial_id": self.trial_id,
                "preregistration_sha256": self.preregistration_sha256,
                "bundle_sha256": self.bundle.bundle_sha256,
                "fold_result_sha256s": tuple(
                    result.checksum for result in self.fold_results
                ),
                "evidence_classification": self.evidence_classification,
                "edge_claim": self.edge_claim,
                "execution_authority": self.execution_authority,
            }
        )


def _validate_plan(
    folds: Sequence[V2WalkForwardFold],
    sealed_test_window: tuple[datetime, datetime],
) -> tuple[V2WalkForwardFold, ...]:
    ordered = tuple(folds)
    if len(ordered) < 3:
        raise StrategyV2ResearchError("at least three walk-forward folds are required")
    if len({fold.fold_id for fold in ordered}) != len(ordered):
        raise StrategyV2ResearchError("walk-forward fold IDs must be unique")
    if tuple(sorted(ordered, key=lambda fold: fold.oos_window[0])) != ordered:
        raise StrategyV2ResearchError("walk-forward folds must be chronological")
    training_starts = {fold.training_window[0] for fold in ordered}
    if len(training_starts) != 1:
        raise StrategyV2ResearchError("walk-forward training must use one anchored start")
    fixtures: set[str] = set()
    prior_training_end: datetime | None = None
    prior_oos_end: datetime | None = None
    for fold in ordered:
        training_end = fold.training_window[1]
        oos_start, oos_end = fold.oos_window
        if training_end + PURGE > oos_start:
            raise StrategyV2ResearchError("fold violates the 30-minute purge")
        if prior_training_end is not None and training_end <= prior_training_end:
            raise StrategyV2ResearchError(
                "anchored training windows must expand for every fold"
            )
        if prior_oos_end is not None:
            if prior_oos_end + EMBARGO > oos_start:
                raise StrategyV2ResearchError("folds violate the 30-minute embargo")
            if training_end < prior_oos_end:
                raise StrategyV2ResearchError(
                    "later anchored training must include the prior OOS window"
                )
        for session in fold.sessions:
            if session.fixture_sha256 in fixtures:
                raise StrategyV2ResearchError("OOS fixture reuse is forbidden")
            fixtures.add(session.fixture_sha256)
        prior_training_end = training_end
        prior_oos_end = oos_end
    test_start, _ = _window(sealed_test_window, "sealed_test_window")
    assert prior_oos_end is not None
    if prior_oos_end + EMBARGO > test_start:
        raise StrategyV2ResearchError(
            "sealed test must follow the final fold and embargo"
        )
    return ordered


def run_synthetic_v2_walk_forward(
    folds: Sequence[V2WalkForwardFold],
    *,
    sealed_test_window: tuple[datetime, datetime],
    preregistration_path: Path,
    ledger_path: Path,
    now: Callable[[], datetime] | None = None,
) -> V2WalkForwardReport:
    """Run a fixed synthetic mechanics trial after durable preregistration."""

    ordered = _validate_plan(folds, sealed_test_window)
    preregistration = preregistration_path.read_bytes()
    if not preregistration:
        raise StrategyV2ResearchError("preregistration document is empty")
    preregistration_sha256 = hashlib.sha256(preregistration).hexdigest()
    sessions = tuple(session for fold in ordered for session in fold.sessions)
    source_strategy = sessions[0].engine.strategy
    v2_strategy = default_strategy_v2(
        expected_feed=source_strategy.config.expected_feed,
        calendar=source_strategy.calendar,
        universe=source_strategy.config.universe,
    )
    strategy_config_sha256 = canonical_sha256(v2_strategy.config)
    plan_material = {
        "strategy_id": STRATEGY_ID,
        "preregistration_sha256": preregistration_sha256,
        "strategy_config_sha256": strategy_config_sha256,
        "folds": tuple(
            {
                "fold_id": fold.fold_id,
                "training_window": fold.training_window,
                "oos_window": fold.oos_window,
                "fixture_sha256s": tuple(
                    session.fixture_sha256 for session in fold.sessions
                ),
            }
            for fold in ordered
        ),
        "sealed_test_window": _window(sealed_test_window, "sealed_test_window"),
        "cost_scenarios": REQUIRED_COST_SCENARIOS,
        "evidence_classification": EVIDENCE_CLASSIFICATION,
    }
    plan_sha256 = canonical_sha256(plan_material)
    cycle_id = f"v2_cycle_{plan_sha256[:24]}"
    trial_id = f"v2_trial_{plan_sha256[:24]}"
    research_plan = ResearchPlan(
        cycle_id=cycle_id,
        strategy_id=STRATEGY_ID,
        research_question=(
            "Does a fixed causal ATR exit-distance rule warrant later real OOS study?"
        ),
        single_change="Replace fixed-bps exits with preregistered ATR-scaled exits.",
        changed_dimensions=("exit_distance_policy",),
        training_window=ordered[0].training_window,
        validation_windows=tuple(fold.oos_window for fold in ordered),
        test_window=_window(sealed_test_window, "sealed_test_window"),
        purge=PURGE,
        embargo=EMBARGO,
        feature_schema=("opening_range_entry_v1", ATR_FEATURE_VERSION),
        allowed_model_families=("no_model",),
        search_space={
            "preregistration_sha256": (preregistration_sha256,),
            "strategy_config_sha256": (strategy_config_sha256,),
        },
        max_trials=1,
        max_compute_minutes=30,
        max_provider_calls=0,
        max_budget_usd=Decimal("0"),
        primary_metric="stressed_all_opportunity_net_expectancy",
        blocking_metrics=(
            "base_stressed_severe_net_expectancy",
            "stressed_day_block_lower_bound",
            "profit_factor_and_concentration",
        ),
        baselines=(
            "NO_TRADE",
            "BUY_HOLD_SESSION",
            "PRICE_ONLY_ORB_30M_EXPIRY_5M_BASELINE_V1",
            "CONTEXT_GATED_ORB_FROZEN_V1",
            "SIMPLE_RANGE_MEAN_REVERSION",
        ),
        acceptance_thresholds={"source": "docs/ADVANCEMENT_CRITERIA.md"},
        random_seeds=(1729,),
        cost_scenarios=REQUIRED_COST_SCENARIOS,
    )
    trial = TrialSpec(
        trial_id=trial_id,
        cycle_id=cycle_id,
        strategy_id=STRATEGY_ID,
        parent_artifact_id="frozen_v1_entry_contract",
        model_family="no_model",
        hypothesis=(
            "Volatility-scaled exits are evaluated as a fixed research hypothesis."
        ),
        changed_dimensions=("exit_distance_policy",),
        hyperparameters={
            "preregistration_sha256": preregistration_sha256,
            "strategy_config_sha256": strategy_config_sha256,
        },
        random_seed=1729,
    )
    clock = now or (lambda: datetime.now(tz=UTC))
    registry = AppendOnlyTrialRegistry(ledger_path, now=clock)
    # This durable append intentionally occurs before any strategy replay,
    # metric construction, or evaluation-bundle result is computed.
    registry.register_before_metrics(research_plan, trial)

    fold_results: list[V2FoldScenarioResult] = []
    for fold in ordered:
        for scenario_id in REQUIRED_COST_SCENARIOS:
            identities = tuple(
                evaluate_v2_candidate_arm(session, SCENARIOS[scenario_id])
                for session in fold.sessions
            )
            candidate_count = sum(len(item.result.candidates) for item in identities)
            fold_results.append(
                V2FoldScenarioResult(
                    fold_id=fold.fold_id,
                    scenario_id=scenario_id,
                    fixture_sha256s=tuple(
                        session.fixture_sha256 for session in fold.sessions
                    ),
                    arm_identity_sha256s=tuple(
                        item.identity.checksum for item in identities
                    ),
                    candidate_count=candidate_count,
                    no_trade_count=len(fold.sessions) - candidate_count,
                )
            )

    bundle = build_evaluation_bundle(sessions)
    v2_scenarios = {
        item.scenario_id
        for item in bundle.arm_evaluations
        if item.evaluation_arm_id == V2_EVALUATION_ARM_ID
    }
    if not set(REQUIRED_COST_SCENARIOS).issubset(v2_scenarios):
        raise StrategyV2ResearchError(
            "standard bundle omitted a preregistered V2 cost scenario"
        )
    bundle = replace(
        bundle,
        limitations=tuple(
            dict.fromkeys(
                (
                    *bundle.limitations,
                    "synthetic_mechanics_only_no_strategy_result",
                )
            )
        ),
    )
    registry.record_result(
        trial_id,
        status=TrialStatus.COMPLETED,
        metrics={
            "bundle_sha256": bundle.bundle_sha256,
            "fold_result_sha256s": tuple(
                result.checksum for result in fold_results
            ),
            "evidence_classification": EVIDENCE_CLASSIFICATION,
            "edge_claim": EDGE_CLAIM,
            "execution_authority": EXECUTION_AUTHORITY,
        },
        reason_codes=("SYNTHETIC_MECHANICS_ONLY", "NO_EDGE_CLAIM"),
    )
    return V2WalkForwardReport(
        trial_id=trial_id,
        preregistration_sha256=preregistration_sha256,
        bundle=bundle,
        fold_results=tuple(fold_results),
        ledger_path=ledger_path,
    )

__all__ = [
    "EVIDENCE_CLASSIFICATION",
    "EMBARGO",
    "PURGE",
    "REQUIRED_COST_SCENARIOS",
    "StrategyV2ResearchError",
    "V2FoldScenarioResult",
    "V2WalkForwardFold",
    "V2WalkForwardReport",
    "run_synthetic_v2_walk_forward",
]
