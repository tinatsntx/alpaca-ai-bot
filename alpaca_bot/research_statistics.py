"""Multiple-testing statistics and lifetime trial accounting for research.

The functions are deterministic and selection-only.  They grant no strategy,
promotion, broker, order, source, or live-money authority.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import itertools
import math
from pathlib import Path
from statistics import NormalDist, mean, pstdev
from typing import Mapping, Sequence

from .domain import canonical_json, require_identifier, require_utc
from .evidence_ledgers import ImmutableEvidenceLedger, EvidenceLedgerKind


DSR_MINIMUM_CONFIDENCE = 0.95
PBO_MAXIMUM = 0.20
_EULER_GAMMA = 0.5772156649015329


class ResearchStatisticsError(ValueError):
    """A trial or multiple-testing calculation is incomplete or invalid."""


@dataclass(frozen=True, slots=True)
class DeflatedSharpeResult:
    observed_sharpe: float
    benchmark_sharpe: float
    confidence: float
    observations: int
    lifetime_trials: int
    passes: bool


@dataclass(frozen=True, slots=True)
class ProbabilityBacktestOverfitResult:
    probability: float
    combinations: int
    partitions: int
    passes: bool


@dataclass(frozen=True, slots=True)
class AdvancementStatistics:
    dsr: DeflatedSharpeResult | None
    pbo: ProbabilityBacktestOverfitResult | None
    ablation_complete: bool
    promotion_blocked: bool
    reason_codes: tuple[str, ...]


class LifetimeTrialLedger:
    """Record every proposal before any outcome is inspected."""

    def __init__(self, state_root: Path) -> None:
        self._ledger = ImmutableEvidenceLedger(
            state_root, EvidenceLedgerKind.RESEARCH_TRIALS
        )

    def register(
        self,
        *,
        proposal_id: str,
        proposed_at_utc: datetime,
        hypothesis_sha256: str,
        feature_set_sha256: str,
        parameter_set_sha256: str,
        lineage_sha256s: Sequence[str] = (),
    ) -> str:
        proposal = require_identifier(proposal_id, "proposal_id")
        hashes = (hypothesis_sha256, feature_set_sha256, parameter_set_sha256)
        if any(
            not isinstance(value, str)
            or len(value) != 64
            or any(character not in "0123456789abcdef" for character in value)
            for value in hashes
        ):
            raise ResearchStatisticsError("trial identities must be lowercase SHA-256")
        published = self._ledger.append(
            record_type="research_trial_registered",
            recorded_at_utc=require_utc(proposed_at_utc, "proposed_at_utc"),
            material={
                "proposal_id": proposal,
                "hypothesis_sha256": hypothesis_sha256,
                "feature_set_sha256": feature_set_sha256,
                "parameter_set_sha256": parameter_set_sha256,
                "registered_before_outcome_access": True,
                "rejected_variations_count": True,
                "automatic_promotion": False,
            },
            lineage_sha256s=lineage_sha256s,
        )
        return published.record_sha256


def deflated_sharpe_confidence(
    returns: Sequence[float],
    *,
    lifetime_trials: int,
) -> DeflatedSharpeResult:
    values = _finite_series(returns, "returns")
    if len(values) < 3:
        raise ResearchStatisticsError("DSR requires at least three observations")
    if (
        isinstance(lifetime_trials, bool)
        or not isinstance(lifetime_trials, int)
        or lifetime_trials < 1
    ):
        raise ResearchStatisticsError("lifetime_trials must be a positive integer")
    sigma = pstdev(values)
    if sigma <= 0:
        raise ResearchStatisticsError("DSR requires nonzero return dispersion")
    observed = mean(values) / sigma
    centered = [(value - mean(values)) / sigma for value in values]
    skew = mean([value**3 for value in centered])
    kurtosis = mean([value**4 for value in centered])
    benchmark = _expected_maximum_sharpe(lifetime_trials)
    variance = 1 - skew * observed + ((kurtosis - 1) / 4) * observed * observed
    if variance <= 0:
        raise ResearchStatisticsError("DSR sampling variance is invalid")
    statistic = (
        (observed - benchmark) * math.sqrt(len(values) - 1) / math.sqrt(variance)
    )
    confidence = NormalDist().cdf(statistic)
    return DeflatedSharpeResult(
        observed,
        benchmark,
        confidence,
        len(values),
        lifetime_trials,
        confidence >= DSR_MINIMUM_CONFIDENCE,
    )


def probability_of_backtest_overfitting(
    strategy_returns: Sequence[Sequence[float]],
    *,
    partitions: int = 10,
) -> ProbabilityBacktestOverfitResult:
    strategies = tuple(
        _finite_series(values, "strategy_returns") for values in strategy_returns
    )
    if len(strategies) < 2 or any(
        len(values) != len(strategies[0]) for values in strategies
    ):
        raise ResearchStatisticsError(
            "PBO requires equal-length returns for at least two trials"
        )
    count = len(strategies[0])
    if partitions < 4 or partitions % 2 or count < partitions or count % partitions:
        raise ResearchStatisticsError(
            "PBO partitions must be even and divide the observation count"
        )
    block = count // partitions
    negative = 0
    combinations = 0
    for selected in itertools.combinations(range(partitions), partitions // 2):
        training_blocks = set(selected)
        train_indexes = [
            index
            for part in training_blocks
            for index in range(part * block, (part + 1) * block)
        ]
        test_indexes = [
            index
            for part in range(partitions)
            if part not in training_blocks
            for index in range(part * block, (part + 1) * block)
        ]
        training_scores = [
            _sharpe([values[index] for index in train_indexes]) for values in strategies
        ]
        winner = max(
            range(len(strategies)), key=lambda index: (training_scores[index], -index)
        )
        testing_scores = [
            _sharpe([values[index] for index in test_indexes]) for values in strategies
        ]
        order = sorted(
            range(len(strategies)), key=lambda index: (testing_scores[index], -index)
        )
        rank = order.index(winner) + 1
        omega = (rank - 0.5) / len(strategies)
        if math.log(omega / (1 - omega)) <= 0:
            negative += 1
        combinations += 1
    probability = negative / combinations
    return ProbabilityBacktestOverfitResult(
        probability,
        combinations,
        partitions,
        probability <= PBO_MAXIMUM,
    )


def advancement_statistics(
    *,
    returns: Sequence[float] | None,
    lifetime_trials: int | None,
    strategy_returns: Sequence[Sequence[float]] | None,
    ablation_results: Mapping[str, object] | None,
    partitions: int = 10,
) -> AdvancementStatistics:
    reasons: list[str] = []
    dsr = None
    pbo = None
    if returns is None or lifetime_trials is None:
        reasons.append("DSR_UNAVAILABLE")
    else:
        dsr = deflated_sharpe_confidence(returns, lifetime_trials=lifetime_trials)
        if not dsr.passes:
            reasons.append("DSR_CONFIDENCE_BELOW_0_95")
    if strategy_returns is None:
        reasons.append("PBO_UNAVAILABLE")
    else:
        pbo = probability_of_backtest_overfitting(
            strategy_returns, partitions=partitions
        )
        if not pbo.passes:
            reasons.append("PBO_ABOVE_0_20")
    ablation_complete = bool(ablation_results) and all(
        isinstance(key, str)
        and bool(key)
        and isinstance(value, Mapping)
        and value.get("status") == "COMPLETED"
        and _positive_count(value.get("baseline_observations"))
        and _positive_count(value.get("ablated_observations"))
        and _lower_sha256(value.get("result_sha256"))
        for key, value in ablation_results.items()
    )
    if not ablation_complete:
        reasons.append("FEATURE_ABLATION_UNAVAILABLE")
    return AdvancementStatistics(
        dsr, pbo, ablation_complete, bool(reasons), tuple(reasons)
    )


def trial_identity(material: Mapping[str, object]) -> str:
    return hashlib.sha256(canonical_json(dict(material)).encode("utf-8")).hexdigest()


def _positive_count(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _lower_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _expected_maximum_sharpe(trials: int) -> float:
    if trials == 1:
        return 0.0
    normal = NormalDist()
    return (1 - _EULER_GAMMA) * normal.inv_cdf(
        1 - 1 / trials
    ) + _EULER_GAMMA * normal.inv_cdf(1 - 1 / (trials * math.e))


def _finite_series(values: Sequence[float], name: str) -> tuple[float, ...]:
    if isinstance(values, (str, bytes)):
        raise TypeError(f"{name} must be a numeric sequence")
    result = tuple(float(value) for value in values)
    if not result or any(not math.isfinite(value) for value in result):
        raise ResearchStatisticsError(f"{name} must contain finite values")
    return result


def _sharpe(values: Sequence[float]) -> float:
    dispersion = pstdev(values)
    if dispersion == 0:
        return (
            math.inf if mean(values) > 0 else (-math.inf if mean(values) < 0 else 0.0)
        )
    return mean(values) / dispersion


__all__ = [
    "AdvancementStatistics",
    "DSR_MINIMUM_CONFIDENCE",
    "DeflatedSharpeResult",
    "LifetimeTrialLedger",
    "PBO_MAXIMUM",
    "ProbabilityBacktestOverfitResult",
    "ResearchStatisticsError",
    "advancement_statistics",
    "deflated_sharpe_confidence",
    "probability_of_backtest_overfitting",
    "trial_identity",
]
