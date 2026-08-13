"""Deterministic broker-free strategy comparison and gate evaluation.

The bundle consumes immutable replay journals.  It evaluates the exact frozen
context strategy through :mod:`alpaca_bot.strategy_evaluation`, keeps the
price-only parent separately identified, and builds the other preregistered
research baselines without constructing a provider or execution client.

The gate result is descriptive evidence only.  It cannot register, promote,
activate, or submit anything, and insufficient evidence always retains
``NO_EDGE_CLAIM``.
"""

from __future__ import annotations

from dataclasses import dataclass, fields, is_dataclass, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from enum import StrEnum
import hashlib
import json
from pathlib import Path
from typing import Any, Mapping, Sequence

from .data import EventEnvelope, MarketBar, MarketQuote, canonical_sha256
from .fixture_io import LoadedReplay
from .replay import (
    BASE,
    SCENARIOS,
    ReplayClock,
    ReplayEngine,
)
from .research_statistics import advancement_statistics
from .strategy import (
    OpeningRangeConfig,
    OpeningRangeMomentumStrategy,
    Regime,
    StrategyContext,
    derive_causal_features,
)
from .strategy_v2_candidate import default_strategy_v2
from .strategy_edge import (
    DecisionAction,
    DecisionRow,
    EvaluationSummary,
    ExecutionAssumptions,
    IntendedOrderEconomics,
    OutcomeRow,
    OutcomeStatus,
    SensitivityPoint,
    ValueStatus,
    canonical_row_sha256,
    evaluate_strategy_edge,
    protocol_document_sha256,
    validate_protocol_document,
)
from .strategy_evaluation import (
    CONTEXT_EVALUATION_ARM_ID,
    CONTEXT_STRATEGY_ID,
    PRICE_ONLY_EVALUATION_ARM_ID,
    V2_EVALUATION_ARM_ID,
    V2_STRATEGY_ID,
    StrategyArmIdentity,
    StrategyArmReplay,
    candidate_opportunity_sha256,
    evaluate_context_arm,
    evaluate_price_only_arm,
    evaluate_v2_candidate_arm,
    require_arm_identity_parity,
)


UTC = timezone.utc
SCHEMA_VERSION = "evaluation-bundle-v1"
CRITERIA_ID = "strategy-edge-gates-v1"
NO_TRADE_ARM_ID = "NO_TRADE"
BUY_HOLD_ARM_ID = "BUY_HOLD_SESSION"
RANDOM_ARM_ID = "RANDOM_MATCHED_HOLD"
MEAN_REVERSION_ARM_ID = "SIMPLE_RANGE_MEAN_REVERSION"
RANDOM_SEED_COUNT = 1_000
BOOTSTRAP_RESAMPLES = 10_000
REFERENCE_NOTIONAL = Decimal("100")
FRACTIONAL_INCREMENT = Decimal("0.000001")
FROZEN_RESEARCH_UNIVERSE = ("SPY", "QQQ", "IWM", "DIA")
IMPUTED_BAR_ORIGIN = "IMPUTED_NO_PROVIDER_BAR"
IMPUTED_BAR_NO_TRADE_REASON = "imputed_bar_data_quality_no_trade"
_ZERO = Decimal("0")
_ONE = Decimal("1")
_BPS = Decimal("10000")
_REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PROTOCOL_PATH = (
    _REPOSITORY_ROOT / "artifacts" / "research" / "strategy_edge_preregistration_v1.json"
)
DEFAULT_CRITERIA_PATH = _REPOSITORY_ROOT / "docs" / "ADVANCEMENT_CRITERIA.md"

_PARAMETER_NAMES = frozenset(
    {
        "opening_range",
        "signal_expiry",
        "breakout_buffer_bps",
        "max_quote_age",
        "max_feature_age",
        "max_spread_bps",
        "min_relative_volume",
        "relative_volume_lookback",
        "regime_lookback",
        "regime_trend_threshold_bps",
        "stop_loss_bps",
        "take_profit_bps",
        "maximum_holding_period",
        "base_notional",
    }
)
_TIME_PARAMETERS = frozenset(
    {"opening_range", "signal_expiry", "max_quote_age", "max_feature_age", "maximum_holding_period"}
)
_INTEGER_PARAMETERS = frozenset({"relative_volume_lookback", "regime_lookback"})
REQUIRED_SENSITIVITY_PARAMETERS = (
    "breakout_buffer_bps",
    "max_spread_bps",
    "min_relative_volume",
    "regime_trend_threshold_bps",
    "stop_loss_bps",
    "take_profit_bps",
    "maximum_holding_period",
    "base_notional",
)
_REQUIRED_VARIANT_KEYS = frozenset(
    (parameter, direction)
    for parameter in REQUIRED_SENSITIVITY_PARAMETERS
    for direction in ("minus_10_percent", "plus_10_percent")
)


class EvaluationBundleError(ValueError):
    """The evaluation would violate preregistration or causal lineage."""


class ClauseStatus(StrEnum):
    PASS = "PASS"
    FAIL = "FAIL"
    NOT_EVALUABLE = "NOT_EVALUABLE"


@dataclass(frozen=True, slots=True)
class RegisteredParameterVariant:
    """One immutable one-at-a-time sensitivity trial registration.

    The registration hash covers every field other than itself.  The value is
    derived from the frozen center by direction; callers cannot inject a
    result-selected threshold.
    """

    variant_id: str
    parameter_name: str
    direction: str
    registered_at_utc: datetime
    ledger_entry_sha256: str
    registration_origin: str = "HUMAN_PRE_REGISTERED"
    ledger_scope: str = "LIFETIME_GLOBAL"
    results_observed_before_registration: bool = False

    def __post_init__(self) -> None:
        if not self.variant_id or len(self.variant_id) > 128:
            raise EvaluationBundleError("variant_id must be a bounded identifier")
        if self.parameter_name not in _PARAMETER_NAMES:
            raise EvaluationBundleError("parameter is not in the registered sensitivity domain")
        if self.direction not in {"minus_10_percent", "plus_10_percent"}:
            raise EvaluationBundleError("sensitivity direction must be exactly minus or plus ten percent")
        timestamp = _utc(self.registered_at_utc, "registered_at_utc")
        object.__setattr__(self, "registered_at_utc", timestamp)
        if (
            self.registration_origin != "HUMAN_PRE_REGISTERED"
            or self.ledger_scope != "LIFETIME_GLOBAL"
            or self.results_observed_before_registration
        ):
            raise EvaluationBundleError("parameter sensitivity was not preregistered")
        expected = canonical_sha256(self.registration_payload())
        if self.ledger_entry_sha256 != expected:
            raise EvaluationBundleError("parameter registration content hash does not match")

    def registration_payload(self) -> Mapping[str, object]:
        return {
            "variant_id": self.variant_id,
            "parameter_name": self.parameter_name,
            "direction": self.direction,
            "registered_at_utc": self.registered_at_utc,
            "registration_origin": self.registration_origin,
            "ledger_scope": self.ledger_scope,
            "results_observed_before_registration": self.results_observed_before_registration,
        }


def parameter_variant_registration_sha256(
    *,
    variant_id: str,
    parameter_name: str,
    direction: str,
    registered_at_utc: datetime,
) -> str:
    """Return the content hash required by ``RegisteredParameterVariant``."""

    return canonical_sha256(
        {
            "variant_id": variant_id,
            "parameter_name": parameter_name,
            "direction": direction,
            "registered_at_utc": _utc(registered_at_utc, "registered_at_utc"),
            "registration_origin": "HUMAN_PRE_REGISTERED",
            "ledger_scope": "LIFETIME_GLOBAL",
            "results_observed_before_registration": False,
        }
    )


@dataclass(frozen=True, slots=True)
class ParameterVariantLedgerEvidence:
    """Runner-retained provenance for one sensitivity registration.

    This records what the strict input runner verified.  It is intentionally
    not sufficient by itself to pass G0.5 because the pure bundle builder does
    not yet receive and independently verify the canonical ledger bytes.
    """

    variant_id: str
    ledger_sha256: str
    ledger_record_sha256: str
    ledger_sequence: int
    validation_status: str
    population_accessed_before_registration: bool
    split_accessed_before_registration: bool
    results_observed_before_registration: bool
    result_status: str

    def __post_init__(self) -> None:
        if not self.variant_id or len(self.variant_id) > 128:
            raise EvaluationBundleError("variant ledger evidence has an invalid ID")
        _sha256(self.ledger_sha256, "variant ledger SHA-256")
        _sha256(self.ledger_record_sha256, "variant ledger record SHA-256")
        if (
            isinstance(self.ledger_sequence, bool)
            or not isinstance(self.ledger_sequence, int)
            or self.ledger_sequence <= 0
        ):
            raise EvaluationBundleError("variant ledger sequence must be positive")
        if (
            self.validation_status
            != "RUNNER_VALIDATED_PRE_ACCESS_PREREGISTRATION"
            or self.population_accessed_before_registration
            or self.split_accessed_before_registration
            or self.results_observed_before_registration
            or self.result_status != "NOT_EVALUATED"
        ):
            raise EvaluationBundleError(
                "variant ledger evidence does not retain validated preregistration"
            )


@dataclass(frozen=True, slots=True)
class QualificationEvidence:
    """Content-addressed split/population evidence needed for a qualifying gate.

    Lists, rather than free-form pass booleans, let the evaluator recompute the
    quantity, fold, untouched-block, denominator, and violation clauses.
    """

    population_manifest_sha256: str
    split_manifest_sha256: str
    criteria_sha256: str
    denominator_fixture_sha256s: tuple[str, ...]
    oos_fixture_sha256s: tuple[str, ...]
    untouched_fixture_sha256s: tuple[str, ...]
    fold_assignments: tuple[tuple[str, str], ...]
    integrity_violations: tuple[str, ...] = ()
    post_hoc_changes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for name in (
            "population_manifest_sha256",
            "split_manifest_sha256",
            "criteria_sha256",
        ):
            _sha256(getattr(self, name), name)
        for name in (
            "denominator_fixture_sha256s",
            "oos_fixture_sha256s",
            "untouched_fixture_sha256s",
        ):
            values = tuple(getattr(self, name))
            if len(values) != len(set(values)):
                raise EvaluationBundleError(f"{name} contains duplicates")
            for value in values:
                _sha256(value, name)
            object.__setattr__(self, name, values)
        folds = tuple(self.fold_assignments)
        if len(folds) != len({fixture for fixture, _ in folds}):
            raise EvaluationBundleError("fold assignments contain duplicate fixtures")
        for fixture, fold_id in folds:
            _sha256(fixture, "fold fixture")
            if not fold_id or len(fold_id) > 128:
                raise EvaluationBundleError("fold_id must be bounded")
        object.__setattr__(self, "fold_assignments", folds)
        if any(not item or len(item) > 256 for item in (*self.integrity_violations, *self.post_hoc_changes)):
            raise EvaluationBundleError("qualification reason is invalid")


@dataclass(frozen=True, slots=True)
class ArmScenarioEvaluation:
    evaluation_arm_id: str
    required_baseline_id: str | None
    scenario_id: str
    summary: EvaluationSummary
    decision_sha256s: tuple[str, ...]
    decision_no_trade_reason_codes: tuple[tuple[str, ...], ...]
    outcome_sha256s: tuple[str, ...]
    source_journal_sha256s: tuple[str, ...]
    evaluation_sha256: str

    def __post_init__(self) -> None:
        if self.summary.evaluation_arm_id != self.evaluation_arm_id:
            raise EvaluationBundleError("arm summary identity mismatch")
        if self.summary.execution_scenario_id != self.scenario_id:
            raise EvaluationBundleError("arm scenario identity mismatch")
        if len(self.decision_no_trade_reason_codes) != len(self.decision_sha256s):
            raise EvaluationBundleError("decision reason lineage is misaligned")
        if any(
            any(not code or len(code) > 128 for code in codes)
            for codes in self.decision_no_trade_reason_codes
        ):
            raise EvaluationBundleError("decision NO_TRADE reason code is invalid")
        for values in (
            self.decision_sha256s,
            self.outcome_sha256s,
            self.source_journal_sha256s,
        ):
            if not values:
                raise EvaluationBundleError("evaluation lineage cannot be empty")
            for value in values:
                _sha256(value, "evaluation lineage")
        expected = canonical_sha256(
            {
                "evaluation_arm_id": self.evaluation_arm_id,
                "required_baseline_id": self.required_baseline_id,
                "scenario_id": self.scenario_id,
                "summary": self.summary,
                "decision_sha256s": self.decision_sha256s,
                "decision_no_trade_reason_codes": self.decision_no_trade_reason_codes,
                "outcome_sha256s": self.outcome_sha256s,
                "source_journal_sha256s": self.source_journal_sha256s,
            }
        )
        if self.evaluation_sha256 != expected:
            raise EvaluationBundleError("arm evaluation hash does not match")


@dataclass(frozen=True, slots=True)
class RandomSeedEvaluation:
    seed_index: int
    evaluation: ArmScenarioEvaluation

    def __post_init__(self) -> None:
        if not 0 <= self.seed_index < RANDOM_SEED_COUNT:
            raise EvaluationBundleError("random seed index is outside the frozen set")
        if self.evaluation.evaluation_arm_id != RANDOM_ARM_ID:
            raise EvaluationBundleError("random result has the wrong arm")


@dataclass(frozen=True, slots=True)
class RandomScenarioDistribution:
    scenario_id: str
    seed_count: int
    independent_opportunities_per_seed: int
    seed_evaluations: tuple[RandomSeedEvaluation, ...]
    scored_seed_count: int
    unscored_seed_count: int
    quantile_status: str
    net_expectancy_p05_usd: Decimal | None
    net_expectancy_median_usd: Decimal | None
    net_expectancy_p95_usd: Decimal | None
    distribution_sha256: str

    def __post_init__(self) -> None:
        if self.seed_count != RANDOM_SEED_COUNT or len(self.seed_evaluations) != self.seed_count:
            raise EvaluationBundleError("the complete 1000-seed random distribution is required")
        if tuple(item.seed_index for item in self.seed_evaluations) != tuple(range(self.seed_count)):
            raise EvaluationBundleError("random seeds must be complete and ordered")
        if any(item.evaluation.scenario_id != self.scenario_id for item in self.seed_evaluations):
            raise EvaluationBundleError("random distribution mixes scenarios")
        actual_unscored = sum(
            item.evaluation.summary.net_expectancy_usd is None
            for item in self.seed_evaluations
        )
        if (
            isinstance(self.scored_seed_count, bool)
            or not isinstance(self.scored_seed_count, int)
            or isinstance(self.unscored_seed_count, bool)
            or not isinstance(self.unscored_seed_count, int)
            or self.scored_seed_count < 0
            or self.unscored_seed_count < 0
            or self.scored_seed_count + self.unscored_seed_count != self.seed_count
            or self.unscored_seed_count != actual_unscored
        ):
            raise EvaluationBundleError("random scored/unscored seed counts are inconsistent")
        quantiles = (
            self.net_expectancy_p05_usd,
            self.net_expectancy_median_usd,
            self.net_expectancy_p95_usd,
        )
        expected_status = (
            "COMPLETE"
            if self.unscored_seed_count == 0
            else "NOT_EVALUABLE_UNSCORED_SEEDS"
        )
        if self.quantile_status != expected_status:
            raise EvaluationBundleError("random quantile status is inconsistent")
        if self.unscored_seed_count == 0:
            if any(value is None for value in quantiles):
                raise EvaluationBundleError("complete random distribution requires quantiles")
        elif any(value is not None for value in quantiles):
            raise EvaluationBundleError(
                "random quantiles cannot discard unscored seed results"
            )
        expected = canonical_sha256(
            {
                "scenario_id": self.scenario_id,
                "seed_count": self.seed_count,
                "independent_opportunities_per_seed": self.independent_opportunities_per_seed,
                "seed_evaluation_sha256s": tuple(
                    item.evaluation.evaluation_sha256 for item in self.seed_evaluations
                ),
                "scored_seed_count": self.scored_seed_count,
                "unscored_seed_count": self.unscored_seed_count,
                "quantile_status": self.quantile_status,
                "net_expectancy_p05_usd": self.net_expectancy_p05_usd,
                "net_expectancy_median_usd": self.net_expectancy_median_usd,
                "net_expectancy_p95_usd": self.net_expectancy_p95_usd,
            }
        )
        if self.distribution_sha256 != expected:
            raise EvaluationBundleError("random distribution hash does not match")


@dataclass(frozen=True, slots=True)
class ParameterSensitivityEvaluation:
    variant_id: str
    parameter_name: str
    direction: str
    center_value: str
    variant_value: str
    registration_sha256: str
    strategy_config_sha256: str
    stressed_evaluation: ArmScenarioEvaluation
    selected_for_strategy: bool = False

    def __post_init__(self) -> None:
        if self.selected_for_strategy:
            raise EvaluationBundleError("sensitivity output cannot select a strategy")
        for value in (self.registration_sha256, self.strategy_config_sha256):
            _sha256(value, "sensitivity hash")


@dataclass(frozen=True, slots=True)
class GateClauseResult:
    clause_id: str
    status: ClauseStatus | str
    observed: str
    required: str
    reason_codes: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "status", ClauseStatus(self.status))
        if not self.clause_id or not self.observed or not self.required or not self.reason_codes:
            raise EvaluationBundleError("gate clause evidence is incomplete")


@dataclass(frozen=True, slots=True)
class HistoricalGateEvaluation:
    criteria_id: str
    criteria_sha256: str
    gate_0_clauses: tuple[GateClauseResult, ...]
    gate_1_clauses: tuple[GateClauseResult, ...]
    gate_0_passed: bool
    gate_1_passed: bool
    result: str
    edge_status: str = "NO_EDGE_CLAIM"
    automatic_promotion: bool = False
    order_authority: str = "NO_TRADE"
    live_money_execution: str = "FORBIDDEN"

    def __post_init__(self) -> None:
        _sha256(self.criteria_sha256, "criteria_sha256")
        if self.criteria_id != CRITERIA_ID:
            raise EvaluationBundleError("unknown advancement criteria")
        if self.gate_0_passed != all(item.status is ClauseStatus.PASS for item in self.gate_0_clauses):
            raise EvaluationBundleError("Gate 0 result does not match its clauses")
        if self.gate_1_passed != all(item.status is ClauseStatus.PASS for item in self.gate_1_clauses):
            raise EvaluationBundleError("Gate 1 result does not match its clauses")
        expected = (
            "PASS_CRITERIA_ONLY_PENDING_EXPLICIT_HUMAN_DECISION"
            if self.gate_0_passed and self.gate_1_passed
            else "FAIL_TO_ADVANCE"
        )
        if self.result != expected:
            raise EvaluationBundleError("historical gate result is inconsistent")
        if (
            self.edge_status != "NO_EDGE_CLAIM"
            or self.automatic_promotion
            or self.order_authority != "NO_TRADE"
            or self.live_money_execution != "FORBIDDEN"
        ):
            raise EvaluationBundleError("evaluation gate cannot carry execution authority")


@dataclass(frozen=True, slots=True)
class EvaluationBundle:
    protocol_id: str
    protocol_sha256: str
    criteria_id: str
    criteria_sha256: str
    dataset_sha256: str
    fixture_sha256s: tuple[str, ...]
    journal_sha256s: tuple[str, ...]
    cost_policy_id: str
    arm_evaluations: tuple[ArmScenarioEvaluation, ...]
    random_distributions: tuple[RandomScenarioDistribution, ...]
    latency_sensitivity: tuple[SensitivityPoint, ...]
    parameter_sensitivity: tuple[ParameterSensitivityEvaluation, ...]
    parameter_variant_ledger_evidence: tuple[ParameterVariantLedgerEvidence, ...]
    gate_evaluation: HistoricalGateEvaluation
    limitations: tuple[str, ...]
    edge_status: str = "NO_EDGE_CLAIM"
    adaptive_model_authority: str = "SHADOW_ONLY"
    broker_clients_constructed: int = 0
    order_intents_created: int = 0
    client_order_ids_created: int = 0
    submissions: int = 0
    cancellations: int = 0
    replacements: int = 0
    position_mutations: int = 0
    automatic_promotion: bool = False
    live_money_execution: str = "FORBIDDEN"
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        for value in (self.protocol_sha256, self.criteria_sha256, self.dataset_sha256):
            _sha256(value, "bundle hash")
        if self.criteria_id != CRITERIA_ID or self.schema_version != SCHEMA_VERSION:
            raise EvaluationBundleError("evaluation bundle schema/criteria changed")
        if len(self.fixture_sha256s) != len(set(self.fixture_sha256s)):
            raise EvaluationBundleError("duplicate fixtures are forbidden")
        if len(self.journal_sha256s) != len(self.fixture_sha256s):
            raise EvaluationBundleError("every fixture must retain one journal hash")
        if self.gate_evaluation.criteria_sha256 != self.criteria_sha256:
            raise EvaluationBundleError("bundle and gate criteria differ")
        expected_pairs = {
            (arm, scenario)
            for arm in (
                CONTEXT_EVALUATION_ARM_ID,
                NO_TRADE_ARM_ID,
                BUY_HOLD_ARM_ID,
                PRICE_ONLY_EVALUATION_ARM_ID,
                V2_EVALUATION_ARM_ID,
                MEAN_REVERSION_ARM_ID,
            )
            for scenario in SCENARIOS
        }
        observed_pairs = {
            (item.evaluation_arm_id, item.scenario_id) for item in self.arm_evaluations
        }
        if observed_pairs != expected_pairs or len(self.arm_evaluations) != len(expected_pairs):
            raise EvaluationBundleError("deterministic baseline/cost matrix is incomplete")
        if tuple(item.scenario_id for item in self.random_distributions) != tuple(SCENARIOS):
            raise EvaluationBundleError("random cost matrix is incomplete or unordered")
        evidence_ids = tuple(
            item.variant_id for item in self.parameter_variant_ledger_evidence
        )
        if evidence_ids != tuple(sorted(evidence_ids)) or len(evidence_ids) != len(
            set(evidence_ids)
        ):
            raise EvaluationBundleError(
                "variant ledger evidence must be unique and canonically ordered"
            )
        if self.parameter_variant_ledger_evidence:
            sensitivity_ids = {item.variant_id for item in self.parameter_sensitivity}
            if set(evidence_ids) != sensitivity_ids:
                raise EvaluationBundleError(
                    "variant ledger evidence differs from evaluated sensitivity trials"
                )
            if len(
                {item.ledger_sha256 for item in self.parameter_variant_ledger_evidence}
            ) != 1 or len(
                {
                    item.ledger_record_sha256
                    for item in self.parameter_variant_ledger_evidence
                }
            ) != len(self.parameter_variant_ledger_evidence) or len(
                {item.ledger_sequence for item in self.parameter_variant_ledger_evidence}
            ) != len(self.parameter_variant_ledger_evidence):
                raise EvaluationBundleError(
                    "variant ledger evidence is not one unique lifetime ledger chain"
                )
        zero_fields = (
            self.broker_clients_constructed,
            self.order_intents_created,
            self.client_order_ids_created,
            self.submissions,
            self.cancellations,
            self.replacements,
            self.position_mutations,
        )
        if (
            any(value != 0 for value in zero_fields)
            or self.edge_status != "NO_EDGE_CLAIM"
            or self.adaptive_model_authority != "SHADOW_ONLY"
            or self.automatic_promotion
            or self.live_money_execution != "FORBIDDEN"
        ):
            raise EvaluationBundleError("evaluation bundle cannot carry trading authority")

    @property
    def bundle_sha256(self) -> str:
        return canonical_sha256(
            {field.name: getattr(self, field.name) for field in fields(self)}
        )

    def to_dict(self) -> dict[str, object]:
        return {**_jsonable(self), "bundle_sha256": self.bundle_sha256}


@dataclass(frozen=True, slots=True)
class _ScenarioPolicy:
    assumptions: ExecutionAssumptions
    latency_events: int


@dataclass(frozen=True, slots=True)
class _Quote:
    index: int
    event: EventEnvelope
    quote: MarketQuote


@dataclass(frozen=True, slots=True)
class _Bar:
    index: int
    event: EventEnvelope
    bar: MarketBar


@dataclass(frozen=True, slots=True)
class _Signal:
    opportunity_id: str
    evaluation_arm_id: str
    required_baseline_id: str | None
    strategy_id: str
    symbol: str
    session_date: date
    regime: str
    observed_at_utc: datetime
    available_at_utc: datetime
    decision_quote: _Quote
    source_event_ids: tuple[str, ...]
    stop_price: Decimal | None
    take_profit: Decimal | None
    exit_at_utc: datetime
    reason_codes: tuple[str, ...]
    parameter_set_sha256: str
    forced_exit_event_id: str | None = None
    session_close_exit: bool = False


@dataclass(frozen=True, slots=True)
class _Rows:
    decisions: tuple[DecisionRow, ...]
    outcomes: tuple[OutcomeRow, ...]
    journals: tuple[str, ...]


def _is_imputed_bar_event(event: EventEnvelope) -> bool:
    return (
        event.event_type == "bar"
        and event.payload.get("bar_origin") == IMPUTED_BAR_ORIGIN
    )


def _utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise EvaluationBundleError(f"{name} must be timezone-aware UTC")
    result = value.astimezone(UTC)
    if value.utcoffset() != timedelta(0):
        raise EvaluationBundleError(f"{name} must use UTC")
    return result


def _sha256(value: str, name: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise EvaluationBundleError(f"{name} must be lowercase SHA-256")
    return value


def _decimal(value: object, name: str, *, positive: bool = False) -> Decimal:
    if isinstance(value, (bool, float)):
        raise EvaluationBundleError(f"{name} must use exact decimal data")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (ValueError, TypeError) as exc:
        raise EvaluationBundleError(f"{name} is not decimal") from exc
    if not result.is_finite() or (positive and result <= 0):
        raise EvaluationBundleError(f"{name} is invalid")
    return result


def _timestamp(value: object, name: str) -> datetime:
    if isinstance(value, datetime):
        return _utc(value, name)
    if not isinstance(value, str):
        raise EvaluationBundleError(f"{name} must be ISO-8601")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise EvaluationBundleError(f"{name} must be ISO-8601") from exc
    return _utc(parsed, name)


def _jsonable(value: object) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, StrEnum):
        return value.value
    if is_dataclass(value):
        return {field.name: _jsonable(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable(item) for item in value]
    return value


def _normalized_population_config_sha256(
    config: OpeningRangeConfig,
    *,
    active_symbol: str,
) -> str:
    """Hash one fixed strategy after removing single-symbol transport shape.

    Historical replay captures are intentionally one symbol per file and
    therefore serialize ``universe=[active_symbol]``.  That transport
    projection is not a parameter trial.  Only that exact projection (or the
    already-normalized sealed universe) may be expanded for population
    comparison; every other config field remains byte-for-byte hash material.
    """

    if active_symbol not in FROZEN_RESEARCH_UNIVERSE:
        raise EvaluationBundleError("fixture active symbol is outside the frozen universe")
    if tuple(config.universe) not in {
        (active_symbol,),
        FROZEN_RESEARCH_UNIVERSE,
    }:
        raise EvaluationBundleError(
            "fixture universe is not an exact single-symbol transport projection"
        )
    return canonical_sha256(replace(config, universe=FROZEN_RESEARCH_UNIVERSE))


def _load_protocol(protocol_path: Path, criteria_path: Path) -> tuple[Mapping[str, Any], str, str]:
    protocol_source = Path(protocol_path).resolve()
    criteria_source = Path(criteria_path).resolve()
    if (
        protocol_source.is_symlink()
        or criteria_source.is_symlink()
        or not protocol_source.is_file()
        or not criteria_source.is_file()
    ):
        raise EvaluationBundleError("protocol and criteria must be direct regular files")
    try:
        protocol = json.loads(protocol_source.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise EvaluationBundleError("strategy-edge protocol is not valid UTF-8 JSON") from exc
    if not isinstance(protocol, dict):
        raise EvaluationBundleError("strategy-edge protocol must be an object")
    validate_protocol_document(protocol)
    criteria_bytes = criteria_source.read_bytes()
    criteria_hash = hashlib.sha256(criteria_bytes).hexdigest()
    authority = protocol.get("advancement_criteria_authority")
    if not isinstance(authority, Mapping) or authority.get("authoritative_sha256") != criteria_hash:
        raise EvaluationBundleError("authoritative advancement criteria hash mismatch")
    try:
        criteria_text = criteria_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise EvaluationBundleError("advancement criteria is not UTF-8") from exc
    if f"Criteria ID: `{CRITERIA_ID}`" not in criteria_text:
        raise EvaluationBundleError("advancement criteria ID is missing")
    return protocol, protocol_document_sha256(protocol), criteria_hash


def _scenario_policies(protocol: Mapping[str, Any]) -> Mapping[str, _ScenarioPolicy]:
    raw = protocol.get("cost_scenarios")
    if not isinstance(raw, list):
        raise EvaluationBundleError("protocol cost scenarios are missing")
    result: dict[str, _ScenarioPolicy] = {}
    for row in raw:
        if not isinstance(row, Mapping):
            raise EvaluationBundleError("protocol cost scenario is invalid")
        scenario_id = str(row.get("id", ""))
        replay_scenario = SCENARIOS.get(scenario_id)
        if replay_scenario is None:
            raise EvaluationBundleError("protocol contains an unknown cost scenario")
        latency_events = row.get("latency_events")
        latency_floor = row.get("latency_floor_ms")
        if (
            isinstance(latency_events, bool)
            or not isinstance(latency_events, int)
            or latency_events != replay_scenario.latency_events
            or isinstance(latency_floor, bool)
            or not isinstance(latency_floor, int)
        ):
            raise EvaluationBundleError("cost scenario latency differs from replay registration")
        fill_fraction = _decimal(row.get("modeled_fill_fraction"), "modeled_fill_fraction")
        rejection = _decimal(row.get("rejection_probability"), "rejection_probability")
        cancellation = _decimal(row.get("cancellation_probability"), "cancellation_probability")
        assumptions = ExecutionAssumptions(
            scenario_id=scenario_id,
            quoted_spread_bps=_ZERO,
            slippage_bps_per_side=_decimal(
                row.get("slippage_bps_per_side"), "slippage_bps_per_side"
            ),
            latency_ms=latency_floor,
            modeled_fill_fraction=fill_fraction,
            rejection_probability=rejection,
            cancellation_probability=cancellation,
            fees_bps_round_trip=_decimal(
                row.get("fees_bps_round_trip"), "fees_bps_round_trip"
            ),
            fractional_share_increment=FRACTIONAL_INCREMENT,
        )
        result[scenario_id] = _ScenarioPolicy(assumptions, latency_events)
    if tuple(result) != tuple(SCENARIOS):
        raise EvaluationBundleError("protocol must preserve all four ordered cost scenarios")
    return result


def _session_date(loaded: LoadedReplay) -> date:
    session_ids = {event.session_id for event in loaded.events}
    if len(session_ids) != 1:
        raise EvaluationBundleError("one fixture must contain exactly one session")
    try:
        return date.fromisoformat(next(iter(session_ids)))
    except ValueError as exc:
        raise EvaluationBundleError("fixture session ID is not an ISO date") from exc


def _active_symbol(loaded: LoadedReplay) -> str:
    symbols = {event.symbol for event in loaded.events if event.symbol is not None}
    if len(symbols) != 1:
        raise EvaluationBundleError("one fixture must contain exactly one active symbol")
    return next(iter(symbols))


def _market_events(loaded: LoadedReplay) -> tuple[tuple[_Bar, ...], tuple[_Quote, ...]]:
    bars: list[_Bar] = []
    quotes: list[_Quote] = []
    for index, event in enumerate(loaded.events):
        payload = event.payload
        if event.event_type == "bar":
            bar = MarketBar(
                event_id=event.event_id,
                symbol=event.symbol or "",
                start_at=_timestamp(payload.get("start_at"), "bar.start_at"),
                end_at=_timestamp(payload.get("end_at"), "bar.end_at"),
                available_at=event.available_at,
                open=_decimal(payload.get("open"), "bar.open", positive=True),
                high=_decimal(payload.get("high"), "bar.high", positive=True),
                low=_decimal(payload.get("low"), "bar.low", positive=True),
                close=_decimal(payload.get("close"), "bar.close", positive=True),
                volume=_decimal(payload.get("volume"), "bar.volume"),
                feed=event.feed,
                sequence=event.sequence,
            )
            bars.append(_Bar(index, event, bar))
        elif event.event_type == "quote":
            quote = MarketQuote(
                event_id=event.event_id,
                symbol=event.symbol or "",
                event_at=_timestamp(
                    payload.get("event_at", event.exchange_timestamp), "quote.event_at"
                ),
                available_at=event.available_at,
                bid=_decimal(payload.get("bid"), "quote.bid", positive=True),
                ask=_decimal(payload.get("ask"), "quote.ask", positive=True),
                bid_size=_decimal(payload.get("bid_size", "0"), "quote.bid_size"),
                ask_size=_decimal(payload.get("ask_size", "0"), "quote.ask_size"),
                feed=event.feed,
                sequence=event.sequence,
            )
            quotes.append(_Quote(index, event, quote))
    return tuple(bars), tuple(quotes)


def _decision_grade_quote(
    quote: _Quote,
    *,
    at_utc: datetime | None,
    max_age: timedelta,
    max_spread_bps: Decimal,
) -> bool:
    as_of = quote.quote.available_at if at_utc is None else at_utc
    return (
        quote.quote.event_at <= quote.quote.available_at <= as_of
        and as_of - quote.quote.event_at <= max_age
        and quote.quote.spread_bps <= max_spread_bps
        and quote.quote.bid > _ZERO
        and quote.quote.ask >= quote.quote.bid
    )


def _event_index(loaded: LoadedReplay) -> Mapping[str, EventEnvelope]:
    result = {event.event_id: event for event in loaded.events}
    if len(result) != len(loaded.events):
        raise EvaluationBundleError("fixture contains duplicate event IDs")
    return result


def _regime_for_candidate(loaded: LoadedReplay, observed_at: datetime) -> str:
    bars, _ = _market_events(loaded)
    causal_items = tuple(
        item
        for item in bars
        if item.bar.end_at <= observed_at and item.bar.available_at <= observed_at
    )
    lookback = loaded.engine.strategy.config.regime_lookback + 1
    if any(_is_imputed_bar_event(item.event) for item in causal_items[-lookback:]):
        return "unknown"
    causal = tuple(item.bar for item in causal_items)
    snapshot = derive_causal_features(
        causal,
        as_of_utc=observed_at,
        relative_volume_lookback=loaded.engine.strategy.config.relative_volume_lookback,
        regime_lookback=loaded.engine.strategy.config.regime_lookback,
        trend_threshold_bps=loaded.engine.strategy.config.regime_trend_threshold_bps,
    )
    return "unknown" if snapshot.regime is None else Regime(snapshot.regime.value).value


def _signal_from_strategy_arm(
    loaded: LoadedReplay,
    arm: StrategyArmReplay,
    *,
    required_baseline_id: str | None,
) -> _Signal | None:
    if not arm.result.candidates:
        return None
    if len(arm.result.candidates) != 1:
        raise EvaluationBundleError("one strategy arm emitted multiple session opportunities")
    candidate = arm.result.candidates[0]
    if candidate.exit_at_utc is None:
        raise EvaluationBundleError("strategy candidate lacks a fixed exit horizon")
    event_map = _event_index(loaded)
    source_events = []
    for event_id in candidate.source_event_ids:
        try:
            source_events.append(event_map[event_id])
        except KeyError as exc:
            raise EvaluationBundleError("candidate source event is absent") from exc
    if any(_is_imputed_bar_event(event) for event in source_events):
        return None
    decision_quotes = [event for event in source_events if event.event_type == "quote"]
    if len(decision_quotes) != 1:
        raise EvaluationBundleError("candidate must bind exactly one decision quote")
    _, quotes = _market_events(loaded)
    quote_by_id = {item.event.event_id: item for item in quotes}
    decision_quote = quote_by_id[decision_quotes[0].event_id]
    if not _decision_grade_quote(
        decision_quote,
        at_utc=candidate.available_at_utc,
        max_age=loaded.engine.strategy.config.max_quote_age,
        max_spread_bps=loaded.engine.strategy.config.max_spread_bps,
    ):
        raise EvaluationBundleError("strategy candidate uses a non-decision-grade quote")
    return _Signal(
        opportunity_id=candidate.stable_id,
        evaluation_arm_id=arm.identity.evaluation_arm_id,
        required_baseline_id=required_baseline_id,
        strategy_id=candidate.strategy_id,
        symbol=candidate.symbol,
        session_date=_session_date(loaded),
        # Regime is decision-time evidence.  The qualifying bar may close at
        # ``observed_at_utc`` but only becomes usable at the later candidate
        # availability timestamp.
        regime=_regime_for_candidate(loaded, candidate.available_at_utc),
        observed_at_utc=candidate.observed_at_utc,
        available_at_utc=candidate.available_at_utc,
        decision_quote=decision_quote,
        source_event_ids=candidate.source_event_ids,
        stop_price=candidate.stop_price,
        take_profit=candidate.take_profit,
        exit_at_utc=candidate.exit_at_utc,
        reason_codes=tuple(candidate.reason_codes),
        parameter_set_sha256=arm.identity.strategy_config_sha256,
    )


def _with_population_parameter_hash(
    signal: _Signal | None,
    population_config_sha256: str,
) -> _Signal | None:
    return (
        None
        if signal is None
        else replace(signal, parameter_set_sha256=population_config_sha256)
    )


def _strategy_arm_no_trade_reason(
    loaded: LoadedReplay,
    arm: StrategyArmReplay,
    default_reason: str,
) -> str:
    event_map = _event_index(loaded)
    for candidate in arm.result.candidates:
        if any(
            _is_imputed_bar_event(event_map[event_id])
            for event_id in candidate.source_event_ids
            if event_id in event_map
        ):
            return IMPUTED_BAR_NO_TRADE_REASON
    if not arm.result.candidates:
        # An empty candidate tuple is not proof that imputation was irrelevant.
        # Every regular-session bar before the first candidate is part of the
        # ordered search for the immutable first opportunity; an imputed
        # opening bar can alter the range and an imputed later bar can conceal
        # the first breakout/feature window.  Preserve that data-quality cause
        # even when it prevents replay from emitting a candidate at all.
        session = loaded.engine.strategy.calendar.require_session(
            _session_date(loaded)
        )
        bars, _ = _market_events(loaded)
        if any(
            _is_imputed_bar_event(item.event)
            and session.open_utc <= item.bar.start_at < session.close_utc
            for item in bars
        ):
            return IMPUTED_BAR_NO_TRADE_REASON
    return default_reason


def _buy_hold_signal(loaded: LoadedReplay) -> _Signal | None:
    session = loaded.engine.strategy.calendar.require_session(_session_date(loaded))
    _, quotes = _market_events(loaded)
    config = loaded.engine.strategy.config
    eligible = [
        quote
        for quote in quotes
        if session.open_utc <= quote.quote.event_at < session.close_utc
        and _decision_grade_quote(
            quote,
            at_utc=quote.quote.available_at,
            max_age=config.max_quote_age,
            max_spread_bps=config.max_spread_bps,
        )
    ]
    if not eligible:
        return None
    entry = eligible[0]
    identity = canonical_sha256(
        {
            "arm": BUY_HOLD_ARM_ID,
            "fixture": loaded.fixture_sha256,
            "entry": entry.event.checksum,
            "scheduled_exit_at_utc": session.close_utc,
        }
    )
    return _Signal(
        opportunity_id=f"buyhold_{identity[:32]}",
        evaluation_arm_id=BUY_HOLD_ARM_ID,
        required_baseline_id="BUY_AND_HOLD",
        strategy_id=BUY_HOLD_ARM_ID,
        symbol=_active_symbol(loaded),
        session_date=session.session_date,
        regime="session",
        observed_at_utc=entry.quote.event_at,
        available_at_utc=entry.quote.available_at,
        decision_quote=entry,
        # The future close quote is outcome evidence, never decision input.
        source_event_ids=(entry.event.event_id,),
        stop_price=None,
        take_profit=None,
        exit_at_utc=session.close_utc,
        reason_codes=("session_first_quote_scheduled_regular_close_exit",),
        parameter_set_sha256=canonical_sha256(
            {
                "arm": BUY_HOLD_ARM_ID,
                "notional": REFERENCE_NOTIONAL,
                "regular_hours_only": True,
            }
        ),
        session_close_exit=True,
    )


def _mean_reversion_signal(loaded: LoadedReplay) -> tuple[_Signal | None, str]:
    session = loaded.engine.strategy.calendar.require_session(_session_date(loaded))
    config = loaded.engine.strategy.config
    bars, quotes = _market_events(loaded)
    opening_end = session.open_utc + config.opening_range
    eligible_bars = [
        item
        for item in bars
        if item.bar.start_at >= opening_end and item.bar.end_at < session.close_utc
    ]
    imputed_window_skipped = False
    for anchor in eligible_bars:
        causal = tuple(
            item
            for item in bars
            if item.bar.end_at <= anchor.bar.end_at
            and item.bar.available_at <= anchor.bar.available_at
        )
        if len(causal) < 6:
            continue
        previous = causal[-6:-1]
        if any(
            left.bar.end_at != right.bar.start_at
            for left, right in zip(previous, (*previous[1:], anchor))
        ):
            continue
        if any(
            _is_imputed_bar_event(item.event) for item in (*previous, anchor)
        ):
            imputed_window_skipped = True
            continue
        frozen_mean = sum((item.bar.close for item in previous), _ZERO) / Decimal(
            len(previous)
        )
        threshold = frozen_mean * (Decimal("1") - Decimal("5") / _BPS)
        if anchor.bar.close > threshold:
            continue
        snapshot = derive_causal_features(
            tuple(item.bar for item in causal),
            as_of_utc=anchor.bar.available_at,
            relative_volume_lookback=config.relative_volume_lookback,
            regime_lookback=config.regime_lookback,
            trend_threshold_bps=config.regime_trend_threshold_bps,
        )
        if snapshot.regime is None or Regime(snapshot.regime.value) is not Regime.RANGE_BOUND:
            continue
        expiry = anchor.bar.end_at + config.signal_expiry
        decision_quote = next(
            (
                quote
                for quote in quotes
                if quote.index > anchor.index
                and quote.quote.available_at < expiry
                and quote.quote.ask < frozen_mean
                and _decision_grade_quote(
                    quote,
                    at_utc=quote.quote.available_at,
                    max_age=config.max_quote_age,
                    max_spread_bps=config.max_spread_bps,
                )
            ),
            None,
        )
        if decision_quote is None:
            return None, "mean_reversion_no_qualifying_candidate"
        exit_at = min(
            decision_quote.quote.available_at + timedelta(minutes=60),
            session.close_utc,
        )
        identity = canonical_sha256(
            {
                "arm": MEAN_REVERSION_ARM_ID,
                "fixture": loaded.fixture_sha256,
                "anchor": anchor.event.checksum,
                "quote": decision_quote.event.checksum,
                "mean": frozen_mean,
            }
        )
        return _Signal(
            opportunity_id=f"meanrev_{identity[:32]}",
            evaluation_arm_id=MEAN_REVERSION_ARM_ID,
            required_baseline_id="SIMPLE_MEAN_REVERSION",
            strategy_id=MEAN_REVERSION_ARM_ID,
            symbol=_active_symbol(loaded),
            session_date=session.session_date,
            regime=Regime.RANGE_BOUND.value,
            observed_at_utc=anchor.bar.end_at,
            available_at_utc=decision_quote.quote.available_at,
            decision_quote=decision_quote,
            source_event_ids=tuple(
                dict.fromkeys(
                    (
                        *(item.event.event_id for item in previous),
                        anchor.event.event_id,
                        decision_quote.event.event_id,
                    )
                )
            ),
            stop_price=decision_quote.quote.ask * (Decimal("1") - Decimal("40") / _BPS),
            take_profit=frozen_mean,
            exit_at_utc=exit_at,
            reason_codes=("first_range_bound_mean_reversion_anchor",),
            parameter_set_sha256=canonical_sha256(
                {
                    "arm": MEAN_REVERSION_ARM_ID,
                    "deviation_bps": Decimal("5"),
                    "stop_bps": Decimal("40"),
                    "maximum_holding_minutes": 60,
                }
            ),
        ), "mean_reversion_no_qualifying_candidate"
    return (
        None,
        IMPUTED_BAR_NO_TRADE_REASON
        if imputed_window_skipped
        else "mean_reversion_no_qualifying_candidate",
    )


def _random_holding_period(
    context: StrategyArmReplay,
    price_only: StrategyArmReplay,
    loaded: LoadedReplay,
) -> timedelta:
    candidates = (*context.result.candidates, *price_only.result.candidates)
    for candidate in candidates:
        if candidate.exit_at_utc is not None:
            value = candidate.exit_at_utc - candidate.available_at_utc
            if value > timedelta(0):
                return value
    return loaded.engine.strategy.config.maximum_holding_period


def _random_signal(
    loaded: LoadedReplay,
    *,
    seed_index: int,
    split_id: str,
    holding_period: timedelta,
) -> _Signal | None:
    session = loaded.engine.strategy.calendar.require_session(_session_date(loaded))
    config = loaded.engine.strategy.config
    _, quotes = _market_events(loaded)
    eligible = [
        quote
        for quote in quotes
        if session.open_utc <= quote.quote.event_at
        and quote.quote.available_at + holding_period < session.close_utc
        and _decision_grade_quote(
            quote,
            at_utc=quote.quote.available_at,
            max_age=config.max_quote_age,
            max_spread_bps=config.max_spread_bps,
        )
    ]
    if not eligible:
        return None
    seed_digest = hashlib.sha256(
        "\0".join(
            (
                "alpaca-adaptive-strategy-edge-v1",
                split_id,
                _active_symbol(loaded),
                session.session_date.isoformat(),
                str(seed_index),
            )
        ).encode("utf-8")
    ).digest()
    entry = eligible[int.from_bytes(seed_digest[:16], "big") % len(eligible)]
    identity = canonical_sha256(
        {
            "arm": RANDOM_ARM_ID,
            "fixture": loaded.fixture_sha256,
            "seed_index": seed_index,
            "entry": entry.event.checksum,
            "holding_seconds": int(holding_period.total_seconds()),
        }
    )
    return _Signal(
        opportunity_id=f"random_{identity[:32]}",
        evaluation_arm_id=RANDOM_ARM_ID,
        required_baseline_id="RANDOM_MATCHED_HOLD",
        strategy_id=RANDOM_ARM_ID,
        symbol=_active_symbol(loaded),
        session_date=session.session_date,
        regime="random_matched",
        observed_at_utc=entry.quote.event_at,
        available_at_utc=entry.quote.available_at,
        decision_quote=entry,
        source_event_ids=(entry.event.event_id,),
        stop_price=None,
        take_profit=None,
        exit_at_utc=entry.quote.available_at + holding_period,
        reason_codes=("frozen_seed_matched_holding_entry",),
        parameter_set_sha256=canonical_sha256(
            {
                "arm": RANDOM_ARM_ID,
                "seed_index": seed_index,
                "split_id": split_id,
                "holding_seconds": int(holding_period.total_seconds()),
            }
        ),
    )


def _opportunity_id(loaded: LoadedReplay, arm_id: str) -> str:
    digest = canonical_sha256(
        {
            "fixture_sha256": loaded.fixture_sha256,
            "evaluation_arm_id": arm_id,
            "denominator": "one_symbol_session",
        }
    )
    return f"opportunity_{digest[:32]}"


def _assumptions_for_signal(
    policy: _ScenarioPolicy,
    signal: _Signal | None,
) -> ExecutionAssumptions:
    # ExecutionAssumptions is the registered scenario policy and therefore
    # must remain identical across the arm population.  A trade's observed
    # bid/ask (and hence spread) stays in its causal source record and intended
    # order economics; it is evidence, not a tunable cost-policy field.
    return policy.assumptions


def _row_source(
    loaded: LoadedReplay,
    source_event_ids: Sequence[str],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    event_map = _event_index(loaded)
    event_ids = tuple(dict.fromkeys(source_event_ids))
    if not event_ids:
        event_ids = (loaded.events[-1].event_id,)
    try:
        hashes = tuple(dict.fromkeys(event_map[event_id].checksum for event_id in event_ids))
    except KeyError as exc:
        raise EvaluationBundleError("evaluation row source event is absent") from exc
    return event_ids, hashes


def _decision_row(
    loaded: LoadedReplay,
    *,
    arm_id: str,
    required_baseline_id: str | None,
    strategy_id: str,
    policy: _ScenarioPolicy,
    signal: _Signal | None,
    no_trade_reason: str,
    parameter_set_sha256: str,
) -> DecisionRow:
    if signal is None:
        event = loaded.events[-1]
        event_ids, hashes = _row_source(loaded, (event.event_id,))
        opportunity_id = _opportunity_id(loaded, arm_id)
        decided_at = event.available_at
        return DecisionRow(
            decision_id=f"decision_{canonical_sha256((opportunity_id, policy.assumptions.scenario_id))[:32]}",
            opportunity_id=opportunity_id,
            evaluation_arm_id=arm_id,
            required_baseline_id=required_baseline_id,
            strategy_id=strategy_id,
            symbol=_active_symbol(loaded),
            session_date=_session_date(loaded),
            regime="unknown",
            observed_at_utc=event.exchange_timestamp,
            available_at_utc=event.available_at,
            decided_at_utc=decided_at,
            information_cutoff_at_utc=decided_at,
            signal=None,
            signal_status=ValueStatus.UNAVAILABLE,
            confidence=None,
            confidence_status=ValueStatus.UNSCORED_RULE_BASED,
            confidence_semantics="unscored_rule_based",
            action=DecisionAction.NO_TRADE,
            reason_codes=(no_trade_reason,),
            no_trade_reason_codes=(no_trade_reason,),
            intended_order=None,
            execution_assumptions=_assumptions_for_signal(policy, None),
            source_event_ids=event_ids,
            source_record_sha256s=hashes,
            input_snapshot_sha256=canonical_sha256(
                {
                    "fixture_sha256": loaded.fixture_sha256,
                    "journal_sha256": evaluate_context_arm(loaded, BASE).identity.journal_sha256,
                    "arm_id": arm_id,
                    "reason": no_trade_reason,
                }
            ),
            parameter_set_sha256=parameter_set_sha256,
        )
    event_ids, hashes = _row_source(loaded, signal.source_event_ids)
    intended = IntendedOrderEconomics(
        symbol=signal.symbol,
        side="buy",
        order_type="market",
        time_in_force="day",
        quantity=None,
        notional_usd=REFERENCE_NOTIONAL,
        reference_bid=signal.decision_quote.quote.bid,
        reference_ask=signal.decision_quote.quote.ask,
        limit_price=None,
        estimated_gross_notional_usd=REFERENCE_NOTIONAL,
        maximum_holding_seconds=max(
            1, int((signal.exit_at_utc - signal.available_at_utc).total_seconds())
        ),
    )
    reason_codes = tuple(
        dict.fromkeys(
            code.lower()
            for code in (*signal.reason_codes, "counterfactual_trade")
            if code
        )
    )
    return DecisionRow(
        decision_id=f"decision_{canonical_sha256((signal.opportunity_id, policy.assumptions.scenario_id))[:32]}",
        opportunity_id=signal.opportunity_id,
        evaluation_arm_id=signal.evaluation_arm_id,
        required_baseline_id=required_baseline_id,
        strategy_id=signal.strategy_id,
        symbol=signal.symbol,
        session_date=signal.session_date,
        regime=signal.regime,
        observed_at_utc=signal.observed_at_utc,
        available_at_utc=signal.available_at_utc,
        decided_at_utc=signal.available_at_utc,
        information_cutoff_at_utc=signal.available_at_utc,
        signal="long_entry",
        signal_status=ValueStatus.PRESENT,
        confidence=None,
        confidence_status=ValueStatus.UNSCORED_RULE_BASED,
        confidence_semantics="unscored_rule_based",
        action=DecisionAction.TRADE,
        reason_codes=reason_codes,
        no_trade_reason_codes=(),
        intended_order=intended,
        execution_assumptions=_assumptions_for_signal(policy, signal),
        source_event_ids=event_ids,
        source_record_sha256s=hashes,
        input_snapshot_sha256=canonical_sha256(
            {
                "fixture_sha256": loaded.fixture_sha256,
                "opportunity_id": signal.opportunity_id,
                "source_record_sha256s": hashes,
                "information_cutoff_at_utc": signal.available_at_utc,
            }
        ),
        parameter_set_sha256=parameter_set_sha256,
    )


def _uniform(
    *,
    dataset_sha256: str,
    arm_id: str,
    opportunity_id: str,
    scenario_id: str,
    component: str,
) -> Decimal:
    digest = hashlib.sha256(
        "\0".join(
            (
                "alpaca-adaptive-strategy-edge-v1",
                dataset_sha256,
                arm_id,
                opportunity_id,
                scenario_id,
                component,
                "0",
            )
        ).encode("utf-8")
    ).digest()
    return Decimal(int.from_bytes(digest[:16], "big")) / Decimal(2**128)


def _latest_quote(
    quotes: Sequence[_Quote],
    *,
    maximum_index: int,
    minimum_index: int = -1,
    minimum_available_at: datetime | None = None,
) -> _Quote | None:
    eligible = [
        quote
        for quote in quotes
        if minimum_index < quote.index <= maximum_index
        and (
            minimum_available_at is None
            or quote.event.available_at >= minimum_available_at
        )
    ]
    return None if not eligible else eligible[-1]


def _first_quote(
    quotes: Sequence[_Quote],
    *,
    minimum_index: int,
    minimum_available_at: datetime,
    before_utc: datetime | None = None,
) -> _Quote | None:
    return next(
        (
            quote
            for quote in quotes
            if quote.index >= minimum_index
            and quote.event.available_at >= minimum_available_at
            and (
                before_utc is None
                or (
                    quote.event.available_at < before_utc
                    and quote.quote.event_at < before_utc
                )
            )
        ),
        None,
    )


def _latest_mark(
    bars: Sequence[_Bar],
    quotes: Sequence[_Quote],
    *,
    maximum_index: int,
    minimum_index: int,
    minimum_available_at: datetime | None = None,
    before_utc: datetime | None = None,
) -> tuple[Decimal, Decimal, Decimal, int, str, str] | None:
    values: list[tuple[int, Decimal, Decimal, Decimal, str, str]] = []
    for item in bars:
        if (
            minimum_index < item.index <= maximum_index
            and not _is_imputed_bar_event(item.event)
            and (
                minimum_available_at is None
                or item.event.available_at >= minimum_available_at
            )
            and (
                before_utc is None
                or (
                    item.event.available_at < before_utc
                    and item.bar.end_at <= before_utc
                )
            )
        ):
            values.append(
                (
                    item.index,
                    item.bar.close,
                    item.bar.low,
                    item.bar.high,
                    item.event.event_id,
                    "bar",
                )
            )
    for item in quotes:
        if (
            minimum_index < item.index <= maximum_index
            and (
                minimum_available_at is None
                or item.event.available_at >= minimum_available_at
            )
            and (
                before_utc is None
                or (
                    item.event.available_at < before_utc
                    and item.quote.event_at < before_utc
                )
            )
        ):
            midpoint = (item.quote.bid + item.quote.ask) / Decimal("2")
            values.append(
                (
                    item.index,
                    midpoint,
                    item.quote.bid,
                    # A long position can be sold only at the bid.  The ask
                    # must never manufacture a stop/target trigger.
                    item.quote.bid,
                    item.event.event_id,
                    "quote",
                )
            )
    if not values:
        return None
    index, mark, low, high, event_id, kind = max(values, key=lambda value: value[0])
    return mark, low, high, index, event_id, kind


def _first_mark(
    bars: Sequence[_Bar],
    quotes: Sequence[_Quote],
    *,
    minimum_index: int,
    minimum_available_at: datetime,
    before_utc: datetime | None = None,
) -> tuple[Decimal, Decimal, Decimal, int, str, str] | None:
    values: list[tuple[int, Decimal, Decimal, Decimal, str, str]] = []
    for item in bars:
        if (
            item.index >= minimum_index
            and item.event.available_at >= minimum_available_at
            and not _is_imputed_bar_event(item.event)
            and (
                before_utc is None
                or (
                    item.event.available_at < before_utc
                    and item.bar.end_at <= before_utc
                )
            )
        ):
            values.append(
                (
                    item.index,
                    item.bar.close,
                    item.bar.low,
                    item.bar.high,
                    item.event.event_id,
                    "bar",
                )
            )
    for item in quotes:
        if (
            item.index >= minimum_index
            and item.event.available_at >= minimum_available_at
            and (
                before_utc is None
                or (
                    item.event.available_at < before_utc
                    and item.quote.event_at < before_utc
                )
            )
        ):
            midpoint = (item.quote.bid + item.quote.ask) / Decimal("2")
            values.append(
                (
                    item.index,
                    midpoint,
                    item.quote.bid,
                    item.quote.bid,
                    item.event.event_id,
                    "quote",
                )
            )
    if not values:
        return None
    index, mark, low, high, event_id, kind = min(values, key=lambda value: value[0])
    return mark, low, high, index, event_id, kind


def _latency_index(
    events: Sequence[EventEnvelope],
    *,
    start_index: int,
    latency_events: int,
    not_before_utc: datetime,
    before_utc: datetime | None = None,
) -> int | None:
    """Enforce both registered event-count and elapsed-time latency floors."""

    first_index = start_index + latency_events
    return next(
        (
            index
            for index in range(first_index, len(events))
            if events[index].available_at >= not_before_utc
            and (before_utc is None or events[index].available_at < before_utc)
        ),
        None,
    )


def _zero_outcome(
    loaded: LoadedReplay,
    decision: DecisionRow,
    *,
    status: OutcomeStatus,
    source_event_ids: Sequence[str],
) -> OutcomeRow:
    event_ids, hashes = _row_source(loaded, source_event_ids)
    scored_at = max(loaded.events[-1].available_at, decision.decided_at_utc)
    return OutcomeRow(
        outcome_id=f"outcome_{canonical_sha256((decision.decision_id, status.value))[:32]}",
        decision_id=decision.decision_id,
        opportunity_id=decision.opportunity_id,
        evaluation_arm_id=decision.evaluation_arm_id,
        symbol=decision.symbol,
        regime=decision.regime,
        decision_at_utc=decision.decided_at_utc,
        holding_end_at_utc=decision.decided_at_utc,
        outcome_observed_at_utc=decision.decided_at_utc,
        outcome_available_at_utc=decision.decided_at_utc,
        scored_at_utc=scored_at,
        status=status,
        fill_fraction=_ZERO,
        gross_pnl_usd=_ZERO,
        execution_cost_usd=_ZERO,
        net_pnl_usd=_ZERO,
        gross_return_bps=_ZERO,
        net_return_bps=_ZERO,
        execution_scenario_id=decision.execution_assumptions.scenario_id,
        source_event_ids=event_ids,
        source_record_sha256s=hashes,
    )


def _unavailable_outcome(
    loaded: LoadedReplay,
    decision: DecisionRow,
    *,
    holding_end: datetime,
    source_event_ids: Sequence[str],
    reason: str,
) -> OutcomeRow:
    event_ids, hashes = _row_source(loaded, source_event_ids)
    end = max(holding_end, decision.decided_at_utc)
    observed = max(end, loaded.events[-1].exchange_timestamp)
    available = max(observed, loaded.events[-1].available_at)
    return OutcomeRow(
        outcome_id=f"outcome_{canonical_sha256((decision.decision_id, reason))[:32]}",
        decision_id=decision.decision_id,
        opportunity_id=decision.opportunity_id,
        evaluation_arm_id=decision.evaluation_arm_id,
        symbol=decision.symbol,
        regime=decision.regime,
        decision_at_utc=decision.decided_at_utc,
        holding_end_at_utc=end,
        outcome_observed_at_utc=observed,
        outcome_available_at_utc=available,
        scored_at_utc=available,
        status=OutcomeStatus.UNAVAILABLE,
        fill_fraction=None,
        gross_pnl_usd=None,
        execution_cost_usd=None,
        net_pnl_usd=None,
        gross_return_bps=None,
        net_return_bps=None,
        execution_scenario_id=decision.execution_assumptions.scenario_id,
        source_event_ids=event_ids,
        source_record_sha256s=hashes,
        unavailable_reason_codes=(reason,),
    )


def _simulate_outcome(
    loaded: LoadedReplay,
    *,
    dataset_sha256: str,
    decision: DecisionRow,
    signal: _Signal | None,
    policy: _ScenarioPolicy,
) -> OutcomeRow:
    if signal is None:
        return _zero_outcome(
            loaded,
            decision,
            status=OutcomeStatus.NO_TRADE,
            source_event_ids=decision.source_event_ids,
        )
    assumptions = decision.execution_assumptions
    if _uniform(
        dataset_sha256=dataset_sha256,
        arm_id=decision.evaluation_arm_id,
        opportunity_id=decision.opportunity_id,
        scenario_id=assumptions.scenario_id,
        component="reject",
    ) < assumptions.rejection_probability:
        return _zero_outcome(
            loaded,
            decision,
            status=OutcomeStatus.REJECTED,
            source_event_ids=decision.source_event_ids,
        )
    if _uniform(
        dataset_sha256=dataset_sha256,
        arm_id=decision.evaluation_arm_id,
        opportunity_id=decision.opportunity_id,
        scenario_id=assumptions.scenario_id,
        component="cancel",
    ) < assumptions.cancellation_probability:
        return _zero_outcome(
            loaded,
            decision,
            status=OutcomeStatus.CANCELED,
            source_event_ids=decision.source_event_ids,
        )

    bars, quotes = _market_events(loaded)
    session = loaded.engine.strategy.calendar.require_session(_session_date(loaded))
    regular_session_close = session.close_utc
    decision_index = signal.decision_quote.index
    entry_not_before = max(
        decision.decided_at_utc,
        signal.available_at_utc,
    ) + timedelta(milliseconds=assumptions.latency_ms)
    if entry_not_before >= regular_session_close:
        return _unavailable_outcome(
            loaded,
            decision,
            holding_end=regular_session_close,
            source_event_ids=decision.source_event_ids,
            reason="entry_latency_outside_regular_session",
        )
    entry_floor_index = _latency_index(
        loaded.events,
        start_index=decision_index,
        latency_events=policy.latency_events,
        not_before_utc=entry_not_before,
        before_utc=regular_session_close,
    )
    if entry_floor_index is None:
        return _unavailable_outcome(
            loaded,
            decision,
            holding_end=signal.available_at_utc,
            source_event_ids=decision.source_event_ids,
            reason="entry_latency_event_unavailable",
        )
    entry_quote = _first_quote(
        quotes,
        minimum_index=entry_floor_index,
        minimum_available_at=entry_not_before,
        before_utc=regular_session_close,
    )
    if entry_quote is None:
        return _unavailable_outcome(
            loaded,
            decision,
            holding_end=loaded.events[entry_floor_index].available_at,
            source_event_ids=decision.source_event_ids,
            reason="entry_quote_unavailable",
        )
    entry_index = entry_quote.index
    if (
        entry_quote.event.available_at - entry_not_before
        > loaded.engine.strategy.config.max_quote_age
    ):
        return _zero_outcome(
            loaded,
            decision,
            status=OutcomeStatus.UNFILLED,
            source_event_ids=(
                *decision.source_event_ids,
                entry_quote.event.event_id,
            ),
        )
    if (
        loaded.events[entry_index].available_at - entry_quote.quote.event_at
        > loaded.engine.strategy.config.max_quote_age
    ):
        return _zero_outcome(
            loaded,
            decision,
            status=OutcomeStatus.UNFILLED,
            source_event_ids=(*decision.source_event_ids, entry_quote.event.event_id),
        )
    entry_fill = entry_quote.quote.ask * (
        _ONE + assumptions.slippage_bps_per_side / _BPS
    )
    full_quantity = (
        REFERENCE_NOTIONAL / entry_fill / FRACTIONAL_INCREMENT
    ).to_integral_value(rounding=ROUND_FLOOR) * FRACTIONAL_INCREMENT
    fill_fraction = assumptions.modeled_fill_fraction
    filled_quantity = (
        full_quantity * fill_fraction / FRACTIONAL_INCREMENT
    ).to_integral_value(rounding=ROUND_FLOOR) * FRACTIONAL_INCREMENT
    if filled_quantity <= _ZERO:
        return _zero_outcome(
            loaded,
            decision,
            status=OutcomeStatus.UNFILLED,
            source_event_ids=(*decision.source_event_ids, entry_quote.event.event_id),
        )

    forced_index: int | None = None
    forced_trigger_at: datetime | None = None
    preselected_exit_quote: _Quote | None = None
    if signal.session_close_exit:
        close_quotes = [
            quote
            for quote in quotes
            if quote.index > entry_index
            and quote.event.available_at < regular_session_close
            and quote.quote.event_at < regular_session_close
            and _decision_grade_quote(
                quote,
                at_utc=quote.event.available_at,
                max_age=loaded.engine.strategy.config.max_quote_age,
                max_spread_bps=loaded.engine.strategy.config.max_spread_bps,
            )
        ]
        if not close_quotes:
            return _unavailable_outcome(
                loaded,
                decision,
                holding_end=regular_session_close,
                source_event_ids=(
                    *decision.source_event_ids,
                    entry_quote.event.event_id,
                ),
                reason="session_close_exit_quote_unavailable",
            )
        close_quote = close_quotes[-1]
        latency_not_before = entry_quote.event.available_at + timedelta(
            milliseconds=assumptions.latency_ms
        )
        if (
            close_quote.index < entry_index + policy.latency_events
            or close_quote.event.available_at < latency_not_before
        ):
            return _unavailable_outcome(
                loaded,
                decision,
                holding_end=regular_session_close,
                source_event_ids=(
                    *decision.source_event_ids,
                    entry_quote.event.event_id,
                    close_quote.event.event_id,
                ),
                reason="session_close_exit_latency_unavailable",
            )
        # BUY_HOLD_SESSION schedules its official-close exit when the entry is
        # established.  The full holding interval therefore absorbs the same
        # registered time/event latency; only at outcome scoring is the final
        # pre-close decision-grade quote selected as the fill evidence.
        forced_index = entry_index
        forced_trigger_at = entry_quote.event.available_at
        forced_exit_event_id = entry_quote.event.event_id
        preselected_exit_quote = close_quote
    else:
        forced_exit_event_id = signal.forced_exit_event_id
    if forced_index is None and forced_exit_event_id is not None:
        try:
            forced_index = next(
                index
                for index, event in enumerate(loaded.events)
                if event.event_id == forced_exit_event_id
            )
        except StopIteration as exc:
            raise EvaluationBundleError("forced baseline exit event is absent") from exc
    trigger_index: int | None = forced_index
    trigger_event_id: str | None = forced_exit_event_id
    trigger_at = forced_trigger_at or signal.exit_at_utc
    if forced_index is None:
        for index in range(entry_index + 1, len(loaded.events)):
            event = loaded.events[index]
            if (
                event.available_at > signal.exit_at_utc
                or event.available_at >= regular_session_close
            ):
                break
            mark = _latest_mark(
                bars,
                quotes,
                maximum_index=index,
                minimum_index=index - 1,
                before_utc=regular_session_close,
            )
            if mark is None:
                continue
            _, low, high, _, event_id, _ = mark
            stop_hit = signal.stop_price is not None and low <= signal.stop_price
            target_hit = signal.take_profit is not None and high >= signal.take_profit
            if stop_hit or target_hit:
                trigger_index = index
                trigger_event_id = event_id
                trigger_at = event.available_at
                break
        if trigger_index is None:
            maturity = next(
                (
                    (index, event)
                    for index, event in enumerate(loaded.events)
                    if index > entry_index
                    and event.available_at >= signal.exit_at_utc
                    and event.available_at < regular_session_close
                ),
                None,
            )
            if maturity is None:
                return _unavailable_outcome(
                    loaded,
                    decision,
                    holding_end=signal.exit_at_utc,
                    source_event_ids=(*decision.source_event_ids, entry_quote.event.event_id),
                    reason="outcome_horizon_not_mature",
                )
            trigger_index, trigger_event = maturity
            trigger_event_id = trigger_event.event_id
            trigger_at = signal.exit_at_utc
    assert trigger_index is not None and trigger_event_id is not None
    if preselected_exit_quote is not None:
        exit_quote = preselected_exit_quote
    else:
        exit_not_before = max(
            trigger_at,
            loaded.events[trigger_index].available_at,
        ) + timedelta(milliseconds=assumptions.latency_ms)
        if exit_not_before >= regular_session_close:
            return _unavailable_outcome(
                loaded,
                decision,
                holding_end=min(trigger_at, regular_session_close),
                source_event_ids=(
                    *decision.source_event_ids,
                    entry_quote.event.event_id,
                    trigger_event_id,
                ),
                reason="exit_latency_outside_regular_session",
            )
        exit_floor_index = _latency_index(
            loaded.events,
            start_index=trigger_index,
            latency_events=policy.latency_events,
            not_before_utc=exit_not_before,
            before_utc=regular_session_close,
        )
        if exit_floor_index is None:
            return _unavailable_outcome(
                loaded,
                decision,
                holding_end=trigger_at,
                source_event_ids=(
                    *decision.source_event_ids,
                    entry_quote.event.event_id,
                    trigger_event_id,
                ),
                reason="exit_latency_event_unavailable",
            )
        config = loaded.engine.strategy.config
        exit_quote = next(
            (
                quote
                for quote in quotes
                if quote.index >= max(entry_index + 1, exit_floor_index)
                and quote.event.available_at >= exit_not_before
                and quote.event.available_at < regular_session_close
                and quote.quote.event_at < regular_session_close
                and _decision_grade_quote(
                    quote,
                    at_utc=quote.event.available_at,
                    max_age=config.max_quote_age,
                    max_spread_bps=config.max_spread_bps,
                )
            ),
            None,
        )
        if exit_quote is None:
            return _unavailable_outcome(
                loaded,
                decision,
                holding_end=trigger_at,
                source_event_ids=(
                    *decision.source_event_ids,
                    entry_quote.event.event_id,
                    trigger_event_id,
                ),
                reason="decision_grade_exit_quote_unavailable",
            )
    gross_exit = (exit_quote.quote.bid + exit_quote.quote.ask) / Decimal("2")
    exit_index = exit_quote.index
    exit_event_id = exit_quote.event.event_id
    # The stop price is a trigger, not a guaranteed execution price.  Gross
    # and adverse-side exit economics both come from the same delayed quote;
    # capping only one would create impossible negative execution cost after a
    # recovery during latency.
    adverse_exit = exit_quote.quote.bid
    exit_fill = adverse_exit * (
        _ONE - assumptions.slippage_bps_per_side / _BPS
    )
    gross_entry = (entry_quote.quote.bid + entry_quote.quote.ask) / Decimal("2")
    gross_pnl = filled_quantity * (gross_exit - gross_entry)
    fee = (
        filled_quantity
        * entry_fill
        * assumptions.fees_bps_round_trip
        / _BPS
    )
    net_pnl = filled_quantity * (exit_fill - entry_fill) - fee
    execution_cost = gross_pnl - net_pnl
    if execution_cost < _ZERO:
        raise EvaluationBundleError("execution cost model produced a negative cost")
    source_ids, source_hashes = _row_source(
        loaded,
        (
            *decision.source_event_ids,
            entry_quote.event.event_id,
            trigger_event_id,
            exit_event_id,
        ),
    )
    observed_at = max(trigger_at, loaded.events[exit_index].exchange_timestamp)
    available_at = max(observed_at, loaded.events[exit_index].available_at)
    status = OutcomeStatus.FILLED if fill_fraction == _ONE else OutcomeStatus.PARTIAL
    return OutcomeRow(
        outcome_id=f"outcome_{canonical_sha256((decision.decision_id, status.value, exit_event_id))[:32]}",
        decision_id=decision.decision_id,
        opportunity_id=decision.opportunity_id,
        evaluation_arm_id=decision.evaluation_arm_id,
        symbol=decision.symbol,
        regime=decision.regime,
        decision_at_utc=decision.decided_at_utc,
        holding_end_at_utc=trigger_at,
        outcome_observed_at_utc=observed_at,
        outcome_available_at_utc=available_at,
        scored_at_utc=available_at,
        status=status,
        fill_fraction=fill_fraction,
        gross_pnl_usd=gross_pnl,
        execution_cost_usd=execution_cost,
        net_pnl_usd=net_pnl,
        gross_return_bps=gross_pnl / REFERENCE_NOTIONAL * _BPS,
        net_return_bps=net_pnl / REFERENCE_NOTIONAL * _BPS,
        execution_scenario_id=assumptions.scenario_id,
        source_event_ids=source_ids,
        source_record_sha256s=source_hashes,
    )


def _arm_evaluation(
    loaded_sessions: Sequence[LoadedReplay],
    *,
    journal_sha256s: Sequence[str],
    signals: Sequence[_Signal | None],
    arm_id: str,
    required_baseline_id: str | None,
    strategy_id: str,
    parameter_set_sha256: str,
    no_trade_reason: str | Sequence[str],
    policy: _ScenarioPolicy,
    dataset_sha256: str,
) -> tuple[ArmScenarioEvaluation, _Rows]:
    if len(loaded_sessions) != len(signals) or len(loaded_sessions) != len(journal_sha256s):
        raise EvaluationBundleError("signal and fixture populations differ")
    no_trade_reasons = (
        tuple(no_trade_reason for _ in loaded_sessions)
        if isinstance(no_trade_reason, str)
        else tuple(no_trade_reason)
    )
    if len(no_trade_reasons) != len(loaded_sessions):
        raise EvaluationBundleError("NO_TRADE reason and fixture populations differ")
    decisions: list[DecisionRow] = []
    outcomes: list[OutcomeRow] = []
    journals: list[str] = []
    for loaded, signal, journal_sha256, session_no_trade_reason in zip(
        loaded_sessions,
        signals,
        journal_sha256s,
        no_trade_reasons,
        strict=True,
    ):
        if signal is not None and signal.evaluation_arm_id != arm_id:
            raise EvaluationBundleError("signal belongs to a different evaluation arm")
        decision = _decision_row(
            loaded,
            arm_id=arm_id,
            required_baseline_id=required_baseline_id,
            strategy_id=strategy_id,
            policy=policy,
            signal=signal,
            no_trade_reason=session_no_trade_reason,
            parameter_set_sha256=(
                signal.parameter_set_sha256 if signal is not None else parameter_set_sha256
            ),
        )
        outcome = _simulate_outcome(
            loaded,
            dataset_sha256=dataset_sha256,
            decision=decision,
            signal=signal,
            policy=policy,
        )
        decisions.append(decision)
        outcomes.append(outcome)
        _sha256(journal_sha256, "journal_sha256")
        journals.append(journal_sha256)
    summary = evaluate_strategy_edge(
        tuple(decisions),
        tuple(outcomes),
        latency_unavailable_reason="reported_at_bundle_level",
        parameter_unavailable_reason="reported_at_bundle_level",
    )
    decision_hashes = tuple(canonical_row_sha256(row) for row in decisions)
    outcome_hashes = tuple(canonical_row_sha256(row) for row in outcomes)
    payload = {
        "evaluation_arm_id": arm_id,
        "required_baseline_id": required_baseline_id,
        "scenario_id": policy.assumptions.scenario_id,
        "summary": summary,
        "decision_sha256s": decision_hashes,
        "decision_no_trade_reason_codes": tuple(
            row.no_trade_reason_codes for row in decisions
        ),
        "outcome_sha256s": outcome_hashes,
        "source_journal_sha256s": tuple(journals),
    }
    evaluation = ArmScenarioEvaluation(
        evaluation_arm_id=arm_id,
        required_baseline_id=required_baseline_id,
        scenario_id=policy.assumptions.scenario_id,
        summary=summary,
        decision_sha256s=decision_hashes,
        decision_no_trade_reason_codes=tuple(
            row.no_trade_reason_codes for row in decisions
        ),
        outcome_sha256s=outcome_hashes,
        source_journal_sha256s=tuple(journals),
        evaluation_sha256=canonical_sha256(payload),
    )
    return evaluation, _Rows(tuple(decisions), tuple(outcomes), tuple(journals))


def _quantile(values: Sequence[Decimal], quantile: Decimal) -> Decimal | None:
    if not values:
        return None
    ordered = sorted(values)
    index = (
        Decimal(len(ordered) - 1) * quantile
    ).to_integral_value(rounding=ROUND_FLOOR)
    return ordered[int(index)]


def _random_distribution(
    loaded_sessions: Sequence[LoadedReplay],
    *,
    context_arms: Sequence[StrategyArmReplay],
    price_only_arms: Sequence[StrategyArmReplay],
    journal_sha256s: Sequence[str],
    policy: _ScenarioPolicy,
    dataset_sha256: str,
    split_id: str,
) -> tuple[RandomScenarioDistribution, tuple[_Rows, ...]]:
    evaluations: list[RandomSeedEvaluation] = []
    row_sets: list[_Rows] = []
    net_expectancies: list[Decimal] = []
    random_parameter_hash = canonical_sha256(
        {
            "arm": RANDOM_ARM_ID,
            "seed_count": RANDOM_SEED_COUNT,
            "seed_derivation": "sha256_protocol_split_symbol_session_seed_index",
            "split_id": split_id,
        }
    )
    holding_periods = tuple(
        _random_holding_period(context, parent, loaded)
        for loaded, context, parent in zip(
            loaded_sessions, context_arms, price_only_arms, strict=True
        )
    )
    for seed_index in range(RANDOM_SEED_COUNT):
        signals = tuple(
            _random_signal(
                loaded,
                seed_index=seed_index,
                split_id=split_id,
                holding_period=holding_period,
            )
            for loaded, holding_period in zip(
                loaded_sessions, holding_periods, strict=True
            )
        )
        evaluation, rows = _arm_evaluation(
            loaded_sessions,
            journal_sha256s=journal_sha256s,
            signals=signals,
            arm_id=RANDOM_ARM_ID,
            required_baseline_id="RANDOM_MATCHED_HOLD",
            strategy_id=RANDOM_ARM_ID,
            parameter_set_sha256=random_parameter_hash,
            no_trade_reason="random_entry_unavailable",
            policy=policy,
            dataset_sha256=dataset_sha256,
        )
        evaluations.append(RandomSeedEvaluation(seed_index, evaluation))
        row_sets.append(rows)
        if evaluation.summary.net_expectancy_usd is not None:
            net_expectancies.append(evaluation.summary.net_expectancy_usd)
    unscored_seed_count = RANDOM_SEED_COUNT - len(net_expectancies)
    quantiles_evaluable = unscored_seed_count == 0
    distribution_payload = {
        "scenario_id": policy.assumptions.scenario_id,
        "seed_count": RANDOM_SEED_COUNT,
        "independent_opportunities_per_seed": len(loaded_sessions),
        "seed_evaluation_sha256s": tuple(
            item.evaluation.evaluation_sha256 for item in evaluations
        ),
        "scored_seed_count": len(net_expectancies),
        "unscored_seed_count": unscored_seed_count,
        "quantile_status": (
            "COMPLETE" if quantiles_evaluable else "NOT_EVALUABLE_UNSCORED_SEEDS"
        ),
        "net_expectancy_p05_usd": (
            _quantile(net_expectancies, Decimal("0.05"))
            if quantiles_evaluable
            else None
        ),
        "net_expectancy_median_usd": (
            _quantile(net_expectancies, Decimal("0.50"))
            if quantiles_evaluable
            else None
        ),
        "net_expectancy_p95_usd": (
            _quantile(net_expectancies, Decimal("0.95"))
            if quantiles_evaluable
            else None
        ),
    }
    distribution = RandomScenarioDistribution(
        scenario_id=policy.assumptions.scenario_id,
        seed_count=RANDOM_SEED_COUNT,
        independent_opportunities_per_seed=len(loaded_sessions),
        seed_evaluations=tuple(evaluations),
        scored_seed_count=distribution_payload["scored_seed_count"],
        unscored_seed_count=distribution_payload["unscored_seed_count"],
        quantile_status=distribution_payload["quantile_status"],
        net_expectancy_p05_usd=distribution_payload["net_expectancy_p05_usd"],
        net_expectancy_median_usd=distribution_payload["net_expectancy_median_usd"],
        net_expectancy_p95_usd=distribution_payload["net_expectancy_p95_usd"],
        distribution_sha256=canonical_sha256(distribution_payload),
    )
    return distribution, tuple(row_sets)


def _variant_value(
    config: OpeningRangeConfig,
    registration: RegisteredParameterVariant,
) -> tuple[object, str, str]:
    center = getattr(config, registration.parameter_name)
    factor = Decimal("0.9") if registration.direction == "minus_10_percent" else Decimal("1.1")
    rounding = ROUND_FLOOR if factor < _ONE else ROUND_CEILING
    if registration.parameter_name in _TIME_PARAMETERS:
        assert isinstance(center, timedelta)
        center_minutes = Decimal(str(center.total_seconds())) / Decimal("60")
        minutes = (center_minutes * factor).to_integral_value(rounding=rounding)
        if minutes <= 0:
            raise EvaluationBundleError("registered time perturbation rounds to an invalid value")
        value: object = timedelta(minutes=int(minutes))
        return value, f"{center_minutes} minutes", f"{minutes} minutes"
    if registration.parameter_name in _INTEGER_PARAMETERS:
        assert isinstance(center, int)
        value = int((Decimal(center) * factor).to_integral_value(rounding=rounding))
        if value < 2:
            raise EvaluationBundleError("registered lookback perturbation is invalid")
        return value, str(center), str(value)
    assert isinstance(center, Decimal)
    value = center * factor
    if value <= _ZERO:
        raise EvaluationBundleError("registered decimal perturbation is invalid")
    return value, format(center, "f"), format(value, "f")


def _evaluate_variant(
    loaded_sessions: Sequence[LoadedReplay],
    *,
    registration: RegisteredParameterVariant,
    journal_sha256s: Sequence[str],
    policy: _ScenarioPolicy,
    dataset_sha256: str,
) -> ParameterSensitivityEvaluation:
    signals: list[_Signal | None] = []
    no_trade_reasons: list[str] = []
    population_config_hashes: list[str] = []
    center_text: str | None = None
    variant_text: str | None = None
    arm_id = f"SENSITIVITY_{registration.ledger_entry_sha256[:24]}"
    for loaded in loaded_sessions:
        center = loaded.engine.strategy.config
        value, observed_center, observed_variant = _variant_value(center, registration)
        if center_text is None:
            center_text, variant_text = observed_center, observed_variant
        elif (center_text, variant_text) != (observed_center, observed_variant):
            raise EvaluationBundleError("sensitivity center differs across fixtures")
        variant_config = replace(
            center,
            **{
                registration.parameter_name: value,
                "strategy_id": arm_id,
                "strategy_version": "REGISTERED_SENSITIVITY_V1",
            },
        )
        strategy = OpeningRangeMomentumStrategy(
            variant_config,
            loaded.engine.strategy.calendar,
        )
        context = StrategyContext(
            loaded.context.run_id,
            loaded.context.correlation_id,
            arm_id,
        )
        replay = ReplayEngine(
            strategy=strategy,
            expected_feed=loaded.engine.expected_feed,
            scenario=BASE,
            clock=ReplayClock(loaded.events[0].available_at),
            risk_snapshot=loaded.engine.risk_snapshot,
        ).run(loaded.events, context=context, seed=loaded.seed)
        transport_config_hash = canonical_sha256(variant_config)
        population_config_hash = _normalized_population_config_sha256(
            variant_config,
            active_symbol=_active_symbol(loaded),
        )
        population_config_hashes.append(population_config_hash)
        source_hashes = {event.config_hash for event in loaded.events}
        if len(source_hashes) != 1:
            raise EvaluationBundleError("variant fixture has mixed source config hashes")
        opportunity_hashes = tuple(
            candidate_opportunity_sha256(candidate) for candidate in replay.candidates
        )
        identity = StrategyArmIdentity(
            evaluation_arm_id=arm_id,
            model_id=arm_id,
            strategy_id=variant_config.strategy_id,
            strategy_version=variant_config.strategy_version,
            strategy_config_sha256=transport_config_hash,
            source_config_sha256=next(iter(source_hashes)),
            journal_sha256=replay.journal_hash,
            opportunity_ids=tuple(candidate.stable_id for candidate in replay.candidates),
            opportunity_sha256s=opportunity_hashes,
            opportunity_set_sha256=canonical_sha256(opportunity_hashes),
            parity_checks=(
                "immutable_source_journal",
                "registered_single_parameter_perturbation",
                "sensitivity_cannot_replace_center",
            ),
        )
        variant_arm = StrategyArmReplay(identity, replay)
        signals.append(
            _with_population_parameter_hash(
                _signal_from_strategy_arm(
                    loaded,
                    variant_arm,
                    required_baseline_id=None,
                ),
                population_config_hash,
            )
        )
        no_trade_reasons.append(
            _strategy_arm_no_trade_reason(
                loaded,
                variant_arm,
                "variant_no_qualifying_candidate",
            )
        )
    if len(set(population_config_hashes)) != 1:
        raise EvaluationBundleError(
            "sensitivity non-universe strategy parameters differ across fixtures"
        )
    population_config_hash = population_config_hashes[0]
    evaluation, _ = _arm_evaluation(
        loaded_sessions,
        journal_sha256s=journal_sha256s,
        signals=tuple(signals),
        arm_id=arm_id,
        required_baseline_id=None,
        strategy_id=arm_id,
        parameter_set_sha256=population_config_hash,
        no_trade_reason=tuple(no_trade_reasons),
        policy=policy,
        dataset_sha256=dataset_sha256,
    )
    assert center_text is not None and variant_text is not None
    return ParameterSensitivityEvaluation(
        variant_id=registration.variant_id,
        parameter_name=registration.parameter_name,
        direction=registration.direction,
        center_value=center_text,
        variant_value=variant_text,
        registration_sha256=registration.ledger_entry_sha256,
        strategy_config_sha256=population_config_hash,
        stressed_evaluation=evaluation,
    )


def _clause(
    clause_id: str,
    passed: bool,
    *,
    observed: object,
    required: str,
    pass_reason: str,
    fail_reason: str,
) -> GateClauseResult:
    return GateClauseResult(
        clause_id=clause_id,
        status=ClauseStatus.PASS if passed else ClauseStatus.FAIL,
        observed=str(observed),
        required=required,
        reason_codes=(pass_reason if passed else fail_reason,),
    )


def _evaluation_map(
    evaluations: Sequence[ArmScenarioEvaluation],
) -> Mapping[tuple[str, str], ArmScenarioEvaluation]:
    result = {
        (evaluation.evaluation_arm_id, evaluation.scenario_id): evaluation
        for evaluation in evaluations
    }
    if len(result) != len(evaluations):
        raise EvaluationBundleError("evaluation matrix contains duplicate cells")
    return result


def _daily_net_values(rows: _Rows) -> Mapping[date, Decimal] | None:
    outcomes = {outcome.decision_id: outcome for outcome in rows.outcomes}
    result: dict[date, Decimal] = {}
    counts: dict[date, int] = {}
    for decision in rows.decisions:
        outcome = outcomes.get(decision.decision_id)
        if outcome is None or outcome.net_pnl_usd is None:
            return None
        result[decision.session_date] = (
            result.get(decision.session_date, _ZERO) + outcome.net_pnl_usd
        )
        counts[decision.session_date] = counts.get(decision.session_date, 0) + 1
    return {
        session: total / Decimal(counts[session])
        for session, total in result.items()
    }


def _bootstrap_means(
    values: Sequence[Decimal],
    *,
    dataset_sha256: str,
    label: str,
) -> tuple[Decimal, ...]:
    if not values:
        return ()
    result: list[Decimal] = []
    for resample in range(BOOTSTRAP_RESAMPLES):
        total = _ZERO
        for position in range(len(values)):
            digest = hashlib.sha256(
                "\0".join(
                    (dataset_sha256, label, str(resample), str(position))
                ).encode("utf-8")
            ).digest()
            index = int.from_bytes(digest[:16], "big") % len(values)
            total += values[index]
        result.append(total / Decimal(len(values)))
    return tuple(result)


def _paired_daily_values(context: _Rows, parent: _Rows) -> tuple[Decimal, ...] | None:
    left = _daily_net_values(context)
    right = _daily_net_values(parent)
    if left is None or right is None or set(left) != set(right):
        return None
    return tuple(left[session] - right[session] for session in sorted(left))


def _win_and_false_positive_blocks(
    rows: _Rows,
) -> tuple[tuple[int, int], ...] | None:
    outcomes = {outcome.decision_id: outcome for outcome in rows.outcomes}
    by_day: dict[date, list[bool]] = {}
    for decision in rows.decisions:
        if decision.action is not DecisionAction.TRADE:
            continue
        outcome = outcomes.get(decision.decision_id)
        if outcome is None or outcome.status is OutcomeStatus.UNAVAILABLE:
            return None
        if outcome.status in {OutcomeStatus.FILLED, OutcomeStatus.PARTIAL}:
            assert outcome.net_pnl_usd is not None
            by_day.setdefault(decision.session_date, []).append(outcome.net_pnl_usd > _ZERO)
    if not by_day:
        return None
    return tuple(
        (sum(values), len(values)) for _, values in sorted(by_day.items())
    )


def _bootstrap_rate_interval(
    blocks: Sequence[tuple[int, int]],
    *,
    dataset_sha256: str,
    label: str,
) -> tuple[Decimal, Decimal] | None:
    if not blocks or sum(total for _, total in blocks) == 0:
        return None
    values: list[Decimal] = []
    for resample in range(BOOTSTRAP_RESAMPLES):
        successes = 0
        total = 0
        for position in range(len(blocks)):
            digest = hashlib.sha256(
                "\0".join(
                    (dataset_sha256, label, str(resample), str(position))
                ).encode("utf-8")
            ).digest()
            observed_success, observed_total = blocks[
                int.from_bytes(digest[:16], "big") % len(blocks)
            ]
            successes += observed_success
            total += observed_total
        values.append(Decimal(successes) / Decimal(total))
    lower = _quantile(values, Decimal("0.025"))
    upper = _quantile(values, Decimal("0.975"))
    assert lower is not None and upper is not None
    return lower, upper


def _profit_factor(values: Sequence[Decimal]) -> Decimal | None:
    profits = sum((value for value in values if value > _ZERO), _ZERO)
    losses = -sum((value for value in values if value < _ZERO), _ZERO)
    return None if losses == _ZERO else profits / losses


def _slice_integrity(
    loaded_sessions: Sequence[LoadedReplay],
    rows: _Rows,
    qualification: QualificationEvidence | None,
) -> tuple[bool, str]:
    outcomes = {outcome.decision_id: outcome for outcome in rows.outcomes}
    fixture_by_cell = {
        (_session_date(loaded), _active_symbol(loaded)): loaded.fixture_sha256
        for loaded in loaded_sessions
    }
    folds = {} if qualification is None else dict(qualification.fold_assignments)
    groups: dict[tuple[str, str], list[Decimal]] = {}
    regime_totals: dict[str, list[Decimal]] = {}
    for decision in rows.decisions:
        outcome = outcomes.get(decision.decision_id)
        if (
            decision.action is not DecisionAction.TRADE
            or outcome is None
            or outcome.status not in {OutcomeStatus.FILLED, OutcomeStatus.PARTIAL}
        ):
            continue
        assert outcome.net_pnl_usd is not None
        fixture = fixture_by_cell[(decision.session_date, decision.symbol)]
        dimensions = (
            ("symbol", decision.symbol),
            ("month", decision.session_date.strftime("%Y-%m")),
            ("day_of_week", decision.session_date.strftime("%A").lower()),
            ("regime", decision.regime),
        )
        if fixture in folds:
            dimensions = (*dimensions, ("fold", folds[fixture]))
        for key in dimensions:
            groups.setdefault(key, []).append(outcome.net_pnl_usd)
        regime_totals.setdefault(decision.regime, []).append(outcome.net_pnl_usd)
    populated = [
        (key, values, _profit_factor(values))
        for key, values in groups.items()
        if len(values) >= 15
    ]
    populated_pass = all(
        factor is not None and factor >= Decimal("0.80")
        for _, _, factor in populated
    )
    positive_regimes = sum(
        sum(values, _ZERO) / Decimal(len(values)) > _ZERO
        for values in regime_totals.values()
        if values
    )
    return (
        populated_pass and positive_regimes >= 2,
        f"populated_slices={len(populated)},positive_regimes={positive_regimes}",
    )


def _evaluate_gate(
    loaded_sessions: Sequence[LoadedReplay],
    *,
    criteria_sha256: str,
    dataset_sha256: str,
    arm_evaluations: Sequence[ArmScenarioEvaluation],
    deterministic_rows: Mapping[tuple[str, str], _Rows],
    random_distributions: Sequence[RandomScenarioDistribution],
    parameter_sensitivity: Sequence[ParameterSensitivityEvaluation],
    parameter_variant_ledger_evidence: Sequence[ParameterVariantLedgerEvidence],
    qualification: QualificationEvidence | None,
    parity_verified: bool,
    lifetime_trial_count: int | None,
    pbo_strategy_returns: Sequence[Sequence[float]] | None,
    feature_ablation_results: Mapping[str, object] | None,
) -> HistoricalGateEvaluation:
    evaluations = _evaluation_map(arm_evaluations)
    random_by_scenario = {item.scenario_id: item for item in random_distributions}
    context = {
        scenario: evaluations[(CONTEXT_EVALUATION_ARM_ID, scenario)].summary
        for scenario in SCENARIOS
    }
    parent = {
        scenario: evaluations[(PRICE_ONLY_EVALUATION_ARM_ID, scenario)].summary
        for scenario in SCENARIOS
    }
    input_fixture_hashes = {loaded.fixture_sha256 for loaded in loaded_sessions}
    qualification_bound = (
        qualification is not None
        and qualification.criteria_sha256 == criteria_sha256
        and set(qualification.denominator_fixture_sha256s) == input_fixture_hashes
        and set(qualification.oos_fixture_sha256s) == input_fixture_hashes
        and set(qualification.untouched_fixture_sha256s).issubset(input_fixture_hashes)
    )
    observed_variant_keys = {
        (item.parameter_name, item.direction) for item in parameter_sensitivity
    }
    registered_sensitivity_grid_complete = (
        observed_variant_keys == _REQUIRED_VARIANT_KEYS
    )
    retained_ledger_provenance_complete = (
        bool(parameter_variant_ledger_evidence)
        and {item.variant_id for item in parameter_variant_ledger_evidence}
        == {item.variant_id for item in parameter_sensitivity}
    )
    # The bundle currently receives runner-retained provenance, not the
    # canonical lifetime-ledger bytes.  Hashes and booleans supplied by a
    # direct caller are self-attestations and cannot prove preregistration.
    bundle_ledger_bytes_verified = False
    sensitivity_grid_complete = (
        registered_sensitivity_grid_complete
        and retained_ledger_provenance_complete
        and bundle_ledger_bytes_verified
    )
    gate_0 = (
        GateClauseResult(
            clause_id="G0.1_frozen_strategy_parity",
            status=ClauseStatus.NOT_EVALUABLE,
            observed=(
                f"offline_replay_repeatability={parity_verified};"
                "cross_path_parity_artifact=absent"
            ),
            required=(
                "content-addressed strategy/config/feature parity across "
                "historical replay, live shadow, and intended paper path"
            ),
            reason_codes=("cross_path_parity_evidence_not_supplied",),
        ),
        _clause(
            "G0.2_point_in_time_inputs",
            qualification_bound,
            observed="content_addressed_population" if qualification_bound else "population_not_bound",
            required="every denominator input has point-in-time population lineage",
            pass_reason="population_lineage_bound",
            fail_reason="population_lineage_missing",
        ),
        GateClauseResult(
            clause_id="G0.3_required_baselines",
            status=ClauseStatus.NOT_EVALUABLE,
            observed=(
                f"descriptive_deterministic_cells={len(arm_evaluations)},"
                f"descriptive_random_scenarios={len(random_distributions)};"
                "content_addressed_baseline_implementation_status=absent"
            ),
            required=(
                "all required baseline implementations bound by a separate "
                "content-addressed implementation-status artifact"
            ),
            reason_codes=("baseline_implementation_status_not_bound",),
        ),
        _clause(
            "G0.4_cost_and_fee_policy",
            set(random_by_scenario) == set(SCENARIOS),
            observed=",".join(random_by_scenario),
            required="optimistic,base,stressed,severe with effective fee policy",
            pass_reason="cost_policy_complete",
            fail_reason="cost_policy_incomplete",
        ),
        GateClauseResult(
            clause_id="G0.5_population_splits_seeds_sensitivity",
            status=ClauseStatus.NOT_EVALUABLE,
            observed=(
                f"population_bound={qualification_bound},"
                f"variants={len(parameter_sensitivity)},"
                f"registered_grid_complete={registered_sensitivity_grid_complete},"
                f"retained_ledger_provenance_complete="
                f"{retained_ledger_provenance_complete},"
                f"bundle_ledger_bytes_verified={bundle_ledger_bytes_verified},"
                f"random_seeds={RANDOM_SEED_COUNT}"
            ),
            required=(
                "registered population/splits, 1000 seeds, and sensitivity "
                "trials independently verified against canonical lifetime-ledger "
                "bytes and their hash chain"
            ),
            reason_codes=("bundle_variant_ledger_bytes_not_verified",),
        ),
        _clause(
            "G0.6_evaluation_schema",
            all(item.summary.live_money_execution == "FORBIDDEN" for item in arm_evaluations),
            observed="validated_immutable_rows",
            required="schema-valid deterministic evaluation rows",
            pass_reason="evaluation_schema_valid",
            fail_reason="evaluation_schema_invalid",
        ),
        GateClauseResult(
            clause_id="G0.7_executor_isolation",
            status=ClauseStatus.NOT_EVALUABLE,
            observed="broker_free_evaluator_only;isolation_artifact=absent",
            required=(
                "content-addressed proof that the validated executor baseline "
                "is unchanged and isolated from research"
            ),
            reason_codes=("executor_isolation_evidence_not_supplied",),
        ),
        GateClauseResult(
            clause_id="G0.8_shadow_only_safety",
            status=ClauseStatus.NOT_EVALUABLE,
            observed="evaluator_declares_SHADOW_ONLY_NO_TRADE_FORBIDDEN;safety_artifact=absent",
            required=(
                "content-addressed runtime proof of zero broker authority and "
                "live-money prohibition"
            ),
            reason_codes=("shadow_safety_evidence_not_supplied",),
        ),
    )

    oos_sessions = (
        set()
        if not qualification_bound or qualification is None
        else {
            _session_date(loaded)
            for loaded in loaded_sessions
            if loaded.fixture_sha256 in qualification.oos_fixture_sha256s
        }
    )
    folds = set() if qualification is None else {fold for _, fold in qualification.fold_assignments}
    untouched_sessions = (
        set()
        if qualification is None
        else {
            _session_date(loaded)
            for loaded in loaded_sessions
            if loaded.fixture_sha256 in qualification.untouched_fixture_sha256s
        }
    )
    symbols = {_active_symbol(loaded) for loaded in loaded_sessions}
    minimum_trades = all(
        context[scenario].filled_count + context[scenario].partial_count >= 30
        for scenario in ("base", "stressed", "severe")
    )
    denominator_complete = qualification_bound and all(
        summary.unscored_count == 0 for summary in context.values()
    )
    integrity_clean = (
        qualification_bound
        and qualification is not None
        and not qualification.integrity_violations
    )
    positive_costs = all(
        (expectancy := context[scenario].net_expectancy_usd) is not None
        and expectancy > _ZERO
        for scenario in ("base", "stressed", "severe")
    )

    stressed_rows = deterministic_rows[(CONTEXT_EVALUATION_ARM_ID, "stressed")]
    parent_stressed_rows = deterministic_rows[(PRICE_ONLY_EVALUATION_ARM_ID, "stressed")]
    daily = _daily_net_values(stressed_rows)
    lower_bound: Decimal | None = None
    if daily:
        bootstrap = _bootstrap_means(
            tuple(daily[session] for session in sorted(daily)),
            dataset_sha256=dataset_sha256,
            label="stressed_all_opportunity_holm_conservative",
        )
        lower_bound = _quantile(bootstrap, Decimal("0.01"))
    paired = _paired_daily_values(stressed_rows, parent_stressed_rows)
    paired_lower: Decimal | None = None
    if paired:
        paired_lower = _quantile(
            _bootstrap_means(
                paired,
                dataset_sha256=dataset_sha256,
                label="paired_parent_holm_conservative",
            ),
            Decimal("0.01"),
        )
    random_p95 = random_by_scenario["stressed"].net_expectancy_p95_usd
    stressed_expectancy = context["stressed"].net_expectancy_usd

    dominated = False
    dominance_available = True
    for baseline_arm in (BUY_HOLD_ARM_ID, MEAN_REVERSION_ARM_ID):
        baseline = evaluations[(baseline_arm, "stressed")].summary
        if (
            stressed_expectancy is None
            or context["stressed"].maximum_drawdown_fraction is None
            or baseline.net_expectancy_usd is None
            or baseline.maximum_drawdown_fraction is None
        ):
            dominance_available = False
            continue
        dominated = dominated or (
            baseline.net_expectancy_usd > stressed_expectancy
            and baseline.maximum_drawdown_fraction
            < context["stressed"].maximum_drawdown_fraction
        )

    profit_factors_pass = all(
        (profit_factor := context[scenario].profit_factor) is not None
        and profit_factor >= threshold
        for scenario, threshold in (
            ("base", Decimal("1.20")),
            ("stressed", Decimal("1.10")),
        )
    ) and (
        context["severe"].profit_factor is not None
        and context["severe"].profit_factor > _ONE
    )
    candidate_drawdown = context["stressed"].maximum_drawdown_fraction
    parent_drawdown = parent["stressed"].maximum_drawdown_fraction
    drawdown_pass = (
        candidate_drawdown is not None
        and parent_drawdown is not None
        and candidate_drawdown <= Decimal("0.05")
        and (
            (parent_drawdown == _ZERO and candidate_drawdown == _ZERO)
            or (
                parent_drawdown > _ZERO
                and candidate_drawdown <= Decimal("1.25") * parent_drawdown
            )
        )
    )
    win_blocks = _win_and_false_positive_blocks(stressed_rows)
    win_interval = (
        None
        if win_blocks is None
        else _bootstrap_rate_interval(
            win_blocks,
            dataset_sha256=dataset_sha256,
            label="win_rate_day_block",
        )
    )
    false_positive_pass = False
    false_positive_observed = "insufficient_win_loss_evidence"
    if win_blocks is not None:
        false_blocks = tuple((total - wins, total) for wins, total in win_blocks)
        false_interval = _bootstrap_rate_interval(
            false_blocks,
            dataset_sha256=dataset_sha256,
            label="false_positive_day_block",
        )
        outcome_map = {outcome.decision_id: outcome for outcome in stressed_rows.outcomes}
        filled_values = [
            outcome_map[decision.decision_id].net_pnl_usd
            for decision in stressed_rows.decisions
            if decision.action is DecisionAction.TRADE
            and outcome_map[decision.decision_id].status
            in {OutcomeStatus.FILLED, OutcomeStatus.PARTIAL}
        ]
        wins = [value for value in filled_values if value is not None and value > _ZERO]
        losses = [value for value in filled_values if value is not None and value < _ZERO]
        if false_interval is not None and wins and losses:
            average_win = sum(wins, _ZERO) / Decimal(len(wins))
            average_loss = -sum(losses, _ZERO) / Decimal(len(losses))
            break_even_loss_rate = average_win / (average_win + average_loss)
            false_positive_pass = false_interval[1] < break_even_loss_rate
            false_positive_observed = (
                f"upper={false_interval[1]},break_even_loss_rate={break_even_loss_rate}"
            )
    concentration = context["stressed"].concentration
    concentration_pass = (
        concentration.largest_positive_session_fraction is not None
        and concentration.top_five_positive_sessions_fraction is not None
        and concentration.largest_symbol_positive_fraction is not None
        and concentration.net_after_best_session_usd is not None
        and concentration.largest_positive_session_fraction <= Decimal("0.20")
        and concentration.top_five_positive_sessions_fraction <= Decimal("0.60")
        and concentration.largest_symbol_positive_fraction <= Decimal("0.60")
        and concentration.net_after_best_session_usd > _ZERO
    )
    slices_pass, slices_observed = _slice_integrity(
        loaded_sessions,
        stressed_rows,
        qualification,
    )
    latency_pass = all(
        (expectancy := context[scenario].net_expectancy_usd) is not None
        and expectancy > _ZERO
        for scenario in ("stressed", "severe")
    )
    parameter_values = [
        item.stressed_evaluation.summary.net_expectancy_usd
        for item in parameter_sensitivity
        if item.stressed_evaluation.summary.net_expectancy_usd is not None
    ]
    parameter_positive_fraction = (
        None
        if not parameter_values
        else Decimal(sum(value > _ZERO for value in parameter_values))
        / Decimal(len(parameter_values))
    )
    parameter_median = _quantile(parameter_values, Decimal("0.50"))
    parameter_thresholds_met = (
        bool(parameter_values)
        and len(parameter_values) == len(parameter_sensitivity)
        and parameter_positive_fraction is not None
        and parameter_positive_fraction >= Decimal("0.80")
        and parameter_median is not None
        and parameter_median > _ZERO
    )
    post_hoc_clean = (
        qualification_bound
        and qualification is not None
        and not qualification.post_hoc_changes
    )
    candidate_daily_returns = _daily_net_values(stressed_rows)
    statistical_evidence = advancement_statistics(
        returns=(
            None
            if candidate_daily_returns is None
            else [
                float(candidate_daily_returns[session])
                for session in sorted(candidate_daily_returns)
            ]
        ),
        lifetime_trials=lifetime_trial_count,
        strategy_returns=pbo_strategy_returns,
        ablation_results=feature_ablation_results,
    )

    gate_1 = (
        _clause("G1.1_oos_sessions_folds", qualification_bound and len(oos_sessions) >= 60 and len(folds) >= 3, observed=f"sessions={len(oos_sessions)},folds={len(folds)}", required=">=60 sessions and >=3 folds", pass_reason="oos_quantity_passed", fail_reason="oos_quantity_insufficient"),
        _clause("G1.2_untouched_sessions", qualification_bound and len(untouched_sessions) >= 20, observed=len(untouched_sessions), required=">=20 final untouched sessions", pass_reason="untouched_quantity_passed", fail_reason="untouched_quantity_insufficient"),
        _clause("G1.3_opportunities_symbols", qualification_bound and len(loaded_sessions) >= 120 and len(symbols) >= 3, observed=f"opportunities={len(loaded_sessions)},symbols={len(symbols)}", required=">=120 opportunities across >=3 symbols", pass_reason="opportunity_quantity_passed", fail_reason="opportunity_quantity_insufficient"),
        _clause("G1.4_closed_trades", minimum_trades, observed=",".join(f"{scenario}:{context[scenario].filled_count + context[scenario].partial_count}" for scenario in ("base", "stressed", "severe")), required=">=30 closed trades in each required scenario", pass_reason="closed_trade_quantity_passed", fail_reason="closed_trade_quantity_insufficient"),
        _clause("G1.5_denominator_complete", denominator_complete, observed=denominator_complete, required="every preregistered denominator cell terminal and explained", pass_reason="denominator_complete", fail_reason="denominator_incomplete"),
        _clause("G1.6_integrity_violations", integrity_clean, observed=("0" if qualification is None else len(qualification.integrity_violations)), required="zero integrity violations", pass_reason="integrity_clean", fail_reason="integrity_evidence_missing_or_violated"),
        _clause("G1.7_positive_cost_expectancy", positive_costs, observed=",".join(f"{scenario}:{context[scenario].net_expectancy_usd}" for scenario in ("base", "stressed", "severe")), required="strictly positive base, stressed, and severe expectancy", pass_reason="cost_expectancy_positive", fail_reason="cost_expectancy_not_positive"),
        _clause("G1.8_stressed_bootstrap_lower_bound", lower_bound is not None and lower_bound > _ZERO, observed=lower_bound, required="Holm-conservative one-sided 95% lower bound > 0", pass_reason="stressed_lower_bound_positive", fail_reason="stressed_lower_bound_not_positive"),
        _clause("G1.9_paired_parent_lower_bound", paired_lower is not None and paired_lower > _ZERO, observed=paired_lower, required="paired parent one-sided lower bound > 0", pass_reason="paired_parent_lower_bound_positive", fail_reason="paired_parent_lower_bound_not_positive"),
        GateClauseResult(
            clause_id="G1.10_random_distribution",
            status=ClauseStatus.NOT_EVALUABLE,
            observed=(
                "realized_candidate_holding_period_vector_not_bound;"
                f"descriptive_candidate={stressed_expectancy},"
                f"descriptive_random_p95={random_p95}"
            ),
            required=(
                "candidate exceeds the full 1000-seed 95th percentile using "
                "a preregistered realized candidate holding-period vector"
            ),
            reason_codes=(
                "random_matched_hold_realized_vector_not_bound",
            ),
        ),
        _clause("G1.11_baseline_dominance", dominance_available and not dominated, observed=f"available={dominance_available},dominated={dominated}", required="not dominated by buy-hold or mean-reversion", pass_reason="not_baseline_dominated", fail_reason="baseline_dominance_failed_or_unavailable"),
        _clause("G1.12_profit_factor", profit_factors_pass, observed=",".join(f"{scenario}:{context[scenario].profit_factor}" for scenario in ("base", "stressed", "severe")), required="base>=1.20, stressed>=1.10, severe>1.00", pass_reason="profit_factor_passed", fail_reason="profit_factor_failed_or_undefined"),
        _clause("G1.13_drawdown", drawdown_pass, observed=f"candidate={candidate_drawdown},parent={parent_drawdown}", required="stressed <=5% and <=1.25x parent", pass_reason="drawdown_passed", fail_reason="drawdown_failed_or_undefined"),
        _clause("G1.14_win_rate_interval", win_interval is not None, observed=win_interval, required="day-block win-rate interval reported", pass_reason="win_rate_interval_reported", fail_reason="win_rate_interval_unavailable"),
        _clause("G1.15_false_positive", false_positive_pass, observed=false_positive_observed, required="upper day-block bound below implied break-even loss rate", pass_reason="false_positive_passed", fail_reason="false_positive_failed_or_undefined"),
        _clause("G1.16_concentration", concentration_pass, observed=concentration, required="20%/60%/60% limits and positive after best session", pass_reason="concentration_passed", fail_reason="concentration_failed_or_undefined"),
        _clause("G1.17_slice_robustness", slices_pass, observed=slices_observed, required="populated PF>=0.80 and >=2 positive regimes", pass_reason="slice_robustness_passed", fail_reason="slice_robustness_failed"),
        _clause("G1.18_latency_sensitivity", latency_pass, observed=f"stressed={context['stressed'].net_expectancy_usd},severe={context['severe'].net_expectancy_usd}", required="positive at fixed two-event and three-event delays", pass_reason="latency_sensitivity_passed", fail_reason="latency_sensitivity_failed"),
        GateClauseResult(
            clause_id="G1.19_parameter_sensitivity",
            status=ClauseStatus.NOT_EVALUABLE,
            observed=(
                f"variants={len(parameter_values)},"
                f"positive_fraction={parameter_positive_fraction},"
                f"median={parameter_median},"
                f"thresholds_met={parameter_thresholds_met},"
                f"sensitivity_grid_complete={sensitivity_grid_complete}"
            ),
            required=(
                ">=80% positive and positive median perturbation after bundle-level "
                "verification of every preregistered sensitivity trial"
            ),
            reason_codes=("parameter_preregistration_not_bundle_verified",),
        ),
        _clause("G1.20_no_post_hoc_change", post_hoc_clean, observed=("unbound" if qualification is None else len(qualification.post_hoc_changes)), required="zero post-hoc changes", pass_reason="no_post_hoc_change", fail_reason="post_hoc_evidence_missing_or_changed"),
        _clause(
            "G1.21_deflated_sharpe",
            statistical_evidence.dsr is not None
            and statistical_evidence.dsr.passes,
            observed=statistical_evidence.dsr,
            required="Deflated Sharpe confidence >=0.95 using lifetime-global trials",
            pass_reason="deflated_sharpe_confidence_passed",
            fail_reason="deflated_sharpe_unavailable_or_below_0_95",
        ),
        _clause(
            "G1.22_probability_backtest_overfit",
            statistical_evidence.pbo is not None
            and statistical_evidence.pbo.passes,
            observed=statistical_evidence.pbo,
            required="campaign PBO <=0.20",
            pass_reason="probability_backtest_overfit_passed",
            fail_reason="pbo_unavailable_or_above_0_20",
        ),
        _clause(
            "G1.23_feature_ablation",
            statistical_evidence.ablation_complete,
            observed=feature_ablation_results,
            required="content-addressed feature-ablation results for every feature family",
            pass_reason="feature_ablation_complete",
            fail_reason="feature_ablation_unavailable",
        ),
    )
    gate_0_passed = all(item.status is ClauseStatus.PASS for item in gate_0)
    gate_1_passed = all(item.status is ClauseStatus.PASS for item in gate_1)
    return HistoricalGateEvaluation(
        criteria_id=CRITERIA_ID,
        criteria_sha256=criteria_sha256,
        gate_0_clauses=gate_0,
        gate_1_clauses=gate_1,
        gate_0_passed=gate_0_passed,
        gate_1_passed=gate_1_passed,
        result=(
            "PASS_CRITERIA_ONLY_PENDING_EXPLICIT_HUMAN_DECISION"
            if gate_0_passed and gate_1_passed
            else "FAIL_TO_ADVANCE"
        ),
    )


def build_evaluation_bundle(
    loaded_sessions: Sequence[LoadedReplay],
    *,
    registered_parameter_variants: Sequence[RegisteredParameterVariant] = (),
    parameter_variant_ledger_evidence: Sequence[
        ParameterVariantLedgerEvidence
    ] = (),
    qualification_evidence: QualificationEvidence | None = None,
    lifetime_trial_count: int | None = None,
    pbo_strategy_returns: Sequence[Sequence[float]] | None = None,
    feature_ablation_results: Mapping[str, object] | None = None,
    protocol_path: Path = DEFAULT_PROTOCOL_PATH,
    criteria_path: Path = DEFAULT_CRITERIA_PATH,
) -> EvaluationBundle:
    """Build the complete offline comparison and descriptive Gate 0/1 result.

    Input order is irrelevant.  Sessions are canonicalized by official date,
    symbol, and fixture hash; a same-date four-symbol population remains four
    independent opportunities but one statistical day block.
    """

    if not loaded_sessions:
        raise EvaluationBundleError("at least one immutable replay session is required")
    sessions = tuple(
        sorted(
            loaded_sessions,
            key=lambda loaded: (
                _session_date(loaded),
                _active_symbol(loaded),
                loaded.fixture_sha256,
            ),
        )
    )
    fixture_hashes = tuple(loaded.fixture_sha256 for loaded in sessions)
    if len(fixture_hashes) != len(set(fixture_hashes)):
        raise EvaluationBundleError("duplicate immutable fixtures are forbidden")
    opportunity_cells = tuple(
        (_session_date(loaded), _active_symbol(loaded)) for loaded in sessions
    )
    if len(opportunity_cells) != len(set(opportunity_cells)):
        raise EvaluationBundleError("duplicate symbol/session opportunities are forbidden")

    protocol, protocol_hash, criteria_hash = _load_protocol(protocol_path, criteria_path)
    policies = _scenario_policies(protocol)
    context_arms: list[StrategyArmReplay] = []
    parent_arms: list[StrategyArmReplay] = []
    v2_arms: list[StrategyArmReplay] = []
    journals: list[str] = []
    parity_verified = True
    transport_config_hashes: list[str] = []
    population_config_hashes: set[str] = set()
    v2_config_hashes: set[str] = set()
    for loaded in sessions:
        context_reference = evaluate_context_arm(loaded, BASE)
        parent_reference = evaluate_price_only_arm(loaded, BASE)
        v2_reference = evaluate_v2_candidate_arm(loaded, BASE)
        if (
            context_reference.identity.journal_sha256
            != parent_reference.identity.journal_sha256
            or context_reference.identity.journal_sha256
            != v2_reference.identity.journal_sha256
            or context_reference.identity.source_config_sha256
            != parent_reference.identity.source_config_sha256
            or context_reference.identity.source_config_sha256
            != v2_reference.identity.source_config_sha256
        ):
            raise EvaluationBundleError("strategy arms differ in immutable source journal")
        for scenario in SCENARIOS.values():
            require_arm_identity_parity(
                context_reference.identity,
                evaluate_context_arm(loaded, scenario).identity,
            )
            require_arm_identity_parity(
                parent_reference.identity,
                evaluate_price_only_arm(loaded, scenario).identity,
            )
            require_arm_identity_parity(
                v2_reference.identity,
                evaluate_v2_candidate_arm(loaded, scenario).identity,
            )
        context_arms.append(context_reference)
        parent_arms.append(parent_reference)
        v2_arms.append(v2_reference)
        journals.append(context_reference.identity.journal_sha256)
        transport_config_hashes.append(context_reference.identity.strategy_config_sha256)
        population_config_hashes.add(
            _normalized_population_config_sha256(
                loaded.engine.strategy.config,
                active_symbol=_active_symbol(loaded),
            )
        )
        v2_config_hashes.add(
            _normalized_population_config_sha256(
                default_strategy_v2(
                    expected_feed=loaded.engine.strategy.config.expected_feed,
                    calendar=loaded.engine.strategy.calendar,
                    universe=loaded.engine.strategy.config.universe,
                ).config,
                active_symbol=_active_symbol(loaded),
            )
        )
    if len(population_config_hashes) != 1:
        raise EvaluationBundleError(
            "non-universe frozen strategy parameters differ across the evaluation population"
        )
    population_config_hash = next(iter(population_config_hashes))
    if len(v2_config_hashes) != 1:
        raise EvaluationBundleError(
            "Strategy V2 preregistered parameters differ across the population"
        )
    v2_config_hash = next(iter(v2_config_hashes))

    dataset_sha256 = canonical_sha256(
        {
            "fixture_sha256s": fixture_hashes,
            "journal_sha256s": tuple(journals),
            "population_strategy_config_sha256": population_config_hash,
            "transport_strategy_config_sha256s": tuple(transport_config_hashes),
            "v2_strategy_config_sha256": v2_config_hash,
            "normalized_universe": FROZEN_RESEARCH_UNIVERSE,
            "criteria_sha256": criteria_hash,
            "protocol_sha256": protocol_hash,
        }
    )
    context_signals = tuple(
        _with_population_parameter_hash(
            _signal_from_strategy_arm(loaded, arm, required_baseline_id=None),
            population_config_hash,
        )
        for loaded, arm in zip(sessions, context_arms, strict=True)
    )
    parent_signals = tuple(
        _with_population_parameter_hash(
            _signal_from_strategy_arm(loaded, arm, required_baseline_id=None),
            population_config_hash,
        )
        for loaded, arm in zip(sessions, parent_arms, strict=True)
    )
    v2_signals = tuple(
        _with_population_parameter_hash(
            _signal_from_strategy_arm(loaded, arm, required_baseline_id=None),
            v2_config_hash,
        )
        for loaded, arm in zip(sessions, v2_arms, strict=True)
    )
    buy_hold_signals = tuple(_buy_hold_signal(loaded) for loaded in sessions)
    mean_reversion_results = tuple(
        _mean_reversion_signal(loaded) for loaded in sessions
    )
    mean_reversion_signals = tuple(result[0] for result in mean_reversion_results)
    mean_reversion_no_trade_reasons = tuple(
        result[1] for result in mean_reversion_results
    )
    context_no_trade_reasons = tuple(
        _strategy_arm_no_trade_reason(
            loaded,
            arm,
            "context_no_qualifying_candidate",
        )
        for loaded, arm in zip(sessions, context_arms, strict=True)
    )
    price_only_no_trade_reasons = tuple(
        _strategy_arm_no_trade_reason(
            loaded,
            arm,
            "price_only_no_qualifying_candidate",
        )
        for loaded, arm in zip(sessions, parent_arms, strict=True)
    )
    v2_no_trade_reasons = tuple(
        _strategy_arm_no_trade_reason(
            loaded,
            arm,
            "v2_no_qualifying_candidate",
        )
        for loaded, arm in zip(sessions, v2_arms, strict=True)
    )
    no_trade_signals: tuple[None, ...] = tuple(None for _ in sessions)
    center_config_hash = population_config_hash
    no_trade_hash = canonical_sha256(
        {"arm": NO_TRADE_ARM_ID, "exposure": 0, "return": 0}
    )
    buy_hold_hash = canonical_sha256(
        {"arm": BUY_HOLD_ARM_ID, "notional": REFERENCE_NOTIONAL}
    )
    mean_reversion_hash = canonical_sha256(
        {
            "arm": MEAN_REVERSION_ARM_ID,
            "deviation_bps": Decimal("5"),
            "stop_bps": Decimal("40"),
            "holding_minutes": 60,
        }
    )

    arm_evaluations: list[ArmScenarioEvaluation] = []
    deterministic_rows: dict[tuple[str, str], _Rows] = {}
    arm_definitions = (
        (
            CONTEXT_EVALUATION_ARM_ID,
            None,
            CONTEXT_STRATEGY_ID,
            context_signals,
            center_config_hash,
            context_no_trade_reasons,
        ),
        (
            NO_TRADE_ARM_ID,
            "NO_TRADE",
            NO_TRADE_ARM_ID,
            no_trade_signals,
            no_trade_hash,
            "explicit_no_trade_baseline",
        ),
        (
            BUY_HOLD_ARM_ID,
            "BUY_AND_HOLD",
            BUY_HOLD_ARM_ID,
            buy_hold_signals,
            buy_hold_hash,
            "session_endpoint_quotes_unavailable",
        ),
        (
            PRICE_ONLY_EVALUATION_ARM_ID,
            None,
            PRICE_ONLY_EVALUATION_ARM_ID,
            parent_signals,
            population_config_hash,
            price_only_no_trade_reasons,
        ),
        (
            V2_EVALUATION_ARM_ID,
            None,
            V2_STRATEGY_ID,
            v2_signals,
            v2_config_hash,
            v2_no_trade_reasons,
        ),
        (
            MEAN_REVERSION_ARM_ID,
            "SIMPLE_MEAN_REVERSION",
            MEAN_REVERSION_ARM_ID,
            mean_reversion_signals,
            mean_reversion_hash,
            mean_reversion_no_trade_reasons,
        ),
    )
    for (
        arm_id,
        required_baseline_id,
        strategy_id,
        signals,
        parameter_hash,
        no_trade_reason,
    ) in arm_definitions:
        for scenario_id, policy in policies.items():
            evaluation, rows = _arm_evaluation(
                sessions,
                journal_sha256s=tuple(journals),
                signals=signals,
                arm_id=arm_id,
                required_baseline_id=required_baseline_id,
                strategy_id=strategy_id,
                parameter_set_sha256=parameter_hash,
                no_trade_reason=no_trade_reason,
                policy=policy,
                dataset_sha256=dataset_sha256,
            )
            arm_evaluations.append(evaluation)
            deterministic_rows[(arm_id, scenario_id)] = rows

    split_id = (
        qualification_evidence.split_manifest_sha256
        if qualification_evidence is not None
        else dataset_sha256
    )
    random_distributions: list[RandomScenarioDistribution] = []
    for policy in policies.values():
        distribution, _ = _random_distribution(
            sessions,
            context_arms=tuple(context_arms),
            price_only_arms=tuple(parent_arms),
            journal_sha256s=tuple(journals),
            policy=policy,
            dataset_sha256=dataset_sha256,
            split_id=split_id,
        )
        random_distributions.append(distribution)

    latency_sensitivity = tuple(
        SensitivityPoint(
            label,
            _evaluation_map(arm_evaluations)[
                (CONTEXT_EVALUATION_ARM_ID, scenario)
            ].summary.net_expectancy_usd
            or _ZERO,
            _evaluation_map(arm_evaluations)[
                (CONTEXT_EVALUATION_ARM_ID, scenario)
            ].evaluation_sha256,
        )
        for label, scenario in (
            ("base_one_event", "base"),
            ("stressed_two_events", "stressed"),
            ("severe_three_events", "severe"),
        )
    )

    registrations = tuple(
        sorted(registered_parameter_variants, key=lambda item: item.variant_id)
    )
    if len(registrations) != len({item.variant_id for item in registrations}):
        raise EvaluationBundleError("registered parameter variants contain duplicates")
    if len(registrations) != len(
        {(item.parameter_name, item.direction) for item in registrations}
    ):
        raise EvaluationBundleError("one parameter direction was registered more than once")
    ledger_evidence = tuple(
        sorted(parameter_variant_ledger_evidence, key=lambda item: item.variant_id)
    )
    if len(ledger_evidence) != len({item.variant_id for item in ledger_evidence}):
        raise EvaluationBundleError("variant ledger evidence contains duplicates")
    if ledger_evidence and {item.variant_id for item in ledger_evidence} != {
        item.variant_id for item in registrations
    }:
        raise EvaluationBundleError(
            "variant ledger evidence differs from registered sensitivity trials"
        )
    parameter_sensitivity = tuple(
        _evaluate_variant(
            sessions,
            registration=registration,
            journal_sha256s=tuple(journals),
            policy=policies["stressed"],
            dataset_sha256=dataset_sha256,
        )
        for registration in registrations
    )

    gate = _evaluate_gate(
        sessions,
        criteria_sha256=criteria_hash,
        dataset_sha256=dataset_sha256,
        arm_evaluations=tuple(arm_evaluations),
        deterministic_rows=deterministic_rows,
        random_distributions=tuple(random_distributions),
        parameter_sensitivity=parameter_sensitivity,
        parameter_variant_ledger_evidence=ledger_evidence,
        qualification=qualification_evidence,
        parity_verified=parity_verified,
        lifetime_trial_count=lifetime_trial_count,
        pbo_strategy_returns=pbo_strategy_returns,
        feature_ablation_results=feature_ablation_results,
    )
    limitations = [
        "historical_availability_may_be_reconstructed_not_observed",
        "paper_fills_are_not_alpha_labels",
        "random_seed_results_are_retained_as_a_full_distribution_not_selected",
        "random_matched_hold_gate_not_evaluable_until_realized_candidate_holding_vector_is_bound",
        "sensitivity_trials_are_diagnostic_and_cannot_replace_frozen_v1",
        "v2_candidate_is_research_only_and_has_no_order_authority",
        "parameter_sensitivity_gate_not_evaluable_until_bundle_verifies_lifetime_ledger_bytes",
        "cross_path_parity_executor_isolation_and_shadow_safety_evidence_not_supplied",
        "baseline_implementation_status_artifact_not_supplied",
        "gate_result_has_no_promotion_or_execution_authority",
        "DSR_PBO_AND_ABLATION_BLOCK_ADVANCEMENT_WHEN_UNAVAILABLE_OR_FAILED",
    ]
    if any(
        _is_imputed_bar_event(event)
        for loaded in sessions
        for event in loaded.events
    ):
        limitations.append("imputed_bars_excluded_from_bar_dependent_decisions")
    if qualification_evidence is None:
        limitations.extend(
            (
                "qualifying_population_and_chronological_split_manifests_not_supplied",
                "dataset_hash_used_only_as_nonqualifying_random_split_identity",
            )
        )
    if any(signal is None for signal in buy_hold_signals):
        limitations.append("buy_hold_not_applicable_where_session_endpoint_quotes_are_missing")
    if any(signal is None for signal in mean_reversion_signals):
        limitations.append("mean_reversion_no_trade_retained_for_nonqualifying_sessions")
    cost_notes = protocol.get("cost_policy_notes")
    if not isinstance(cost_notes, Mapping):
        raise EvaluationBundleError("cost policy notes are absent")
    fee_schedule_id = cost_notes.get("fee_schedule_id")
    if not isinstance(fee_schedule_id, str) or not fee_schedule_id:
        raise EvaluationBundleError("fee schedule ID is invalid")
    return EvaluationBundle(
        protocol_id=str(protocol["protocol_id"]),
        protocol_sha256=protocol_hash,
        criteria_id=CRITERIA_ID,
        criteria_sha256=criteria_hash,
        dataset_sha256=dataset_sha256,
        fixture_sha256s=fixture_hashes,
        journal_sha256s=tuple(journals),
        cost_policy_id=fee_schedule_id,
        arm_evaluations=tuple(arm_evaluations),
        random_distributions=tuple(random_distributions),
        latency_sensitivity=latency_sensitivity,
        parameter_sensitivity=parameter_sensitivity,
        parameter_variant_ledger_evidence=ledger_evidence,
        gate_evaluation=gate,
        limitations=tuple(dict.fromkeys(limitations)),
    )


__all__ = [
    "ArmScenarioEvaluation",
    "BUY_HOLD_ARM_ID",
    "CONTEXT_EVALUATION_ARM_ID",
    "CRITERIA_ID",
    "ClauseStatus",
    "DEFAULT_CRITERIA_PATH",
    "DEFAULT_PROTOCOL_PATH",
    "EvaluationBundle",
    "EvaluationBundleError",
    "GateClauseResult",
    "HistoricalGateEvaluation",
    "MEAN_REVERSION_ARM_ID",
    "NO_TRADE_ARM_ID",
    "ParameterSensitivityEvaluation",
    "ParameterVariantLedgerEvidence",
    "QualificationEvidence",
    "RANDOM_ARM_ID",
    "RANDOM_SEED_COUNT",
    "REQUIRED_SENSITIVITY_PARAMETERS",
    "RandomScenarioDistribution",
    "RandomSeedEvaluation",
    "PRICE_ONLY_EVALUATION_ARM_ID",
    "V2_EVALUATION_ARM_ID",
    "RegisteredParameterVariant",
    "SCHEMA_VERSION",
    "build_evaluation_bundle",
    "parameter_variant_registration_sha256",
]
