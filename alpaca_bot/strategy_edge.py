"""Pure strategy-edge schemas, metrics, and preregistration verification.

This module is deliberately broker-free.  It represents counterfactual
research decisions and matured outcomes; it cannot submit, cancel, or modify
an order.  All arithmetic is exact ``Decimal`` arithmetic.
"""

from __future__ import annotations

from dataclasses import dataclass, fields, is_dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from enum import StrEnum
import hashlib
import json
import re
from types import MappingProxyType
from typing import Any, Mapping, Sequence


SCHEMA_VERSION = "strategy-edge-v1"
PROTOCOL_ID = "alpaca-adaptive-strategy-edge-v1"

# These comparison names are frozen by the research work order.  The arm IDs
# map them to the names used by the V4 strategy specification.
REQUIRED_BASELINE_IDS = (
    "NO_TRADE",
    "BUY_AND_HOLD",
    "RANDOM_MATCHED_HOLD",
    "SIMPLE_MOMENTUM",
    "SIMPLE_MEAN_REVERSION",
)
BASELINE_ARM_ALIASES: Mapping[str, str] = MappingProxyType(
    {
        "NO_TRADE": "NO_TRADE",
        "BUY_AND_HOLD": "BUY_HOLD_SESSION",
        "RANDOM_MATCHED_HOLD": "RANDOM_MATCHED_HOLD",
        "SIMPLE_MOMENTUM": "PRICE_ONLY_ORB",
        "SIMPLE_MEAN_REVERSION": "SIMPLE_RANGE_MEAN_REVERSION",
    }
)
CANONICAL_BASELINE_ARM_IDS = tuple(BASELINE_ARM_ALIASES.values())

_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_REASON = re.compile(r"^[a-z][a-z0-9_.:-]{0,95}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_ZERO = Decimal("0")
_ONE = Decimal("1")
_TEN_THOUSAND = Decimal("10000")


class StrategyEdgeError(ValueError):
    """The research row or protocol violates the frozen contract."""


class ValueStatus(StrEnum):
    PRESENT = "present"
    UNAVAILABLE = "unavailable"
    NOT_APPLICABLE = "not_applicable"
    UNSCORED_RULE_BASED = "unscored_rule_based"


class DecisionAction(StrEnum):
    TRADE = "trade"
    NO_TRADE = "no_trade"


class OutcomeStatus(StrEnum):
    FILLED = "filled"
    PARTIAL = "partial"
    REJECTED = "rejected"
    CANCELED = "canceled"
    UNFILLED = "unfilled"
    NO_TRADE = "no_trade"
    UNAVAILABLE = "unavailable"


def canonical_baseline_arm(required_id: str) -> str:
    try:
        return BASELINE_ARM_ALIASES[required_id]
    except KeyError as exc:
        raise StrategyEdgeError("unknown required baseline ID") from exc


def _identifier(value: str, name: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise StrategyEdgeError(f"{name} must be a bounded identifier")
    return value


def _reason_codes(values: Sequence[str], name: str, *, required: bool = False) -> tuple[str, ...]:
    result = tuple(values)
    if required and not result:
        raise StrategyEdgeError(f"{name} cannot be empty")
    if len(result) != len(set(result)):
        raise StrategyEdgeError(f"{name} contains duplicates")
    if any(not isinstance(value, str) or not _REASON.fullmatch(value) for value in result):
        raise StrategyEdgeError(f"{name} contains an invalid reason code")
    return result


def _hashes(values: Sequence[str], name: str) -> tuple[str, ...]:
    result = tuple(values)
    if not result or len(result) != len(set(result)):
        raise StrategyEdgeError(f"{name} must contain unique SHA-256 values")
    if any(not isinstance(value, str) or not _SHA256.fullmatch(value) for value in result):
        raise StrategyEdgeError(f"{name} contains an invalid SHA-256")
    return result


def _event_ids(values: Sequence[str]) -> tuple[str, ...]:
    result = tuple(values)
    if not result or len(result) != len(set(result)):
        raise StrategyEdgeError("source_event_ids must be nonempty and unique")
    for value in result:
        _identifier(value, "source_event_id")
    return result


def _decimal(
    value: Decimal | str | int,
    name: str,
    *,
    minimum: Decimal | None = None,
    maximum: Decimal | None = None,
) -> Decimal:
    if isinstance(value, (bool, float)):
        raise StrategyEdgeError(f"{name} must be numeric")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise StrategyEdgeError(f"{name} must be numeric") from exc
    if not result.is_finite():
        raise StrategyEdgeError(f"{name} must be finite")
    if minimum is not None and result < minimum:
        raise StrategyEdgeError(f"{name} is below its minimum")
    if maximum is not None and result > maximum:
        raise StrategyEdgeError(f"{name} is above its maximum")
    return result


def _optional_decimal(value: Decimal | str | int | None, name: str) -> Decimal | None:
    return None if value is None else _decimal(value, name)


def _utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() != timezone.utc.utcoffset(value):
        raise StrategyEdgeError(f"{name} must be timezone-aware UTC")
    return value.astimezone(timezone.utc)


def _validate_nullable(value: object | None, status: ValueStatus, name: str) -> None:
    if status is ValueStatus.PRESENT and value is None:
        raise StrategyEdgeError(f"{name} is required when status is present")
    if status is not ValueStatus.PRESENT and value is not None:
        raise StrategyEdgeError(f"{name} must be null unless status is present")


@dataclass(frozen=True, slots=True)
class ExecutionAssumptions:
    scenario_id: str
    quoted_spread_bps: Decimal
    slippage_bps_per_side: Decimal
    latency_ms: int
    modeled_fill_fraction: Decimal
    rejection_probability: Decimal
    cancellation_probability: Decimal
    fees_bps_round_trip: Decimal
    fractional_share_increment: Decimal
    regular_hours_only: bool = True
    allow_overnight: bool = False
    fill_rule: str = "adverse_quote_plus_slippage"
    broker_submission_allowed: bool = False
    live_money_execution: str = "FORBIDDEN"

    def __post_init__(self) -> None:
        _identifier(self.scenario_id, "scenario_id")
        for name in ("quoted_spread_bps", "slippage_bps_per_side", "fees_bps_round_trip"):
            object.__setattr__(self, name, _decimal(getattr(self, name), name, minimum=_ZERO))
        object.__setattr__(
            self,
            "modeled_fill_fraction",
            _decimal(self.modeled_fill_fraction, "modeled_fill_fraction", minimum=_ZERO, maximum=_ONE),
        )
        for name in ("rejection_probability", "cancellation_probability"):
            object.__setattr__(self, name, _decimal(getattr(self, name), name, minimum=_ZERO, maximum=_ONE))
        if self.rejection_probability + self.cancellation_probability > _ONE:
            raise StrategyEdgeError("reject and cancellation probability exceed one")
        object.__setattr__(
            self,
            "fractional_share_increment",
            _decimal(self.fractional_share_increment, "fractional_share_increment", minimum=Decimal("0.000000001")),
        )
        if isinstance(self.latency_ms, bool) or not isinstance(self.latency_ms, int) or self.latency_ms < 0:
            raise StrategyEdgeError("latency_ms must be a nonnegative integer")
        if not self.regular_hours_only or self.allow_overnight:
            raise StrategyEdgeError("research assumptions must remain regular-hours intraday")
        if self.fill_rule != "adverse_quote_plus_slippage":
            raise StrategyEdgeError("unknown fill rule")
        if self.broker_submission_allowed or self.live_money_execution != "FORBIDDEN":
            raise StrategyEdgeError("strategy-edge research cannot have broker authority")


@dataclass(frozen=True, slots=True)
class IntendedOrderEconomics:
    symbol: str
    side: str
    order_type: str
    time_in_force: str
    quantity: Decimal | None
    notional_usd: Decimal | None
    reference_bid: Decimal
    reference_ask: Decimal
    limit_price: Decimal | None
    estimated_gross_notional_usd: Decimal
    maximum_holding_seconds: int
    authority: str = "COUNTERFACTUAL_ONLY"
    submission_allowed: bool = False

    def __post_init__(self) -> None:
        _identifier(self.symbol, "symbol")
        if self.side not in {"buy", "sell"}:
            raise StrategyEdgeError("side must be buy or sell")
        if self.order_type not in {"market", "limit"} or self.time_in_force != "day":
            raise StrategyEdgeError("unsupported counterfactual order type")
        quantity = _optional_decimal(self.quantity, "quantity")
        notional = _optional_decimal(self.notional_usd, "notional_usd")
        if (quantity is None) == (notional is None):
            raise StrategyEdgeError("exactly one of quantity or notional_usd is required")
        if quantity is not None and quantity <= _ZERO:
            raise StrategyEdgeError("quantity must be positive")
        if notional is not None and notional <= _ZERO:
            raise StrategyEdgeError("notional_usd must be positive")
        object.__setattr__(self, "quantity", quantity)
        object.__setattr__(self, "notional_usd", notional)
        bid = _decimal(self.reference_bid, "reference_bid", minimum=Decimal("0.000000001"))
        ask = _decimal(self.reference_ask, "reference_ask", minimum=bid)
        object.__setattr__(self, "reference_bid", bid)
        object.__setattr__(self, "reference_ask", ask)
        limit_price = _optional_decimal(self.limit_price, "limit_price")
        if self.order_type == "limit" and (limit_price is None or limit_price <= _ZERO):
            raise StrategyEdgeError("limit order requires a positive limit_price")
        if self.order_type == "market" and limit_price is not None:
            raise StrategyEdgeError("market order cannot have limit_price")
        object.__setattr__(self, "limit_price", limit_price)
        object.__setattr__(
            self,
            "estimated_gross_notional_usd",
            _decimal(self.estimated_gross_notional_usd, "estimated_gross_notional_usd", minimum=Decimal("0.000000001")),
        )
        if notional is not None and self.estimated_gross_notional_usd != notional:
            raise StrategyEdgeError("estimated notional must equal the intended notional")
        if quantity is not None:
            reference = ask if self.side == "buy" else bid
            if self.estimated_gross_notional_usd != quantity * reference:
                raise StrategyEdgeError("quantity-based estimated notional must use the adverse quote")
        if (
            isinstance(self.maximum_holding_seconds, bool)
            or not isinstance(self.maximum_holding_seconds, int)
            or self.maximum_holding_seconds <= 0
        ):
            raise StrategyEdgeError("maximum_holding_seconds must be positive")
        if self.authority != "COUNTERFACTUAL_ONLY" or self.submission_allowed:
            raise StrategyEdgeError("intended orders cannot carry submission authority")


@dataclass(frozen=True, slots=True)
class DecisionRow:
    decision_id: str
    opportunity_id: str
    evaluation_arm_id: str
    required_baseline_id: str | None
    strategy_id: str
    symbol: str
    session_date: date
    regime: str
    observed_at_utc: datetime
    available_at_utc: datetime
    decided_at_utc: datetime
    information_cutoff_at_utc: datetime
    signal: str | None
    signal_status: ValueStatus | str
    confidence: Decimal | None
    confidence_status: ValueStatus | str
    confidence_semantics: str
    action: DecisionAction | str
    reason_codes: tuple[str, ...]
    no_trade_reason_codes: tuple[str, ...]
    intended_order: IntendedOrderEconomics | None
    execution_assumptions: ExecutionAssumptions
    source_event_ids: tuple[str, ...]
    source_record_sha256s: tuple[str, ...]
    input_snapshot_sha256: str
    parameter_set_sha256: str
    duplicate_of_decision_id: str | None = None
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in ("decision_id", "opportunity_id", "evaluation_arm_id", "strategy_id", "symbol", "regime"):
            _identifier(getattr(self, name), name)
        if not isinstance(self.session_date, date) or isinstance(self.session_date, datetime):
            raise StrategyEdgeError("session_date must be a date")
        if self.required_baseline_id is not None:
            if self.required_baseline_id not in REQUIRED_BASELINE_IDS:
                raise StrategyEdgeError("unknown required_baseline_id")
            if canonical_baseline_arm(self.required_baseline_id) != self.evaluation_arm_id:
                raise StrategyEdgeError("baseline ID and evaluation arm do not match")
        observed = _utc(self.observed_at_utc, "observed_at_utc")
        available = _utc(self.available_at_utc, "available_at_utc")
        decided = _utc(self.decided_at_utc, "decided_at_utc")
        cutoff = _utc(self.information_cutoff_at_utc, "information_cutoff_at_utc")
        if not observed <= available <= decided or cutoff != decided:
            raise StrategyEdgeError("decision timestamps are noncausal")
        for name, value in (("observed_at_utc", observed), ("available_at_utc", available), ("decided_at_utc", decided), ("information_cutoff_at_utc", cutoff)):
            object.__setattr__(self, name, value)
        signal_status = ValueStatus(self.signal_status)
        confidence_status = ValueStatus(self.confidence_status)
        action = DecisionAction(self.action)
        object.__setattr__(self, "signal_status", signal_status)
        object.__setattr__(self, "confidence_status", confidence_status)
        object.__setattr__(self, "action", action)
        _validate_nullable(self.signal, signal_status, "signal")
        if self.signal is not None and self.signal not in {"long_entry", "long_exit"}:
            raise StrategyEdgeError("unsupported signal")
        confidence = _optional_decimal(self.confidence, "confidence")
        _validate_nullable(confidence, confidence_status, "confidence")
        if confidence is not None and not _ZERO <= confidence <= _ONE:
            raise StrategyEdgeError("confidence must be between zero and one")
        object.__setattr__(self, "confidence", confidence)
        expected_semantics = {
            ValueStatus.PRESENT: "calibrated_probability",
            ValueStatus.UNAVAILABLE: "unavailable",
            ValueStatus.NOT_APPLICABLE: "not_applicable",
            ValueStatus.UNSCORED_RULE_BASED: "unscored_rule_based",
        }[confidence_status]
        if self.confidence_semantics != expected_semantics:
            raise StrategyEdgeError("confidence semantics do not match confidence status")
        if self.strategy_id in {
            "ORB_30M_EXPIRY_5M_V1",
            "opening_range_momentum",  # historical rows remain readable
        } and (
            confidence_status is not ValueStatus.UNSCORED_RULE_BASED
            or confidence is not None
            or self.confidence_semantics != "unscored_rule_based"
        ):
            raise StrategyEdgeError("the current rule-based candidate has no calibrated confidence")
        reasons = _reason_codes(self.reason_codes, "reason_codes", required=True)
        no_trade = _reason_codes(self.no_trade_reason_codes, "no_trade_reason_codes")
        if any(code not in reasons for code in no_trade):
            raise StrategyEdgeError("NO_TRADE codes must also appear in reason_codes")
        object.__setattr__(self, "reason_codes", reasons)
        object.__setattr__(self, "no_trade_reason_codes", no_trade)
        if action is DecisionAction.TRADE:
            if self.intended_order is None or signal_status is not ValueStatus.PRESENT or no_trade:
                raise StrategyEdgeError("trade decision is missing its signal/order economics")
        elif self.intended_order is not None or not no_trade:
            raise StrategyEdgeError("NO_TRADE requires reasons and no intended order")
        if self.intended_order is not None and self.intended_order.symbol != self.symbol:
            raise StrategyEdgeError("intended order symbol mismatch")
        if self.duplicate_of_decision_id is not None:
            _identifier(self.duplicate_of_decision_id, "duplicate_of_decision_id")
            if action is not DecisionAction.NO_TRADE or "duplicate_signal" not in no_trade:
                raise StrategyEdgeError("duplicate decisions must be suppressed as NO_TRADE")
        object.__setattr__(self, "source_event_ids", _event_ids(self.source_event_ids))
        object.__setattr__(self, "source_record_sha256s", _hashes(self.source_record_sha256s, "source_record_sha256s"))
        for name in ("input_snapshot_sha256", "parameter_set_sha256"):
            if not _SHA256.fullmatch(getattr(self, name)):
                raise StrategyEdgeError(f"{name} must be lowercase SHA-256")
        if self.schema_version != SCHEMA_VERSION:
            raise StrategyEdgeError("unknown decision schema version")


@dataclass(frozen=True, slots=True)
class OutcomeRow:
    outcome_id: str
    decision_id: str
    opportunity_id: str
    evaluation_arm_id: str
    symbol: str
    regime: str
    decision_at_utc: datetime
    holding_end_at_utc: datetime
    outcome_observed_at_utc: datetime
    outcome_available_at_utc: datetime
    scored_at_utc: datetime
    status: OutcomeStatus | str
    fill_fraction: Decimal | None
    gross_pnl_usd: Decimal | None
    execution_cost_usd: Decimal | None
    net_pnl_usd: Decimal | None
    gross_return_bps: Decimal | None
    net_return_bps: Decimal | None
    execution_scenario_id: str
    source_event_ids: tuple[str, ...]
    source_record_sha256s: tuple[str, ...]
    unavailable_reason_codes: tuple[str, ...] = ()
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in ("outcome_id", "decision_id", "opportunity_id", "evaluation_arm_id", "symbol", "regime", "execution_scenario_id"):
            _identifier(getattr(self, name), name)
        decision = _utc(self.decision_at_utc, "decision_at_utc")
        end = _utc(self.holding_end_at_utc, "holding_end_at_utc")
        observed = _utc(self.outcome_observed_at_utc, "outcome_observed_at_utc")
        available = _utc(self.outcome_available_at_utc, "outcome_available_at_utc")
        scored = _utc(self.scored_at_utc, "scored_at_utc")
        if not decision <= end <= observed <= available <= scored:
            raise StrategyEdgeError("outcome timestamps are noncausal")
        for name, value in (("decision_at_utc", decision), ("holding_end_at_utc", end), ("outcome_observed_at_utc", observed), ("outcome_available_at_utc", available), ("scored_at_utc", scored)):
            object.__setattr__(self, name, value)
        status = OutcomeStatus(self.status)
        object.__setattr__(self, "status", status)
        unavailable = _reason_codes(self.unavailable_reason_codes, "unavailable_reason_codes")
        object.__setattr__(self, "unavailable_reason_codes", unavailable)
        numeric_names = ("fill_fraction", "gross_pnl_usd", "execution_cost_usd", "net_pnl_usd", "gross_return_bps", "net_return_bps")
        numeric = {name: _optional_decimal(getattr(self, name), name) for name in numeric_names}
        if status is OutcomeStatus.UNAVAILABLE:
            if any(value is not None for value in numeric.values()) or not unavailable:
                raise StrategyEdgeError("unavailable outcome requires null economics and a reason")
        else:
            if any(value is None for value in numeric.values()) or unavailable:
                raise StrategyEdgeError("terminal outcome requires complete economics")
            fill = numeric["fill_fraction"]
            assert fill is not None
            if status is OutcomeStatus.FILLED and fill != _ONE:
                raise StrategyEdgeError("filled outcome requires fill_fraction one")
            if status is OutcomeStatus.PARTIAL and not _ZERO < fill < _ONE:
                raise StrategyEdgeError("partial outcome requires a fractional fill")
            if status in {OutcomeStatus.REJECTED, OutcomeStatus.CANCELED, OutcomeStatus.UNFILLED, OutcomeStatus.NO_TRADE}:
                if fill != _ZERO or any(numeric[name] != _ZERO for name in numeric_names[1:]):
                    raise StrategyEdgeError("nonfilled outcome economics must be zero")
            gross = numeric["gross_pnl_usd"]
            cost = numeric["execution_cost_usd"]
            net = numeric["net_pnl_usd"]
            if cost is not None and cost < _ZERO:
                raise StrategyEdgeError("execution cost cannot be negative")
            if gross is not None and cost is not None and net != gross - cost:
                raise StrategyEdgeError("net P&L must equal gross P&L minus costs")
            if numeric["net_return_bps"] is not None and numeric["net_return_bps"] <= -_TEN_THOUSAND:
                raise StrategyEdgeError("net return must be greater than -100%")
        for name, value in numeric.items():
            object.__setattr__(self, name, value)
        object.__setattr__(self, "source_event_ids", _event_ids(self.source_event_ids))
        object.__setattr__(self, "source_record_sha256s", _hashes(self.source_record_sha256s, "source_record_sha256s"))
        if self.schema_version != SCHEMA_VERSION:
            raise StrategyEdgeError("unknown outcome schema version")


@dataclass(frozen=True, slots=True)
class SensitivityPoint:
    label: str
    net_expectancy_usd: Decimal
    evidence_sha256: str

    def __post_init__(self) -> None:
        _identifier(self.label, "sensitivity label")
        object.__setattr__(self, "net_expectancy_usd", _decimal(self.net_expectancy_usd, "net_expectancy_usd"))
        if not _SHA256.fullmatch(self.evidence_sha256):
            raise StrategyEdgeError("sensitivity evidence must be SHA-256")


@dataclass(frozen=True, slots=True)
class RegimeMetrics:
    regime: str
    independent_opportunities: int
    trade_count: int
    no_trade_count: int
    net_expectancy_usd: Decimal | None
    win_rate: Decimal | None
    profit_factor: Decimal | None


@dataclass(frozen=True, slots=True)
class ReturnConcentration:
    largest_positive_session_fraction: Decimal | None
    top_five_positive_sessions_fraction: Decimal | None
    largest_symbol_positive_fraction: Decimal | None
    largest_regime_positive_fraction: Decimal | None
    net_after_best_session_usd: Decimal | None
    net_after_best_five_sessions_usd: Decimal | None


@dataclass(frozen=True, slots=True)
class EvaluationSummary:
    evaluation_arm_id: str
    execution_scenario_id: str
    decision_count: int
    evaluation_row_count: int
    duplicate_suppression_count: int
    independent_opportunities: int
    unique_sessions: int
    trade_count: int
    no_trade_count: int
    filled_count: int
    partial_count: int
    rejected_count: int
    canceled_count: int
    unfilled_count: int
    unscored_count: int
    gross_expectancy_usd: Decimal | None
    net_expectancy_usd: Decimal | None
    closed_trade_net_expectancy_usd: Decimal | None
    maximum_drawdown_fraction: Decimal | None
    win_rate: Decimal | None
    profit_factor: Decimal | None
    false_positive_rate: Decimal | None
    concentration: ReturnConcentration
    regime_slices: tuple[RegimeMetrics, ...]
    latency_sensitivity: tuple[SensitivityPoint, ...]
    parameter_sensitivity: tuple[SensitivityPoint, ...]
    unavailable_metrics: tuple[tuple[str, str], ...]
    active_order_authority: str = "NO_TRADE"
    live_money_execution: str = "FORBIDDEN"

    def __post_init__(self) -> None:
        _identifier(self.evaluation_arm_id, "evaluation_arm_id")
        _identifier(self.execution_scenario_id, "execution_scenario_id")
        count_names = (
            "decision_count",
            "evaluation_row_count",
            "duplicate_suppression_count",
            "independent_opportunities",
            "unique_sessions",
            "trade_count",
            "no_trade_count",
            "filled_count",
            "partial_count",
            "rejected_count",
            "canceled_count",
            "unfilled_count",
            "unscored_count",
        )
        if any(
            isinstance(getattr(self, name), bool)
            or not isinstance(getattr(self, name), int)
            or getattr(self, name) < 0
            for name in count_names
        ):
            raise StrategyEdgeError("evaluation counts must be nonnegative integers")
        if self.decision_count != self.independent_opportunities:
            raise StrategyEdgeError("one selected decision is required per independent opportunity")
        if self.trade_count + self.no_trade_count != self.decision_count:
            raise StrategyEdgeError("trade and NO_TRADE counts must cover selected decisions")
        if self.evaluation_row_count < self.decision_count + self.duplicate_suppression_count:
            raise StrategyEdgeError("evaluation row counts are inconsistent")
        if self.unique_sessions > self.independent_opportunities:
            raise StrategyEdgeError("unique sessions exceed opportunities")
        terminal_trades = self.filled_count + self.partial_count + self.rejected_count + self.canceled_count + self.unfilled_count
        if terminal_trades > self.trade_count or self.unscored_count > self.decision_count:
            raise StrategyEdgeError("terminal outcome counts are inconsistent")
        for name in (
            "gross_expectancy_usd",
            "net_expectancy_usd",
            "closed_trade_net_expectancy_usd",
            "maximum_drawdown_fraction",
            "win_rate",
            "profit_factor",
            "false_positive_rate",
        ):
            value = getattr(self, name)
            if value is not None:
                normalized = _decimal(value, name)
                object.__setattr__(self, name, normalized)
        for name in ("maximum_drawdown_fraction", "win_rate", "false_positive_rate"):
            value = getattr(self, name)
            if value is not None and not _ZERO <= value <= _ONE:
                raise StrategyEdgeError(f"{name} must be between zero and one")
        if self.profit_factor is not None and self.profit_factor < _ZERO:
            raise StrategyEdgeError("profit_factor cannot be negative")
        if self.active_order_authority != "NO_TRADE" or self.live_money_execution != "FORBIDDEN":
            raise StrategyEdgeError("evaluation summary cannot carry order authority")

    def to_dict(self) -> dict[str, object]:
        return _jsonable(self)


def _sensitivity(
    points: Sequence[SensitivityPoint],
    unavailable_reason: str | None,
    name: str,
) -> tuple[tuple[SensitivityPoint, ...], tuple[str, str] | None]:
    normalized = tuple(sorted(points, key=lambda point: point.label))
    if len({point.label for point in normalized}) != len(normalized):
        raise StrategyEdgeError(f"{name} contains duplicate labels")
    if normalized and unavailable_reason is not None:
        raise StrategyEdgeError(f"{name} cannot have data and an unavailable reason")
    if not normalized:
        if unavailable_reason is None or not _REASON.fullmatch(unavailable_reason):
            raise StrategyEdgeError(f"{name} requires data or an unavailable reason")
        return normalized, (name, unavailable_reason)
    return normalized, None


def _profit_factor(values: Sequence[Decimal]) -> Decimal | None:
    profits = sum((value for value in values if value > _ZERO), _ZERO)
    losses = -sum((value for value in values if value < _ZERO), _ZERO)
    if losses == _ZERO:
        return None
    return profits / losses


def _maximum_drawdown(returns_bps: Sequence[Decimal]) -> Decimal:
    equity = _ONE
    peak = _ONE
    maximum = _ZERO
    for value in returns_bps:
        equity *= _ONE + value / _TEN_THOUSAND
        peak = max(peak, equity)
        maximum = max(maximum, (peak - equity) / peak)
    return maximum


def _concentration(rows: Sequence[tuple[DecisionRow, OutcomeRow]]) -> ReturnConcentration:
    def grouped(attribute: str) -> dict[object, Decimal]:
        result: dict[object, Decimal] = {}
        for decision, outcome in rows:
            key = getattr(decision, attribute)
            result[key] = result.get(key, _ZERO) + (outcome.net_pnl_usd or _ZERO)
        return result

    sessions = grouped("session_date")
    symbols = grouped("symbol")
    regimes = grouped("regime")
    positive_sessions = sorted((value for value in sessions.values() if value > _ZERO), reverse=True)
    total_positive = sum(positive_sessions, _ZERO)
    if total_positive == _ZERO:
        return ReturnConcentration(None, None, None, None, None, None)
    total_net = sum((outcome.net_pnl_usd or _ZERO for _, outcome in rows), _ZERO)
    positive_symbols = [value for value in symbols.values() if value > _ZERO]
    positive_regimes = [value for value in regimes.values() if value > _ZERO]
    return ReturnConcentration(
        positive_sessions[0] / total_positive,
        sum(positive_sessions[:5], _ZERO) / total_positive,
        None if not positive_symbols else max(positive_symbols) / sum(positive_symbols, _ZERO),
        None if not positive_regimes else max(positive_regimes) / sum(positive_regimes, _ZERO),
        total_net - positive_sessions[0],
        total_net - sum(positive_sessions[:5], _ZERO),
    )


def evaluate_strategy_edge(
    decisions: Sequence[DecisionRow],
    outcomes: Sequence[OutcomeRow],
    *,
    latency_sensitivity: Sequence[SensitivityPoint] = (),
    latency_unavailable_reason: str | None = None,
    parameter_sensitivity: Sequence[SensitivityPoint] = (),
    parameter_unavailable_reason: str | None = None,
) -> EvaluationSummary:
    """Derive deterministic all-opportunity metrics from immutable rows."""

    if not decisions:
        raise StrategyEdgeError("at least one decision is required")
    by_decision: dict[str, DecisionRow] = {}
    for decision in decisions:
        if decision.decision_id in by_decision:
            raise StrategyEdgeError("duplicate decision_id")
        by_decision[decision.decision_id] = decision
    arms = {decision.evaluation_arm_id for decision in decisions}
    scenarios = {decision.execution_assumptions.scenario_id for decision in decisions}
    strategy_ids = {decision.strategy_id for decision in decisions}
    parameter_sets = {decision.parameter_set_sha256 for decision in decisions}
    complete_assumptions = {decision.execution_assumptions for decision in decisions}
    if (
        len(arms) != 1
        or len(scenarios) != 1
        or len(strategy_ids) != 1
        or len(parameter_sets) != 1
        or len(complete_assumptions) != 1
    ):
        raise StrategyEdgeError("one arm, strategy, parameter set, and complete cost policy are required")
    outcome_map: dict[str, OutcomeRow] = {}
    for outcome in outcomes:
        if outcome.decision_id in outcome_map:
            raise StrategyEdgeError("duplicate outcome for decision")
        decision = by_decision.get(outcome.decision_id)
        if decision is None:
            raise StrategyEdgeError("outcome references an unknown decision")
        if (
            outcome.opportunity_id != decision.opportunity_id
            or outcome.evaluation_arm_id != decision.evaluation_arm_id
            or outcome.symbol != decision.symbol
            or outcome.regime != decision.regime
            or outcome.decision_at_utc != decision.decided_at_utc
            or outcome.execution_scenario_id != decision.execution_assumptions.scenario_id
        ):
            raise StrategyEdgeError("outcome identity does not match decision")
        if decision.action is DecisionAction.NO_TRADE and outcome.status is not OutcomeStatus.NO_TRADE:
            raise StrategyEdgeError("NO_TRADE decision requires NO_TRADE outcome")
        if decision.action is DecisionAction.TRADE and outcome.status is OutcomeStatus.NO_TRADE:
            raise StrategyEdgeError("trade decision cannot have NO_TRADE outcome")
        if outcome.status in {OutcomeStatus.FILLED, OutcomeStatus.PARTIAL}:
            intended = decision.intended_order
            assert intended is not None and outcome.fill_fraction is not None
            # Primary opportunity return is always normalized by the fixed
            # intended/reference notional.  A partial fill reduces P&L; it must
            # not shrink the denominator and overstate return or drawdown.
            reference_notional = intended.estimated_gross_notional_usd
            assert outcome.gross_pnl_usd is not None and outcome.net_pnl_usd is not None
            assert outcome.gross_return_bps is not None and outcome.net_return_bps is not None
            if outcome.gross_return_bps != outcome.gross_pnl_usd / reference_notional * _TEN_THOUSAND:
                raise StrategyEdgeError("gross return bps do not reconcile to intended notional")
            if outcome.net_return_bps != outcome.net_pnl_usd / reference_notional * _TEN_THOUSAND:
                raise StrategyEdgeError("net return bps do not reconcile to intended notional")
        outcome_map[outcome.decision_id] = outcome

    # Duplicate-suppression rows remain counted as decisions, while each stable
    # opportunity contributes at most one economic result.
    by_opportunity: dict[str, list[DecisionRow]] = {}
    for decision in decisions:
        by_opportunity.setdefault(decision.opportunity_id, []).append(decision)
    selected: list[DecisionRow] = []
    for opportunity_rows in by_opportunity.values():
        identity = {
            (
                row.evaluation_arm_id,
                row.strategy_id,
                row.symbol,
                row.session_date,
                row.parameter_set_sha256,
                row.execution_assumptions,
            )
            for row in opportunity_rows
        }
        if len(identity) != 1:
            raise StrategyEdgeError("opportunity rows disagree on stable identity or policy")
        trades = [row for row in opportunity_rows if row.action is DecisionAction.TRADE]
        if len(trades) > 1:
            raise StrategyEdgeError("an opportunity has multiple trade decisions")
        selected.append(trades[0] if trades else max(opportunity_rows, key=lambda row: (row.decided_at_utc, row.decision_id)))
    selected.sort(key=lambda row: (row.decided_at_utc, row.decision_id))

    latency_points, latency_missing = _sensitivity(latency_sensitivity, latency_unavailable_reason, "latency_sensitivity")
    parameter_points, parameter_missing = _sensitivity(parameter_sensitivity, parameter_unavailable_reason, "parameter_sensitivity")
    unavailable: list[tuple[str, str]] = [value for value in (latency_missing, parameter_missing) if value is not None]
    complete_rows: list[tuple[DecisionRow, OutcomeRow]] = []
    unscored = 0
    for decision in selected:
        outcome = outcome_map.get(decision.decision_id)
        if outcome is None or outcome.status is OutcomeStatus.UNAVAILABLE:
            unscored += 1
        else:
            complete_rows.append((decision, outcome))

    status_counts = {status: 0 for status in OutcomeStatus}
    for decision in selected:
        outcome = outcome_map.get(decision.decision_id)
        if outcome is not None:
            status_counts[outcome.status] += 1
    trade_count = sum(decision.action is DecisionAction.TRADE for decision in selected)
    no_trade_count = len(selected) - trade_count
    complete = unscored == 0
    gross_expectancy: Decimal | None = None
    net_expectancy: Decimal | None = None
    closed_expectancy: Decimal | None = None
    maximum_drawdown: Decimal | None = None
    win_rate: Decimal | None = None
    profit_factor: Decimal | None = None
    false_positive_rate: Decimal | None = None
    concentration = ReturnConcentration(None, None, None, None, None, None)
    if not complete:
        unavailable.extend(
            (name, "unscored_opportunities")
            for name in (
                "gross_expectancy_usd",
                "net_expectancy_usd",
                "closed_trade_net_expectancy_usd",
                "maximum_drawdown_fraction",
                "win_rate",
                "profit_factor",
                "false_positive_rate",
                "return_concentration",
            )
        )
    else:
        count = Decimal(len(selected))
        gross_values = [outcome.gross_pnl_usd or _ZERO for _, outcome in complete_rows]
        net_values = [outcome.net_pnl_usd or _ZERO for _, outcome in complete_rows]
        gross_expectancy = sum(gross_values, _ZERO) / count
        net_expectancy = sum(net_values, _ZERO) / count
        filled_trade_rows = [
            (decision, outcome)
            for decision, outcome in complete_rows
            if decision.action is DecisionAction.TRADE
            and outcome.status in {OutcomeStatus.FILLED, OutcomeStatus.PARTIAL}
        ]
        filled_trade_values = [outcome.net_pnl_usd or _ZERO for _, outcome in filled_trade_rows]
        if filled_trade_rows:
            closed_expectancy = sum(filled_trade_values, _ZERO) / Decimal(len(filled_trade_rows))
            win_rate = Decimal(sum(value > _ZERO for value in filled_trade_values)) / Decimal(len(filled_trade_values))
            profit_factor = _profit_factor(filled_trade_values)
            if profit_factor is None:
                unavailable.append(("profit_factor", "no_negative_net_outcomes"))
        else:
            unavailable.extend(
                (
                    ("closed_trade_net_expectancy_usd", "no_filled_or_partial_trades"),
                    ("win_rate", "no_filled_or_partial_trades"),
                    ("profit_factor", "no_filled_or_partial_trades"),
                )
            )
        returns_by_session: dict[date, Decimal] = {}
        for decision, outcome in complete_rows:
            returns_by_session[decision.session_date] = (
                returns_by_session.get(decision.session_date, _ZERO)
                + (outcome.net_return_bps or _ZERO)
            )
        maximum_drawdown = _maximum_drawdown(
            [returns_by_session[session] for session in sorted(returns_by_session)]
        )
        scorable_signals = [
            outcome
            for decision, outcome in complete_rows
            if decision.action is DecisionAction.TRADE and outcome.status in {OutcomeStatus.FILLED, OutcomeStatus.PARTIAL}
        ]
        if scorable_signals:
            false_positive_rate = Decimal(sum((outcome.net_return_bps or _ZERO) <= _ZERO for outcome in scorable_signals)) / Decimal(len(scorable_signals))
        else:
            unavailable.append(("false_positive_rate", "no_scorable_filled_signals"))
        concentration = _concentration(complete_rows)
        if concentration.largest_positive_session_fraction is None:
            unavailable.append(("return_concentration", "no_positive_net_sessions"))

    regime_slices: list[RegimeMetrics] = []
    for regime in sorted({decision.regime for decision in selected}):
        members = [decision for decision in selected if decision.regime == regime]
        member_outcomes = [outcome_map.get(decision.decision_id) for decision in members]
        member_complete = all(outcome is not None and outcome.status is not OutcomeStatus.UNAVAILABLE for outcome in member_outcomes)
        values = [(outcome.net_pnl_usd or _ZERO) for outcome in member_outcomes if outcome is not None and outcome.status is not OutcomeStatus.UNAVAILABLE]
        filled_trades = [
            (decision, outcome_map.get(decision.decision_id))
            for decision in members
            if decision.action is DecisionAction.TRADE
            and outcome_map.get(decision.decision_id) is not None
            and outcome_map[decision.decision_id].status in {OutcomeStatus.FILLED, OutcomeStatus.PARTIAL}
        ]
        trade_values = [outcome.net_pnl_usd or _ZERO for _, outcome in filled_trades if outcome is not None]
        regime_slices.append(
            RegimeMetrics(
                regime,
                len(members),
                sum(decision.action is DecisionAction.TRADE for decision in members),
                sum(decision.action is DecisionAction.NO_TRADE for decision in members),
                None if not member_complete else sum(values, _ZERO) / Decimal(len(members)),
                None if not member_complete or not trade_values else Decimal(sum(value > _ZERO for value in trade_values)) / Decimal(len(trade_values)),
                None if not member_complete or not trade_values else _profit_factor(trade_values),
            )
        )

    return EvaluationSummary(
        evaluation_arm_id=next(iter(arms)),
        execution_scenario_id=next(iter(scenarios)),
        decision_count=len(selected),
        evaluation_row_count=len(decisions),
        duplicate_suppression_count=sum(decision.duplicate_of_decision_id is not None for decision in decisions),
        independent_opportunities=len(selected),
        unique_sessions=len({decision.session_date for decision in selected}),
        trade_count=trade_count,
        no_trade_count=no_trade_count,
        filled_count=status_counts[OutcomeStatus.FILLED],
        partial_count=status_counts[OutcomeStatus.PARTIAL],
        rejected_count=status_counts[OutcomeStatus.REJECTED],
        canceled_count=status_counts[OutcomeStatus.CANCELED],
        unfilled_count=status_counts[OutcomeStatus.UNFILLED],
        unscored_count=unscored,
        gross_expectancy_usd=gross_expectancy,
        net_expectancy_usd=net_expectancy,
        closed_trade_net_expectancy_usd=closed_expectancy,
        maximum_drawdown_fraction=maximum_drawdown,
        win_rate=win_rate,
        profit_factor=profit_factor,
        false_positive_rate=false_positive_rate,
        concentration=concentration,
        regime_slices=tuple(regime_slices),
        latency_sensitivity=latency_points,
        parameter_sensitivity=parameter_points,
        unavailable_metrics=tuple(sorted(set(unavailable))),
    )


def _jsonable(value: object) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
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


def canonical_row_sha256(row: DecisionRow | OutcomeRow | EvaluationSummary) -> str:
    payload = json.dumps(_jsonable(row), sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def protocol_document_sha256(document: Mapping[str, object]) -> str:
    """Hash canonical JSON excluding the top-level integrity envelope."""

    unsigned = {key: value for key, value in document.items() if key != "integrity"}
    payload = json.dumps(unsigned, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def validate_protocol_document(document: Mapping[str, object]) -> None:
    if document.get("schema_version") != SCHEMA_VERSION or document.get("protocol_id") != PROTOCOL_ID:
        raise StrategyEdgeError("unknown strategy-edge protocol")
    registered_at = document.get("registered_at_utc")
    if not isinstance(registered_at, str):
        raise StrategyEdgeError("registration timestamp is missing")
    try:
        parsed_registration = datetime.fromisoformat(registered_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise StrategyEdgeError("registration timestamp is invalid") from exc
    _utc(parsed_registration, "registered_at_utc")
    expected_policy = {
        "status": "PRE_REGISTERED_EXPERIMENT",
        "specification_status": "FROZEN_V1",
        "research_status": "PRE_REGISTERED_EXPERIMENT",
        "strategy_id": "ORB_30M_EXPIRY_5M_V1",
        "edge_status": "NO_EDGE_CLAIM",
        "strategy_edge_claim": "NONE",
        "registration_origin": "HUMAN_PRE_REGISTERED",
        "preregistration_effective": True,
        "deterministic_execution_policy": "ORB_30M_EXPIRY_5M_V1",
        "adaptive_model_authority": "SHADOW_ONLY",
        "fixed_machine_gate_progression": True,
        "one_time_credential_bootstrap_enablement_required": True,
        "canary_scheduler_status": "NOT_ACTIVE_NOT_EVIDENCED",
        "live_money_execution": "FORBIDDEN",
    }
    if any(document.get(key) != value for key, value in expected_policy.items()):
        raise StrategyEdgeError("registered strategy policy boundary changed")
    if document.get("human_frozen_at_utc") != registered_at:
        raise StrategyEdgeError("human preregistration timestamp must match registration")
    if document.get("unresolved_strategy_choices") != []:
        raise StrategyEdgeError("effective preregistration cannot contain unresolved choices")
    expected_resolved = [
        {
            "field": "opening_range_duration",
            "value": "30_minutes",
            "reference": "official_regular_session_open",
            "bar_membership": "interval_start_gte_open_and_lt_open_plus_30m",
        },
        {"field": "bar_interval", "value": "1_minute_fully_closed"},
        {
            "field": "signal_to_decision_expiry",
            "value": "5_minutes",
            "valid_interval": "[signal_created_at,signal_expires_at)",
        },
        {
            "field": "candidate_count",
            "value": "maximum_one_per_symbol_session",
            "replacement": "FORBIDDEN",
        },
    ]
    if document.get("resolved_strategy_choices") != expected_resolved:
        raise StrategyEdgeError("resolved strategy choices changed")
    freeze = document.get("strategy_specification_freeze")
    if not isinstance(freeze, Mapping):
        raise StrategyEdgeError("strategy specification freeze binding is missing")
    freeze_hash = freeze.get("specification_sha256")
    if (
        freeze.get("manifest_path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or not isinstance(freeze_hash, str)
        or not _SHA256.fullmatch(freeze_hash)
        or freeze.get("registration_origin") != "HUMAN_PRE_REGISTERED"
        or freeze.get("registered_at_utc") != registered_at
    ):
        raise StrategyEdgeError("strategy specification freeze binding is invalid")
    draft_generated = document.get("draft_generated_at_utc")
    if not isinstance(draft_generated, str):
        raise StrategyEdgeError("draft generation timestamp is missing")
    try:
        parsed_draft = datetime.fromisoformat(draft_generated.replace("Z", "+00:00"))
    except ValueError as exc:
        raise StrategyEdgeError("draft generation timestamp is invalid") from exc
    _utc(parsed_draft, "draft_generated_at_utc")
    if tuple(document.get("required_baseline_ids", ())) != REQUIRED_BASELINE_IDS:
        raise StrategyEdgeError("required baseline IDs changed")
    if tuple(document.get("canonical_baseline_arm_ids", ())) != CANONICAL_BASELINE_ARM_IDS:
        raise StrategyEdgeError("canonical baseline arm IDs changed")
    if document.get("baseline_aliases") != dict(BASELINE_ARM_ALIASES):
        raise StrategyEdgeError("baseline alias mapping changed")
    safety = document.get("safety")
    if (
        not isinstance(safety, Mapping)
        or safety.get("broker_access") is not False
        or safety.get("live_money_execution") != "FORBIDDEN"
        or safety.get("automatic_live_money") is not False
        or safety.get("automatic_gate_status_progression") is not True
    ):
        raise StrategyEdgeError("protocol safety boundary changed")
    for key in ("baselines", "cost_scenarios", "chronological_splits", "advancement_criteria"):
        if not document.get(key):
            raise StrategyEdgeError(f"protocol is missing {key}")
    authoritative = document.get("authoritative_documents")
    if not isinstance(authoritative, list) or len(authoritative) != 3:
        raise StrategyEdgeError("protocol must pin the three authoritative research documents")
    expected_paths = {
        "docs/STRATEGY_SPECIFICATION.md",
        "docs/ADVANCEMENT_CRITERIA.md",
        "docs/LEAKAGE_TIMESTAMP_AUDIT.md",
    }
    observed_paths: set[str] = set()
    for row in authoritative:
        if not isinstance(row, Mapping):
            raise StrategyEdgeError("authoritative document row is invalid")
        path = row.get("path")
        digest = row.get("sha256")
        length = row.get("length_bytes")
        if (
            not isinstance(path, str)
            or not isinstance(digest, str)
            or not _SHA256.fullmatch(digest)
            or isinstance(length, bool)
            or not isinstance(length, int)
            or length <= 0
        ):
            raise StrategyEdgeError("authoritative document identity is invalid")
        observed_paths.add(path)
    if observed_paths != expected_paths:
        raise StrategyEdgeError("authoritative research document set changed")
    criteria_authority = document.get("advancement_criteria_authority")
    if not isinstance(criteria_authority, Mapping):
        raise StrategyEdgeError("advancement criteria authority contract is missing")
    if (
        criteria_authority.get("json_advancement_criteria_status")
        != "NON_AUTHORITATIVE_SUMMARY_ONLY"
        or criteria_authority.get("authoritative_path")
        != "docs/ADVANCEMENT_CRITERIA.md"
        or criteria_authority.get("evaluation_rule")
        != "EVALUATORS_MUST_VERIFY_HASH_AND_CONSUME_FULL_AUTHORITATIVE_DOCUMENT"
        or criteria_authority.get("summary_may_produce_a_pass") is not False
        or criteria_authority.get("missing_or_mismatched_authoritative_document_result")
        != "FAIL_TO_ADVANCE"
    ):
        raise StrategyEdgeError("advancement criteria summary is not safely subordinate")
    criteria_rows = [
        row
        for row in authoritative
        if isinstance(row, Mapping) and row.get("path") == "docs/ADVANCEMENT_CRITERIA.md"
    ]
    if (
        len(criteria_rows) != 1
        or criteria_authority.get("authoritative_sha256") != criteria_rows[0].get("sha256")
    ):
        raise StrategyEdgeError("advancement criteria authority hash mismatch")
    integrity = document.get("integrity")
    if not isinstance(integrity, Mapping) or integrity.get("algorithm") != "sha256" or integrity.get("scope") != "canonical_json_excluding_top_level_integrity":
        raise StrategyEdgeError("protocol integrity envelope is invalid")
    expected = integrity.get("sha256")
    if not isinstance(expected, str) or not _SHA256.fullmatch(expected) or expected != protocol_document_sha256(document):
        raise StrategyEdgeError("protocol document hash mismatch")


__all__ = [
    "BASELINE_ARM_ALIASES",
    "CANONICAL_BASELINE_ARM_IDS",
    "DecisionAction",
    "DecisionRow",
    "EvaluationSummary",
    "ExecutionAssumptions",
    "IntendedOrderEconomics",
    "OutcomeRow",
    "OutcomeStatus",
    "PROTOCOL_ID",
    "REQUIRED_BASELINE_IDS",
    "SCHEMA_VERSION",
    "SensitivityPoint",
    "StrategyEdgeError",
    "ValueStatus",
    "canonical_baseline_arm",
    "canonical_row_sha256",
    "evaluate_strategy_edge",
    "protocol_document_sha256",
    "validate_protocol_document",
]
