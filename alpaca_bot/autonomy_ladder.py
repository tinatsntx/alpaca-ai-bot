"""Pure, deterministic evaluator for the frozen Autonomy Ladder V1.

This module is deliberately a policy calculator only.  It imports no broker,
network, executor, endpoint, environment, credential, database, filesystem, or
runtime module.  A successful evaluation is evidence that one adjacent policy
stage is eligible; it is never authority to activate a process or submit an
order.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import re
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Context, Decimal, ROUND_HALF_EVEN
from enum import Enum
from types import MappingProxyType
from typing import Mapping


UTC = timezone.utc
POLICY_ID = "AUTONOMY_LADDER_V1"
POLICY_SCHEMA_VERSION = "autonomy-ladder-policy-v1"
APPROVAL_ORIGIN = "HUMAN_OWNER_PREAUTHORIZED_AUTOMATION"
STRATEGY_ID = "ORB_30M_EXPIRY_5M_V1"
FIXED_EXECUTION_UNIVERSE = ("DIA", "IWM", "QQQ", "SPY")
EXECUTION_DIRECTION = "LONG_ONLY"
PINNED_STRATEGY_MANIFEST_SHA256 = (
    "0b88ceb355b187ac6d547e33a5627a349eef5510145bd5f6097014caae5f12e7"
)
PINNED_STRATEGY_SPECIFICATION_SHA256 = (
    "385f7ce2ef582da3496b69014cd0e2c193170921cf64bf3ba8befac3ab9eebac"
)
PINNED_V8_RISK_MANIFEST_SHA256 = (
    "f9366c98bf099f125609f908aa2006eca0d330f1f32201f8ef64a33edf2069ca"
)
PINNED_V8_RISK_POLICY_SHA256 = (
    "6c190fa370aa0ea135d966477691ac2e9c5a6550344309d8f838a8ff1fcd6ddb"
)
PINNED_UNIVERSE_BINDING_SHA256 = (
    "3af1b327c958cb806daf57cfe7536003871e98e2338768478c75e7aee22c9f05"
)
PINNED_COST_POLICY_ID = "research_conservative_equity_v1"
PINNED_COST_BINDING_SHA256 = (
    "a10c7fbda4596d1ae30ed7eeaa67b1cade95ecfd080206455f72dceea997a16b"
)
PINNED_FEED_POLICY_ID = "STRATEGY_V1_DATA_FEED_ASSUMPTIONS"
PINNED_FEED_BINDING_SHA256 = (
    "72f31b0a033efb3549ac4dd55ae80735fbd2517411596b2cc15fd7183d027e99"
)
TRUSTED_EVIDENCE_AUTHORITY_ID = "AUTONOMY_LADDER_EVIDENCE_AUTHORITY_V1"
RISK_DENOMINATOR = "ACCOUNT_EQUITY_NOT_BUYING_POWER"
SIZING_METHOD = "FIXED_FRACTIONAL_STOP_RISK"
RISK_CAPITAL_CEILING_SEMANTICS = (
    "OPTIONAL_ONE_TIME_CEILING_MAY_ONLY_REDUCE_RISK_EQUITY"
)
DAILY_LOSS_DENOMINATOR = "OFFICIAL_SESSION_START_EFFECTIVE_EQUITY"
CLUSTER_ID = "US_EQUITY_INDEX"
ROLLING_PROFIT_FACTOR_PRECISION = 34
ROLLING_PROFIT_FACTOR_ROUNDING = "ROUND_HALF_EVEN"
ROLLING_PROFIT_FACTOR_EMIN = -6143
ROLLING_PROFIT_FACTOR_EMAX = 6144
ROLLING_PROFIT_FACTOR_CLAMP = 1
ROLLING_PROFIT_FACTOR_TRAPS = "NONE"
CURRENT_RUNTIME_ACTIVATION = "STRUCTURALLY_IMPOSSIBLE"
BROKER_WRITES = "FORBIDDEN"
ORDER_SUBMISSION = "FORBIDDEN"
LIVE_ROUTE = "ABSENT_AND_FORBIDDEN"
ZERO_SHA256 = "0" * 64

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_SESSION_ID_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ZERO = Decimal("0")
_ONE = Decimal("1")


class AutonomyLadderError(ValueError):
    """The caller supplied malformed policy evidence."""


class AutonomyStage(str, Enum):
    NO_TRADE = "NO_TRADE"
    LIVE_SHADOW = "LIVE_SHADOW"
    PAPER_CANARY = "PAPER_CANARY"
    PAPER_STANDARD = "PAPER_STANDARD"
    LIVE_CANARY_ELIGIBLE = "LIVE_CANARY_ELIGIBLE"
    LIVE_MICRO = "LIVE_MICRO"
    LIVE_CANARY = "LIVE_CANARY"
    LIVE_BOUNDED = "LIVE_BOUNDED"
    LIVE_AUTONOMOUS_CEILING = "LIVE_AUTONOMOUS_CEILING"


STAGE_ORDER = (
    AutonomyStage.NO_TRADE,
    AutonomyStage.LIVE_SHADOW,
    AutonomyStage.PAPER_CANARY,
    AutonomyStage.PAPER_STANDARD,
    AutonomyStage.LIVE_CANARY_ELIGIBLE,
    AutonomyStage.LIVE_MICRO,
    AutonomyStage.LIVE_CANARY,
    AutonomyStage.LIVE_BOUNDED,
    AutonomyStage.LIVE_AUTONOMOUS_CEILING,
)

ADJACENT_PROMOTION: Mapping[AutonomyStage, AutonomyStage] = MappingProxyType(
    dict(zip(STAGE_ORDER[:-1], STAGE_ORDER[1:], strict=True))
)
ADJACENT_DEMOTION: Mapping[AutonomyStage, AutonomyStage] = MappingProxyType(
    dict(zip(STAGE_ORDER[1:], STAGE_ORDER[:-1], strict=True))
)
AUTHORITY_STAGES = (
    AutonomyStage.PAPER_CANARY,
    AutonomyStage.PAPER_STANDARD,
    AutonomyStage.LIVE_MICRO,
    AutonomyStage.LIVE_CANARY,
    AutonomyStage.LIVE_BOUNDED,
    AutonomyStage.LIVE_AUTONOMOUS_CEILING,
)


class Decision(str, Enum):
    PROMOTED = "PROMOTED"
    HELD = "HELD"
    DEMOTED = "DEMOTED"
    REJECTED = "REJECTED"


class RuntimePosture(str, Enum):
    NO_TRADE = "NO_TRADE"
    EXIT_ONLY_RECOVERY = "EXIT_ONLY_RECOVERY"


class ContinuityMode(str, Enum):
    TRUSTED_GENESIS = "TRUSTED_GENESIS"
    VERIFIED_PRIOR_RECEIPT = "VERIFIED_PRIOR_RECEIPT"


class ExitRecommendation(str, Enum):
    NONE = "NONE"
    EXIT_PROVEN_OWNED_EXPOSURE_ONLY = "EXIT_PROVEN_OWNED_EXPOSURE_ONLY"


@dataclass(frozen=True, slots=True)
class RiskCeiling:
    """Hard equity-fraction ceiling; never a target or runtime authorization."""

    stage: AutonomyStage
    risk_per_trade_pct: Decimal
    max_position_notional_pct: Decimal
    gross_exposure_pct: Decimal
    max_total_open_risk_pct: Decimal
    max_open_positions: int
    max_round_trips_per_session: int | None
    max_order_notional_usd: Decimal | None
    max_order_notional_equity_pct: Decimal | None
    max_order_notional_semantics: str
    buying_power_reserve_factor: Decimal
    cluster_id: str
    max_cluster_notional_pct: Decimal
    max_cluster_open_risk_pct: Decimal
    soft_daily_loss_pct: Decimal | None
    hard_daily_loss_pct: Decimal | None
    risk_denominator: str
    sizing_method: str
    risk_capital_ceiling: Decimal | None
    risk_capital_ceiling_semantics: str
    leverage_cap: Decimal
    long_only: bool
    regular_market_hours_only: bool
    overnight_allowed: bool
    leverage_allowed: bool
    shorting_allowed: bool
    authority_class: str

    def __post_init__(self) -> None:
        for name in (
            "risk_per_trade_pct",
            "max_position_notional_pct",
            "gross_exposure_pct",
            "max_total_open_risk_pct",
            "max_cluster_notional_pct",
            "max_cluster_open_risk_pct",
        ):
            value = getattr(self, name)
            if (
                not isinstance(value, Decimal)
                or not value.is_finite()
                or value < _ZERO
            ):
                raise AutonomyLadderError(
                    f"{name} must be a finite nonnegative Decimal"
                )
        for name in (
            "max_order_notional_usd",
            "max_order_notional_equity_pct",
            "soft_daily_loss_pct",
            "hard_daily_loss_pct",
            "risk_capital_ceiling",
        ):
            value = getattr(self, name)
            if (
                value is not None
                and (
                    not isinstance(value, Decimal)
                    or not value.is_finite()
                    or value <= _ZERO
                )
            ):
                raise AutonomyLadderError(
                    f"{name} must be a finite positive Decimal"
                )
        if self.buying_power_reserve_factor != Decimal("0.90"):
            raise AutonomyLadderError(
                "buying_power_reserve_factor must remain exactly 0.90"
            )
        if self.cluster_id != CLUSTER_ID:
            raise AutonomyLadderError("cluster_id differs from frozen V8")
        if self.risk_denominator != RISK_DENOMINATOR:
            raise AutonomyLadderError("risk denominator differs from frozen V8")
        if self.sizing_method != SIZING_METHOD:
            raise AutonomyLadderError("sizing method differs from frozen V8")
        if self.risk_capital_ceiling_semantics != RISK_CAPITAL_CEILING_SEMANTICS:
            raise AutonomyLadderError(
                "risk capital ceiling semantics differ from frozen V8"
            )
        if self.leverage_cap != Decimal("1.0"):
            raise AutonomyLadderError("leverage cap must remain exactly 1.0")
        if (
            self.max_order_notional_usd is not None
            and self.max_order_notional_equity_pct is None
        ):
            raise AutonomyLadderError(
                "a USD order cap requires an equity-fraction cap"
            )
        expected_order_semantics = (
            "LESSER_OF_USD_AND_EQUITY_CAP"
            if self.max_order_notional_usd is not None
            and self.max_order_notional_equity_pct is not None
            else "EQUITY_CAP_ONLY"
            if self.max_order_notional_equity_pct is not None
            else "NOT_APPLICABLE"
        )
        if self.max_order_notional_semantics != expected_order_semantics:
            raise AutonomyLadderError("order-notional semantics are inconsistent")
        if (
            self.max_order_notional_equity_pct is not None
            and (
                self.max_order_notional_equity_pct
                > self.max_position_notional_pct
                or self.max_order_notional_equity_pct > self.gross_exposure_pct
            )
        ):
            raise AutonomyLadderError(
                "order-notional equity cap exceeds a position or gross ceiling"
            )
        if type(self.max_open_positions) is not int or self.max_open_positions < 0:
            raise AutonomyLadderError("max_open_positions must be nonnegative")
        if (
            self.max_round_trips_per_session is not None
            and (
                type(self.max_round_trips_per_session) is not int
                or self.max_round_trips_per_session < 1
            )
        ):
            raise AutonomyLadderError(
                "max_round_trips_per_session must be a positive integer"
            )

    def effective_max_order_notional(self, account_equity: Decimal) -> Decimal:
        """Return the hard per-order cap; this calculation grants no authority."""

        equity = _require_decimal(
            account_equity,
            "account_equity",
            positive=True,
        )
        if self.max_order_notional_equity_pct is None:
            return _ZERO
        equity_cap = _exact_multiply(
            equity,
            self.max_order_notional_equity_pct,
        )
        if self.max_order_notional_usd is None:
            return equity_cap
        return min(self.max_order_notional_usd, equity_cap)


def _risk(
    stage: AutonomyStage,
    risk: str,
    position_notional: str,
    exposure: str,
    open_risk: str,
    positions: int,
    *,
    rounds: int | None = None,
    notional: str | None = None,
    order_equity: str | None = None,
    soft_daily_loss: str | None = None,
    daily_loss: str | None = None,
    dormant_live: bool = False,
) -> RiskCeiling:
    can_trade = risk != "0" or exposure != "0" or positions != 0
    return RiskCeiling(
        stage=stage,
        risk_per_trade_pct=Decimal(risk),
        max_position_notional_pct=Decimal(position_notional),
        gross_exposure_pct=Decimal(exposure),
        max_total_open_risk_pct=Decimal(open_risk),
        max_open_positions=positions,
        max_round_trips_per_session=rounds,
        max_order_notional_usd=None if notional is None else Decimal(notional),
        max_order_notional_equity_pct=(
            None if order_equity is None else Decimal(order_equity)
        ),
        max_order_notional_semantics=(
            "LESSER_OF_USD_AND_EQUITY_CAP"
            if notional is not None and order_equity is not None
            else "EQUITY_CAP_ONLY"
            if order_equity is not None
            else "NOT_APPLICABLE"
        ),
        buying_power_reserve_factor=Decimal("0.90"),
        cluster_id=CLUSTER_ID,
        max_cluster_notional_pct=Decimal(exposure),
        max_cluster_open_risk_pct=Decimal(open_risk),
        soft_daily_loss_pct=(
            None if soft_daily_loss is None else Decimal(soft_daily_loss)
        ),
        hard_daily_loss_pct=(
            None if daily_loss is None else Decimal(daily_loss)
        ),
        risk_denominator=RISK_DENOMINATOR,
        sizing_method=SIZING_METHOD,
        risk_capital_ceiling=None,
        risk_capital_ceiling_semantics=RISK_CAPITAL_CEILING_SEMANTICS,
        leverage_cap=Decimal("1.0"),
        long_only=can_trade,
        regular_market_hours_only=can_trade,
        overnight_allowed=False,
        leverage_allowed=False,
        shorting_allowed=False,
        authority_class=(
            "DORMANT_LIVE_POLICY_ONLY"
            if dormant_live
            else "PAPER_POLICY_ONLY"
            if can_trade
            else "NO_ORDER_AUTHORITY"
        ),
    )


RISK_CEILINGS: Mapping[AutonomyStage, RiskCeiling] = MappingProxyType(
    {
        AutonomyStage.NO_TRADE: _risk(
            AutonomyStage.NO_TRADE, "0", "0", "0", "0", 0
        ),
        AutonomyStage.LIVE_SHADOW: _risk(
            AutonomyStage.LIVE_SHADOW, "0", "0", "0", "0", 0
        ),
        AutonomyStage.PAPER_CANARY: _risk(
            AutonomyStage.PAPER_CANARY,
            "0.0010",
            "0.0200",
            "0.0200",
            "0.0010",
            1,
            daily_loss="0.0025",
        ),
        AutonomyStage.PAPER_STANDARD: _risk(
            AutonomyStage.PAPER_STANDARD,
            "0.0025",
            "0.0500",
            "0.1000",
            "0.0050",
            2,
            soft_daily_loss="0.0075",
            daily_loss="0.0100",
        ),
        AutonomyStage.LIVE_CANARY_ELIGIBLE: _risk(
            AutonomyStage.LIVE_CANARY_ELIGIBLE, "0", "0", "0", "0", 0
        ),
        AutonomyStage.LIVE_MICRO: _risk(
            AutonomyStage.LIVE_MICRO,
            "0.0001",
            "0.0025",
            "0.0025",
            "0.0001",
            1,
            rounds=1,
            notional="25",
            order_equity="0.0025",
            daily_loss="0.0005",
            dormant_live=True,
        ),
        AutonomyStage.LIVE_CANARY: _risk(
            AutonomyStage.LIVE_CANARY,
            "0.00025",
            "0.005",
            "0.005",
            "0.00025",
            1,
            rounds=1,
            order_equity="0.005",
            daily_loss="0.001",
            dormant_live=True,
        ),
        AutonomyStage.LIVE_BOUNDED: _risk(
            AutonomyStage.LIVE_BOUNDED,
            "0.0005",
            "0.01",
            "0.02",
            "0.001",
            2,
            rounds=2,
            order_equity="0.010",
            daily_loss="0.0025",
            dormant_live=True,
        ),
        AutonomyStage.LIVE_AUTONOMOUS_CEILING: _risk(
            AutonomyStage.LIVE_AUTONOMOUS_CEILING,
            "0.001",
            "0.02",
            "0.04",
            "0.002",
            2,
            rounds=3,
            order_equity="0.020",
            daily_loss="0.005",
            dormant_live=True,
        ),
    }
)


def _require_decimal(
    value: object,
    name: str,
    *,
    nonnegative: bool = False,
    positive: bool = False,
) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise AutonomyLadderError(f"{name} must be a finite Decimal")
    if nonnegative and value < _ZERO:
        raise AutonomyLadderError(f"{name} must be nonnegative")
    if positive and value <= _ZERO:
        raise AutonomyLadderError(f"{name} must be positive")
    return value


def _exact_multiply(left: Decimal, right: Decimal) -> Decimal:
    """Multiply finite Decimals independently of the ambient Decimal context."""

    _require_decimal(left, "left multiplicand")
    _require_decimal(right, "right multiplicand")
    precision = max(
        34,
        len(left.as_tuple().digits) + len(right.as_tuple().digits) + 2,
    )
    context = Context(
        prec=precision,
        rounding=ROUND_HALF_EVEN,
        Emin=-999999999,
        Emax=999999999,
        capitals=1,
        clamp=0,
        flags=[],
        traps=[],
    )
    return context.multiply(left, right)


def _exact_sum(values: tuple[Decimal, ...]) -> Decimal:
    """Sum finite nonnegative Decimals without ambient-context dependence."""

    if not values:
        return _ZERO
    for index, value in enumerate(values):
        _require_decimal(value, f"sum value {index}", nonnegative=True)
    minimum_exponent = min(
        int(value.as_tuple().exponent) for value in values
    )
    maximum_adjusted = max(
        value.adjusted() if value != _ZERO else 0 for value in values
    )
    precision = max(
        34,
        maximum_adjusted
        - minimum_exponent
        + len(str(len(values)))
        + 2,
    )
    context = Context(
        prec=precision,
        rounding=ROUND_HALF_EVEN,
        Emin=-999999999,
        Emax=999999999,
        capitals=1,
        clamp=0,
        flags=[],
        traps=[],
    )
    total = _ZERO
    for value in values:
        total = context.add(total, value)
    return total


def _decimal_text(value: Decimal) -> str:
    _require_decimal(value, "durable Decimal")
    if value == _ZERO:
        return "0"
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def _utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise AutonomyLadderError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _jsonable(value: object) -> object:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Decimal):
        return _decimal_text(value)
    if isinstance(value, datetime):
        return _utc(value, "timestamp").isoformat().replace("+00:00", "Z")
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            field.name: _jsonable(getattr(value, field.name))
            for field in dataclasses.fields(value)
        }
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (set, frozenset)):
        items = [_jsonable(item) for item in value]
        return sorted(
            items,
            key=lambda item: json.dumps(
                item,
                ensure_ascii=True,
                allow_nan=False,
                separators=(",", ":"),
                sort_keys=True,
            ),
        )
    if isinstance(value, (tuple, list)):
        return [_jsonable(item) for item in value]
    if value is None or type(value) in (str, int, bool):
        return value
    raise AutonomyLadderError(
        f"unsupported canonical value: {type(value).__name__}"
    )


def canonical_json(value: object) -> str:
    return json.dumps(
        _jsonable(value),
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def canonical_sha256(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


_POLICY_MATERIAL = {
    "policy_id": POLICY_ID,
    "schema_version": POLICY_SCHEMA_VERSION,
    "approval_origin": APPROVAL_ORIGIN,
    "strategy_id": STRATEGY_ID,
    "execution_universe": FIXED_EXECUTION_UNIVERSE,
    "execution_direction": EXECUTION_DIRECTION,
    "parent_bindings": {
        "strategy_manifest_sha256": PINNED_STRATEGY_MANIFEST_SHA256,
        "strategy_specification_sha256": PINNED_STRATEGY_SPECIFICATION_SHA256,
        "v8_risk_manifest_sha256": PINNED_V8_RISK_MANIFEST_SHA256,
        "v8_risk_policy_sha256": PINNED_V8_RISK_POLICY_SHA256,
        "universe_binding_sha256": PINNED_UNIVERSE_BINDING_SHA256,
        "cost_policy_id": PINNED_COST_POLICY_ID,
        "cost_binding_sha256": PINNED_COST_BINDING_SHA256,
        "feed_policy_id": PINNED_FEED_POLICY_ID,
        "feed_binding_sha256": PINNED_FEED_BINDING_SHA256,
        "trusted_evidence_authority_id": TRUSTED_EVIDENCE_AUTHORITY_ID,
    },
    "stage_order": tuple(stage.value for stage in STAGE_ORDER),
    "risk_ceilings": tuple(RISK_CEILINGS[stage] for stage in STAGE_ORDER),
    "historical_gate": {
        "gate_zero_verified": True,
        "minimum_oos_sessions": 60,
        "minimum_untouched_sessions": 20,
        "minimum_chronological_folds": 3,
        "minimum_distinct_symbols": 3,
        "minimum_opportunities": 120,
        "minimum_trades_each_cost": 30,
        "expectancy_each_cost": "strictly_positive",
        "one_sided_95_lower_bound": "strictly_positive",
        "profit_factor_base_minimum": Decimal("1.20"),
        "profit_factor_stressed_minimum": Decimal("1.10"),
        "profit_factor_severe": "strictly_greater_than_1",
        "maximum_stressed_drawdown_fraction": Decimal("0.05"),
        "baselines": (
            "NO_TRADE",
            "RANDOM_MATCHED_HOLD",
            "BUY_HOLD_SESSION",
            "SIMPLE_MOMENTUM_OR_PRICE_ONLY",
            "SIMPLE_RANGE_MEAN_REVERSION",
        ),
        "paired_stressed_lower_bound": "strictly_positive",
        "random_baseline_seed_count": 1000,
        "random_baseline_percentile": "strictly_exceeds_95",
        "maximum_single_session_positive_contribution": Decimal("0.20"),
        "maximum_top_five_session_positive_contribution": Decimal("0.60"),
        "maximum_single_symbol_positive_contribution": Decimal("0.60"),
        "positive_without_best_session": True,
        "false_positive_bound": "passes_preregistered_break_even_test",
        "minimum_populated_slice_profit_factor": Decimal("0.80"),
        "minimum_positive_regime_slices": 2,
        "latency_sensitivity": "passes_stressed_and_severe_delays",
        "parameter_perturbation_positive_ratio": Decimal("0.80"),
        "median_parameter_perturbation_positive": True,
        "post_result_tuning": "forbidden",
    },
    "shadow_gate": {
        "minimum_consecutive_sessions": 20,
        "minimum_terminal_decisions": 100,
        "deterministic_replay_ratio": Decimal("1"),
        "fresh_quote_ratio_minimum": Decimal("0.995"),
        "planned_minute_coverage_ratio_minimum": Decimal("0.99"),
        "minimum_restart_drills": 3,
        "minimum_distinct_symbols": 3,
        "decision_latency_p95_seconds_maximum": Decimal("2"),
        "decision_latency_p99_seconds_maximum": Decimal("5"),
        "paired_stressed_expectancy": "strictly_positive",
        "minimum_populated_slice_profit_factor": Decimal("0.80"),
        "concentration_limits_retained": True,
        "stressed_and_severe_expectancy": "strictly_positive",
        "all_violation_counts": 0,
    },
    "paper_gate": {
        "minimum_canary_sessions_for_standard": 20,
        "minimum_closed_trades_plus_no_trade_sessions_for_standard": 30,
        "v8_canary_completion_clauses": {
            "complete_session_reports": True,
            "hard_daily_limit_breaches": 0,
            "unresolved_integrity_violations": 0,
            "strategy_specification_unchanged": True,
            "paper_and_stressed_shadow_results_separate": True,
            "paper_lifecycle_validated": True,
            "live_endpoint_reachable": False,
        },
        "minimum_canary_sessions_for_live_eligibility": 20,
        "minimum_standard_sessions_for_live_eligibility": 20,
        "minimum_total_sessions": 40,
        "minimum_reconciled_lifecycles": 100,
        "owner_scoped_exit_ratio": Decimal("1"),
        "minimum_mid_position_restart_drills": 3,
        "maximum_single_symbol_positive_contribution": Decimal("0.40"),
        "positive_without_best_three_sessions": True,
        "all_violation_counts": 0,
    },
    "live_micro_enrollment_gate": {
        "dedicated_account_manually_enrolled": True,
        "account_unrestricted_and_flat": True,
        "open_orders_and_unresolved_intents": 0,
        "exact_reconciliation": True,
        "fixed_future_endpoint_proof": "content_addressed",
        "positive_buying_power_and_intraday_margin": True,
        "paper_account_isolated": True,
        "credentials_isolated_and_minimum_scope": True,
        "database_lease_and_process_isolated": True,
        "lease_healthy": True,
        "owner_enrollment_attestation": "content_addressed",
        "preflight_attestation": "content_addressed",
        "fresh_preflight_maximum_age_minutes": 15,
        "live_performance_sample": "not_required_before_first_live_stage",
        "runtime_activation_authorized_by_receipt": False,
    },
    "live_gates": {
        "LIVE_CANARY": (20, 20, Decimal("1.10"), Decimal("0.005")),
        "LIVE_BOUNDED": (60, 70, Decimal("1.10"), Decimal("0.01")),
        "LIVE_AUTONOMOUS_CEILING": (
            120,
            170,
            Decimal("1.20"),
            Decimal("0.02"),
        ),
        "expectancy": "stressed_and_severe_strictly_positive",
        "one_sided_95_lower_bound": "strictly_positive",
        "positive_without_best_three_sessions": True,
        "maximum_single_session_positive_contribution": Decimal("0.20"),
        "maximum_top_five_session_positive_contribution": Decimal("0.60"),
        "maximum_single_symbol_positive_contribution": Decimal("0.40"),
        "owner_scoped_exit_ratio": Decimal("1"),
        "terminal_agreement": "exact",
        "slippage": "within_severe_cost_envelope",
        "latency": "within_severe_cost_envelope",
        "rejects": "within_severe_cost_envelope",
        "cancellations": "within_severe_cost_envelope",
        "partial_fills": "within_severe_cost_envelope",
        "all_violation_counts": 0,
    },
    "evidence_integrity": {
        "authority": TRUSTED_EVIDENCE_AUTHORITY_ID,
        "parent_bindings": "exact",
        "stage_activation_role": "current_stage",
        "count_lineage_role": "current_stage",
        "operational_health_role": "current_stage_and_observed_within_15_minutes",
        "calendar_evidence": "SOURCE_BOUND",
        "daily_loss_components_and_risk_equity": "SOURCE_BOUND",
        "paper_drawdown_recovery_state": "SOURCE_BOUND_AND_RECEIPT_CARRIED",
        "latest_planned_session": (
            "report_and_reconciliation_observed_through_close"
        ),
        "underlying_source_expiry": "cannot_be_extended_by_wrapper_refresh",
        "bound_receipts_must_be_source_hashes": True,
        "continuity_modes": tuple(mode.value for mode in ContinuityMode),
        "zero_previous_receipt_sentinel": "TRUSTED_GENESIS_ONLY",
        "non_genesis": "VERIFIED_PRIOR_RECEIPT_OBJECT_REQUIRED",
    },
    "automatic_demotion": {
        "missing_stale_corrupt_conflicting_unverifiable": "NO_TRADE",
        "missing_or_failed_inherited_gate": "NO_TRADE",
        "material_causal_feed_failure": "NO_TRADE",
        "ordinary_data_feed_degraded": "HOLD_NO_TRADE",
        "three_degraded_sessions": "IMMEDIATE_PRIOR_STAGE",
        "unknown_order_or_unexplained_position": (
            "EXIT_ONLY_RECOMMENDATION_FOR_PROVEN_OWNED_EXPOSURE_OTHERWISE_NO_TRADE"
        ),
        "ownership_or_reconciliation": (
            "EXIT_ONLY_RECOMMENDATION_FOR_PROVEN_OWNED_EXPOSURE_OTHERWISE_NO_TRADE"
        ),
        "daily_loss": "hold_and_stop_entries",
        "paper_drawdown_at_0.02": "RISK_MULTIPLIER_0.50",
        "paper_drawdown_at_0.03": "BLOCK_UNTIL_5_CLEAN_RECONCILED_SESSIONS",
        "paper_drawdown_at_0.05": "NO_TRADE",
        "live_drawdown": "IMMEDIATE_PRIOR_STAGE",
        "rolling_expectancy_nonpositive": "LIVE_SHADOW",
        "rolling_profit_factor_below_one": "LIVE_SHADOW",
        "rolling_window": "MOST_RECENT_30_OR_ALL_IF_10_TO_29",
        "rolling_minimum_matured_lifecycles": 10,
        "rolling_profit_factor_zero_loss": {
            "positive_gross_profit_and_zero_loss": "PASS_WITH_NULL_PF",
            "zero_profit_and_zero_loss": "FAIL",
            "nonzero_loss_precision": ROLLING_PROFIT_FACTOR_PRECISION,
            "nonzero_loss_rounding": ROLLING_PROFIT_FACTOR_ROUNDING,
            "nonzero_loss_emin": ROLLING_PROFIT_FACTOR_EMIN,
            "nonzero_loss_emax": ROLLING_PROFIT_FACTOR_EMAX,
            "nonzero_loss_clamp": ROLLING_PROFIT_FACTOR_CLAMP,
            "nonzero_loss_traps": ROLLING_PROFIT_FACTOR_TRAPS,
        },
        "daily_loss_lock": (
            "VERIFIED_RECEIPT_CARRIED_UNTIL_OFFICIAL_SESSION_CLOSE"
        ),
        "daily_loss_denominator": DAILY_LOSS_DENOMINATOR,
        "projected_daily_loss_before_entry": (
            "REALIZED_LOSS_PLUS_UNREALIZED_LOSS_PLUS_TOTAL_ACCOUNT_OPEN_RISK"
            "_PLUS_PENDING_ORDER_RISK_PLUS_EXECUTION_COST_RESERVE"
        ),
        "daily_loss_breach": "PROJECTED_LOSS_GTE_RISK_EQUITY_TIMES_STAGE_LIMIT",
        "paper_standard_soft_daily_loss": (
            "BLOCK_NEW_ENTRY_AT_OR_ABOVE_0.0075_WITHOUT_HARD_SESSION_LATCH"
        ),
        "paper_drawdown_recovery": (
            "VERIFIED_RECEIPT_CHAIN_LATCH_UNTIL_FIVE_LATER_DISTINCT_CLEAN"
            "_RECONCILED_CLOSED_SESSIONS"
        ),
        "live_drawdown_fractions": {
            "LIVE_MICRO": Decimal("0.005"),
            "LIVE_CANARY": Decimal("0.01"),
            "LIVE_BOUNDED": Decimal("0.02"),
            "LIVE_AUTONOMOUS_CEILING": Decimal("0.02"),
        },
    },
    "decision_precedence": (
        "EVIDENCE_INTEGRITY_AND_INHERITED_GATES",
        "HARD_SAFETY_AND_MATERIAL_CAUSAL_FEED",
        "PAPER_DRAWDOWN_5_PERCENT_SAFE_DISABLE",
        "LIVE_STAGE_DRAWDOWN",
        "ROLLING_LIVE_PERFORMANCE",
        "THREE_CONSECUTIVE_DEGRADED_SESSIONS",
        "PAPER_DRAWDOWN_3_PERCENT_RECOVERY_BLOCK",
        "DAILY_LOSS_OFFICIAL_SESSION_LOCK",
        "ORDINARY_DATA_DEGRADATION",
        "PAPER_DRAWDOWN_2_PERCENT_RISK_MULTIPLIER",
        "NON_ADJACENT_REQUEST_REJECTION",
        "ADJACENT_PROMOTION",
    ),
    "documented_anomaly_veto": "may_block_but_never_override_or_promote",
    "exit_recommendation": (
        "EXIT_PROVEN_OWNED_EXPOSURE_ONLY_ON_HARD_ANOMALY_NEVER_ENTRY_AUTHORITY"
    ),
    "runtime_activation": CURRENT_RUNTIME_ACTIVATION,
    "broker_writes": BROKER_WRITES,
    "order_submission": ORDER_SUBMISSION,
    "live_route": LIVE_ROUTE,
}

AUTONOMY_LADDER_V1_POLICY_SHA256 = canonical_sha256(_POLICY_MATERIAL)


_INTEGER_FIELDS = (
    "chain_sequence",
    "historical_oos_sessions",
    "historical_untouched_sessions",
    "historical_chronological_folds",
    "historical_distinct_symbols",
    "historical_opportunities",
    "random_baseline_seed_count",
    "positive_regime_slice_count",
    "base_trade_count",
    "stressed_trade_count",
    "severe_trade_count",
    "shadow_consecutive_sessions",
    "shadow_terminal_decisions",
    "shadow_restart_drills",
    "shadow_distinct_symbols",
    "shadow_missing_decisions",
    "shadow_duplicate_opportunities",
    "shadow_unresolved_data_gaps",
    "credential_disclosures",
    "shadow_broker_clients",
    "shadow_broker_order_ids",
    "shadow_order_submissions",
    "shadow_cancellations",
    "shadow_replacements",
    "shadow_position_mutations",
    "paper_canary_clean_sessions",
    "paper_standard_clean_sessions",
    "paper_total_clean_sessions",
    "paper_closed_owner_scoped_trades",
    "paper_retained_no_trade_sessions",
    "paper_reconciled_lifecycles",
    "paper_mid_position_restart_drills",
    "paper_unresolved_integrity_violations",
    "paper_canary_hard_daily_limit_breaches",
    "execution_violations",
    "duplicate_orders",
    "unowned_orders_or_positions",
    "unresolved_intents",
    "reconciliation_discrepancies",
    "risk_limit_violations",
    "endpoint_violations",
    "unknown_orders",
    "live_clean_sessions",
    "live_reconciled_lifecycles",
    "live_open_orders",
    "live_unresolved_intents",
    "rolling_live_matured_lifecycles",
    "rolling_window_lifecycles",
    "consecutive_degraded_sessions",
    "hard_safety_violations",
    "paper_clean_reconciled_sessions_since_drawdown",
)

_DECIMAL_FIELDS = (
    "base_expectancy",
    "stressed_expectancy",
    "severe_expectancy",
    "expectancy_lower_95",
    "paired_stressed_lower_95",
    "base_profit_factor",
    "stressed_profit_factor",
    "severe_profit_factor",
    "historical_max_drawdown_fraction",
    "max_single_session_positive_contribution",
    "top_five_sessions_positive_contribution",
    "max_single_symbol_positive_contribution",
    "minimum_populated_slice_profit_factor",
    "parameter_perturbation_positive_ratio",
    "deterministic_replay_ratio",
    "fresh_quote_ratio",
    "planned_minute_coverage_ratio",
    "decision_latency_p95_seconds",
    "decision_latency_p99_seconds",
    "shadow_stressed_expectancy",
    "shadow_severe_expectancy",
    "owner_scoped_exit_ratio",
    "single_symbol_positive_contribution",
    "rolling_stressed_expectancy",
    "rolling_stressed_profit_factor",
    "live_stressed_profit_factor",
    "stage_drawdown_fraction",
    "live_stressed_expectancy",
    "live_severe_expectancy",
    "live_expectancy_lower_95",
    "rolling_gross_profit",
    "rolling_gross_loss",
    "live_owner_scoped_exit_ratio",
    "live_max_single_session_positive_contribution",
    "live_top_five_sessions_positive_contribution",
    "live_max_single_symbol_positive_contribution",
    "live_owner_scoped_exit_ratio",
    "shadow_paired_stressed_expectancy",
    "shadow_minimum_populated_slice_profit_factor",
    "realized_loss_amount",
    "unrealized_loss_amount",
    "total_account_open_risk_amount",
    "pending_order_risk_amount",
    "execution_cost_reserve_amount",
    "projected_daily_loss_before_entry",
    "daily_loss_risk_equity",
)

_RATIO_FIELDS = (
    "deterministic_replay_ratio",
    "fresh_quote_ratio",
    "planned_minute_coverage_ratio",
    "owner_scoped_exit_ratio",
    "single_symbol_positive_contribution",
    "max_single_session_positive_contribution",
    "top_five_sessions_positive_contribution",
    "max_single_symbol_positive_contribution",
    "parameter_perturbation_positive_ratio",
    "live_max_single_session_positive_contribution",
    "live_top_five_sessions_positive_contribution",
    "live_max_single_symbol_positive_contribution",
    "live_owner_scoped_exit_ratio",
)

_NONNEGATIVE_DECIMAL_FIELDS = (
    "base_profit_factor",
    "stressed_profit_factor",
    "severe_profit_factor",
    "historical_max_drawdown_fraction",
    "decision_latency_p95_seconds",
    "decision_latency_p99_seconds",
    "minimum_populated_slice_profit_factor",
    "shadow_minimum_populated_slice_profit_factor",
    "live_stressed_profit_factor",
    "rolling_stressed_profit_factor",
    "rolling_gross_profit",
    "rolling_gross_loss",
    "stage_drawdown_fraction",
    "realized_loss_amount",
    "unrealized_loss_amount",
    "total_account_open_risk_amount",
    "pending_order_risk_amount",
    "execution_cost_reserve_amount",
    "projected_daily_loss_before_entry",
)


@dataclass(frozen=True, slots=True)
class LadderEvidence:
    """Immutable, content-addressed metric snapshot supplied to the evaluator."""

    evidence_id: str
    captured_at_utc: datetime
    valid_until_utc: datetime
    source_sha256s: tuple[str, ...]
    policy_sha256: str = AUTONOMY_LADDER_V1_POLICY_SHA256
    evidence_sha256: str = ""
    strategy_id: str = STRATEGY_ID
    strategy_manifest_sha256: str = PINNED_STRATEGY_MANIFEST_SHA256
    strategy_specification_sha256: str = PINNED_STRATEGY_SPECIFICATION_SHA256
    v8_risk_manifest_sha256: str = PINNED_V8_RISK_MANIFEST_SHA256
    v8_risk_policy_sha256: str = PINNED_V8_RISK_POLICY_SHA256
    universe_binding_sha256: str = PINNED_UNIVERSE_BINDING_SHA256
    cost_policy_id: str = PINNED_COST_POLICY_ID
    cost_binding_sha256: str = PINNED_COST_BINDING_SHA256
    feed_policy_id: str = PINNED_FEED_POLICY_ID
    feed_binding_sha256: str = PINNED_FEED_BINDING_SHA256
    evidence_authority_id: str = TRUSTED_EVIDENCE_AUTHORITY_ID
    evidence_authority_verified: bool | None = None
    evidence_authority_receipt_sha256: str | None = None
    continuity_mode: ContinuityMode | None = None
    continuity_attestation_verified: bool | None = None
    continuity_attestation_sha256: str | None = None
    chain_id: str | None = None
    chain_sequence: int | None = None
    authoritative_head_receipt_sha256: str | None = None
    continuity_checkpoint_sha256: str | None = None
    calendar_evidence_sha256: str | None = None
    operational_health_attestation_sha256: str | None = None
    operational_health_observed_at_utc: datetime | None = None
    operational_health_stage: AutonomyStage | None = None
    stage_activation_sha256: str | None = None
    stage_activation_stage: AutonomyStage | None = None
    count_lineage_sha256: str | None = None
    count_lineage_stage: AutonomyStage | None = None
    source_evidence_valid_until_utc: datetime | None = None
    latest_planned_session_verified: bool | None = None
    latest_planned_session_id: str | None = None
    latest_session_report_sha256: str | None = None
    latest_reconciliation_sha256: str | None = None
    observed_through_utc: datetime | None = None
    official_session_close_utc: datetime | None = None
    evaluation_session_id: str | None = None
    evaluation_session_close_utc: datetime | None = None
    daily_loss_state_sha256: str | None = None
    daily_loss_lock_session_id: str | None = None
    daily_loss_lock_evidence_sha256: str | None = None
    realized_loss_amount: Decimal | None = None
    unrealized_loss_amount: Decimal | None = None
    total_account_open_risk_amount: Decimal | None = None
    pending_order_risk_amount: Decimal | None = None
    execution_cost_reserve_amount: Decimal | None = None
    projected_daily_loss_before_entry: Decimal | None = None
    daily_loss_risk_equity: Decimal | None = None
    daily_loss_denominator: str = DAILY_LOSS_DENOMINATOR
    paper_drawdown_recovery_active: bool | None = None
    paper_drawdown_recovery_trigger_session_id: str | None = None
    paper_drawdown_recovery_trigger_evidence_sha256: str | None = None
    paper_drawdown_recovery_session_ids: tuple[str, ...] = ()
    paper_drawdown_recovery_evidence_sha256: str | None = None

    gate_zero_verified: bool | None = None
    historical_gate_passed: bool | None = None
    gate_one_integrity_verified: bool | None = None
    historical_oos_sessions: int | None = None
    historical_untouched_sessions: int | None = None
    historical_chronological_folds: int | None = None
    historical_distinct_symbols: int | None = None
    historical_opportunities: int | None = None
    random_baseline_seed_count: int | None = None
    positive_regime_slice_count: int | None = None
    base_trade_count: int | None = None
    stressed_trade_count: int | None = None
    severe_trade_count: int | None = None
    base_expectancy: Decimal | None = None
    stressed_expectancy: Decimal | None = None
    severe_expectancy: Decimal | None = None
    expectancy_lower_95: Decimal | None = None
    paired_stressed_lower_95: Decimal | None = None
    base_profit_factor: Decimal | None = None
    stressed_profit_factor: Decimal | None = None
    severe_profit_factor: Decimal | None = None
    historical_max_drawdown_fraction: Decimal | None = None
    max_single_session_positive_contribution: Decimal | None = None
    top_five_sessions_positive_contribution: Decimal | None = None
    max_single_symbol_positive_contribution: Decimal | None = None
    minimum_populated_slice_profit_factor: Decimal | None = None
    parameter_perturbation_positive_ratio: Decimal | None = None
    historical_baselines_passed: bool | None = None
    random_baseline_percentile_exceeded: bool | None = None
    historical_not_dominated: bool | None = None
    positive_without_best_session: bool | None = None
    false_positive_bound_passed: bool | None = None
    median_parameter_perturbation_positive: bool | None = None
    latency_sensitivity_passed: bool | None = None
    frozen_specification_untuned: bool | None = None
    documented_anomaly_veto: bool | None = None
    anomaly_report_sha256: str | None = None

    gate_two_integrity_verified: bool | None = None
    shadow_consecutive_sessions: int | None = None
    shadow_distinct_symbols: int | None = None
    shadow_terminal_decisions: int | None = None
    deterministic_replay_ratio: Decimal | None = None
    fresh_quote_ratio: Decimal | None = None
    planned_minute_coverage_ratio: Decimal | None = None
    decision_latency_p95_seconds: Decimal | None = None
    decision_latency_p99_seconds: Decimal | None = None
    shadow_restart_drills: int | None = None
    shadow_stressed_expectancy: Decimal | None = None
    shadow_severe_expectancy: Decimal | None = None
    shadow_paired_stressed_expectancy: Decimal | None = None
    shadow_minimum_populated_slice_profit_factor: Decimal | None = None
    shadow_concentration_retained: bool | None = None
    shadow_missing_decisions: int | None = None
    shadow_duplicate_opportunities: int | None = None
    shadow_unresolved_data_gaps: int | None = None
    credential_disclosures: int | None = None
    shadow_broker_clients: int | None = None
    shadow_broker_order_ids: int | None = None
    shadow_order_submissions: int | None = None
    shadow_cancellations: int | None = None
    shadow_replacements: int | None = None
    shadow_position_mutations: int | None = None

    paper_gate_integrity_verified: bool | None = None
    paper_canary_clean_sessions: int | None = None
    paper_standard_clean_sessions: int | None = None
    paper_total_clean_sessions: int | None = None
    paper_closed_owner_scoped_trades: int | None = None
    paper_retained_no_trade_sessions: int | None = None
    paper_reconciled_lifecycles: int | None = None
    paper_mid_position_restart_drills: int | None = None
    paper_unresolved_integrity_violations: int | None = None
    paper_canary_hard_daily_limit_breaches: int | None = None
    complete_session_reports: bool | None = None
    strategy_specification_unchanged: bool | None = None
    separate_paper_and_stressed_shadow_results: bool | None = None
    paper_lifecycle_validated: bool | None = None
    live_endpoint_reachable: bool | None = None
    owner_scoped_exit_ratio: Decimal | None = None
    single_symbol_positive_contribution: Decimal | None = None
    positive_without_best_three_sessions: bool | None = None
    execution_violations: int | None = None

    dedicated_live_account_manually_enrolled: bool | None = None
    live_enrollment_attestation_sha256: str | None = None
    live_account_unrestricted: bool | None = None
    live_account_flat: bool | None = None
    live_open_orders: int | None = None
    live_unresolved_intents: int | None = None
    live_exact_reconciliation: bool | None = None
    fixed_future_endpoint_verified: bool | None = None
    fixed_future_endpoint_proof_sha256: str | None = None
    live_buying_power_positive: bool | None = None
    live_intraday_margin_positive: bool | None = None
    live_paper_account_isolated: bool | None = None
    live_credentials_isolated: bool | None = None
    live_credentials_minimum_scope: bool | None = None
    live_database_isolated: bool | None = None
    live_lease_isolated: bool | None = None
    live_process_isolated: bool | None = None
    live_lease_healthy: bool | None = None
    live_preflight_verified: bool | None = None
    live_preflight_attestation_sha256: str | None = None
    live_preflight_observed_at_utc: datetime | None = None
    live_clean_sessions: int | None = None
    live_reconciled_lifecycles: int | None = None
    live_stressed_expectancy: Decimal | None = None
    live_severe_expectancy: Decimal | None = None
    live_expectancy_lower_95: Decimal | None = None
    live_stressed_profit_factor: Decimal | None = None
    live_max_single_session_positive_contribution: Decimal | None = None
    live_top_five_sessions_positive_contribution: Decimal | None = None
    live_max_single_symbol_positive_contribution: Decimal | None = None
    rolling_live_matured_lifecycles: int | None = None
    rolling_window_lifecycles: int | None = None
    rolling_window_is_most_recent: bool | None = None
    rolling_stressed_expectancy: Decimal | None = None
    rolling_stressed_profit_factor: Decimal | None = None
    rolling_gross_profit: Decimal | None = None
    rolling_gross_loss: Decimal | None = None
    stage_drawdown_fraction: Decimal | None = None
    live_positive_without_best_three_sessions: bool | None = None
    live_owner_scoped_exit_ratio: Decimal | None = None
    live_terminal_agreement_exact: bool | None = None
    live_slippage_within_severe_envelope: bool | None = None
    live_latency_within_severe_envelope: bool | None = None
    live_reject_within_severe_envelope: bool | None = None
    live_cancel_within_severe_envelope: bool | None = None
    live_partial_fill_within_severe_envelope: bool | None = None
    account_status_healthy: bool | None = None
    buying_power_healthy: bool | None = None
    intraday_margin_healthy: bool | None = None
    credential_scope_isolated: bool | None = None

    integrity_passed: bool | None = None
    data_feed_healthy: bool | None = None
    material_causal_feed_failure: bool | None = None
    endpoint_certain: bool | None = None
    live_route_present: bool | None = None
    duplicate_orders: int | None = None
    unowned_orders_or_positions: int | None = None
    unresolved_intents: int | None = None
    reconciliation_discrepancies: int | None = None
    risk_limit_violations: int | None = None
    endpoint_violations: int | None = None
    unknown_orders: int | None = None
    hard_safety_violations: int | None = None
    daily_loss_limit_breached: bool | None = None
    proven_owned_exposure: bool | None = None
    consecutive_degraded_sessions: int | None = None
    paper_clean_reconciled_sessions_since_drawdown: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.evidence_id, str) or not _IDENTIFIER_RE.fullmatch(
            self.evidence_id
        ):
            raise AutonomyLadderError("evidence_id must be a bounded identifier")
        object.__setattr__(
            self, "captured_at_utc", _utc(self.captured_at_utc, "captured_at_utc")
        )
        object.__setattr__(
            self,
            "valid_until_utc",
            _utc(self.valid_until_utc, "valid_until_utc"),
        )
        if self.valid_until_utc <= self.captured_at_utc:
            raise AutonomyLadderError("evidence validity interval must be positive")
        if not isinstance(self.source_sha256s, tuple):
            raise AutonomyLadderError("source_sha256s must be an immutable tuple")
        object.__setattr__(self, "source_sha256s", tuple(sorted(self.source_sha256s)))
        if ZERO_SHA256 in self.source_sha256s:
            raise AutonomyLadderError(
                "source artifact hashes may not use the zero sentinel"
            )
        if not _SHA256_RE.fullmatch(self.policy_sha256):
            raise AutonomyLadderError("policy_sha256 must be a lowercase SHA-256")
        if self.evidence_sha256 and not _SHA256_RE.fullmatch(self.evidence_sha256):
            raise AutonomyLadderError("evidence_sha256 must be a lowercase SHA-256")
        for name in (
            "strategy_manifest_sha256",
            "strategy_specification_sha256",
            "v8_risk_manifest_sha256",
            "v8_risk_policy_sha256",
            "universe_binding_sha256",
            "cost_binding_sha256",
            "feed_binding_sha256",
        ):
            value = getattr(self, name)
            if not _SHA256_RE.fullmatch(value) or value == ZERO_SHA256:
                raise AutonomyLadderError(f"{name} must be a lowercase SHA-256")
        for name in (
            "evidence_authority_receipt_sha256",
            "continuity_attestation_sha256",
            "continuity_checkpoint_sha256",
            "calendar_evidence_sha256",
            "operational_health_attestation_sha256",
            "daily_loss_state_sha256",
            "stage_activation_sha256",
            "count_lineage_sha256",
            "latest_session_report_sha256",
            "latest_reconciliation_sha256",
            "daily_loss_lock_evidence_sha256",
            "paper_drawdown_recovery_trigger_evidence_sha256",
            "paper_drawdown_recovery_evidence_sha256",
            "fixed_future_endpoint_proof_sha256",
        ):
            value = getattr(self, name)
            if value is not None and (
                not _SHA256_RE.fullmatch(value) or value == ZERO_SHA256
            ):
                raise AutonomyLadderError(f"{name} must be a lowercase SHA-256")
        if (
            self.authoritative_head_receipt_sha256 is not None
            and not _SHA256_RE.fullmatch(
                self.authoritative_head_receipt_sha256
            )
        ):
            raise AutonomyLadderError(
                "authoritative_head_receipt_sha256 must be a lowercase SHA-256"
            )
        for name in (
            "source_evidence_valid_until_utc",
            "observed_through_utc",
            "official_session_close_utc",
            "evaluation_session_close_utc",
            "operational_health_observed_at_utc",
            "live_preflight_observed_at_utc",
        ):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, _utc(value, name))
        for name in (
            "latest_planned_session_id",
            "evaluation_session_id",
            "daily_loss_lock_session_id",
            "paper_drawdown_recovery_trigger_session_id",
            "chain_id",
        ):
            value = getattr(self, name)
            if value is not None and not _IDENTIFIER_RE.fullmatch(value):
                raise AutonomyLadderError(f"{name} must be a bounded identifier")
        for name in _INTEGER_FIELDS:
            value = getattr(self, name)
            if value is not None and (type(value) is not int or value < 0):
                raise AutonomyLadderError(f"{name} must be a nonnegative integer")
        for name in _DECIMAL_FIELDS:
            value = getattr(self, name)
            if value is not None:
                _require_decimal(value, name)
        for name in _RATIO_FIELDS:
            value = getattr(self, name)
            if value is not None and not _ZERO <= value <= _ONE:
                raise AutonomyLadderError(f"{name} must be between zero and one")
        for name in _NONNEGATIVE_DECIMAL_FIELDS:
            value = getattr(self, name)
            if value is not None and value < _ZERO:
                raise AutonomyLadderError(f"{name} must be nonnegative")
        if (
            self.daily_loss_risk_equity is not None
            and self.daily_loss_risk_equity <= _ZERO
        ):
            raise AutonomyLadderError(
                "daily_loss_risk_equity must be positive"
            )
        if self.continuity_mode is not None and not isinstance(
            self.continuity_mode,
            ContinuityMode,
        ):
            raise AutonomyLadderError(
                "continuity_mode must be a ContinuityMode"
            )
        for name in (
            "stage_activation_stage",
            "count_lineage_stage",
            "operational_health_stage",
        ):
            value = getattr(self, name)
            if value is not None and not isinstance(value, AutonomyStage):
                raise AutonomyLadderError(
                    f"{name} must be an AutonomyStage"
                )
        if not isinstance(self.paper_drawdown_recovery_session_ids, tuple):
            raise AutonomyLadderError(
                "paper drawdown recovery sessions must be an immutable tuple"
            )
        if (
            len(self.paper_drawdown_recovery_session_ids)
            != len(set(self.paper_drawdown_recovery_session_ids))
            or tuple(sorted(self.paper_drawdown_recovery_session_ids))
            != self.paper_drawdown_recovery_session_ids
        ):
            raise AutonomyLadderError(
                "paper drawdown recovery sessions must be unique and ordered"
            )
        for session_id in self.paper_drawdown_recovery_session_ids:
            if not _SESSION_ID_RE.fullmatch(session_id):
                raise AutonomyLadderError(
                    "paper drawdown recovery session IDs must be ISO dates"
                )
            try:
                datetime.fromisoformat(session_id)
            except ValueError as exc:
                raise AutonomyLadderError(
                    "paper drawdown recovery session IDs must be valid dates"
                ) from exc
        if (
            self.paper_drawdown_recovery_trigger_session_id is not None
            and not _SESSION_ID_RE.fullmatch(
                self.paper_drawdown_recovery_trigger_session_id
            )
        ):
            raise AutonomyLadderError(
                "paper drawdown recovery trigger session must be an ISO date"
            )
        for field in dataclasses.fields(self):
            if field.type in (bool | None, "bool | None"):
                value = getattr(self, field.name)
                if value is not None and type(value) is not bool:
                    raise AutonomyLadderError(
                        f"{field.name} must be a boolean when present"
                    )
        if (
            self.live_enrollment_attestation_sha256 is not None
            and (
                not _SHA256_RE.fullmatch(self.live_enrollment_attestation_sha256)
                or self.live_enrollment_attestation_sha256 == ZERO_SHA256
            )
        ):
            raise AutonomyLadderError(
                "live enrollment attestation must be a lowercase SHA-256"
            )
        if (
            self.live_preflight_attestation_sha256 is not None
            and (
                not _SHA256_RE.fullmatch(self.live_preflight_attestation_sha256)
                or self.live_preflight_attestation_sha256 == ZERO_SHA256
            )
        ):
            raise AutonomyLadderError(
                "live preflight attestation must be a lowercase SHA-256"
            )
        if (
            self.anomaly_report_sha256 is not None
            and (
                not _SHA256_RE.fullmatch(self.anomaly_report_sha256)
                or self.anomaly_report_sha256 == ZERO_SHA256
            )
        ):
            raise AutonomyLadderError(
                "anomaly report must be a lowercase SHA-256"
            )
        if (
            self.fixed_future_endpoint_proof_sha256 is not None
            and (
                not _SHA256_RE.fullmatch(self.fixed_future_endpoint_proof_sha256)
                or self.fixed_future_endpoint_proof_sha256 == ZERO_SHA256
            )
        ):
            raise AutonomyLadderError(
                "future endpoint proof must be a lowercase SHA-256"
            )

    @classmethod
    def create(cls, **values: object) -> LadderEvidence:
        """Create evidence and seal the exact canonical payload."""

        provisional = cls(**values)  # type: ignore[arg-type]
        if provisional.evidence_sha256:
            raise AutonomyLadderError(
                "evidence_sha256 is calculated and may not be supplied"
            )
        return replace(
            provisional,
            evidence_sha256=canonical_sha256(provisional.canonical_payload()),
        )

    def canonical_payload(self) -> dict[str, object]:
        return {
            field.name: getattr(self, field.name)
            for field in dataclasses.fields(self)
            if field.name != "evidence_sha256"
        }

    def integrity_failures(self, *, now_utc: datetime) -> tuple[str, ...]:
        now = _utc(now_utc, "now_utc")
        reasons: list[str] = []
        if self.policy_sha256 != AUTONOMY_LADDER_V1_POLICY_SHA256:
            reasons.append("POLICY_HASH_MISMATCH")
        expected_bindings = (
            ("strategy_id", STRATEGY_ID),
            ("strategy_manifest_sha256", PINNED_STRATEGY_MANIFEST_SHA256),
            (
                "strategy_specification_sha256",
                PINNED_STRATEGY_SPECIFICATION_SHA256,
            ),
            ("v8_risk_manifest_sha256", PINNED_V8_RISK_MANIFEST_SHA256),
            ("v8_risk_policy_sha256", PINNED_V8_RISK_POLICY_SHA256),
            ("universe_binding_sha256", PINNED_UNIVERSE_BINDING_SHA256),
            ("cost_policy_id", PINNED_COST_POLICY_ID),
            ("cost_binding_sha256", PINNED_COST_BINDING_SHA256),
            ("feed_policy_id", PINNED_FEED_POLICY_ID),
            ("feed_binding_sha256", PINNED_FEED_BINDING_SHA256),
            ("evidence_authority_id", TRUSTED_EVIDENCE_AUTHORITY_ID),
        )
        for name, expected in expected_bindings:
            if getattr(self, name) != expected:
                reasons.append(f"{name.upper()}_MISMATCH")
        if self.evidence_authority_verified is not True:
            reasons.append("EVIDENCE_AUTHORITY_NOT_VERIFIED")
        if self.continuity_attestation_verified is not True:
            reasons.append("CONTINUITY_ATTESTATION_NOT_VERIFIED")
        for name in (
            "evidence_authority_receipt_sha256",
            "continuity_attestation_sha256",
            "authoritative_head_receipt_sha256",
            "continuity_checkpoint_sha256",
            "calendar_evidence_sha256",
            "operational_health_attestation_sha256",
            "paper_drawdown_recovery_evidence_sha256",
            "daily_loss_state_sha256",
            "stage_activation_sha256",
            "count_lineage_sha256",
        ):
            if getattr(self, name) is None:
                reasons.append(f"{name.upper()}_MISSING")
        for name in (
            "evidence_authority_receipt_sha256",
            "continuity_attestation_sha256",
            "continuity_checkpoint_sha256",
            "calendar_evidence_sha256",
            "operational_health_attestation_sha256",
            "daily_loss_state_sha256",
            "paper_drawdown_recovery_evidence_sha256",
            "stage_activation_sha256",
            "count_lineage_sha256",
            "latest_session_report_sha256",
            "latest_reconciliation_sha256",
        ):
            value = getattr(self, name)
            if value is not None and value not in self.source_sha256s:
                reasons.append(f"{name.upper()}_NOT_SOURCE_BOUND")
        if (
            self.authoritative_head_receipt_sha256 not in (None, ZERO_SHA256)
            and self.authoritative_head_receipt_sha256
            not in self.source_sha256s
        ):
            reasons.append(
                "AUTHORITATIVE_HEAD_RECEIPT_SHA256_NOT_SOURCE_BOUND"
            )
        for name in (
            "daily_loss_lock_evidence_sha256",
            "paper_drawdown_recovery_trigger_evidence_sha256",
            "paper_drawdown_recovery_evidence_sha256",
            "fixed_future_endpoint_proof_sha256",
            "live_enrollment_attestation_sha256",
            "live_preflight_attestation_sha256",
            "anomaly_report_sha256",
        ):
            value = getattr(self, name)
            if value is not None and value not in self.source_sha256s:
                reasons.append(f"{name.upper()}_NOT_SOURCE_BOUND")
        if (
            self.source_evidence_valid_until_utc is None
            or now >= self.source_evidence_valid_until_utc
        ):
            reasons.append("SOURCE_EVIDENCE_STALE_OR_MISSING")
        if self.latest_planned_session_verified is not True:
            reasons.append("LATEST_PLANNED_SESSION_NOT_VERIFIED")
        for name in (
            "latest_planned_session_id",
            "latest_session_report_sha256",
            "latest_reconciliation_sha256",
            "observed_through_utc",
            "official_session_close_utc",
            "evaluation_session_id",
            "evaluation_session_close_utc",
            "operational_health_observed_at_utc",
            "operational_health_stage",
            "chain_id",
            "chain_sequence",
        ):
            if getattr(self, name) is None:
                reasons.append(f"{name.upper()}_MISSING")
        if (
            self.observed_through_utc is not None
            and self.official_session_close_utc is not None
            and self.observed_through_utc < self.official_session_close_utc
        ):
            reasons.append("LATEST_SESSION_NOT_OBSERVED_THROUGH_CLOSE")
        if self.observed_through_utc is not None and self.observed_through_utc > now:
            reasons.append("LATEST_SESSION_OBSERVATION_IN_FUTURE")
        if (
            self.observed_through_utc is not None
            and self.observed_through_utc > self.captured_at_utc
        ):
            reasons.append("LATEST_SESSION_OBSERVATION_AFTER_CAPTURE")
        if (
            self.live_preflight_observed_at_utc is not None
            and self.live_preflight_observed_at_utc > self.captured_at_utc
        ):
            reasons.append("LIVE_PREFLIGHT_OBSERVATION_AFTER_CAPTURE")
        if (
            self.operational_health_observed_at_utc is not None
            and self.operational_health_observed_at_utc
            > self.captured_at_utc
        ):
            reasons.append("OPERATIONAL_HEALTH_OBSERVATION_AFTER_CAPTURE")
        if (
            self.operational_health_observed_at_utc is not None
            and (
                self.operational_health_observed_at_utc > now
                or now - self.operational_health_observed_at_utc
                >= timedelta(minutes=15)
            )
        ):
            reasons.append("OPERATIONAL_HEALTH_ATTESTATION_STALE")
        if (
            self.official_session_close_utc is not None
            and self.official_session_close_utc > now
        ):
            reasons.append("LATEST_SESSION_CLOSE_IN_FUTURE")
        if (self.daily_loss_lock_session_id is None) != (
            self.daily_loss_lock_evidence_sha256 is None
        ):
            reasons.append("DAILY_LOSS_LOCK_BINDING_INCOMPLETE")
        if self.daily_loss_denominator != DAILY_LOSS_DENOMINATOR:
            reasons.append("DAILY_LOSS_DENOMINATOR_MISMATCH")
        daily_components = (
            self.realized_loss_amount,
            self.unrealized_loss_amount,
            self.total_account_open_risk_amount,
            self.pending_order_risk_amount,
            self.execution_cost_reserve_amount,
        )
        if (
            any(value is None for value in daily_components)
            or self.projected_daily_loss_before_entry is None
            or self.daily_loss_risk_equity is None
        ):
            reasons.append("DAILY_LOSS_INPUT_MISSING")
        elif self.projected_daily_loss_before_entry != _exact_sum(
            daily_components  # type: ignore[arg-type]
        ):
            reasons.append("PROJECTED_DAILY_LOSS_COMPONENT_MISMATCH")
        elif isinstance(self.stage_activation_stage, AutonomyStage):
            hard_limit = RISK_CEILINGS[
                self.stage_activation_stage
            ].hard_daily_loss_pct
            expected_breach = (
                hard_limit is not None
                and self.projected_daily_loss_before_entry
                >= _exact_multiply(
                    self.daily_loss_risk_equity,
                    hard_limit,
                )
            )
            if self.daily_loss_limit_breached is not expected_breach:
                reasons.append("DAILY_LOSS_BREACH_ATTESTATION_MISMATCH")
        if self.paper_drawdown_recovery_active is None:
            reasons.append("PAPER_DRAWDOWN_RECOVERY_STATE_MISSING")
        recovery_trigger_fields = (
            self.paper_drawdown_recovery_trigger_session_id,
            self.paper_drawdown_recovery_trigger_evidence_sha256,
        )
        if (recovery_trigger_fields[0] is None) != (
            recovery_trigger_fields[1] is None
        ):
            reasons.append("PAPER_DRAWDOWN_RECOVERY_TRIGGER_INCOMPLETE")
        if (
            self.paper_drawdown_recovery_active is True
            and recovery_trigger_fields[0] is None
        ):
            reasons.append("PAPER_DRAWDOWN_RECOVERY_TRIGGER_MISSING")
        if self.paper_drawdown_recovery_trigger_session_id is not None:
            if any(
                session_id
                <= self.paper_drawdown_recovery_trigger_session_id
                for session_id in self.paper_drawdown_recovery_session_ids
            ):
                reasons.append(
                    "PAPER_DRAWDOWN_RECOVERY_SESSION_NOT_LATER_THAN_TRIGGER"
                )
        if (
            self.paper_clean_reconciled_sessions_since_drawdown is None
            or self.paper_clean_reconciled_sessions_since_drawdown
            != len(self.paper_drawdown_recovery_session_ids)
        ):
            reasons.append("PAPER_DRAWDOWN_RECOVERY_COUNT_MISMATCH")
        if self.proven_owned_exposure is None:
            reasons.append("PROVEN_OWNED_EXPOSURE_STATUS_MISSING")
        if (
            self.documented_anomaly_veto is True
            and self.anomaly_report_sha256 is None
        ):
            reasons.append("ANOMALY_REPORT_MISSING_OR_UNBOUND")
        if not self.source_sha256s:
            reasons.append("SOURCE_EVIDENCE_MISSING")
        if len(self.source_sha256s) != len(set(self.source_sha256s)):
            reasons.append("SOURCE_EVIDENCE_DUPLICATE")
        if any(not _SHA256_RE.fullmatch(value) for value in self.source_sha256s):
            reasons.append("SOURCE_HASH_INVALID")
        if self.evidence_sha256 != canonical_sha256(self.canonical_payload()):
            reasons.append("EVIDENCE_HASH_MISMATCH")
        if self.captured_at_utc > now:
            reasons.append("EVIDENCE_FROM_FUTURE")
        if now >= self.valid_until_utc:
            reasons.append("EVIDENCE_STALE")
        if (
            self.paper_canary_clean_sessions is not None
            and self.paper_total_clean_sessions is not None
            and self.paper_canary_clean_sessions > self.paper_total_clean_sessions
        ):
            reasons.append("PAPER_SESSION_COUNTS_INCONSISTENT")
        if (
            self.paper_standard_clean_sessions is not None
            and self.paper_total_clean_sessions is not None
            and self.paper_standard_clean_sessions > self.paper_total_clean_sessions
        ):
            reasons.append("PAPER_SESSION_COUNTS_INCONSISTENT")
        if (
            self.paper_canary_clean_sessions is not None
            and self.paper_standard_clean_sessions is not None
            and self.paper_total_clean_sessions is not None
            and self.paper_canary_clean_sessions
            + self.paper_standard_clean_sessions
            != self.paper_total_clean_sessions
        ):
            reasons.append("PAPER_SESSION_COUNTS_INCONSISTENT")
        return tuple(dict.fromkeys(reasons))


@dataclass(frozen=True, slots=True)
class CriterionResult:
    criterion: str
    passed: bool
    requirement: str
    observed: str


@dataclass(frozen=True, slots=True)
class TransitionReceipt:
    policy_id: str
    policy_sha256: str
    evidence_id: str | None
    evidence_sha256: str | None
    continuity_mode: ContinuityMode
    chain_id: str
    chain_sequence: int
    authoritative_head_receipt_sha256: str
    continuity_checkpoint_sha256: str
    chain_continuity_verified: bool
    previous_receipt_sha256: str
    evaluated_at_utc: datetime
    from_stage: AutonomyStage
    requested_target: AutonomyStage | None
    proposed_target: AutonomyStage | None
    to_stage: AutonomyStage
    decision: Decision
    runtime_posture: RuntimePosture
    reasons: tuple[str, ...]
    evaluated_metrics: tuple[tuple[str, str], ...]
    criterion_results: tuple[CriterionResult, ...]
    risk_ceiling: RiskCeiling
    risk_multiplier: Decimal
    exit_recommendation: ExitRecommendation
    entry_lock_session_id: str | None
    entry_lock_evidence_sha256: str | None
    entry_lock_until_utc: datetime | None
    daily_hard_limit_breached: bool
    daily_soft_limit_breached: bool
    daily_hard_loss_threshold_amount: Decimal | None
    daily_soft_loss_threshold_amount: Decimal | None
    projected_daily_loss_before_entry: Decimal | None
    daily_loss_risk_equity: Decimal | None
    paper_drawdown_recovery_active: bool
    paper_drawdown_recovery_trigger_session_id: str | None
    paper_drawdown_recovery_trigger_evidence_sha256: str | None
    paper_drawdown_recovery_session_ids: tuple[str, ...]
    paper_drawdown_recovery_evidence_sha256: str | None
    runtime_activation_authorized: bool
    broker_writes_authorized: bool
    order_submission_authorized: bool
    live_route_authorized: bool
    receipt_sha256: str = ""

    def __post_init__(self) -> None:
        if self.policy_id != POLICY_ID:
            raise AutonomyLadderError("receipt policy_id is invalid")
        if not _SHA256_RE.fullmatch(self.policy_sha256):
            raise AutonomyLadderError("receipt policy hash is invalid")
        if not isinstance(self.continuity_mode, ContinuityMode):
            raise AutonomyLadderError("receipt continuity mode is invalid")
        if not _IDENTIFIER_RE.fullmatch(self.chain_id):
            raise AutonomyLadderError("receipt chain_id is invalid")
        if type(self.chain_sequence) is not int or self.chain_sequence < 0:
            raise AutonomyLadderError("receipt chain_sequence is invalid")
        for name in (
            "authoritative_head_receipt_sha256",
            "continuity_checkpoint_sha256",
            "previous_receipt_sha256",
        ):
            if not _SHA256_RE.fullmatch(getattr(self, name)):
                raise AutonomyLadderError(f"receipt {name} is invalid")
        if self.evidence_sha256 is not None and not _SHA256_RE.fullmatch(
            self.evidence_sha256
        ):
            raise AutonomyLadderError("receipt evidence hash is invalid")
        object.__setattr__(
            self,
            "evaluated_at_utc",
            _utc(self.evaluated_at_utc, "evaluated_at_utc"),
        )
        if self.entry_lock_until_utc is not None:
            object.__setattr__(
                self,
                "entry_lock_until_utc",
                _utc(self.entry_lock_until_utc, "entry_lock_until_utc"),
            )
        if (
            (self.entry_lock_session_id is None)
            or (self.entry_lock_evidence_sha256 is None)
            or (self.entry_lock_until_utc is None)
        ) and any(
            value is not None
            for value in (
                self.entry_lock_session_id,
                self.entry_lock_evidence_sha256,
                self.entry_lock_until_utc,
            )
        ):
            raise AutonomyLadderError("receipt entry lock must be all-or-none")
        if self.entry_lock_session_id is not None:
            if not _SESSION_ID_RE.fullmatch(self.entry_lock_session_id):
                raise AutonomyLadderError("receipt entry lock session is invalid")
            if (
                not _SHA256_RE.fullmatch(self.entry_lock_evidence_sha256 or "")
                or self.entry_lock_evidence_sha256 == ZERO_SHA256
            ):
                raise AutonomyLadderError("receipt entry lock evidence is invalid")
            if self.entry_lock_until_utc <= self.evaluated_at_utc:  # type: ignore[operator]
                raise AutonomyLadderError(
                    "receipt entry lock must expire after evaluation"
                )
        for name in (
            "daily_hard_limit_breached",
            "daily_soft_limit_breached",
            "paper_drawdown_recovery_active",
            "chain_continuity_verified",
            "runtime_activation_authorized",
            "broker_writes_authorized",
            "order_submission_authorized",
            "live_route_authorized",
        ):
            if type(getattr(self, name)) is not bool:
                raise AutonomyLadderError(f"receipt {name} must be boolean")
        if any(
            (
                self.runtime_activation_authorized,
                self.broker_writes_authorized,
                self.order_submission_authorized,
                self.live_route_authorized,
            )
        ):
            raise AutonomyLadderError(
                "an autonomy receipt may never carry runtime capability"
            )
        if not isinstance(self.exit_recommendation, ExitRecommendation):
            raise AutonomyLadderError("receipt exit recommendation is invalid")
        if (
            self.exit_recommendation
            is ExitRecommendation.EXIT_PROVEN_OWNED_EXPOSURE_ONLY
        ) != (self.runtime_posture is RuntimePosture.EXIT_ONLY_RECOVERY):
            raise AutonomyLadderError(
                "exit recommendation and runtime posture are inconsistent"
            )
        for name in (
            "daily_hard_loss_threshold_amount",
            "daily_soft_loss_threshold_amount",
            "projected_daily_loss_before_entry",
            "daily_loss_risk_equity",
        ):
            value = getattr(self, name)
            if value is not None:
                _require_decimal(value, name, nonnegative=True)
        if (
            self.daily_loss_risk_equity is not None
            and self.daily_loss_risk_equity <= _ZERO
        ):
            raise AutonomyLadderError(
                "receipt daily-loss risk equity must be positive"
            )
        if not isinstance(self.paper_drawdown_recovery_session_ids, tuple):
            raise AutonomyLadderError(
                "receipt recovery sessions must be immutable"
            )
        if (
            len(self.paper_drawdown_recovery_session_ids)
            != len(set(self.paper_drawdown_recovery_session_ids))
            or tuple(sorted(self.paper_drawdown_recovery_session_ids))
            != self.paper_drawdown_recovery_session_ids
        ):
            raise AutonomyLadderError(
                "receipt recovery sessions must be unique and ordered"
            )
        for session_id in self.paper_drawdown_recovery_session_ids:
            if not _SESSION_ID_RE.fullmatch(session_id):
                raise AutonomyLadderError(
                    "receipt recovery session must be an ISO date"
                )
        trigger_fields = (
            self.paper_drawdown_recovery_trigger_session_id,
            self.paper_drawdown_recovery_trigger_evidence_sha256,
        )
        if (trigger_fields[0] is None) != (trigger_fields[1] is None):
            raise AutonomyLadderError(
                "receipt recovery trigger must be complete"
            )
        if trigger_fields[0] is not None:
            if not _SESSION_ID_RE.fullmatch(trigger_fields[0]):
                raise AutonomyLadderError(
                    "receipt recovery trigger session is invalid"
                )
            if (
                not _SHA256_RE.fullmatch(trigger_fields[1] or "")
                or trigger_fields[1] == ZERO_SHA256
            ):
                raise AutonomyLadderError(
                    "receipt recovery trigger evidence is invalid"
                )
        if self.paper_drawdown_recovery_evidence_sha256 is not None and (
            not _SHA256_RE.fullmatch(
                self.paper_drawdown_recovery_evidence_sha256
            )
            or self.paper_drawdown_recovery_evidence_sha256 == ZERO_SHA256
        ):
            raise AutonomyLadderError(
                "receipt recovery evidence is invalid"
            )
        if self.chain_continuity_verified:
            if self.continuity_checkpoint_sha256 == ZERO_SHA256:
                raise AutonomyLadderError(
                    "verified continuity requires a checkpoint"
                )
            if self.continuity_mode is ContinuityMode.TRUSTED_GENESIS:
                if (
                    self.chain_sequence != 0
                    or self.previous_receipt_sha256 != ZERO_SHA256
                    or self.authoritative_head_receipt_sha256 != ZERO_SHA256
                    or self.from_stage is not AutonomyStage.NO_TRADE
                ):
                    raise AutonomyLadderError(
                        "verified genesis receipt contract is invalid"
                    )
            elif (
                self.chain_sequence < 1
                or self.previous_receipt_sha256 == ZERO_SHA256
                or self.authoritative_head_receipt_sha256
                != self.previous_receipt_sha256
            ):
                raise AutonomyLadderError(
                    "verified non-genesis receipt contract is invalid"
                )
        if self.receipt_sha256 and not _SHA256_RE.fullmatch(
            self.receipt_sha256
        ):
            raise AutonomyLadderError("receipt hash is invalid")

    def canonical_payload(self) -> dict[str, object]:
        return {
            field.name: getattr(self, field.name)
            for field in dataclasses.fields(self)
            if field.name != "receipt_sha256"
        }

    def verify_hash(self) -> bool:
        return self.receipt_sha256 == canonical_sha256(self.canonical_payload())


def _receipt(
    *,
    evidence: LadderEvidence | None,
    previous_receipt_sha256: str,
    chain_continuity_verified: bool,
    now_utc: datetime,
    from_stage: AutonomyStage,
    to_stage: AutonomyStage,
    decision: Decision,
    posture: RuntimePosture,
    exit_recommendation: ExitRecommendation,
    reasons: tuple[str, ...],
    risk_multiplier: Decimal = Decimal("1"),
    requested_target: AutonomyStage | None = None,
    proposed_target: AutonomyStage | None = None,
    criterion_results: tuple[CriterionResult, ...] = (),
    entry_lock_session_id: str | None = None,
    entry_lock_evidence_sha256: str | None = None,
    entry_lock_until_utc: datetime | None = None,
    daily_hard_limit_breached: bool = False,
    daily_soft_limit_breached: bool = False,
    daily_hard_loss_threshold_amount: Decimal | None = None,
    daily_soft_loss_threshold_amount: Decimal | None = None,
    paper_drawdown_recovery_active: bool = False,
    paper_drawdown_recovery_trigger_session_id: str | None = None,
    paper_drawdown_recovery_trigger_evidence_sha256: str | None = None,
    paper_drawdown_recovery_session_ids: tuple[str, ...] = (),
    paper_drawdown_recovery_evidence_sha256: str | None = None,
) -> TransitionReceipt:
    if not _SHA256_RE.fullmatch(previous_receipt_sha256):
        raise AutonomyLadderError(
            "previous_receipt_sha256 must be a lowercase SHA-256"
        )
    if (
        not isinstance(risk_multiplier, Decimal)
        or not risk_multiplier.is_finite()
        or not _ZERO <= risk_multiplier <= _ONE
    ):
        raise AutonomyLadderError("risk_multiplier must be a Decimal in [0, 1]")
    continuity_mode = (
        evidence.continuity_mode
        if evidence is not None
        and isinstance(evidence.continuity_mode, ContinuityMode)
        else ContinuityMode.TRUSTED_GENESIS
    )
    chain_id = (
        evidence.chain_id
        if evidence is not None
        and evidence.chain_id is not None
        and _IDENTIFIER_RE.fullmatch(evidence.chain_id)
        else "UNVERIFIED"
    )
    chain_sequence = (
        evidence.chain_sequence
        if evidence is not None
        and type(evidence.chain_sequence) is int
        and evidence.chain_sequence >= 0
        else 0
    )
    authoritative_head = (
        evidence.authoritative_head_receipt_sha256
        if evidence is not None
        and evidence.authoritative_head_receipt_sha256 is not None
        and _SHA256_RE.fullmatch(
            evidence.authoritative_head_receipt_sha256
        )
        else ZERO_SHA256
    )
    checkpoint = (
        evidence.continuity_checkpoint_sha256
        if evidence is not None
        and evidence.continuity_checkpoint_sha256 is not None
        and _SHA256_RE.fullmatch(evidence.continuity_checkpoint_sha256)
        else ZERO_SHA256
    )
    provisional = TransitionReceipt(
        policy_id=POLICY_ID,
        policy_sha256=AUTONOMY_LADDER_V1_POLICY_SHA256,
        evidence_id=None if evidence is None else evidence.evidence_id,
        evidence_sha256=None if evidence is None else evidence.evidence_sha256,
        continuity_mode=continuity_mode,
        chain_id=chain_id,
        chain_sequence=chain_sequence,
        authoritative_head_receipt_sha256=authoritative_head,
        continuity_checkpoint_sha256=checkpoint,
        chain_continuity_verified=chain_continuity_verified,
        previous_receipt_sha256=previous_receipt_sha256,
        evaluated_at_utc=_utc(now_utc, "now_utc"),
        from_stage=from_stage,
        requested_target=requested_target,
        proposed_target=proposed_target,
        to_stage=to_stage,
        decision=decision,
        runtime_posture=posture,
        reasons=tuple(reasons),
        evaluated_metrics=(
            ()
            if evidence is None
            else tuple(
                (
                    field.name,
                    canonical_json(getattr(evidence, field.name)),
                )
                for field in dataclasses.fields(evidence)
            )
        ),
        criterion_results=criterion_results,
        risk_ceiling=RISK_CEILINGS[to_stage],
        risk_multiplier=risk_multiplier,
        exit_recommendation=exit_recommendation,
        entry_lock_session_id=entry_lock_session_id,
        entry_lock_evidence_sha256=entry_lock_evidence_sha256,
        entry_lock_until_utc=entry_lock_until_utc,
        daily_hard_limit_breached=daily_hard_limit_breached,
        daily_soft_limit_breached=daily_soft_limit_breached,
        daily_hard_loss_threshold_amount=daily_hard_loss_threshold_amount,
        daily_soft_loss_threshold_amount=daily_soft_loss_threshold_amount,
        projected_daily_loss_before_entry=(
            None
            if evidence is None
            else evidence.projected_daily_loss_before_entry
        ),
        daily_loss_risk_equity=(
            None if evidence is None else evidence.daily_loss_risk_equity
        ),
        paper_drawdown_recovery_active=paper_drawdown_recovery_active,
        paper_drawdown_recovery_trigger_session_id=(
            paper_drawdown_recovery_trigger_session_id
        ),
        paper_drawdown_recovery_trigger_evidence_sha256=(
            paper_drawdown_recovery_trigger_evidence_sha256
        ),
        paper_drawdown_recovery_session_ids=(
            paper_drawdown_recovery_session_ids
        ),
        paper_drawdown_recovery_evidence_sha256=(
            paper_drawdown_recovery_evidence_sha256
        ),
        runtime_activation_authorized=False,
        broker_writes_authorized=False,
        order_submission_authorized=False,
        live_route_authorized=False,
    )
    return replace(
        provisional,
        receipt_sha256=canonical_sha256(provisional.canonical_payload()),
    )


def _below(value: object, minimum: int | Decimal) -> bool:
    return value is None or value < minimum  # type: ignore[operator]


def _not_positive(value: Decimal | None) -> bool:
    return value is None or value <= _ZERO


def _not_true(value: bool | None) -> bool:
    return value is not True


def _not_zero(value: int | None) -> bool:
    return value is None or value != 0


def _historical_failures(evidence: LadderEvidence) -> list[str]:
    checks = (
        (_not_true(evidence.gate_zero_verified), "GATE_ZERO_VERIFIED"),
        (_not_true(evidence.historical_gate_passed), "HISTORICAL_GATE"),
        (
            _not_true(evidence.gate_one_integrity_verified),
            "GATE_ONE_INTEGRITY",
        ),
        (_below(evidence.historical_oos_sessions, 60), "HISTORICAL_OOS_SESSIONS"),
        (
            _below(evidence.historical_untouched_sessions, 20),
            "HISTORICAL_UNTOUCHED_SESSIONS",
        ),
        (
            _below(evidence.historical_chronological_folds, 3),
            "HISTORICAL_CHRONOLOGICAL_FOLDS",
        ),
        (
            _below(evidence.historical_distinct_symbols, 3),
            "HISTORICAL_DISTINCT_SYMBOLS",
        ),
        (
            _below(evidence.historical_opportunities, 120),
            "HISTORICAL_OPPORTUNITIES",
        ),
        (_below(evidence.base_trade_count, 30), "BASE_TRADE_COUNT"),
        (_below(evidence.stressed_trade_count, 30), "STRESSED_TRADE_COUNT"),
        (_below(evidence.severe_trade_count, 30), "SEVERE_TRADE_COUNT"),
        (_not_positive(evidence.base_expectancy), "BASE_EXPECTANCY"),
        (_not_positive(evidence.stressed_expectancy), "STRESSED_EXPECTANCY"),
        (_not_positive(evidence.severe_expectancy), "SEVERE_EXPECTANCY"),
        (
            _not_positive(evidence.expectancy_lower_95),
            "EXPECTANCY_LOWER_95",
        ),
        (
            _not_positive(evidence.paired_stressed_lower_95),
            "PAIRED_STRESSED_LOWER_95",
        ),
        (
            _below(evidence.base_profit_factor, Decimal("1.20")),
            "BASE_PROFIT_FACTOR",
        ),
        (
            _below(evidence.stressed_profit_factor, Decimal("1.10")),
            "STRESSED_PROFIT_FACTOR",
        ),
        (
            evidence.severe_profit_factor is None
            or evidence.severe_profit_factor <= Decimal("1"),
            "SEVERE_PROFIT_FACTOR",
        ),
        (
            evidence.historical_max_drawdown_fraction is None
            or evidence.historical_max_drawdown_fraction > Decimal("0.05"),
            "HISTORICAL_MAX_DRAWDOWN",
        ),
        (
            evidence.max_single_session_positive_contribution is None
            or evidence.max_single_session_positive_contribution
            > Decimal("0.20"),
            "MAX_SINGLE_SESSION_CONTRIBUTION",
        ),
        (
            evidence.top_five_sessions_positive_contribution is None
            or evidence.top_five_sessions_positive_contribution
            > Decimal("0.60"),
            "TOP_FIVE_SESSION_CONTRIBUTION",
        ),
        (
            evidence.max_single_symbol_positive_contribution is None
            or evidence.max_single_symbol_positive_contribution
            > Decimal("0.60"),
            "MAX_SINGLE_SYMBOL_CONTRIBUTION",
        ),
        (
            evidence.minimum_populated_slice_profit_factor is None
            or evidence.minimum_populated_slice_profit_factor < Decimal("0.80"),
            "MINIMUM_POPULATED_SLICE_PROFIT_FACTOR",
        ),
        (
            _below(evidence.positive_regime_slice_count, 2),
            "POSITIVE_REGIME_SLICE_COUNT",
        ),
        (
            evidence.random_baseline_seed_count != 1000,
            "RANDOM_BASELINE_SEED_COUNT",
        ),
        (
            _below(
                evidence.parameter_perturbation_positive_ratio,
                Decimal("0.80"),
            ),
            "PARAMETER_PERTURBATION_POSITIVE_RATIO",
        ),
        (
            _not_true(evidence.historical_baselines_passed),
            "HISTORICAL_BASELINES",
        ),
        (
            _not_true(evidence.random_baseline_percentile_exceeded),
            "RANDOM_BASELINE_PERCENTILE",
        ),
        (
            _not_true(evidence.historical_not_dominated),
            "HISTORICAL_DOMINANCE",
        ),
        (
            _not_true(evidence.positive_without_best_session),
            "POSITIVE_WITHOUT_BEST_SESSION",
        ),
        (
            _not_true(evidence.false_positive_bound_passed),
            "FALSE_POSITIVE_BOUND",
        ),
        (
            _not_true(evidence.median_parameter_perturbation_positive),
            "MEDIAN_PARAMETER_PERTURBATION",
        ),
        (
            _not_true(evidence.latency_sensitivity_passed),
            "LATENCY_SENSITIVITY",
        ),
        (
            _not_true(evidence.frozen_specification_untuned),
            "FROZEN_SPECIFICATION",
        ),
    )
    return [reason for failed, reason in checks if failed]


def _shadow_failures(evidence: LadderEvidence) -> list[str]:
    checks = (
        (
            _not_true(evidence.gate_two_integrity_verified),
            "GATE_TWO_INTEGRITY",
        ),
        (
            _below(evidence.shadow_consecutive_sessions, 20),
            "SHADOW_CONSECUTIVE_SESSIONS",
        ),
        (
            _below(evidence.shadow_distinct_symbols, 3),
            "SHADOW_DISTINCT_SYMBOLS",
        ),
        (
            _below(evidence.shadow_terminal_decisions, 100),
            "SHADOW_TERMINAL_DECISIONS",
        ),
        (
            evidence.deterministic_replay_ratio != Decimal("1"),
            "DETERMINISTIC_REPLAY_RATIO",
        ),
        (
            _below(evidence.fresh_quote_ratio, Decimal("0.995")),
            "FRESH_QUOTE_RATIO",
        ),
        (
            _below(evidence.planned_minute_coverage_ratio, Decimal("0.99")),
            "PLANNED_MINUTE_COVERAGE_RATIO",
        ),
        (
            evidence.decision_latency_p95_seconds is None
            or evidence.decision_latency_p95_seconds > Decimal("2"),
            "DECISION_LATENCY_P95",
        ),
        (
            evidence.decision_latency_p99_seconds is None
            or evidence.decision_latency_p99_seconds > Decimal("5"),
            "DECISION_LATENCY_P99",
        ),
        (_below(evidence.shadow_restart_drills, 3), "SHADOW_RESTART_DRILLS"),
        (
            _not_positive(evidence.shadow_stressed_expectancy),
            "SHADOW_STRESSED_EXPECTANCY",
        ),
        (
            _not_positive(evidence.shadow_severe_expectancy),
            "SHADOW_SEVERE_EXPECTANCY",
        ),
        (
            _not_positive(evidence.shadow_paired_stressed_expectancy),
            "SHADOW_PAIRED_STRESSED_EXPECTANCY",
        ),
        (
            evidence.shadow_minimum_populated_slice_profit_factor is None
            or evidence.shadow_minimum_populated_slice_profit_factor
            < Decimal("0.80"),
            "SHADOW_MINIMUM_POPULATED_SLICE_PROFIT_FACTOR",
        ),
        (
            _not_true(evidence.shadow_concentration_retained),
            "SHADOW_CONCENTRATION",
        ),
    )
    failures = [reason for failed, reason in checks if failed]
    for name in (
        "shadow_missing_decisions",
        "shadow_duplicate_opportunities",
        "shadow_unresolved_data_gaps",
        "credential_disclosures",
        "shadow_broker_clients",
        "shadow_broker_order_ids",
        "shadow_order_submissions",
        "shadow_cancellations",
        "shadow_replacements",
        "shadow_position_mutations",
    ):
        if _not_zero(getattr(evidence, name)):
            failures.append(name.upper())
    return failures


def _paper_canary_failures(evidence: LadderEvidence) -> list[str]:
    checks = (
        (
            _not_true(evidence.paper_gate_integrity_verified),
            "PAPER_GATE_INTEGRITY",
        ),
        (
            _below(evidence.paper_canary_clean_sessions, 20),
            "PAPER_CANARY_CLEAN_SESSIONS",
        ),
        (
            evidence.paper_closed_owner_scoped_trades is None
            or evidence.paper_retained_no_trade_sessions is None
            or evidence.paper_closed_owner_scoped_trades
            + evidence.paper_retained_no_trade_sessions
            < 30,
            "PAPER_RETAINED_TRADE_AND_NO_TRADE_COUNT",
        ),
        (
            _not_zero(evidence.paper_unresolved_integrity_violations),
            "PAPER_UNRESOLVED_INTEGRITY_VIOLATIONS",
        ),
        (
            _not_true(evidence.complete_session_reports),
            "COMPLETE_SESSION_REPORTS",
        ),
        (
            _not_zero(evidence.paper_canary_hard_daily_limit_breaches),
            "PAPER_CANARY_HARD_DAILY_LIMIT_BREACHES",
        ),
        (
            _not_true(evidence.strategy_specification_unchanged),
            "STRATEGY_SPECIFICATION_UNCHANGED",
        ),
        (
            _not_true(evidence.separate_paper_and_stressed_shadow_results),
            "SEPARATE_PAPER_AND_STRESSED_SHADOW_RESULTS",
        ),
        (
            evidence.live_endpoint_reachable is not False,
            "LIVE_ENDPOINT_UNREACHABLE",
        ),
        (
            _not_true(evidence.paper_lifecycle_validated),
            "PAPER_LIFECYCLE_VALIDATED",
        ),
        (_not_zero(evidence.execution_violations), "EXECUTION_VIOLATIONS"),
    )
    return [reason for failed, reason in checks if failed]


def _paper_eligibility_failures(evidence: LadderEvidence) -> list[str]:
    checks = (
        (
            _not_true(evidence.paper_gate_integrity_verified),
            "PAPER_GATE_INTEGRITY",
        ),
        (
            _below(evidence.paper_canary_clean_sessions, 20),
            "PAPER_CANARY_CLEAN_SESSIONS",
        ),
        (
            _below(evidence.paper_standard_clean_sessions, 20),
            "PAPER_STANDARD_CLEAN_SESSIONS",
        ),
        (
            _below(evidence.paper_total_clean_sessions, 40),
            "PAPER_TOTAL_CLEAN_SESSIONS",
        ),
        (
            _below(evidence.paper_reconciled_lifecycles, 100),
            "PAPER_RECONCILED_LIFECYCLES",
        ),
        (
            evidence.owner_scoped_exit_ratio != Decimal("1"),
            "OWNER_SCOPED_EXIT_RATIO",
        ),
        (
            _below(evidence.paper_mid_position_restart_drills, 3),
            "PAPER_MID_POSITION_RESTART_DRILLS",
        ),
        (
            evidence.single_symbol_positive_contribution is None
            or evidence.single_symbol_positive_contribution > Decimal("0.40"),
            "SINGLE_SYMBOL_POSITIVE_CONTRIBUTION",
        ),
        (
            _not_true(evidence.positive_without_best_three_sessions),
            "POSITIVE_WITHOUT_BEST_THREE_SESSIONS",
        ),
    )
    failures = [reason for failed, reason in checks if failed]
    for name in (
        "execution_violations",
        "duplicate_orders",
        "unowned_orders_or_positions",
        "unresolved_intents",
        "reconciliation_discrepancies",
        "risk_limit_violations",
        "endpoint_violations",
    ):
        if _not_zero(getattr(evidence, name)):
            failures.append(name.upper())
    return failures


def _continuing_live_failures(
    evidence: LadderEvidence, target: AutonomyStage
) -> list[str]:
    failures: list[str] = []
    checks = (
        (
            _not_positive(evidence.live_stressed_expectancy),
            "LIVE_STRESSED_EXPECTANCY",
        ),
        (
            _not_positive(evidence.live_severe_expectancy),
            "LIVE_SEVERE_EXPECTANCY",
        ),
        (
            _not_positive(evidence.live_expectancy_lower_95),
            "LIVE_EXPECTANCY_LOWER_95",
        ),
        (
            _not_true(evidence.live_positive_without_best_three_sessions),
            "LIVE_POSITIVE_WITHOUT_BEST_THREE_SESSIONS",
        ),
        (
            evidence.live_max_single_session_positive_contribution is None
            or evidence.live_max_single_session_positive_contribution
            > Decimal("0.20"),
            "LIVE_MAX_SINGLE_SESSION_CONTRIBUTION",
        ),
        (
            evidence.live_top_five_sessions_positive_contribution is None
            or evidence.live_top_five_sessions_positive_contribution
            > Decimal("0.60"),
            "LIVE_TOP_FIVE_SESSION_CONTRIBUTION",
        ),
        (
            evidence.live_max_single_symbol_positive_contribution is None
            or evidence.live_max_single_symbol_positive_contribution
            > Decimal("0.40"),
            "LIVE_MAX_SINGLE_SYMBOL_CONTRIBUTION",
        ),
        (
            evidence.live_owner_scoped_exit_ratio != Decimal("1"),
            "LIVE_OWNER_SCOPED_EXIT_RATIO",
        ),
        (
            _not_true(evidence.live_terminal_agreement_exact),
            "LIVE_TERMINAL_AGREEMENT",
        ),
        (
            _not_true(evidence.live_slippage_within_severe_envelope),
            "LIVE_SLIPPAGE_ENVELOPE",
        ),
        (
            _not_true(evidence.live_latency_within_severe_envelope),
            "LIVE_LATENCY_ENVELOPE",
        ),
        (
            _not_true(evidence.live_reject_within_severe_envelope),
            "LIVE_REJECT_ENVELOPE",
        ),
        (
            _not_true(evidence.live_cancel_within_severe_envelope),
            "LIVE_CANCEL_ENVELOPE",
        ),
        (
            _not_true(evidence.live_partial_fill_within_severe_envelope),
            "LIVE_PARTIAL_FILL_ENVELOPE",
        ),
    )
    failures.extend(reason for failed, reason in checks if failed)

    minimum_profit_factor = (
        Decimal("1.20")
        if target is AutonomyStage.LIVE_AUTONOMOUS_CEILING
        else Decimal("1.10")
    )
    maximum_drawdown = {
        AutonomyStage.LIVE_CANARY: Decimal("0.005"),
        AutonomyStage.LIVE_BOUNDED: Decimal("0.01"),
        AutonomyStage.LIVE_AUTONOMOUS_CEILING: Decimal("0.02"),
    }[target]
    if _below(evidence.live_stressed_profit_factor, minimum_profit_factor):
        failures.append("LIVE_STRESSED_PROFIT_FACTOR")
    if (
        evidence.stage_drawdown_fraction is None
        or evidence.stage_drawdown_fraction > maximum_drawdown
    ):
        failures.append("STAGE_MAX_DRAWDOWN")
    return failures


def _transition_failures(
    current: AutonomyStage,
    target: AutonomyStage,
    evidence: LadderEvidence,
    *,
    now_utc: datetime,
) -> tuple[str, ...]:
    failures: list[str] = []
    for name, reason in (
        ("account_status_healthy", "ACCOUNT_STATUS_HEALTHY"),
        ("buying_power_healthy", "BUYING_POWER_HEALTHY"),
        ("intraday_margin_healthy", "INTRADAY_MARGIN_HEALTHY"),
        ("credential_scope_isolated", "CREDENTIAL_SCOPE_ISOLATED"),
    ):
        if getattr(evidence, name) is not True:
            failures.append(reason)
    failures.extend(_historical_failures(evidence))
    if target in STAGE_ORDER[2:]:
        failures.extend(_shadow_failures(evidence))
    if target in STAGE_ORDER[3:]:
        failures.extend(_paper_canary_failures(evidence))
    if target in STAGE_ORDER[4:]:
        failures.extend(_paper_eligibility_failures(evidence))
    if target in STAGE_ORDER[5:]:
        if _not_true(evidence.dedicated_live_account_manually_enrolled):
            failures.append("DEDICATED_LIVE_ACCOUNT_MANUAL_ENROLLMENT")
        if (
            evidence.live_enrollment_attestation_sha256 is None
            or not _SHA256_RE.fullmatch(
                evidence.live_enrollment_attestation_sha256
            )
        ):
            failures.append("LIVE_ENROLLMENT_ATTESTATION")
        if _not_true(evidence.live_preflight_verified):
            failures.append("LIVE_PREFLIGHT_VERIFIED")
        if (
            evidence.live_preflight_attestation_sha256 is None
            or not _SHA256_RE.fullmatch(
                evidence.live_preflight_attestation_sha256
            )
        ):
            failures.append("LIVE_PREFLIGHT_ATTESTATION")
        if (
            evidence.live_preflight_observed_at_utc is None
            or evidence.live_preflight_observed_at_utc > now_utc
            or now_utc - evidence.live_preflight_observed_at_utc
            > timedelta(minutes=15)
        ):
            failures.append("LIVE_PREFLIGHT_STALE")
        for value, reason in (
            (evidence.live_account_unrestricted, "LIVE_ACCOUNT_UNRESTRICTED"),
            (evidence.live_account_flat, "LIVE_ACCOUNT_FLAT"),
            (evidence.live_exact_reconciliation, "LIVE_EXACT_RECONCILIATION"),
            (
                evidence.fixed_future_endpoint_verified,
                "FIXED_FUTURE_ENDPOINT_VERIFIED",
            ),
            (
                evidence.live_buying_power_positive,
                "LIVE_BUYING_POWER_POSITIVE",
            ),
            (
                evidence.live_intraday_margin_positive,
                "LIVE_INTRADAY_MARGIN_POSITIVE",
            ),
            (
                evidence.live_paper_account_isolated,
                "LIVE_PAPER_ACCOUNT_ISOLATED",
            ),
            (
                evidence.live_credentials_isolated,
                "LIVE_CREDENTIALS_ISOLATED",
            ),
            (
                evidence.live_credentials_minimum_scope,
                "LIVE_CREDENTIALS_MINIMUM_SCOPE",
            ),
            (evidence.live_database_isolated, "LIVE_DATABASE_ISOLATED"),
            (evidence.live_lease_isolated, "LIVE_LEASE_ISOLATED"),
            (evidence.live_process_isolated, "LIVE_PROCESS_ISOLATED"),
            (evidence.live_lease_healthy, "LIVE_LEASE_HEALTHY"),
        ):
            if value is not True:
                failures.append(reason)
        if evidence.live_open_orders != 0:
            failures.append("LIVE_OPEN_ORDERS_ZERO")
        if evidence.live_unresolved_intents != 0:
            failures.append("LIVE_UNRESOLVED_INTENTS_ZERO")
        if evidence.fixed_future_endpoint_proof_sha256 is None:
            failures.append("FIXED_FUTURE_ENDPOINT_PROOF")
    if target in STAGE_ORDER[6:]:
        failures.extend(_continuing_live_failures(evidence, target))
        minimum_sessions, minimum_lifecycles = {
            AutonomyStage.LIVE_CANARY: (20, 20),
            AutonomyStage.LIVE_BOUNDED: (60, 70),
            AutonomyStage.LIVE_AUTONOMOUS_CEILING: (120, 170),
        }[target]
        if _below(evidence.live_clean_sessions, minimum_sessions):
            failures.append("LIVE_CLEAN_SESSIONS")
        if _below(evidence.live_reconciled_lifecycles, minimum_lifecycles):
            failures.append("LIVE_RECONCILED_LIFECYCLES")
    return tuple(dict.fromkeys(failures))


_HISTORICAL_REQUIRED_FIELDS = (
    "gate_zero_verified",
    "historical_gate_passed",
    "gate_one_integrity_verified",
    "historical_oos_sessions",
    "historical_untouched_sessions",
    "historical_chronological_folds",
    "historical_distinct_symbols",
    "historical_opportunities",
    "random_baseline_seed_count",
    "positive_regime_slice_count",
    "base_trade_count",
    "stressed_trade_count",
    "severe_trade_count",
    "base_expectancy",
    "stressed_expectancy",
    "severe_expectancy",
    "expectancy_lower_95",
    "paired_stressed_lower_95",
    "base_profit_factor",
    "stressed_profit_factor",
    "severe_profit_factor",
    "historical_max_drawdown_fraction",
    "max_single_session_positive_contribution",
    "top_five_sessions_positive_contribution",
    "max_single_symbol_positive_contribution",
    "minimum_populated_slice_profit_factor",
    "parameter_perturbation_positive_ratio",
    "historical_baselines_passed",
    "random_baseline_percentile_exceeded",
    "historical_not_dominated",
    "positive_without_best_session",
    "false_positive_bound_passed",
    "median_parameter_perturbation_positive",
    "latency_sensitivity_passed",
    "frozen_specification_untuned",
    "documented_anomaly_veto",
)
_SHADOW_REQUIRED_FIELDS = (
    "gate_two_integrity_verified",
    "shadow_consecutive_sessions",
    "shadow_distinct_symbols",
    "shadow_terminal_decisions",
    "deterministic_replay_ratio",
    "fresh_quote_ratio",
    "planned_minute_coverage_ratio",
    "decision_latency_p95_seconds",
    "decision_latency_p99_seconds",
    "shadow_restart_drills",
    "shadow_stressed_expectancy",
    "shadow_severe_expectancy",
    "shadow_paired_stressed_expectancy",
    "shadow_minimum_populated_slice_profit_factor",
    "shadow_concentration_retained",
    "shadow_missing_decisions",
    "shadow_duplicate_opportunities",
    "shadow_unresolved_data_gaps",
    "credential_disclosures",
    "shadow_broker_clients",
    "shadow_broker_order_ids",
    "shadow_order_submissions",
    "shadow_cancellations",
    "shadow_replacements",
    "shadow_position_mutations",
)
_PAPER_STANDARD_REQUIRED_FIELDS = (
    "paper_gate_integrity_verified",
    "paper_canary_clean_sessions",
    "paper_closed_owner_scoped_trades",
    "paper_retained_no_trade_sessions",
    "paper_unresolved_integrity_violations",
    "complete_session_reports",
    "paper_canary_hard_daily_limit_breaches",
    "strategy_specification_unchanged",
    "separate_paper_and_stressed_shadow_results",
    "live_endpoint_reachable",
    "paper_lifecycle_validated",
    "execution_violations",
)
_PAPER_ELIGIBILITY_REQUIRED_FIELDS = (
    "paper_standard_clean_sessions",
    "paper_total_clean_sessions",
    "paper_reconciled_lifecycles",
    "paper_mid_position_restart_drills",
    "owner_scoped_exit_ratio",
    "single_symbol_positive_contribution",
    "positive_without_best_three_sessions",
    "duplicate_orders",
    "unowned_orders_or_positions",
    "unresolved_intents",
    "reconciliation_discrepancies",
    "risk_limit_violations",
    "endpoint_violations",
)
_LIVE_MICRO_REQUIRED_FIELDS = (
    "dedicated_live_account_manually_enrolled",
    "live_enrollment_attestation_sha256",
    "live_account_unrestricted",
    "live_account_flat",
    "live_open_orders",
    "live_unresolved_intents",
    "live_exact_reconciliation",
    "fixed_future_endpoint_verified",
    "fixed_future_endpoint_proof_sha256",
    "live_buying_power_positive",
    "live_intraday_margin_positive",
    "live_paper_account_isolated",
    "live_credentials_isolated",
    "live_credentials_minimum_scope",
    "live_database_isolated",
    "live_lease_isolated",
    "live_process_isolated",
    "live_lease_healthy",
    "live_preflight_verified",
    "live_preflight_attestation_sha256",
    "live_preflight_observed_at_utc",
)
_LIVE_PERFORMANCE_REQUIRED_FIELDS = (
    "live_clean_sessions",
    "live_reconciled_lifecycles",
    "live_stressed_expectancy",
    "live_severe_expectancy",
    "live_expectancy_lower_95",
    "live_stressed_profit_factor",
    "live_max_single_session_positive_contribution",
    "live_top_five_sessions_positive_contribution",
    "live_max_single_symbol_positive_contribution",
    "stage_drawdown_fraction",
    "live_positive_without_best_three_sessions",
    "live_owner_scoped_exit_ratio",
    "live_terminal_agreement_exact",
    "live_slippage_within_severe_envelope",
    "live_latency_within_severe_envelope",
    "live_reject_within_severe_envelope",
    "live_cancel_within_severe_envelope",
    "live_partial_fill_within_severe_envelope",
)
_GENERAL_HEALTH_REQUIRED_FIELDS = (
    "account_status_healthy",
    "buying_power_healthy",
    "intraday_margin_healthy",
    "credential_scope_isolated",
)


def _required_fields_for_target(target: AutonomyStage | None) -> tuple[str, ...]:
    if target is None or target is AutonomyStage.NO_TRADE:
        return ()
    fields: list[str] = list(_GENERAL_HEALTH_REQUIRED_FIELDS)
    fields.extend(_HISTORICAL_REQUIRED_FIELDS)
    if target in STAGE_ORDER[2:]:
        fields.extend(_SHADOW_REQUIRED_FIELDS)
    if target in STAGE_ORDER[3:]:
        fields.extend(_PAPER_STANDARD_REQUIRED_FIELDS)
    if target in STAGE_ORDER[4:]:
        fields.extend(_PAPER_ELIGIBILITY_REQUIRED_FIELDS)
    if target in STAGE_ORDER[5:]:
        fields.extend(_LIVE_MICRO_REQUIRED_FIELDS)
    if target in STAGE_ORDER[6:]:
        fields.extend(_LIVE_PERFORMANCE_REQUIRED_FIELDS)
    return tuple(dict.fromkeys(fields))


def _missing_required_fields(
    evidence: LadderEvidence, target: AutonomyStage | None
) -> tuple[str, ...]:
    return tuple(
        name
        for name in _required_fields_for_target(target)
        if getattr(evidence, name) is None
    )


def _gate_catalog(
    evidence: LadderEvidence,
    target: AutonomyStage | None,
    *,
    now_utc: datetime,
) -> tuple[str, ...]:
    if target is None or target is AutonomyStage.NO_TRADE:
        return ()
    cleared = {
        name: None
        for name in _required_fields_for_target(target)
        if name not in {"documented_anomaly_veto"}
    }
    null_evidence = replace(evidence, **cleared)
    return _transition_failures(
        ADJACENT_DEMOTION.get(target, AutonomyStage.NO_TRADE),
        target,
        null_evidence,
        now_utc=now_utc,
    )


def _criterion_accounting(
    *,
    evidence: LadderEvidence | None,
    current_stage: AutonomyStage,
    target: AutonomyStage | None,
    now_utc: datetime,
    continuity_failures: tuple[str, ...],
    integrity_failures: tuple[str, ...],
    inherited_failures: tuple[str, ...],
    target_failures: tuple[str, ...],
    hard_safety_reasons: tuple[str, ...],
    paper_drawdown: Decimal | None,
    live_drawdown_triggered: bool,
    rolling_integrity_failures: tuple[str, ...],
    rolling_performance_failed: bool,
    three_degraded_sessions: bool,
    paper_recovery_active: bool,
    daily_hard_breach: bool,
    daily_lock_active: bool,
    daily_soft_breach: bool,
    ordinary_degradation: bool,
    paper_half_risk: bool,
    adjacent_request_valid: bool,
    anomaly_veto_active: bool,
    exit_recommendation: ExitRecommendation,
) -> tuple[CriterionResult, ...]:
    requirement = f"FROZEN_POLICY_SHA256:{AUTONOMY_LADDER_V1_POLICY_SHA256}"
    results: list[CriterionResult] = []
    names: set[str] = set()

    def add(
        criterion: str,
        passed: bool,
        rule: str,
        observed: object,
    ) -> None:
        if criterion in names:
            raise AutonomyLadderError(
                f"duplicate criterion accounting entry: {criterion}"
            )
        names.add(criterion)
        results.append(
            CriterionResult(
                criterion,
                passed,
                rule,
                canonical_json(observed),
            )
        )

    add(
        "CONTINUITY_CONTRACT",
        not continuity_failures,
        "VERIFIED_GENESIS_OR_EXACT_PRIOR_RECEIPT_CHAIN",
        continuity_failures,
    )
    add(
        "EVIDENCE_INTEGRITY",
        not integrity_failures,
        requirement,
        integrity_failures,
    )
    add(
        "CURRENT_STAGE_INHERITED_GATES",
        not inherited_failures,
        requirement,
        inherited_failures,
    )
    hard_set = set(hard_safety_reasons)
    if evidence is not None:
        hard_catalog = (
            (
                "INTEGRITY_PASSED",
                evidence.integrity_passed is True,
                evidence.integrity_passed,
            ),
            (
                "ENDPOINT_CERTAIN",
                evidence.endpoint_certain is True,
                evidence.endpoint_certain,
            ),
            (
                "LIVE_ROUTE_ABSENT",
                evidence.live_route_present is False,
                evidence.live_route_present,
            ),
            (
                "MATERIAL_CAUSAL_FEED_CLEAR",
                evidence.material_causal_feed_failure is False,
                evidence.material_causal_feed_failure,
            ),
            (
                "ACCOUNT_STATUS_HEALTHY",
                evidence.account_status_healthy is True,
                evidence.account_status_healthy,
            ),
            (
                "BUYING_POWER_HEALTHY",
                evidence.buying_power_healthy is True,
                evidence.buying_power_healthy,
            ),
            (
                "INTRADAY_MARGIN_HEALTHY",
                evidence.intraday_margin_healthy is True,
                evidence.intraday_margin_healthy,
            ),
            (
                "CREDENTIAL_SCOPE_ISOLATED",
                evidence.credential_scope_isolated is True,
                evidence.credential_scope_isolated,
            ),
            (
                "UNKNOWN_ORDERS_ZERO",
                evidence.unknown_orders == 0,
                evidence.unknown_orders,
            ),
            (
                "UNOWNED_ORDERS_OR_POSITIONS_ZERO",
                evidence.unowned_orders_or_positions == 0,
                evidence.unowned_orders_or_positions,
            ),
            (
                "RECONCILIATION_DISCREPANCIES_ZERO",
                evidence.reconciliation_discrepancies == 0,
                evidence.reconciliation_discrepancies,
            ),
            (
                "DUPLICATE_ORDERS_ZERO",
                evidence.duplicate_orders == 0,
                evidence.duplicate_orders,
            ),
            (
                "UNRESOLVED_INTENTS_ZERO",
                evidence.unresolved_intents == 0,
                evidence.unresolved_intents,
            ),
            (
                "HARD_SAFETY_VIOLATIONS_ZERO",
                evidence.hard_safety_violations == 0,
                evidence.hard_safety_violations,
            ),
            (
                "RISK_LIMIT_VIOLATIONS_ZERO",
                evidence.risk_limit_violations == 0,
                evidence.risk_limit_violations,
            ),
            (
                "ENDPOINT_VIOLATIONS_ZERO",
                evidence.endpoint_violations == 0,
                evidence.endpoint_violations,
            ),
            (
                "CREDENTIAL_DISCLOSURES_ZERO",
                evidence.credential_disclosures == 0,
                evidence.credential_disclosures,
            ),
        )
        for name, passed, observed in hard_catalog:
            add(
                f"HARD_SAFETY::{name}",
                passed,
                "FAIL_CLOSED_EXACT_OPERATIONAL_SAFETY",
                observed,
            )
        if current_stage in STAGE_ORDER[5:]:
            live_hard_catalog = (
                (
                    "LIVE_ACCOUNT_UNRESTRICTED",
                    evidence.live_account_unrestricted is True,
                    evidence.live_account_unrestricted,
                ),
                (
                    "LIVE_ACCOUNT_FLAT",
                    evidence.live_account_flat is True,
                    evidence.live_account_flat,
                ),
                (
                    "LIVE_EXACT_RECONCILIATION",
                    evidence.live_exact_reconciliation is True,
                    evidence.live_exact_reconciliation,
                ),
                (
                    "FIXED_FUTURE_ENDPOINT_VERIFIED",
                    evidence.fixed_future_endpoint_verified is True,
                    evidence.fixed_future_endpoint_verified,
                ),
                (
                    "LIVE_BUYING_POWER_POSITIVE",
                    evidence.live_buying_power_positive is True,
                    evidence.live_buying_power_positive,
                ),
                (
                    "LIVE_INTRADAY_MARGIN_POSITIVE",
                    evidence.live_intraday_margin_positive is True,
                    evidence.live_intraday_margin_positive,
                ),
                (
                    "LIVE_PAPER_ACCOUNT_ISOLATED",
                    evidence.live_paper_account_isolated is True,
                    evidence.live_paper_account_isolated,
                ),
                (
                    "LIVE_CREDENTIALS_ISOLATED",
                    evidence.live_credentials_isolated is True,
                    evidence.live_credentials_isolated,
                ),
                (
                    "LIVE_CREDENTIALS_MINIMUM_SCOPE",
                    evidence.live_credentials_minimum_scope is True,
                    evidence.live_credentials_minimum_scope,
                ),
                (
                    "LIVE_DATABASE_ISOLATED",
                    evidence.live_database_isolated is True,
                    evidence.live_database_isolated,
                ),
                (
                    "LIVE_LEASE_ISOLATED",
                    evidence.live_lease_isolated is True,
                    evidence.live_lease_isolated,
                ),
                (
                    "LIVE_PROCESS_ISOLATED",
                    evidence.live_process_isolated is True,
                    evidence.live_process_isolated,
                ),
                (
                    "LIVE_LEASE_HEALTHY",
                    evidence.live_lease_healthy is True,
                    evidence.live_lease_healthy,
                ),
                (
                    "LIVE_OPEN_ORDERS_ZERO",
                    evidence.live_open_orders == 0,
                    evidence.live_open_orders,
                ),
                (
                    "LIVE_UNRESOLVED_INTENTS_ZERO",
                    evidence.live_unresolved_intents == 0,
                    evidence.live_unresolved_intents,
                ),
            )
            for name, passed, observed in live_hard_catalog:
                add(
                    f"HARD_SAFETY::{name}",
                    passed,
                    "CURRENT_LIVE_STAGE_OPERATIONAL_SAFETY",
                    observed,
                )
        for reason in sorted(hard_set):
            add(
                f"HARD_SAFETY_REASON::{reason}",
                False,
                "NO_HARD_SAFETY_REASON_MAY_BE_PRESENT",
                reason,
            )
    add(
        "PAPER_DRAWDOWN_5_PERCENT_SAFE_DISABLE",
        not (
            paper_drawdown is not None
            and paper_drawdown >= Decimal("0.05")
        ),
        "PAPER_DRAWDOWN_LT_0.05",
        paper_drawdown,
    )
    add(
        "LIVE_STAGE_DRAWDOWN",
        not live_drawdown_triggered,
        "CURRENT_LIVE_STAGE_DRAWDOWN_BELOW_HARD_LIMIT",
        live_drawdown_triggered,
    )
    add(
        "ROLLING_EVIDENCE_INTEGRITY",
        not rolling_integrity_failures,
        "MOST_RECENT_EXACT_ROLLING_WINDOW",
        rolling_integrity_failures,
    )
    add(
        "ROLLING_PERFORMANCE",
        not rolling_performance_failed,
        "POSITIVE_EXPECTANCY_AND_PROFIT_FACTOR_GTE_1",
        rolling_performance_failed,
    )
    add(
        "THREE_CONSECUTIVE_DEGRADED_SESSIONS",
        not three_degraded_sessions,
        "CONSECUTIVE_DEGRADED_SESSIONS_LT_3",
        None if evidence is None else evidence.consecutive_degraded_sessions,
    )
    add(
        "PAPER_DRAWDOWN_RECOVERY_LATCH",
        not paper_recovery_active,
        "FIVE_LATER_DISTINCT_CLEAN_RECONCILED_CLOSED_SESSIONS",
        {
            "active": paper_recovery_active,
            "sessions": (
                ()
                if evidence is None
                else evidence.paper_drawdown_recovery_session_ids
            ),
        },
    )
    add(
        "DAILY_HARD_LOSS_LOCK",
        not daily_hard_breach and not daily_lock_active,
        "PROJECTED_LOSS_LT_EQUITY_TIMES_HARD_THRESHOLD",
        {
            "current_breach": daily_hard_breach,
            "receipt_carried_lock": daily_lock_active,
        },
    )
    add(
        "PAPER_STANDARD_SOFT_DAILY_LOSS_BLOCK",
        not daily_soft_breach,
        "PROJECTED_LOSS_LT_EQUITY_TIMES_0.0075",
        daily_soft_breach,
    )
    add(
        "ORDINARY_DATA_DEGRADATION",
        not ordinary_degradation,
        "HEALTHY_FEED_AND_ZERO_DEGRADED_SESSION_COUNT",
        {
            "data_feed_healthy": (
                None if evidence is None else evidence.data_feed_healthy
            ),
            "consecutive_degraded_sessions": (
                None
                if evidence is None
                else evidence.consecutive_degraded_sessions
            ),
        },
    )
    add(
        "PAPER_DRAWDOWN_2_PERCENT_RISK_REDUCTION",
        not paper_half_risk,
        "PAPER_DRAWDOWN_LT_0.02",
        paper_drawdown,
    )
    add(
        "ADJACENT_TRANSITION_REQUEST",
        adjacent_request_valid,
        "REQUEST_IS_OMITTED_OR_EXACTLY_ADJACENT",
        adjacent_request_valid,
    )
    add(
        "DOCUMENTED_ANOMALY_VETO",
        not anomaly_veto_active,
        "DOCUMENTED_ANOMALY_VETO_IS_EXACTLY_FALSE",
        None if evidence is None else evidence.documented_anomaly_veto,
    )
    add(
        "EXIT_RECOMMENDATION_SCOPE",
        exit_recommendation is ExitRecommendation.NONE,
        "ONLY_PROVEN_OWNED_EXPOSURE_MAY_RECEIVE_EXIT_RECOMMENDATION",
        {
            "recommendation": exit_recommendation,
            "proven_owned_exposure": (
                None if evidence is None else evidence.proven_owned_exposure
            ),
        },
    )
    if evidence is not None:
        if current_stage is not AutonomyStage.NO_TRADE:
            current_missing = set(
                _missing_required_fields(evidence, current_stage)
            )
            for name in _required_fields_for_target(current_stage):
                add(
                    f"CURRENT_STAGE_REQUIRED_FIELD::{name}",
                    name not in current_missing,
                    "PRESENT_AS_TYPED_DURABLE_EVIDENCE",
                    getattr(evidence, name),
                )
            current_failed = set(
                _transition_failures(
                    _demotion_target(current_stage),
                    current_stage,
                    evidence,
                    now_utc=now_utc,
                )
            )
            for criterion in _gate_catalog(
                evidence,
                current_stage,
                now_utc=now_utc,
            ):
                add(
                    f"INHERITED_GATE::{criterion}",
                    criterion not in current_failed,
                    requirement,
                    f"EVIDENCE_SHA256:{evidence.evidence_sha256}",
                )
        missing = set(_missing_required_fields(evidence, target))
        for name in _required_fields_for_target(target):
            add(
                f"REQUIRED_FIELD::{name}",
                name not in missing,
                "PRESENT_AS_TYPED_DURABLE_EVIDENCE",
                getattr(evidence, name),
            )
        failed = set(target_failures)
        for criterion in _gate_catalog(evidence, target, now_utc=now_utc):
            add(
                f"FROZEN_GATE::{criterion}",
                criterion not in failed,
                requirement,
                f"EVIDENCE_SHA256:{evidence.evidence_sha256}",
            )
    return tuple(results)


def _hard_safety_reasons(
    evidence: LadderEvidence,
    current_stage: AutonomyStage,
) -> tuple[str, ...]:
    reasons: list[str] = []
    if evidence.unknown_orders is None or evidence.unknown_orders > 0:
        reasons.append("UNKNOWN_ORDER")
    if (
        evidence.unowned_orders_or_positions is None
        or evidence.unowned_orders_or_positions > 0
    ):
        reasons.append("UNOWNED_ORDER_OR_POSITION")
    if (
        evidence.reconciliation_discrepancies is None
        or evidence.reconciliation_discrepancies > 0
    ):
        reasons.append("RECONCILIATION_DISCREPANCY")
    if evidence.duplicate_orders is None or evidence.duplicate_orders > 0:
        reasons.append("DUPLICATE_ORDER")
    if evidence.unresolved_intents is None or evidence.unresolved_intents > 0:
        reasons.append("UNRESOLVED_INTENT")
    for value, reason in (
        (evidence.integrity_passed, "INTEGRITY_FAILURE"),
        (evidence.endpoint_certain, "ENDPOINT_UNCERTAIN"),
        (evidence.account_status_healthy, "ACCOUNT_STATUS_ANOMALY"),
        (evidence.buying_power_healthy, "BUYING_POWER_ANOMALY"),
        (evidence.intraday_margin_healthy, "INTRADAY_MARGIN_ANOMALY"),
        (evidence.credential_scope_isolated, "CREDENTIAL_SCOPE_ANOMALY"),
    ):
        if value is not True:
            reasons.append(reason)
    if evidence.live_route_present is not False:
        reasons.append("LIVE_ROUTE_PRESENT_OR_UNVERIFIED")
    for name in (
        "hard_safety_violations",
        "risk_limit_violations",
        "endpoint_violations",
        "credential_disclosures",
    ):
        value = getattr(evidence, name)
        if value is None or value > 0:
            reasons.append(name.upper())
    if evidence.material_causal_feed_failure is not False:
        reasons.append("MATERIAL_CAUSAL_FEED_FAILURE_OR_UNVERIFIED")
    if current_stage in STAGE_ORDER[5:]:
        for value, reason in (
            (evidence.live_account_unrestricted, "ACCOUNT_STATUS_ANOMALY"),
            (evidence.live_account_flat, "LIVE_ACCOUNT_POSITION_ANOMALY"),
            (evidence.live_exact_reconciliation, "LIVE_RECONCILIATION_ANOMALY"),
            (
                evidence.fixed_future_endpoint_verified,
                "FUTURE_ENDPOINT_PROOF_ANOMALY",
            ),
            (evidence.live_buying_power_positive, "BUYING_POWER_ANOMALY"),
            (evidence.live_intraday_margin_positive, "INTRADAY_MARGIN_ANOMALY"),
            (evidence.live_paper_account_isolated, "ACCOUNT_SCOPE_ANOMALY"),
            (evidence.live_credentials_isolated, "CREDENTIAL_SCOPE_ANOMALY"),
            (
                evidence.live_credentials_minimum_scope,
                "CREDENTIAL_MINIMUM_SCOPE_ANOMALY",
            ),
            (evidence.live_database_isolated, "DATABASE_SCOPE_ANOMALY"),
            (evidence.live_lease_isolated, "LEASE_SCOPE_ANOMALY"),
            (evidence.live_process_isolated, "PROCESS_SCOPE_ANOMALY"),
            (evidence.live_lease_healthy, "LEASE_HEALTH_ANOMALY"),
        ):
            if value is not True:
                reasons.append(reason)
        if evidence.live_open_orders != 0:
            reasons.append("LIVE_OPEN_ORDER_ANOMALY")
        if evidence.live_unresolved_intents != 0:
            reasons.append("LIVE_UNRESOLVED_INTENT_ANOMALY")
    return tuple(dict.fromkeys(reasons))


def _demotion_target(current: AutonomyStage) -> AutonomyStage:
    return ADJACENT_DEMOTION.get(current, AutonomyStage.NO_TRADE)


def _rolling_profit_factor(
    gross_profit: Decimal,
    gross_loss: Decimal,
) -> Decimal:
    context = Context(
        prec=ROLLING_PROFIT_FACTOR_PRECISION,
        rounding=ROUND_HALF_EVEN,
        Emin=ROLLING_PROFIT_FACTOR_EMIN,
        Emax=ROLLING_PROFIT_FACTOR_EMAX,
        capitals=1,
        clamp=ROLLING_PROFIT_FACTOR_CLAMP,
        flags=[],
        traps=[],
    )
    return context.divide(gross_profit, gross_loss)


def _rolling_integrity_failures(
    current_stage: AutonomyStage, evidence: LadderEvidence
) -> tuple[str, ...]:
    if current_stage not in STAGE_ORDER[5:]:
        return ()
    matured = evidence.rolling_live_matured_lifecycles
    if matured is None:
        return ("ROLLING_LIFECYCLE_COUNT_MISSING",)
    if matured < 10:
        return ()
    expected_window = 30 if matured >= 30 else matured
    reasons: list[str] = []
    if evidence.rolling_window_lifecycles != expected_window:
        reasons.append("ROLLING_WINDOW_COUNT_INVALID")
    if evidence.rolling_window_is_most_recent is not True:
        reasons.append("ROLLING_WINDOW_ORDER_INVALID")
    if evidence.rolling_stressed_expectancy is None:
        reasons.append("ROLLING_EXPECTANCY_MISSING")
    if evidence.rolling_gross_profit is None or evidence.rolling_gross_loss is None:
        reasons.append("ROLLING_PROFIT_LOSS_MISSING")
    elif evidence.rolling_gross_loss == _ZERO:
        if evidence.rolling_gross_profit > _ZERO:
            if evidence.rolling_stressed_profit_factor is not None:
                reasons.append("ZERO_LOSS_PROFIT_FACTOR_MUST_BE_NULL")
        elif evidence.rolling_stressed_profit_factor is not None:
            reasons.append("ZERO_ZERO_PROFIT_FACTOR_MUST_BE_NULL")
    else:
        expected = _rolling_profit_factor(
            evidence.rolling_gross_profit,
            evidence.rolling_gross_loss,
        )
        if evidence.rolling_stressed_profit_factor != expected:
            reasons.append("ROLLING_PROFIT_FACTOR_MISMATCH")
    return tuple(reasons)


def _rolling_performance_failed(evidence: LadderEvidence) -> bool:
    matured = evidence.rolling_live_matured_lifecycles
    if matured is None or matured < 10:
        return False
    if (
        evidence.rolling_stressed_expectancy is None
        or evidence.rolling_gross_profit is None
        or evidence.rolling_gross_loss is None
    ):
        return True
    if evidence.rolling_stressed_expectancy <= _ZERO:
        return True
    if evidence.rolling_gross_loss == _ZERO:
        return evidence.rolling_gross_profit <= _ZERO
    return (
        _rolling_profit_factor(
            evidence.rolling_gross_profit,
            evidence.rolling_gross_loss,
        )
        < _ONE
    )


@dataclass(frozen=True, slots=True)
class _DailyState:
    hard_breach: bool
    soft_breach: bool
    hard_threshold_amount: Decimal | None
    soft_threshold_amount: Decimal | None
    lock_session_id: str | None
    lock_evidence_sha256: str | None
    lock_until_utc: datetime | None
    failures: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _RecoveryState:
    active: bool
    trigger_session_id: str | None
    trigger_evidence_sha256: str | None
    session_ids: tuple[str, ...]
    evidence_sha256: str | None
    failures: tuple[str, ...]


def _continuity_failures(
    *,
    current_stage: AutonomyStage,
    evidence: LadderEvidence,
    now_utc: datetime,
    previous_receipt_sha256: str | None,
    previous_receipt: TransitionReceipt | None,
) -> tuple[tuple[str, ...], str]:
    failures: list[str] = []
    explicit_hash: str | None = previous_receipt_sha256
    if explicit_hash is not None and not _SHA256_RE.fullmatch(explicit_hash):
        failures.append("PREVIOUS_RECEIPT_ARGUMENT_HASH_INVALID")
        explicit_hash = None
    effective_hash = (
        previous_receipt.receipt_sha256
        if isinstance(previous_receipt, TransitionReceipt)
        and _SHA256_RE.fullmatch(previous_receipt.receipt_sha256)
        else explicit_hash
        if explicit_hash is not None
        else ZERO_SHA256
    )
    if evidence.continuity_mode is ContinuityMode.TRUSTED_GENESIS:
        if current_stage is not AutonomyStage.NO_TRADE:
            failures.append("GENESIS_CURRENT_STAGE_NOT_NO_TRADE")
        if evidence.chain_sequence != 0:
            failures.append("GENESIS_SEQUENCE_NOT_ZERO")
        if evidence.authoritative_head_receipt_sha256 != ZERO_SHA256:
            failures.append("GENESIS_AUTHORITATIVE_HEAD_NOT_ZERO")
        if previous_receipt is not None:
            failures.append("GENESIS_PREVIOUS_RECEIPT_PRESENT")
        if explicit_hash not in (None, ZERO_SHA256):
            failures.append("GENESIS_PREVIOUS_HASH_NOT_ZERO")
        return tuple(dict.fromkeys(failures)), effective_hash

    if evidence.continuity_mode is not ContinuityMode.VERIFIED_PRIOR_RECEIPT:
        failures.append("CONTINUITY_MODE_INVALID_OR_MISSING")
    if previous_receipt is None:
        failures.append("VERIFIED_PREVIOUS_RECEIPT_OBJECT_MISSING")
        if explicit_hash not in (None, ZERO_SHA256):
            failures.append("HASH_ONLY_CONTINUITY_FORBIDDEN")
        return tuple(dict.fromkeys(failures)), effective_hash
    if not isinstance(previous_receipt, TransitionReceipt):
        raise AutonomyLadderError(
            "previous_receipt must be a TransitionReceipt when present"
        )
    if not previous_receipt.verify_hash():
        failures.append("PREVIOUS_RECEIPT_HASH_MISMATCH")
    if previous_receipt.receipt_sha256 == ZERO_SHA256:
        failures.append("PREVIOUS_RECEIPT_ZERO_HASH_FORBIDDEN")
    if previous_receipt.chain_continuity_verified is not True:
        failures.append("PREVIOUS_RECEIPT_CONTINUITY_NOT_VERIFIED")
    if (
        previous_receipt.policy_id != POLICY_ID
        or previous_receipt.policy_sha256
        != AUTONOMY_LADDER_V1_POLICY_SHA256
    ):
        failures.append("PREVIOUS_RECEIPT_POLICY_MISMATCH")
    if previous_receipt.chain_id != evidence.chain_id:
        failures.append("PREVIOUS_RECEIPT_CHAIN_ID_MISMATCH")
    if (
        evidence.chain_sequence is None
        or evidence.chain_sequence != previous_receipt.chain_sequence + 1
    ):
        failures.append("PREVIOUS_RECEIPT_SEQUENCE_MISMATCH")
    if (
        evidence.authoritative_head_receipt_sha256
        != previous_receipt.receipt_sha256
    ):
        failures.append("AUTHORITATIVE_HEAD_RECEIPT_MISMATCH")
    if previous_receipt.to_stage is not current_stage:
        failures.append("PREVIOUS_RECEIPT_STAGE_CHAIN_MISMATCH")
    if previous_receipt.evaluated_at_utc > now_utc:
        failures.append("PREVIOUS_RECEIPT_FROM_FUTURE")
    if previous_receipt.evaluated_at_utc > evidence.captured_at_utc:
        failures.append("PREVIOUS_RECEIPT_AFTER_EVIDENCE_CAPTURE")
    if (
        explicit_hash is not None
        and explicit_hash != previous_receipt.receipt_sha256
    ):
        failures.append("PREVIOUS_RECEIPT_ARGUMENT_MISMATCH")
    if any(
        (
            previous_receipt.runtime_activation_authorized,
            previous_receipt.broker_writes_authorized,
            previous_receipt.order_submission_authorized,
            previous_receipt.live_route_authorized,
        )
    ):
        failures.append("PREVIOUS_RECEIPT_AUTHORITY_INVALID")
    return tuple(dict.fromkeys(failures)), effective_hash


def _derive_daily_state(
    *,
    current_stage: AutonomyStage,
    evidence: LadderEvidence,
    now_utc: datetime,
    previous_receipt: TransitionReceipt | None,
    continuity_verified: bool,
) -> _DailyState:
    failures: list[str] = []
    ceiling = RISK_CEILINGS[current_stage]
    projected = evidence.projected_daily_loss_before_entry
    equity = evidence.daily_loss_risk_equity
    hard_amount = (
        None
        if ceiling.hard_daily_loss_pct is None or equity is None
        else _exact_multiply(equity, ceiling.hard_daily_loss_pct)
    )
    soft_amount = (
        None
        if ceiling.soft_daily_loss_pct is None or equity is None
        else _exact_multiply(equity, ceiling.soft_daily_loss_pct)
    )
    hard_breach = (
        projected is not None
        and hard_amount is not None
        and projected >= hard_amount
    )
    soft_breach = (
        projected is not None
        and soft_amount is not None
        and projected >= soft_amount
    )
    lock_session: str | None = None
    lock_evidence: str | None = None
    lock_until: datetime | None = None
    if (
        continuity_verified
        and previous_receipt is not None
        and previous_receipt.entry_lock_session_id is not None
        and previous_receipt.entry_lock_until_utc is not None
        and previous_receipt.entry_lock_until_utc > now_utc
    ):
        lock_session = previous_receipt.entry_lock_session_id
        lock_evidence = previous_receipt.entry_lock_evidence_sha256
        lock_until = previous_receipt.entry_lock_until_utc
        if evidence.evaluation_session_id != lock_session:
            failures.append("DAILY_LOSS_SESSION_SWAP_BEFORE_CLOSE")
        if evidence.evaluation_session_close_utc != lock_until:
            failures.append("DAILY_LOSS_CALENDAR_CLOSE_CHANGED")
    if hard_breach and lock_session is None:
        if (
            evidence.evaluation_session_id is None
            or evidence.evaluation_session_close_utc is None
            or evidence.evaluation_session_close_utc <= now_utc
        ):
            failures.append("DAILY_LOSS_LOCK_CLOSE_NOT_FUTURE")
        else:
            lock_session = evidence.evaluation_session_id
            lock_evidence = evidence.evidence_sha256
            lock_until = evidence.evaluation_session_close_utc
    if evidence.daily_loss_lock_session_id is not None:
        if (
            evidence.daily_loss_lock_session_id != lock_session
            or evidence.daily_loss_lock_evidence_sha256 != lock_evidence
        ):
            failures.append("DAILY_LOSS_LOCK_ATTESTATION_MISMATCH")
    return _DailyState(
        hard_breach=hard_breach,
        soft_breach=soft_breach,
        hard_threshold_amount=hard_amount,
        soft_threshold_amount=soft_amount,
        lock_session_id=lock_session,
        lock_evidence_sha256=lock_evidence,
        lock_until_utc=lock_until,
        failures=tuple(dict.fromkeys(failures)),
    )


def _derive_recovery_state(
    *,
    current_stage: AutonomyStage,
    evidence: LadderEvidence,
    now_utc: datetime,
    previous_receipt: TransitionReceipt | None,
    continuity_verified: bool,
) -> _RecoveryState:
    failures: list[str] = []
    paper_drawdown = (
        evidence.stage_drawdown_fraction
        if current_stage
        in (AutonomyStage.PAPER_CANARY, AutonomyStage.PAPER_STANDARD)
        else None
    )
    threshold_active = (
        paper_drawdown is not None
        and paper_drawdown >= Decimal("0.03")
    )
    input_ids = evidence.paper_drawdown_recovery_session_ids
    input_trigger_session = (
        evidence.paper_drawdown_recovery_trigger_session_id
    )
    input_trigger_evidence = (
        evidence.paper_drawdown_recovery_trigger_evidence_sha256
    )
    input_evidence = evidence.paper_drawdown_recovery_evidence_sha256
    prior = previous_receipt if continuity_verified else None

    if prior is not None and prior.paper_drawdown_recovery_active:
        trigger_session = (
            prior.paper_drawdown_recovery_trigger_session_id
        )
        trigger_evidence = (
            prior.paper_drawdown_recovery_trigger_evidence_sha256
        )
        prior_ids = prior.paper_drawdown_recovery_session_ids
        if (
            input_trigger_session != trigger_session
            or input_trigger_evidence != trigger_evidence
        ):
            failures.append("PAPER_DRAWDOWN_TRIGGER_STATE_CHANGED")
        if input_ids[: len(prior_ids)] != prior_ids:
            failures.append("PAPER_DRAWDOWN_RECOVERY_PREFIX_MISMATCH")
            session_ids = prior_ids
        else:
            session_ids = input_ids
        if current_stage not in (
            AutonomyStage.PAPER_CANARY,
            AutonomyStage.PAPER_STANDARD,
        ) and session_ids != prior_ids:
            failures.append("PAPER_DRAWDOWN_RECOVERY_ADVANCED_OUTSIDE_PAPER")
            session_ids = prior_ids
        if evidence.evaluation_session_id is not None:
            for session_id in session_ids[len(prior_ids) :]:
                if session_id > evidence.evaluation_session_id or (
                    session_id == evidence.evaluation_session_id
                    and (
                        evidence.evaluation_session_close_utc is None
                        or now_utc < evidence.evaluation_session_close_utc
                    )
                ):
                    failures.append(
                        "PAPER_DRAWDOWN_RECOVERY_SESSION_NOT_CLOSED"
                    )
        active = threshold_active or len(session_ids) < 5
        if evidence.paper_drawdown_recovery_active is not active:
            failures.append("PAPER_DRAWDOWN_RECOVERY_ACTIVE_MISMATCH")
        return _RecoveryState(
            active=active,
            trigger_session_id=trigger_session,
            trigger_evidence_sha256=trigger_evidence,
            session_ids=session_ids,
            evidence_sha256=input_evidence or prior.paper_drawdown_recovery_evidence_sha256,
            failures=tuple(dict.fromkeys(failures)),
        )

    prior_trigger_session = (
        None
        if prior is None
        else prior.paper_drawdown_recovery_trigger_session_id
    )
    prior_trigger_evidence = (
        None
        if prior is None
        else prior.paper_drawdown_recovery_trigger_evidence_sha256
    )
    prior_ids = (
        () if prior is None else prior.paper_drawdown_recovery_session_ids
    )
    if threshold_active:
        expected_trigger_session = evidence.evaluation_session_id
        if evidence.paper_drawdown_recovery_active is not True:
            failures.append("PAPER_DRAWDOWN_RECOVERY_NOT_LATCHED")
        if input_trigger_session != expected_trigger_session:
            failures.append("PAPER_DRAWDOWN_TRIGGER_SESSION_MISMATCH")
        if input_trigger_evidence is None:
            failures.append("PAPER_DRAWDOWN_TRIGGER_EVIDENCE_MISSING")
        if input_ids:
            failures.append("PAPER_DRAWDOWN_NEW_EPISODE_HAS_RECOVERY_SESSIONS")
        return _RecoveryState(
            active=True,
            trigger_session_id=expected_trigger_session,
            trigger_evidence_sha256=(
                input_trigger_evidence or evidence.evidence_sha256
            ),
            session_ids=(),
            evidence_sha256=input_evidence,
            failures=tuple(dict.fromkeys(failures)),
        )

    if prior is None:
        expected_trigger_session = None
        expected_trigger_evidence = None
        expected_ids: tuple[str, ...] = ()
    else:
        expected_trigger_session = prior_trigger_session
        expected_trigger_evidence = prior_trigger_evidence
        expected_ids = prior_ids
    if evidence.paper_drawdown_recovery_active is not False:
        failures.append("PAPER_DRAWDOWN_INACTIVE_STATE_MISMATCH")
    if (
        input_trigger_session != expected_trigger_session
        or input_trigger_evidence != expected_trigger_evidence
        or input_ids != expected_ids
    ):
        failures.append("PAPER_DRAWDOWN_RECOVERY_HISTORY_MISMATCH")
    return _RecoveryState(
        active=False,
        trigger_session_id=expected_trigger_session,
        trigger_evidence_sha256=expected_trigger_evidence,
        session_ids=expected_ids,
        evidence_sha256=(
            input_evidence
            if input_evidence is not None
            else None
            if prior is None
            else prior.paper_drawdown_recovery_evidence_sha256
        ),
        failures=tuple(dict.fromkeys(failures)),
    )


_ORDINARY_DEGRADATION_INHERITED_FAILURES = frozenset(
    {
        "DETERMINISTIC_REPLAY_RATIO",
        "FRESH_QUOTE_RATIO",
        "PLANNED_MINUTE_COVERAGE_RATIO",
        "DECISION_LATENCY_P95",
        "DECISION_LATENCY_P99",
        "SHADOW_MISSING_DECISIONS",
        "SHADOW_UNRESOLVED_DATA_GAPS",
    }
)
_RUNTIME_SAFETY_GATE_FAILURES = frozenset(
    {
        "ACCOUNT_STATUS_HEALTHY",
        "BUYING_POWER_HEALTHY",
        "INTRADAY_MARGIN_HEALTHY",
        "CREDENTIAL_SCOPE_ISOLATED",
        "DUPLICATE_ORDERS",
        "UNOWNED_ORDERS_OR_POSITIONS",
        "UNRESOLVED_INTENTS",
        "RECONCILIATION_DISCREPANCIES",
        "RISK_LIMIT_VIOLATIONS",
        "ENDPOINT_VIOLATIONS",
        "EXECUTION_VIOLATIONS",
    }
)


def evaluate_autonomy_ladder(
    *,
    current_stage: AutonomyStage,
    evidence: LadderEvidence | None,
    now_utc: datetime,
    requested_target: AutonomyStage | None = None,
    previous_receipt_sha256: str | None = None,
    previous_receipt: TransitionReceipt | None = None,
) -> TransitionReceipt:
    """Evaluate exactly one transition and return a non-activating receipt."""

    if not isinstance(current_stage, AutonomyStage):
        raise AutonomyLadderError("current_stage must be an AutonomyStage")
    now = _utc(now_utc, "now_utc")
    proposed_target = ADJACENT_PROMOTION.get(current_stage)
    continuity_failures: tuple[str, ...] = ()
    integrity_failures: tuple[str, ...] = ()
    inherited_failures: tuple[str, ...] = ()
    target_failures: tuple[str, ...] = ()
    effective_previous_hash = ZERO_SHA256
    hard_safety_reasons: tuple[str, ...] = ()
    paper_drawdown: Decimal | None = None
    live_drawdown_triggered = False
    rolling_failures: tuple[str, ...] = ()
    rolling_performance_failed = False
    three_degraded_sessions = False
    ordinary_degradation = False
    paper_half_risk = False
    adjacent_request_valid = (
        requested_target is None or requested_target is proposed_target
    )
    anomaly_veto_active = False
    daily_state = _DailyState(False, False, None, None, None, None, None, ())
    recovery_state = _RecoveryState(False, None, None, (), None, ())

    if evidence is None:
        integrity_failures = ("EVIDENCE_MISSING",)
    else:
        continuity_failures, effective_previous_hash = _continuity_failures(
            current_stage=current_stage,
            evidence=evidence,
            now_utc=now,
            previous_receipt_sha256=previous_receipt_sha256,
            previous_receipt=previous_receipt,
        )
        continuity_verified = not continuity_failures
        integrity = list(evidence.integrity_failures(now_utc=now))
        if evidence.stage_activation_stage is not current_stage:
            integrity.append("STAGE_ACTIVATION_ROLE_MISMATCH")
        if evidence.count_lineage_stage is not current_stage:
            integrity.append("COUNT_LINEAGE_ROLE_MISMATCH")
        if evidence.operational_health_stage is not current_stage:
            integrity.append("OPERATIONAL_HEALTH_ROLE_MISMATCH")
        if evidence.data_feed_healthy is None:
            integrity.append("DATA_FEED_HEALTH_MISSING")
        if evidence.material_causal_feed_failure is None:
            integrity.append("MATERIAL_FEED_STATUS_MISSING")
        if evidence.consecutive_degraded_sessions is None:
            integrity.append("DEGRADED_SESSION_COUNT_MISSING")
        elif evidence.material_causal_feed_failure is False:
            if (
                evidence.data_feed_healthy is True
                and evidence.consecutive_degraded_sessions != 0
            ) or (
                evidence.data_feed_healthy is False
                and evidence.consecutive_degraded_sessions == 0
            ):
                integrity.append("DEGRADED_FEED_STATE_CONFLICT")
        if current_stage in (
            AutonomyStage.PAPER_CANARY,
            AutonomyStage.PAPER_STANDARD,
            *STAGE_ORDER[5:],
        ) and evidence.stage_drawdown_fraction is None:
            integrity.append("CURRENT_STAGE_DRAWDOWN_MISSING")

        rolling_failures = _rolling_integrity_failures(
            current_stage,
            evidence,
        )
        integrity.extend(rolling_failures)
        daily_state = _derive_daily_state(
            current_stage=current_stage,
            evidence=evidence,
            now_utc=now,
            previous_receipt=previous_receipt,
            continuity_verified=continuity_verified,
        )
        recovery_state = _derive_recovery_state(
            current_stage=current_stage,
            evidence=evidence,
            now_utc=now,
            previous_receipt=previous_receipt,
            continuity_verified=continuity_verified,
        )
        integrity.extend(daily_state.failures)
        integrity.extend(recovery_state.failures)

        if current_stage is not AutonomyStage.NO_TRADE:
            inherited = _transition_failures(
                _demotion_target(current_stage),
                current_stage,
                evidence,
                now_utc=now,
            )
            inherited_failures = tuple(
                failure
                for failure in inherited
                if failure != "STAGE_MAX_DRAWDOWN"
                and failure not in _RUNTIME_SAFETY_GATE_FAILURES
                and not (
                    evidence.material_causal_feed_failure is False
                    and evidence.consecutive_degraded_sessions is not None
                    and evidence.consecutive_degraded_sessions >= 1
                    and failure
                    in _ORDINARY_DEGRADATION_INHERITED_FAILURES
                )
            )
        if proposed_target is not None:
            target_failures = _transition_failures(
                current_stage,
                proposed_target,
                evidence,
                now_utc=now,
            )
            for name in _missing_required_fields(evidence, proposed_target):
                integrity.append(f"TARGET_REQUIRED_FIELD_MISSING::{name}")

        integrity_failures = tuple(
            dict.fromkeys((*continuity_failures, *integrity))
        )
        hard_safety_reasons = _hard_safety_reasons(
            evidence,
            current_stage,
        )
        paper_drawdown = (
            evidence.stage_drawdown_fraction
            if current_stage
            in (AutonomyStage.PAPER_CANARY, AutonomyStage.PAPER_STANDARD)
            else None
        )
        if current_stage in STAGE_ORDER[5:]:
            live_limit = {
                AutonomyStage.LIVE_MICRO: Decimal("0.005"),
                AutonomyStage.LIVE_CANARY: Decimal("0.01"),
                AutonomyStage.LIVE_BOUNDED: Decimal("0.02"),
                AutonomyStage.LIVE_AUTONOMOUS_CEILING: Decimal("0.02"),
            }[current_stage]
            live_drawdown_triggered = (
                evidence.stage_drawdown_fraction is not None
                and evidence.stage_drawdown_fraction >= live_limit
            )
        rolling_performance_failed = (
            current_stage in STAGE_ORDER[5:]
            and _rolling_performance_failed(evidence)
        )
        three_degraded_sessions = (
            evidence.consecutive_degraded_sessions is not None
            and evidence.consecutive_degraded_sessions >= 3
        )
        ordinary_degradation = (
            evidence.data_feed_healthy is not True
            or (
                evidence.consecutive_degraded_sessions is not None
                and 1 <= evidence.consecutive_degraded_sessions < 3
            )
        )
        paper_half_risk = (
            paper_drawdown is not None
            and paper_drawdown >= Decimal("0.02")
        )
        anomaly_veto_active = evidence.documented_anomaly_veto is not False

    potential_exit_recommendation = (
        ExitRecommendation.EXIT_PROVEN_OWNED_EXPOSURE_ONLY
        if evidence is not None
        and hard_safety_reasons
        and evidence.proven_owned_exposure is True
        else ExitRecommendation.NONE
    )
    base_criteria = _criterion_accounting(
        evidence=evidence,
        current_stage=current_stage,
        target=proposed_target,
        now_utc=now,
        continuity_failures=continuity_failures,
        integrity_failures=integrity_failures,
        inherited_failures=inherited_failures,
        target_failures=target_failures,
        hard_safety_reasons=hard_safety_reasons,
        paper_drawdown=paper_drawdown,
        live_drawdown_triggered=live_drawdown_triggered,
        rolling_integrity_failures=rolling_failures,
        rolling_performance_failed=rolling_performance_failed,
        three_degraded_sessions=three_degraded_sessions,
        paper_recovery_active=recovery_state.active,
        daily_hard_breach=daily_state.hard_breach,
        daily_lock_active=daily_state.lock_session_id is not None,
        daily_soft_breach=daily_state.soft_breach,
        ordinary_degradation=ordinary_degradation,
        paper_half_risk=paper_half_risk,
        adjacent_request_valid=adjacent_request_valid,
        anomaly_veto_active=anomaly_veto_active,
        exit_recommendation=potential_exit_recommendation,
    )

    def emit(
        *,
        to_stage: AutonomyStage,
        decision: Decision,
        posture: RuntimePosture,
        reasons: tuple[str, ...],
        risk_multiplier: Decimal = Decimal("1"),
        exit_recommendation: ExitRecommendation = ExitRecommendation.NONE,
    ) -> TransitionReceipt:
        outcomes = tuple(
            CriterionResult(
                f"DECISION_OUTCOME::{reason}",
                reason == "ALL_FROZEN_GATES_PASSED",
                "OUTCOME_IS_ALL_FROZEN_GATES_PASSED",
                (
                    "SATISFIED"
                    if reason == "ALL_FROZEN_GATES_PASSED"
                    else "BLOCKER_TRIGGERED"
                ),
            )
            for reason in dict.fromkeys(reasons)
        )
        return _receipt(
            evidence=evidence,
            previous_receipt_sha256=effective_previous_hash,
            chain_continuity_verified=(
                evidence is not None and not continuity_failures
            ),
            now_utc=now,
            from_stage=current_stage,
            requested_target=requested_target,
            proposed_target=proposed_target,
            to_stage=to_stage,
            decision=decision,
            posture=posture,
            exit_recommendation=exit_recommendation,
            reasons=reasons,
            risk_multiplier=risk_multiplier,
            criterion_results=(*base_criteria, *outcomes),
            entry_lock_session_id=daily_state.lock_session_id,
            entry_lock_evidence_sha256=daily_state.lock_evidence_sha256,
            entry_lock_until_utc=daily_state.lock_until_utc,
            daily_hard_limit_breached=daily_state.hard_breach,
            daily_soft_limit_breached=daily_state.soft_breach,
            daily_hard_loss_threshold_amount=(
                daily_state.hard_threshold_amount
            ),
            daily_soft_loss_threshold_amount=(
                daily_state.soft_threshold_amount
            ),
            paper_drawdown_recovery_active=recovery_state.active,
            paper_drawdown_recovery_trigger_session_id=(
                recovery_state.trigger_session_id
            ),
            paper_drawdown_recovery_trigger_evidence_sha256=(
                recovery_state.trigger_evidence_sha256
            ),
            paper_drawdown_recovery_session_ids=recovery_state.session_ids,
            paper_drawdown_recovery_evidence_sha256=(
                recovery_state.evidence_sha256
            ),
        )

    if evidence is None:
        target = (
            AutonomyStage.NO_TRADE
            if current_stage is not AutonomyStage.NO_TRADE
            else current_stage
        )
        return emit(
            to_stage=target,
            decision=(
                Decision.DEMOTED
                if target is not current_stage
                else Decision.HELD
            ),
            posture=RuntimePosture.NO_TRADE,
            reasons=("EVIDENCE_MISSING",),
        )

    # 1. Chain/evidence integrity and already-earned gates fail closed first.
    if integrity_failures or inherited_failures:
        target = (
            AutonomyStage.NO_TRADE
            if current_stage is not AutonomyStage.NO_TRADE
            else current_stage
        )
        reasons = tuple(
            dict.fromkeys((*integrity_failures, *inherited_failures))
        )
        return emit(
            to_stage=target,
            decision=(
                Decision.DEMOTED
                if target is not current_stage
                else Decision.HELD
            ),
            posture=RuntimePosture.NO_TRADE,
            reasons=reasons,
        )

    # 2. Hard safety and material causal-feed failures outrank all requests.
    if hard_safety_reasons:
        target = (
            AutonomyStage.NO_TRADE
            if current_stage is not AutonomyStage.NO_TRADE
            else current_stage
        )
        exit_recommendation = potential_exit_recommendation
        posture = (
            RuntimePosture.EXIT_ONLY_RECOVERY
            if exit_recommendation
            is ExitRecommendation.EXIT_PROVEN_OWNED_EXPOSURE_ONLY
            else RuntimePosture.NO_TRADE
        )
        return emit(
            to_stage=target,
            decision=(
                Decision.DEMOTED
                if target is not current_stage
                else Decision.HELD
            ),
            posture=posture,
            exit_recommendation=exit_recommendation,
            reasons=hard_safety_reasons,
        )

    # 3. Five-percent paper drawdown is an immediate safe-disable.
    if paper_drawdown is not None and paper_drawdown >= Decimal("0.05"):
        return emit(
            to_stage=AutonomyStage.NO_TRADE,
            decision=Decision.DEMOTED,
            posture=RuntimePosture.NO_TRADE,
            reasons=("PAPER_DRAWDOWN_SAFE_DISABLED",),
        )

    # 4. Live drawdown demotes exactly one stage.
    if live_drawdown_triggered:
        return emit(
            to_stage=_demotion_target(current_stage),
            decision=Decision.DEMOTED,
            posture=RuntimePosture.NO_TRADE,
            reasons=("STAGE_DRAWDOWN_LIMIT_REACHED",),
        )

    # 5. Rolling live performance applies after ten matured lifecycles.
    if rolling_performance_failed:
        return emit(
            to_stage=AutonomyStage.LIVE_SHADOW,
            decision=Decision.DEMOTED,
            posture=RuntimePosture.NO_TRADE,
            reasons=("ROLLING_PERFORMANCE_FAILED",),
        )

    # 6. Three consecutive ordinary degraded sessions demote one stage.
    if three_degraded_sessions:
        return emit(
            to_stage=_demotion_target(current_stage),
            decision=(
                Decision.DEMOTED
                if current_stage is not AutonomyStage.NO_TRADE
                else Decision.HELD
            ),
            posture=RuntimePosture.NO_TRADE,
            reasons=("THREE_CONSECUTIVE_DEGRADED_SESSIONS",),
        )

    # 7. A paper drawdown episode remains latched through five later sessions.
    if recovery_state.active:
        return emit(
            to_stage=current_stage,
            decision=Decision.HELD,
            posture=RuntimePosture.NO_TRADE,
            reasons=("PAPER_DRAWDOWN_RECOVERY_NOT_COMPLETE",),
            risk_multiplier=Decimal("0"),
        )

    # 8. Hard loss is receipt-latched; the paper soft limit blocks entry only.
    if daily_state.lock_session_id is not None:
        return emit(
            to_stage=current_stage,
            decision=Decision.HELD,
            posture=RuntimePosture.NO_TRADE,
            reasons=(
                "DAILY_LOSS_LIMIT_REACHED"
                if daily_state.hard_breach
                else "DAILY_LOSS_SESSION_LOCK_ACTIVE",
            ),
        )
    if daily_state.soft_breach:
        return emit(
            to_stage=current_stage,
            decision=Decision.HELD,
            posture=RuntimePosture.NO_TRADE,
            reasons=("PAPER_STANDARD_SOFT_DAILY_LOSS_REACHED",),
        )

    # 9. One or two ordinary degraded sessions hold the current stage.
    if ordinary_degradation:
        return emit(
            to_stage=current_stage,
            decision=Decision.HELD,
            posture=RuntimePosture.NO_TRADE,
            reasons=("DATA_FEED_DEGRADED",),
        )

    # 10. The V8 two-percent paper drawdown multiplier survives later outcomes.
    risk_multiplier = Decimal("0.50") if paper_half_risk else Decimal("1")

    # 11. Invalid requests are considered only after more-severe outcomes.
    if not adjacent_request_valid:
        return emit(
            to_stage=current_stage,
            decision=Decision.REJECTED,
            posture=RuntimePosture.NO_TRADE,
            reasons=("NON_ADJACENT_TRANSITION_REJECTED",),
            risk_multiplier=risk_multiplier,
        )

    # A documented AI anomaly may veto but can never create authority.
    if anomaly_veto_active:
        return emit(
            to_stage=current_stage,
            decision=Decision.HELD,
            posture=RuntimePosture.NO_TRADE,
            reasons=("DOCUMENTED_ANOMALY_VETO_NOT_CLEARED",),
            risk_multiplier=risk_multiplier,
        )

    if proposed_target is None:
        return emit(
            to_stage=current_stage,
            decision=Decision.HELD,
            posture=RuntimePosture.NO_TRADE,
            reasons=("AUTONOMOUS_CEILING_REACHED",),
            risk_multiplier=risk_multiplier,
        )

    # 12. Present but below-threshold new-stage metrics hold; none are waived.
    if target_failures:
        return emit(
            to_stage=current_stage,
            decision=Decision.HELD,
            posture=RuntimePosture.NO_TRADE,
            reasons=target_failures,
            risk_multiplier=risk_multiplier,
        )

    return emit(
        to_stage=proposed_target,
        decision=Decision.PROMOTED,
        posture=RuntimePosture.NO_TRADE,
        reasons=("ALL_FROZEN_GATES_PASSED",),
        risk_multiplier=risk_multiplier,
    )


__all__ = (
    "ADJACENT_DEMOTION",
    "ADJACENT_PROMOTION",
    "APPROVAL_ORIGIN",
    "AUTHORITY_STAGES",
    "AUTONOMY_LADDER_V1_POLICY_SHA256",
    "AutonomyLadderError",
    "AutonomyStage",
    "BROKER_WRITES",
    "CURRENT_RUNTIME_ACTIVATION",
    "CriterionResult",
    "CLUSTER_ID",
    "ContinuityMode",
    "DAILY_LOSS_DENOMINATOR",
    "Decision",
    "EXECUTION_DIRECTION",
    "ExitRecommendation",
    "FIXED_EXECUTION_UNIVERSE",
    "LIVE_ROUTE",
    "LadderEvidence",
    "ORDER_SUBMISSION",
    "POLICY_ID",
    "POLICY_SCHEMA_VERSION",
    "PINNED_COST_BINDING_SHA256",
    "PINNED_COST_POLICY_ID",
    "PINNED_FEED_BINDING_SHA256",
    "PINNED_FEED_POLICY_ID",
    "PINNED_STRATEGY_MANIFEST_SHA256",
    "PINNED_STRATEGY_SPECIFICATION_SHA256",
    "PINNED_UNIVERSE_BINDING_SHA256",
    "PINNED_V8_RISK_MANIFEST_SHA256",
    "PINNED_V8_RISK_POLICY_SHA256",
    "RISK_CAPITAL_CEILING_SEMANTICS",
    "RISK_CEILINGS",
    "RISK_DENOMINATOR",
    "ROLLING_PROFIT_FACTOR_PRECISION",
    "ROLLING_PROFIT_FACTOR_ROUNDING",
    "ROLLING_PROFIT_FACTOR_EMIN",
    "ROLLING_PROFIT_FACTOR_EMAX",
    "ROLLING_PROFIT_FACTOR_CLAMP",
    "ROLLING_PROFIT_FACTOR_TRAPS",
    "RiskCeiling",
    "RuntimePosture",
    "SIZING_METHOD",
    "STAGE_ORDER",
    "STRATEGY_ID",
    "TRUSTED_EVIDENCE_AUTHORITY_ID",
    "TransitionReceipt",
    "ZERO_SHA256",
    "canonical_json",
    "canonical_sha256",
    "evaluate_autonomy_ladder",
)
