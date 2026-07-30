"""Broker-neutral V8 fixed-fractional risk sizing for Strategy V1.

This module is deliberately outside the validated broker executor.  It accepts
an already-proven deterministic strategy candidate, causal account/risk facts,
and an immutable risk policy.  It cannot construct a broker client or place,
replace, cancel, or close an order.

Percentage values are decimal fractions: ``Decimal("0.0010")`` is 0.10%.
The isolated maximum-$25 broker lifecycle is not represented here.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from enum import Enum
import hashlib
import re
from typing import Mapping

from .domain import canonical_json, finite_decimal, require_utc, stable_digest


UTC = timezone.utc
POLICY_ID = "PERCENT_EQUITY_RISK_V8"
DAY_STRATEGY_ID = "DAY_ORB_V1"
DETERMINISTIC_STRATEGY_ID = "ORB_30M_EXPIRY_5M_V1"
V8_UNIVERSE = ("SPY", "QQQ", "IWM", "DIA")
EQUITY_INDEX_CLUSTER = "US_EQUITY_INDEX"
BUYING_POWER_RESERVE_FACTOR = Decimal("0.90")
LEVERAGE_CAP = Decimal("1.0")
DEFAULT_MAX_SNAPSHOT_AGE = timedelta(seconds=5)
SWING_EXECUTION_AUTHORITY = "REGISTERED_PAPER_ONLY"
LIVE_MONEY_AUTHORITY = "STRUCTURALLY_FORBIDDEN"
# Reserve a small part of every exposure-denominated capacity so cents-level
# mark drift cannot make a just-filled order immediately exceed a strict cap.
# Registered policy percentages and the policy hash remain unchanged.
EXECUTION_DRIFT_HEADROOM_FACTOR = Decimal("0.995")


class PercentEquityRiskError(ValueError):
    """A policy, snapshot, request, or reservation failed closed."""


class RiskStage(str, Enum):
    PAPER_CANARY = "PAPER_CANARY"
    PAPER_STANDARD = "PAPER_STANDARD"


class RiskEntryAction(str, Enum):
    APPROVED = "APPROVED"
    NO_TRADE = "NO_TRADE"
    BLOCK_NEW_ENTRIES = "BLOCK_NEW_ENTRIES"
    HARD_STOP_OWNER_SCOPED_EXIT = "HARD_STOP_OWNER_SCOPED_EXIT"
    SAFE_DISABLED_RESEARCH_ONLY = "SAFE_DISABLED_RESEARCH_ONLY"


def _fraction(value: Decimal | int | str, name: str) -> Decimal:
    result = finite_decimal(value, name, positive=True)
    if result > Decimal("1"):
        raise PercentEquityRiskError(f"{name} must be a decimal fraction at most 1")
    return result


def _money(value: Decimal | int | str, name: str, *, positive: bool = False) -> Decimal:
    return finite_decimal(value, name, positive=positive, nonnegative=not positive)


def _signed_money(value: Decimal | int | str, name: str) -> Decimal:
    return finite_decimal(value, name)


def _count(value: int, name: str, *, positive: bool = False) -> int:
    minimum = 1 if positive else 0
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        qualifier = "positive" if positive else "nonnegative"
        raise PercentEquityRiskError(f"{name} must be a {qualifier} integer")
    return value


def _floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    if value <= 0:
        return Decimal("0")
    units = (value / step).to_integral_value(rounding=ROUND_DOWN)
    return units * step


@dataclass(frozen=True, slots=True)
class PercentEquityRiskPolicy:
    stage: RiskStage
    risk_per_trade_pct: Decimal
    max_position_notional_pct: Decimal
    max_total_gross_exposure_pct: Decimal
    max_total_open_risk_pct: Decimal
    max_cluster_notional_pct: Decimal
    max_cluster_open_risk_pct: Decimal
    soft_daily_loss_pct: Decimal | None
    hard_daily_loss_pct: Decimal
    max_concurrent_positions: int
    buying_power_reserve_factor: Decimal = BUYING_POWER_RESERVE_FACTOR
    leverage_cap: Decimal = LEVERAGE_CAP
    policy_id: str = POLICY_ID
    strategy_profile: str = DAY_STRATEGY_ID
    deterministic_strategy_id: str = DETERMINISTIC_STRATEGY_ID
    registration_origin: str = "HUMAN_PRE_REGISTERED"
    universe: tuple[str, ...] = V8_UNIVERSE
    cluster_id: str = EQUITY_INDEX_CLUSTER
    long_only: bool = True
    shorting_enabled: bool = False
    extended_hours_enabled: bool = False
    overnight_holding_enabled: bool = False
    live_money_enabled: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "stage", RiskStage(self.stage))
        for name in (
            "risk_per_trade_pct",
            "max_position_notional_pct",
            "max_total_gross_exposure_pct",
            "max_total_open_risk_pct",
            "max_cluster_notional_pct",
            "max_cluster_open_risk_pct",
            "hard_daily_loss_pct",
            "buying_power_reserve_factor",
            "leverage_cap",
        ):
            object.__setattr__(self, name, _fraction(getattr(self, name), name))
        if self.soft_daily_loss_pct is not None:
            object.__setattr__(
                self,
                "soft_daily_loss_pct",
                _fraction(self.soft_daily_loss_pct, "soft_daily_loss_pct"),
            )
            if self.soft_daily_loss_pct >= self.hard_daily_loss_pct:
                raise PercentEquityRiskError("soft daily loss must be below hard loss")
        object.__setattr__(
            self,
            "max_concurrent_positions",
            _count(
                self.max_concurrent_positions, "max_concurrent_positions", positive=True
            ),
        )
        if self.policy_id != POLICY_ID:
            raise PercentEquityRiskError("unexpected V8 risk policy identifier")
        if self.strategy_profile != DAY_STRATEGY_ID:
            raise PercentEquityRiskError("this policy is DAY_ORB_V1 only")
        if self.deterministic_strategy_id != DETERMINISTIC_STRATEGY_ID:
            raise PercentEquityRiskError(
                "risk policy lost its frozen Strategy V1 binding"
            )
        if self.registration_origin != "HUMAN_PRE_REGISTERED":
            raise PercentEquityRiskError("risk policy must be human preregistered")
        if (
            tuple(self.universe) != V8_UNIVERSE
            or self.cluster_id != EQUITY_INDEX_CLUSTER
        ):
            raise PercentEquityRiskError(
                "the four frozen ETFs must share one risk cluster"
            )
        if not self.long_only or any(
            (
                self.shorting_enabled,
                self.extended_hours_enabled,
                self.overnight_holding_enabled,
                self.live_money_enabled,
            )
        ):
            raise PercentEquityRiskError(
                "shorting, extended hours, overnight, and live money are forbidden"
            )
        if self.leverage_cap != LEVERAGE_CAP:
            raise PercentEquityRiskError("V8 leverage cap must remain 1.0")
        if self.buying_power_reserve_factor != BUYING_POWER_RESERVE_FACTOR:
            raise PercentEquityRiskError("V8 must reserve exactly 10% of buying power")
        if self.max_position_notional_pct > self.max_total_gross_exposure_pct:
            raise PercentEquityRiskError("position notional exceeds total gross cap")
        if self.max_total_open_risk_pct > self.hard_daily_loss_pct:
            raise PercentEquityRiskError("open risk cap exceeds hard daily loss cap")
        self._verify_registered_stage_values()

    def _verify_registered_stage_values(self) -> None:
        expected: Mapping[str, object]
        if self.stage is RiskStage.PAPER_CANARY:
            # V8 does not define a distinct canary soft-loss percentage.  No
            # value is inferred; the explicit 0.25% hard gate applies.
            expected = {
                "risk_per_trade_pct": Decimal("0.0010"),
                "max_position_notional_pct": Decimal("0.02"),
                "max_total_gross_exposure_pct": Decimal("0.02"),
                "max_total_open_risk_pct": Decimal("0.0010"),
                "max_cluster_notional_pct": Decimal("0.02"),
                "max_cluster_open_risk_pct": Decimal("0.0010"),
                "soft_daily_loss_pct": None,
                "hard_daily_loss_pct": Decimal("0.0025"),
                "max_concurrent_positions": 1,
            }
        else:
            expected = {
                "risk_per_trade_pct": Decimal("0.0025"),
                "max_position_notional_pct": Decimal("0.05"),
                "max_total_gross_exposure_pct": Decimal("0.10"),
                "max_total_open_risk_pct": Decimal("0.0050"),
                "max_cluster_notional_pct": Decimal("0.10"),
                "max_cluster_open_risk_pct": Decimal("0.0050"),
                "soft_daily_loss_pct": Decimal("0.0075"),
                "hard_daily_loss_pct": Decimal("0.0100"),
                "max_concurrent_positions": 2,
            }
        for name, value in expected.items():
            if getattr(self, name) != value:
                raise PercentEquityRiskError(
                    f"{self.stage.value} {name} differs from preregistered V8"
                )

    def to_dict(self) -> Mapping[str, object]:
        return {
            "policy_id": self.policy_id,
            "strategy_profile": self.strategy_profile,
            "deterministic_strategy_id": self.deterministic_strategy_id,
            "stage": self.stage.value,
            "registration_origin": self.registration_origin,
            "sizing_method": "FIXED_FRACTIONAL_STOP_RISK",
            "risk_denominator": "ACCOUNT_EQUITY_NOT_BUYING_POWER",
            "risk_per_trade_pct": self.risk_per_trade_pct,
            "max_position_notional_pct": self.max_position_notional_pct,
            "max_total_gross_exposure_pct": self.max_total_gross_exposure_pct,
            "max_total_open_risk_pct": self.max_total_open_risk_pct,
            "max_cluster_notional_pct": self.max_cluster_notional_pct,
            "max_cluster_open_risk_pct": self.max_cluster_open_risk_pct,
            "soft_daily_loss_pct": self.soft_daily_loss_pct,
            "hard_daily_loss_pct": self.hard_daily_loss_pct,
            "max_concurrent_positions": self.max_concurrent_positions,
            "buying_power_reserve_factor": self.buying_power_reserve_factor,
            "leverage_cap": self.leverage_cap,
            "universe": self.universe,
            "cluster_id": self.cluster_id,
            "long_only": self.long_only,
            "shorting_enabled": self.shorting_enabled,
            "extended_hours_enabled": self.extended_hours_enabled,
            "overnight_holding_enabled": self.overnight_holding_enabled,
            "live_money_enabled": self.live_money_enabled,
        }

    @property
    def policy_sha256(self) -> str:
        return hashlib.sha256(
            canonical_json(self.to_dict()).encode("utf-8")
        ).hexdigest()


def paper_canary_policy() -> PercentEquityRiskPolicy:
    return PercentEquityRiskPolicy(
        stage=RiskStage.PAPER_CANARY,
        risk_per_trade_pct=Decimal("0.0010"),
        max_position_notional_pct=Decimal("0.02"),
        max_total_gross_exposure_pct=Decimal("0.02"),
        max_total_open_risk_pct=Decimal("0.0010"),
        max_cluster_notional_pct=Decimal("0.02"),
        max_cluster_open_risk_pct=Decimal("0.0010"),
        soft_daily_loss_pct=None,
        hard_daily_loss_pct=Decimal("0.0025"),
        max_concurrent_positions=1,
    )


def paper_standard_policy() -> PercentEquityRiskPolicy:
    return PercentEquityRiskPolicy(
        stage=RiskStage.PAPER_STANDARD,
        risk_per_trade_pct=Decimal("0.0025"),
        max_position_notional_pct=Decimal("0.05"),
        max_total_gross_exposure_pct=Decimal("0.10"),
        max_total_open_risk_pct=Decimal("0.0050"),
        max_cluster_notional_pct=Decimal("0.10"),
        max_cluster_open_risk_pct=Decimal("0.0050"),
        soft_daily_loss_pct=Decimal("0.0075"),
        hard_daily_loss_pct=Decimal("0.0100"),
        max_concurrent_positions=2,
    )


@dataclass(frozen=True, slots=True)
class RiskBudgetSnapshot:
    """Immutable reconciled risk facts captured for one official session."""

    account_identity_fingerprint: str
    session_date: date
    observed_at_utc: datetime
    start_of_day_equity: Decimal
    current_equity: Decimal
    buying_power: Decimal
    cash: Decimal | None
    owned_gross_exposure: Decimal
    total_account_gross_exposure: Decimal
    symbol_gross_exposure: Decimal
    cluster_gross_exposure: Decimal
    owned_open_risk: Decimal
    total_account_open_risk: Decimal
    symbol_open_risk: Decimal
    cluster_open_risk: Decimal
    pending_entry_notional: Decimal
    pending_symbol_notional: Decimal
    pending_cluster_notional: Decimal
    pending_order_risk: Decimal
    pending_symbol_risk: Decimal
    pending_cluster_risk: Decimal
    realized_session_pnl: Decimal
    unrealized_session_pnl: Decimal
    execution_cost_reserve: Decimal
    high_water_equity: Decimal
    policy: PercentEquityRiskPolicy
    paper_risk_capital_ceiling: Decimal | None = None
    current_positions: int = 0
    completed_round_trips: int = 0
    account_reconciled: bool = False
    broker_state_consistent: bool = False
    trading_blocked: bool = True
    account_blocked: bool = True

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[a-f0-9]{12,64}", self.account_identity_fingerprint):
            raise PercentEquityRiskError(
                "account identity must be a sanitized lowercase hex fingerprint"
            )
        if not isinstance(self.session_date, date) or isinstance(
            self.session_date, datetime
        ):
            raise PercentEquityRiskError("session_date must be a date")
        object.__setattr__(
            self,
            "observed_at_utc",
            require_utc(self.observed_at_utc, "observed_at_utc"),
        )
        for name in (
            "start_of_day_equity",
            "current_equity",
            "high_water_equity",
        ):
            object.__setattr__(
                self, name, _money(getattr(self, name), name, positive=True)
            )
        for name in (
            "buying_power",
            "owned_gross_exposure",
            "total_account_gross_exposure",
            "symbol_gross_exposure",
            "cluster_gross_exposure",
            "owned_open_risk",
            "total_account_open_risk",
            "symbol_open_risk",
            "cluster_open_risk",
            "pending_entry_notional",
            "pending_symbol_notional",
            "pending_cluster_notional",
            "pending_order_risk",
            "pending_symbol_risk",
            "pending_cluster_risk",
            "execution_cost_reserve",
        ):
            object.__setattr__(self, name, _money(getattr(self, name), name))
        if self.cash is not None:
            object.__setattr__(self, "cash", _money(self.cash, "cash"))
        for name in ("realized_session_pnl", "unrealized_session_pnl"):
            object.__setattr__(self, name, _signed_money(getattr(self, name), name))
        if self.high_water_equity < self.current_equity:
            raise PercentEquityRiskError(
                "high-water equity cannot trail current equity"
            )
        if self.owned_gross_exposure > self.total_account_gross_exposure:
            raise PercentEquityRiskError("owned gross exceeds reconciled account gross")
        if self.owned_open_risk > self.total_account_open_risk:
            raise PercentEquityRiskError(
                "owned open risk exceeds total account open risk"
            )
        for name in ("current_positions", "completed_round_trips"):
            object.__setattr__(self, name, _count(getattr(self, name), name))
        for name in (
            "account_reconciled",
            "broker_state_consistent",
            "trading_blocked",
            "account_blocked",
        ):
            if not isinstance(getattr(self, name), bool):
                raise PercentEquityRiskError(f"{name} must be boolean")
        if not isinstance(self.policy, PercentEquityRiskPolicy):
            raise PercentEquityRiskError("snapshot requires an exact V8 policy")
        if self.paper_risk_capital_ceiling is not None:
            object.__setattr__(
                self,
                "paper_risk_capital_ceiling",
                _money(
                    self.paper_risk_capital_ceiling,
                    "paper_risk_capital_ceiling",
                    positive=True,
                ),
            )

    @property
    def risk_equity(self) -> Decimal:
        ceiling = (
            self.paper_risk_capital_ceiling
            if self.paper_risk_capital_ceiling is not None
            else self.start_of_day_equity
        )
        return min(self.current_equity, self.start_of_day_equity, ceiling)

    @property
    def current_drawdown(self) -> Decimal:
        return max(
            Decimal("0"),
            (self.high_water_equity - self.current_equity) / self.high_water_equity,
        )

    @property
    def realized_loss(self) -> Decimal:
        return max(Decimal("0"), -self.realized_session_pnl)

    @property
    def unrealized_loss(self) -> Decimal:
        return max(Decimal("0"), -self.unrealized_session_pnl)

    @property
    def projected_daily_loss_before_entry(self) -> Decimal:
        return (
            self.realized_loss
            + self.unrealized_loss
            + self.total_account_open_risk
            + self.pending_order_risk
            + self.execution_cost_reserve
        )

    def to_dict(self) -> Mapping[str, object]:
        return {
            "schema_version": 1,
            "account_identity_fingerprint": self.account_identity_fingerprint,
            "session_date": self.session_date.isoformat(),
            "observed_at_utc": self.observed_at_utc,
            "start_of_day_equity": self.start_of_day_equity,
            "current_equity": self.current_equity,
            "risk_equity": self.risk_equity,
            "buying_power": self.buying_power,
            "cash": self.cash,
            "owned_gross_exposure": self.owned_gross_exposure,
            "total_account_gross_exposure": self.total_account_gross_exposure,
            "symbol_gross_exposure": self.symbol_gross_exposure,
            "cluster_gross_exposure": self.cluster_gross_exposure,
            "owned_open_risk": self.owned_open_risk,
            "total_account_open_risk": self.total_account_open_risk,
            "symbol_open_risk": self.symbol_open_risk,
            "cluster_open_risk": self.cluster_open_risk,
            "pending_entry_notional": self.pending_entry_notional,
            "pending_symbol_notional": self.pending_symbol_notional,
            "pending_cluster_notional": self.pending_cluster_notional,
            "pending_order_risk": self.pending_order_risk,
            "pending_symbol_risk": self.pending_symbol_risk,
            "pending_cluster_risk": self.pending_cluster_risk,
            "realized_session_pnl": self.realized_session_pnl,
            "unrealized_session_pnl": self.unrealized_session_pnl,
            "execution_cost_reserve": self.execution_cost_reserve,
            "projected_daily_loss_before_entry": (
                self.projected_daily_loss_before_entry
            ),
            "high_water_equity": self.high_water_equity,
            "current_drawdown": self.current_drawdown,
            "active_risk_stage": self.policy.stage.value,
            "paper_risk_capital_ceiling": self.paper_risk_capital_ceiling,
            "risk_policy": self.policy.to_dict(),
            "risk_policy_sha256": self.policy.policy_sha256,
            "current_positions": self.current_positions,
            "completed_round_trips": self.completed_round_trips,
            "account_reconciled": self.account_reconciled,
            "broker_state_consistent": self.broker_state_consistent,
            "trading_blocked": self.trading_blocked,
            "account_blocked": self.account_blocked,
        }

    @property
    def snapshot_sha256(self) -> str:
        return hashlib.sha256(
            canonical_json(self.to_dict()).encode("utf-8")
        ).hexdigest()


@dataclass(frozen=True, slots=True)
class PercentEquitySizeRequest:
    symbol: str
    planned_limit_price: Decimal
    current_ask: Decimal
    strategy_entry_reference: Decimal
    protective_stop_price: Decimal
    spread_and_slippage_buffer_per_share: Decimal
    estimated_fees_per_share: Decimal
    liquidity_quantity_cap: Decimal
    decision_at_utc: datetime
    quantity_step: Decimal = Decimal("0.000001")
    minimum_tradable_quantity: Decimal = Decimal("0.000001")
    side: str = "buy"
    strategy_stop_frozen: bool = True

    def __post_init__(self) -> None:
        if self.symbol not in V8_UNIVERSE:
            raise PercentEquityRiskError("symbol is outside the frozen V8 universe")
        if self.side != "buy":
            raise PercentEquityRiskError("DAY_ORB_V1 is long-only")
        if self.strategy_stop_frozen is not True:
            raise PercentEquityRiskError("strategy stop must be fixed before sizing")
        for name in (
            "planned_limit_price",
            "current_ask",
            "strategy_entry_reference",
            "protective_stop_price",
            "liquidity_quantity_cap",
            "quantity_step",
            "minimum_tradable_quantity",
        ):
            object.__setattr__(
                self, name, _money(getattr(self, name), name, positive=True)
            )
        for name in (
            "spread_and_slippage_buffer_per_share",
            "estimated_fees_per_share",
        ):
            object.__setattr__(self, name, _money(getattr(self, name), name))
        object.__setattr__(
            self,
            "decision_at_utc",
            require_utc(self.decision_at_utc, "decision_at_utc"),
        )
        if self.stop_distance_per_share <= 0:
            raise PercentEquityRiskError(
                "protective stop must be below worst-case entry"
            )
        if self.risk_per_share <= 0:
            raise PercentEquityRiskError("risk per share must be positive")

    @property
    def worst_case_entry_price(self) -> Decimal:
        return max(
            self.planned_limit_price,
            self.current_ask,
            self.strategy_entry_reference,
        )

    @property
    def stop_distance_per_share(self) -> Decimal:
        return self.worst_case_entry_price - self.protective_stop_price

    @property
    def execution_buffer_per_share(self) -> Decimal:
        return self.spread_and_slippage_buffer_per_share + self.estimated_fees_per_share

    @property
    def risk_per_share(self) -> Decimal:
        return self.stop_distance_per_share + self.execution_buffer_per_share

    def to_dict(self) -> Mapping[str, object]:
        return {
            "symbol": self.symbol,
            "side": self.side,
            "planned_limit_price": self.planned_limit_price,
            "current_ask": self.current_ask,
            "strategy_entry_reference": self.strategy_entry_reference,
            "worst_case_entry_price": self.worst_case_entry_price,
            "protective_stop_price": self.protective_stop_price,
            "stop_distance_per_share": self.stop_distance_per_share,
            "spread_and_slippage_buffer_per_share": (
                self.spread_and_slippage_buffer_per_share
            ),
            "estimated_fees_per_share": self.estimated_fees_per_share,
            "execution_buffer_per_share": self.execution_buffer_per_share,
            "risk_per_share": self.risk_per_share,
            "liquidity_quantity_cap": self.liquidity_quantity_cap,
            "decision_at_utc": self.decision_at_utc,
            "quantity_step": self.quantity_step,
            "minimum_tradable_quantity": self.minimum_tradable_quantity,
            "strategy_stop_frozen": self.strategy_stop_frozen,
        }

    @property
    def request_sha256(self) -> str:
        return hashlib.sha256(
            canonical_json(self.to_dict()).encode("utf-8")
        ).hexdigest()


@dataclass(frozen=True, slots=True)
class PercentEquityRiskDecision:
    action: RiskEntryAction
    reason_codes: tuple[str, ...]
    binding_caps: tuple[str, ...]
    policy_sha256: str
    snapshot_sha256: str
    request_sha256: str
    approved_quantity: Decimal = Decimal("0")
    approved_notional: Decimal = Decimal("0")
    approved_stop_risk: Decimal = Decimal("0")
    risk_equity: Decimal = Decimal("0")
    drawdown_multiplier: Decimal = Decimal("0")
    trade_risk_budget: Decimal = Decimal("0")
    risk_per_share: Decimal = Decimal("0")
    projected_daily_loss_before_entry: Decimal = Decimal("0")
    projected_daily_loss_after_entry: Decimal = Decimal("0")
    owner_scoped_management_permitted: bool = True
    owner_scoped_safe_exit_required: bool = False
    buying_power_used_only_as_final_constraint: bool = True

    @property
    def approved(self) -> bool:
        return self.action is RiskEntryAction.APPROVED

    def to_dict(self) -> Mapping[str, object]:
        return {
            "action": self.action.value,
            "approved": self.approved,
            "reason_codes": self.reason_codes,
            "binding_caps": self.binding_caps,
            "policy_sha256": self.policy_sha256,
            "snapshot_sha256": self.snapshot_sha256,
            "request_sha256": self.request_sha256,
            "approved_quantity": self.approved_quantity,
            "approved_notional": self.approved_notional,
            "approved_stop_risk": self.approved_stop_risk,
            "risk_equity": self.risk_equity,
            "drawdown_multiplier": self.drawdown_multiplier,
            "trade_risk_budget": self.trade_risk_budget,
            "risk_per_share": self.risk_per_share,
            "projected_daily_loss_before_entry": (
                self.projected_daily_loss_before_entry
            ),
            "projected_daily_loss_after_entry": self.projected_daily_loss_after_entry,
            "owner_scoped_management_permitted": (
                self.owner_scoped_management_permitted
            ),
            "owner_scoped_safe_exit_required": self.owner_scoped_safe_exit_required,
            "buying_power_used_only_as_final_constraint": (
                self.buying_power_used_only_as_final_constraint
            ),
        }

    @property
    def decision_sha256(self) -> str:
        return hashlib.sha256(
            canonical_json(self.to_dict()).encode("utf-8")
        ).hexdigest()


def _decision(
    *,
    action: RiskEntryAction,
    reasons: tuple[str, ...],
    snapshot: RiskBudgetSnapshot,
    request: PercentEquitySizeRequest,
    drawdown_multiplier: Decimal,
    trade_risk_budget: Decimal,
    owner_scoped_safe_exit_required: bool = False,
) -> PercentEquityRiskDecision:
    return PercentEquityRiskDecision(
        action=action,
        reason_codes=reasons,
        binding_caps=(),
        policy_sha256=snapshot.policy.policy_sha256,
        snapshot_sha256=snapshot.snapshot_sha256,
        request_sha256=request.request_sha256,
        risk_equity=snapshot.risk_equity,
        drawdown_multiplier=drawdown_multiplier,
        trade_risk_budget=trade_risk_budget,
        risk_per_share=request.risk_per_share,
        projected_daily_loss_before_entry=(snapshot.projected_daily_loss_before_entry),
        projected_daily_loss_after_entry=(snapshot.projected_daily_loss_before_entry),
        owner_scoped_safe_exit_required=owner_scoped_safe_exit_required,
    )


@dataclass(frozen=True, slots=True)
class PercentEquityControlAssessment:
    """Shared entry/management assessment of V8 loss and drawdown gates."""

    action: RiskEntryAction
    reason_codes: tuple[str, ...]
    drawdown_multiplier: Decimal
    projected_daily_loss: Decimal
    soft_daily_limit: Decimal | None
    hard_daily_limit: Decimal

    @property
    def new_entries_permitted(self) -> bool:
        return self.action is RiskEntryAction.APPROVED

    @property
    def owner_scoped_safe_exit_required(self) -> bool:
        return self.action in {
            RiskEntryAction.HARD_STOP_OWNER_SCOPED_EXIT,
            RiskEntryAction.SAFE_DISABLED_RESEARCH_ONLY,
        }


def _post_state_limit_breaches(snapshot: RiskBudgetSnapshot) -> tuple[str, ...]:
    """Return breached V8 portfolio invariants for reconciled current state."""

    policy = snapshot.policy
    risk_equity = snapshot.risk_equity
    symbol_notional = (
        snapshot.symbol_gross_exposure + snapshot.pending_symbol_notional
    )
    total_notional = (
        snapshot.total_account_gross_exposure + snapshot.pending_entry_notional
    )
    cluster_notional = (
        snapshot.cluster_gross_exposure + snapshot.pending_cluster_notional
    )
    total_open_risk = (
        snapshot.total_account_open_risk
        + snapshot.pending_order_risk
        + snapshot.execution_cost_reserve
    )
    cluster_open_risk = (
        snapshot.cluster_open_risk
        + snapshot.pending_cluster_risk
        + snapshot.execution_cost_reserve
    )
    checks = (
        (
            symbol_notional,
            risk_equity * policy.max_position_notional_pct,
            "POSITION_NOTIONAL_LIMIT_BREACH",
        ),
        (
            total_notional,
            risk_equity * policy.max_total_gross_exposure_pct,
            "TOTAL_GROSS_EXPOSURE_LIMIT_BREACH",
        ),
        (
            cluster_notional,
            risk_equity * policy.max_cluster_notional_pct,
            "CLUSTER_GROSS_EXPOSURE_LIMIT_BREACH",
        ),
        (
            total_notional,
            risk_equity * policy.leverage_cap,
            "LEVERAGE_LIMIT_BREACH",
        ),
        (
            total_open_risk,
            risk_equity * policy.max_total_open_risk_pct,
            "TOTAL_OPEN_RISK_LIMIT_BREACH",
        ),
        (
            cluster_open_risk,
            risk_equity * policy.max_cluster_open_risk_pct,
            "CLUSTER_OPEN_RISK_LIMIT_BREACH",
        ),
    )
    breaches = tuple(code for actual, limit, code in checks if actual > limit)
    if snapshot.current_positions > policy.max_concurrent_positions:
        breaches += ("CONCURRENT_POSITION_LIMIT_BREACH",)
    return breaches


def evaluate_percent_equity_controls(
    snapshot: RiskBudgetSnapshot,
) -> PercentEquityControlAssessment:
    """Evaluate the same fixed V8 controls for entry and open-position management."""

    if not isinstance(snapshot, RiskBudgetSnapshot):
        raise TypeError("snapshot must be a RiskBudgetSnapshot")
    policy = snapshot.policy
    hard_daily_limit = snapshot.risk_equity * policy.hard_daily_loss_pct
    soft_daily_limit = (
        snapshot.risk_equity * policy.soft_daily_loss_pct
        if policy.soft_daily_loss_pct is not None
        else None
    )
    projected = snapshot.projected_daily_loss_before_entry
    if snapshot.current_drawdown >= Decimal("0.05"):
        return PercentEquityControlAssessment(
            RiskEntryAction.SAFE_DISABLED_RESEARCH_ONLY,
            ("DRAWDOWN_AT_OR_ABOVE_FIVE_PERCENT",),
            Decimal("0"),
            projected,
            soft_daily_limit,
            hard_daily_limit,
        )
    if snapshot.current_drawdown >= Decimal("0.03"):
        return PercentEquityControlAssessment(
            RiskEntryAction.BLOCK_NEW_ENTRIES,
            ("DRAWDOWN_AT_OR_ABOVE_THREE_PERCENT",),
            Decimal("0"),
            projected,
            soft_daily_limit,
            hard_daily_limit,
        )
    post_state_breaches = _post_state_limit_breaches(snapshot)
    if post_state_breaches:
        return PercentEquityControlAssessment(
            RiskEntryAction.HARD_STOP_OWNER_SCOPED_EXIT,
            post_state_breaches,
            Decimal("0"),
            projected,
            soft_daily_limit,
            hard_daily_limit,
        )
    multiplier = (
        Decimal("0.50")
        if snapshot.current_drawdown >= Decimal("0.02")
        else Decimal("1.0")
    )
    if projected >= hard_daily_limit:
        return PercentEquityControlAssessment(
            RiskEntryAction.HARD_STOP_OWNER_SCOPED_EXIT,
            ("HARD_DAILY_LOSS_LIMIT",),
            multiplier,
            projected,
            soft_daily_limit,
            hard_daily_limit,
        )
    if soft_daily_limit is not None and projected >= soft_daily_limit:
        return PercentEquityControlAssessment(
            RiskEntryAction.BLOCK_NEW_ENTRIES,
            ("SOFT_DAILY_LOSS_LIMIT",),
            multiplier,
            projected,
            soft_daily_limit,
            hard_daily_limit,
        )
    return PercentEquityControlAssessment(
        RiskEntryAction.APPROVED,
        ("RISK_CONTROLS_WITHIN_LIMITS",),
        multiplier,
        projected,
        soft_daily_limit,
        hard_daily_limit,
    )


def _exposure_headroom_capacities(
    snapshot: RiskBudgetSnapshot,
) -> Mapping[str, Decimal]:
    """Return all six exposure capacities after the registered drift reserve."""

    risk_equity = snapshot.risk_equity
    policy = snapshot.policy
    headroom = EXECUTION_DRIFT_HEADROOM_FACTOR
    return {
        "position_notional": max(
            Decimal("0"),
            risk_equity * policy.max_position_notional_pct * headroom
            - snapshot.symbol_gross_exposure
            - snapshot.pending_symbol_notional,
        ),
        "gross_exposure": max(
            Decimal("0"),
            risk_equity * policy.max_total_gross_exposure_pct * headroom
            - snapshot.total_account_gross_exposure
            - snapshot.pending_entry_notional,
        ),
        "leverage": max(
            Decimal("0"),
            risk_equity * policy.leverage_cap * headroom
            - snapshot.total_account_gross_exposure
            - snapshot.pending_entry_notional,
        ),
        "cluster_exposure": max(
            Decimal("0"),
            risk_equity * policy.max_cluster_notional_pct * headroom
            - snapshot.cluster_gross_exposure
            - snapshot.pending_cluster_notional,
        ),
        "total_open_risk": max(
            Decimal("0"),
            risk_equity * policy.max_total_open_risk_pct * headroom
            - snapshot.total_account_open_risk
            - snapshot.pending_order_risk
            - snapshot.execution_cost_reserve,
        ),
        "cluster_open_risk": max(
            Decimal("0"),
            risk_equity * policy.max_cluster_open_risk_pct * headroom
            - snapshot.cluster_open_risk
            - snapshot.pending_cluster_risk
            - snapshot.execution_cost_reserve,
        ),
    }


def size_percent_equity_entry(
    *,
    snapshot: RiskBudgetSnapshot,
    request: PercentEquitySizeRequest,
    max_snapshot_age: timedelta = DEFAULT_MAX_SNAPSHOT_AGE,
) -> PercentEquityRiskDecision:
    """Calculate the V8 entry quantity without broker or executor access."""

    policy = snapshot.policy
    if max_snapshot_age <= timedelta(0) or max_snapshot_age > timedelta(minutes=1):
        raise PercentEquityRiskError(
            "snapshot age bound must be positive and <= 1 minute"
        )
    age = request.decision_at_utc - snapshot.observed_at_utc
    base_budget = snapshot.risk_equity * policy.risk_per_trade_pct
    if age < timedelta(0) or age > max_snapshot_age:
        return _decision(
            action=RiskEntryAction.NO_TRADE,
            reasons=("RISK_SNAPSHOT_STALE_OR_FUTURE",),
            snapshot=snapshot,
            request=request,
            drawdown_multiplier=Decimal("0"),
            trade_risk_budget=Decimal("0"),
        )
    if not snapshot.account_reconciled or not snapshot.broker_state_consistent:
        return _decision(
            action=RiskEntryAction.NO_TRADE,
            reasons=("BROKER_RISK_STATE_NOT_RECONCILED",),
            snapshot=snapshot,
            request=request,
            drawdown_multiplier=Decimal("0"),
            trade_risk_budget=Decimal("0"),
        )
    if snapshot.trading_blocked or snapshot.account_blocked:
        return _decision(
            action=RiskEntryAction.NO_TRADE,
            reasons=("ACCOUNT_TRADING_BLOCKED",),
            snapshot=snapshot,
            request=request,
            drawdown_multiplier=Decimal("0"),
            trade_risk_budget=Decimal("0"),
        )
    controls = evaluate_percent_equity_controls(snapshot)
    drawdown_multiplier = controls.drawdown_multiplier
    trade_risk_budget = base_budget * drawdown_multiplier
    daily_before = controls.projected_daily_loss
    hard_daily_limit = controls.hard_daily_limit
    soft_daily_limit = controls.soft_daily_limit
    if controls.action is not RiskEntryAction.APPROVED:
        return _decision(
            action=controls.action,
            reasons=controls.reason_codes,
            snapshot=snapshot,
            request=request,
            drawdown_multiplier=drawdown_multiplier,
            trade_risk_budget=trade_risk_budget,
            owner_scoped_safe_exit_required=(controls.owner_scoped_safe_exit_required),
        )
    if snapshot.current_positions >= policy.max_concurrent_positions:
        return _decision(
            action=RiskEntryAction.NO_TRADE,
            reasons=("POSITION_LIMIT",),
            snapshot=snapshot,
            request=request,
            drawdown_multiplier=drawdown_multiplier,
            trade_risk_budget=trade_risk_budget,
        )

    risk_equity = snapshot.risk_equity
    risk_per_share = request.risk_per_share
    worst_price = request.worst_case_entry_price
    exposure_capacities = _exposure_headroom_capacities(snapshot)
    daily_capacity = max(Decimal("0"), hard_daily_limit - daily_before)
    if soft_daily_limit is not None:
        daily_capacity = min(
            daily_capacity, max(Decimal("0"), soft_daily_limit - daily_before)
        )
    buying_power_capacity = snapshot.buying_power * policy.buying_power_reserve_factor

    raw_caps = {
        "trade_stop_risk": trade_risk_budget / risk_per_share,
        "position_notional": exposure_capacities["position_notional"] / worst_price,
        "gross_exposure": exposure_capacities["gross_exposure"] / worst_price,
        "leverage": exposure_capacities["leverage"] / worst_price,
        "cluster_exposure": exposure_capacities["cluster_exposure"] / worst_price,
        "total_open_risk": exposure_capacities["total_open_risk"] / risk_per_share,
        "cluster_open_risk": (
            exposure_capacities["cluster_open_risk"] / risk_per_share
        ),
        "daily_loss": daily_capacity / risk_per_share,
        "buying_power": buying_power_capacity / worst_price,
        "liquidity": request.liquidity_quantity_cap,
    }
    caps = {
        name: _floor_to_step(quantity, request.quantity_step)
        for name, quantity in raw_caps.items()
    }
    final_quantity = min(caps.values())
    binding_caps = tuple(
        sorted(name for name, value in caps.items() if value == final_quantity)
    )
    if final_quantity < request.minimum_tradable_quantity or final_quantity <= 0:
        return PercentEquityRiskDecision(
            action=RiskEntryAction.NO_TRADE,
            reason_codes=("SIZE_BELOW_MINIMUM_AFTER_RISK_CAPS",),
            binding_caps=binding_caps,
            policy_sha256=policy.policy_sha256,
            snapshot_sha256=snapshot.snapshot_sha256,
            request_sha256=request.request_sha256,
            risk_equity=risk_equity,
            drawdown_multiplier=drawdown_multiplier,
            trade_risk_budget=trade_risk_budget,
            risk_per_share=risk_per_share,
            projected_daily_loss_before_entry=daily_before,
            projected_daily_loss_after_entry=daily_before,
        )
    approved_notional = final_quantity * worst_price
    approved_stop_risk = final_quantity * risk_per_share
    daily_after = daily_before + approved_stop_risk
    if daily_after >= hard_daily_limit or (
        soft_daily_limit is not None and daily_after >= soft_daily_limit
    ):
        return PercentEquityRiskDecision(
            action=RiskEntryAction.NO_TRADE,
            reason_codes=("PROJECTED_DAILY_LOSS_LIMIT",),
            binding_caps=tuple(sorted(set(binding_caps + ("daily_loss",)))),
            policy_sha256=policy.policy_sha256,
            snapshot_sha256=snapshot.snapshot_sha256,
            request_sha256=request.request_sha256,
            risk_equity=risk_equity,
            drawdown_multiplier=drawdown_multiplier,
            trade_risk_budget=trade_risk_budget,
            risk_per_share=risk_per_share,
            projected_daily_loss_before_entry=daily_before,
            projected_daily_loss_after_entry=daily_after,
        )
    return PercentEquityRiskDecision(
        action=RiskEntryAction.APPROVED,
        reason_codes=("APPROVED_FIXED_FRACTIONAL_STOP_RISK",),
        binding_caps=binding_caps,
        policy_sha256=policy.policy_sha256,
        snapshot_sha256=snapshot.snapshot_sha256,
        request_sha256=request.request_sha256,
        approved_quantity=final_quantity,
        approved_notional=approved_notional,
        approved_stop_risk=approved_stop_risk,
        risk_equity=risk_equity,
        drawdown_multiplier=drawdown_multiplier,
        trade_risk_budget=trade_risk_budget,
        risk_per_share=risk_per_share,
        projected_daily_loss_before_entry=daily_before,
        projected_daily_loss_after_entry=daily_after,
    )


@dataclass(frozen=True, slots=True)
class IntentRiskReservation:
    """Durable quantity/risk reservation for partial fill and replacement rules."""

    intent_id: str
    original_quantity: Decimal
    remaining_quantity: Decimal
    filled_quantity: Decimal
    worst_case_entry_price: Decimal
    risk_per_share: Decimal
    filled_risk: Decimal = Decimal("0")
    authorized_max_risk: Decimal | None = None
    authorized_max_notional: Decimal | None = None
    cancel_requested: bool = False
    cancel_confirmed: bool = False

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", self.intent_id):
            raise PercentEquityRiskError("intent_id is invalid")
        for name in (
            "original_quantity",
            "worst_case_entry_price",
            "risk_per_share",
        ):
            object.__setattr__(
                self, name, _money(getattr(self, name), name, positive=True)
            )
        for name in ("remaining_quantity", "filled_quantity", "filled_risk"):
            object.__setattr__(self, name, _money(getattr(self, name), name))
        if self.authorized_max_risk is None:
            object.__setattr__(
                self,
                "authorized_max_risk",
                self.original_quantity * self.risk_per_share,
            )
        else:
            object.__setattr__(
                self,
                "authorized_max_risk",
                _money(self.authorized_max_risk, "authorized_max_risk", positive=True),
            )
        if self.authorized_max_notional is None:
            object.__setattr__(
                self,
                "authorized_max_notional",
                self.original_quantity * self.worst_case_entry_price,
            )
        else:
            object.__setattr__(
                self,
                "authorized_max_notional",
                _money(
                    self.authorized_max_notional,
                    "authorized_max_notional",
                    positive=True,
                ),
            )
        if self.filled_quantity + self.remaining_quantity > self.original_quantity:
            raise PercentEquityRiskError("reservation quantity exceeds original intent")
        if self.filled_risk + self.reserved_risk > self.original_max_risk:
            raise PercentEquityRiskError("reservation risk exceeds original intent")
        if self.reserved_notional > self.original_max_notional:
            raise PercentEquityRiskError("reservation notional exceeds original intent")
        if self.cancel_confirmed and not self.cancel_requested:
            raise PercentEquityRiskError("cancel confirmation requires a prior request")

    @property
    def original_max_risk(self) -> Decimal:
        assert self.authorized_max_risk is not None
        return self.authorized_max_risk

    @property
    def original_max_notional(self) -> Decimal:
        assert self.authorized_max_notional is not None
        return self.authorized_max_notional

    @property
    def reserved_quantity(self) -> Decimal:
        return Decimal("0") if self.cancel_confirmed else self.remaining_quantity

    @property
    def reserved_risk(self) -> Decimal:
        return self.reserved_quantity * self.risk_per_share

    @property
    def reserved_notional(self) -> Decimal:
        return self.reserved_quantity * self.worst_case_entry_price

    def apply_partial_fill(
        self, *, fill_quantity: Decimal, actual_risk_per_share: Decimal
    ) -> "IntentRiskReservation":
        fill = _money(fill_quantity, "fill_quantity", positive=True)
        actual_risk = _money(
            actual_risk_per_share, "actual_risk_per_share", positive=True
        )
        if self.cancel_confirmed or fill > self.remaining_quantity:
            raise PercentEquityRiskError("partial fill exceeds active reservation")
        new_filled_risk = self.filled_risk + fill * actual_risk
        remaining_risk_capacity = self.original_max_risk - new_filled_risk
        if remaining_risk_capacity < 0:
            raise PercentEquityRiskError("partial fill exceeded original risk intent")
        quantity_after_fill = self.remaining_quantity - fill
        risk_limited_remaining = remaining_risk_capacity / self.risk_per_share
        new_remaining = min(quantity_after_fill, risk_limited_remaining)
        return replace(
            self,
            remaining_quantity=new_remaining,
            filled_quantity=self.filled_quantity + fill,
            filled_risk=new_filled_risk,
        )

    def request_cancel(self) -> "IntentRiskReservation":
        return replace(self, cancel_requested=True)

    def confirm_cancel(self) -> "IntentRiskReservation":
        if not self.cancel_requested:
            raise PercentEquityRiskError("cancel was not requested")
        return replace(self, cancel_confirmed=True)

    def replace_remaining(
        self,
        *,
        new_remaining_quantity: Decimal,
        new_worst_case_entry_price: Decimal,
        new_risk_per_share: Decimal,
    ) -> "IntentRiskReservation":
        quantity = _money(
            new_remaining_quantity, "new_remaining_quantity", positive=True
        )
        price = _money(
            new_worst_case_entry_price, "new_worst_case_entry_price", positive=True
        )
        risk = _money(new_risk_per_share, "new_risk_per_share", positive=True)
        if self.cancel_confirmed or quantity > self.remaining_quantity:
            raise PercentEquityRiskError("replacement cannot increase quantity")
        if quantity * risk > self.reserved_risk:
            raise PercentEquityRiskError("replacement cannot increase stop risk")
        if quantity * price > self.reserved_notional:
            raise PercentEquityRiskError("replacement cannot increase notional")
        return replace(
            self,
            remaining_quantity=quantity,
            worst_case_entry_price=price,
            risk_per_share=risk,
        )

    @classmethod
    def from_reconciled_state(
        cls,
        *,
        intent_id: str,
        original_quantity: Decimal,
        local_remaining_quantity: Decimal,
        broker_remaining_quantity: Decimal,
        local_filled_quantity: Decimal,
        broker_filled_quantity: Decimal,
        worst_case_entry_price: Decimal,
        risk_per_share: Decimal,
        filled_risk: Decimal,
        owner_identity_matches: bool,
        reconciliation_complete: bool,
        cancel_requested: bool = False,
        cancel_confirmed: bool = False,
    ) -> "IntentRiskReservation":
        """Rebuild a reservation only from matching durable and broker truth."""

        local_remaining = _money(local_remaining_quantity, "local_remaining_quantity")
        broker_remaining = _money(
            broker_remaining_quantity, "broker_remaining_quantity"
        )
        local_filled = _money(local_filled_quantity, "local_filled_quantity")
        broker_filled = _money(broker_filled_quantity, "broker_filled_quantity")
        if not owner_identity_matches or not reconciliation_complete:
            raise PercentEquityRiskError("reservation ownership/reconciliation failed")
        if local_remaining != broker_remaining or local_filled != broker_filled:
            raise PercentEquityRiskError("local and broker reservation state differ")
        return cls(
            intent_id=intent_id,
            original_quantity=original_quantity,
            remaining_quantity=local_remaining,
            filled_quantity=local_filled,
            worst_case_entry_price=worst_case_entry_price,
            risk_per_share=risk_per_share,
            filled_risk=filled_risk,
            cancel_requested=cancel_requested,
            cancel_confirmed=cancel_confirmed,
        )


@dataclass(frozen=True, slots=True)
class CanaryStageEvidence:
    clean_regular_sessions: int
    closed_owner_scoped_trades: int
    retained_no_trade_sessions: int
    unresolved_integrity_violations: int
    complete_session_reports: bool
    canary_hard_daily_limit_breaches: int
    strategy_specification_unchanged: bool
    separate_paper_and_stressed_shadow_results: bool
    live_endpoint_reachable: bool
    paper_lifecycle_validated: bool
    promotion_evidence_generation: int = 0
    promotion_evidence_eligible_after_utc: datetime | None = None
    promotion_governance_state_sha256: str | None = None


def can_promote_canary_to_standard(evidence: CanaryStageEvidence) -> bool:
    """Apply V8's fixed automatic PAPER_CANARY -> PAPER_STANDARD gate."""

    return (
        evidence.paper_lifecycle_validated
        and evidence.clean_regular_sessions >= 20
        and evidence.closed_owner_scoped_trades + evidence.retained_no_trade_sessions
        >= 30
        and evidence.unresolved_integrity_violations == 0
        and evidence.complete_session_reports
        and evidence.canary_hard_daily_limit_breaches == 0
        and evidence.strategy_specification_unchanged
        and evidence.separate_paper_and_stressed_shadow_results
        and not evidence.live_endpoint_reachable
    )


def swing_v1_status() -> Mapping[str, object]:
    """Registered paper-only authority; live money remains impossible."""

    value = {
        "strategy_profile": "SWING_V1",
        "execution_authority": SWING_EXECUTION_AUTHORITY,
        "risk_per_trade_pct_upper_limit": Decimal("0.0050"),
        "max_position_notional_pct_upper_limit": Decimal("0.075"),
        "max_total_gross_exposure_pct_upper_limit": Decimal("0.20"),
        "max_total_open_risk_pct_upper_limit": Decimal("0.0150"),
        "max_same_cluster_notional_pct_upper_limit": Decimal("0.15"),
        "max_same_cluster_open_risk_pct_upper_limit": Decimal("0.0100"),
        "max_concurrent_positions_upper_limit": 4,
        "overnight_gap_model": "DAILY_CLOSE_NEXT_RTH_MARKET_EXIT",
        "live_money_authority": LIVE_MONEY_AUTHORITY,
    }
    return {**value, "status_sha256": stable_digest(value, 64)}
