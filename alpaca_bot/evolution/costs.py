"""Versioned, offline-only trading-cost and tax-estimate primitives.

The defaults are deliberately estimates, not a claim about a broker's current
fee schedule.  Callers must select and record a schedule version when they
need a different scenario.  This module has no provider, broker, environment,
or network authority.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
import re


_VERSION = re.compile(r"^[A-Z0-9][A-Z0-9_.-]{2,95}$")
_CENT = Decimal("0.01")
_MICRO_DOLLAR = Decimal("0.000001")


class CostScheduleError(ValueError):
    """Raised when an offline estimate schedule is malformed."""


def _require_nonnegative_int(value: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise CostScheduleError(f"{name} must be a non-negative integer")
    return value


def _require_version(value: str, name: str) -> str:
    if not isinstance(value, str) or _VERSION.fullmatch(value) is None:
        raise CostScheduleError(f"{name} must be a bounded version identifier")
    return value


def money_to_cents(value: Decimal | float | int) -> int:
    """Round a dollar value to cents using the documented half-up convention."""

    decimal_value = Decimal(str(value))
    if not decimal_value.is_finite():
        raise CostScheduleError("money value must be finite")
    return int((decimal_value / _CENT).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def cents_to_dollars(cents: int) -> float:
    _require_nonnegative_int(cents, "cents")
    return float(Decimal(cents) * _CENT)


@dataclass(frozen=True, slots=True)
class TradingCostSchedule:
    """A bounded, versioned estimate schedule for one simulated round trip.

    Regulatory, TAF, and CAT-style values are *scenarios* only. They are not
    retrieved at runtime and must be re-verified before use as a current rate.
    """

    version: str = "ESTIMATE_2026_07_V1"
    commission_bps_per_side: int = 2
    commission_minimum_cents_per_order: int = 0
    spread_slippage_bps_per_side: int = 5
    sell_regulatory_micros_per_dollar: int = 28
    taf_micros_per_share: int = 166
    taf_cap_cents_per_order: int = 830
    cat_micros_per_share: int = 1
    cat_cap_cents_per_order: int | None = None
    operating_cost_allocation_cents_per_round_trip: int = 0

    def __post_init__(self) -> None:
        _require_version(self.version, "cost schedule version")
        for name in (
            "commission_bps_per_side",
            "commission_minimum_cents_per_order",
            "spread_slippage_bps_per_side",
            "sell_regulatory_micros_per_dollar",
            "taf_micros_per_share",
            "taf_cap_cents_per_order",
            "cat_micros_per_share",
            "operating_cost_allocation_cents_per_round_trip",
        ):
            _require_nonnegative_int(getattr(self, name), name)
        if self.cat_cap_cents_per_order is not None:
            _require_nonnegative_int(
                self.cat_cap_cents_per_order,
                "cat_cap_cents_per_order",
            )
        if self.commission_bps_per_side > 10_000:
            raise CostScheduleError("commission_bps_per_side exceeds the lab bound")
        if self.spread_slippage_bps_per_side > 10_000:
            raise CostScheduleError(
                "spread_slippage_bps_per_side exceeds the lab bound"
            )

    @property
    def rate_notice(self) -> str:
        return "ESTIMATE_ONLY_RATES_NOT_TIMELESS_REVERIFY_BEFORE_USE"


@dataclass(frozen=True, slots=True)
class TradingCostBreakdown:
    """Cent-exact, itemized costs for a simulated entry and exit."""

    schedule_version: str
    entry_commission_cents: int
    exit_commission_cents: int
    entry_spread_slippage_cents: int
    exit_spread_slippage_cents: int
    sell_regulatory_fee_cents: int
    sell_taf_fee_cents: int
    sell_cat_fee_cents: int
    operating_cost_allocation_cents: int

    def __post_init__(self) -> None:
        _require_version(self.schedule_version, "cost schedule version")
        for name in (
            "entry_commission_cents",
            "exit_commission_cents",
            "entry_spread_slippage_cents",
            "exit_spread_slippage_cents",
            "sell_regulatory_fee_cents",
            "sell_taf_fee_cents",
            "sell_cat_fee_cents",
            "operating_cost_allocation_cents",
        ):
            _require_nonnegative_int(getattr(self, name), name)

    @property
    def commission_cents(self) -> int:
        return self.entry_commission_cents + self.exit_commission_cents

    @property
    def spread_slippage_cents(self) -> int:
        return self.entry_spread_slippage_cents + self.exit_spread_slippage_cents

    @property
    def total_trading_cost_cents(self) -> int:
        return (
            self.commission_cents
            + self.spread_slippage_cents
            + self.sell_regulatory_fee_cents
            + self.sell_taf_fee_cents
            + self.sell_cat_fee_cents
            + self.operating_cost_allocation_cents
        )

    def to_payload(self) -> dict[str, object]:
        return {
            "schedule_version": self.schedule_version,
            "rate_notice": "ESTIMATE_ONLY_RATES_NOT_TIMELESS_REVERIFY_BEFORE_USE",
            "entry_commission_cents": self.entry_commission_cents,
            "exit_commission_cents": self.exit_commission_cents,
            "commission_cents": self.commission_cents,
            "entry_spread_slippage_cents": self.entry_spread_slippage_cents,
            "exit_spread_slippage_cents": self.exit_spread_slippage_cents,
            "spread_slippage_cents": self.spread_slippage_cents,
            "sell_regulatory_fee_cents": self.sell_regulatory_fee_cents,
            "sell_taf_fee_cents": self.sell_taf_fee_cents,
            "sell_cat_fee_cents": self.sell_cat_fee_cents,
            "operating_cost_allocation_cents": self.operating_cost_allocation_cents,
            "total_trading_cost_cents": self.total_trading_cost_cents,
        }


def _commission_cents(notional: Decimal, schedule: TradingCostSchedule) -> int:
    calculated = money_to_cents(
        notional * Decimal(schedule.commission_bps_per_side) / Decimal(10_000)
    )
    return max(calculated, schedule.commission_minimum_cents_per_order)


def _micros_per_dollar_cents(notional: Decimal, micros_per_dollar: int) -> int:
    return money_to_cents(notional * Decimal(micros_per_dollar) * _MICRO_DOLLAR)


def _micros_per_share_cents(quantity: int, micros_per_share: int) -> int:
    return money_to_cents(Decimal(quantity * micros_per_share) * _MICRO_DOLLAR)


def adverse_execution_prices(
    *,
    entry_reference_price: float,
    exit_reference_price: float,
    schedule: TradingCostSchedule,
) -> tuple[float, float]:
    """Return the deterministic, adverse fill assumptions for a long trade."""

    entry = Decimal(str(entry_reference_price))
    exit_price = Decimal(str(exit_reference_price))
    if entry <= 0 or exit_price <= 0:
        raise CostScheduleError("reference prices must be positive")
    bps = Decimal(schedule.spread_slippage_bps_per_side) / Decimal(10_000)
    return float(entry * (Decimal(1) + bps)), float(exit_price * (Decimal(1) - bps))


def estimate_round_trip_costs(
    *,
    quantity: int,
    entry_reference_price: float,
    exit_reference_price: float,
    entry_execution_price: float,
    exit_execution_price: float,
    schedule: TradingCostSchedule,
) -> TradingCostBreakdown:
    """Return cent-rounded, side-specific costs without any external lookup."""

    quantity = _require_nonnegative_int(quantity, "quantity")
    if quantity <= 0:
        raise CostScheduleError("quantity must be positive")
    entry_reference = Decimal(str(entry_reference_price))
    exit_reference = Decimal(str(exit_reference_price))
    entry_execution = Decimal(str(entry_execution_price))
    exit_execution = Decimal(str(exit_execution_price))
    if min(entry_reference, exit_reference, entry_execution, exit_execution) <= 0:
        raise CostScheduleError("prices must be positive")
    if entry_execution < entry_reference or exit_execution > exit_reference:
        raise CostScheduleError("spread/slippage must be adverse for a long trade")

    quantity_decimal = Decimal(quantity)
    entry_notional = quantity_decimal * entry_execution
    exit_notional = quantity_decimal * exit_execution
    taf = _micros_per_share_cents(quantity, schedule.taf_micros_per_share)
    taf = min(taf, schedule.taf_cap_cents_per_order)
    cat = _micros_per_share_cents(quantity, schedule.cat_micros_per_share)
    if schedule.cat_cap_cents_per_order is not None:
        cat = min(cat, schedule.cat_cap_cents_per_order)
    return TradingCostBreakdown(
        schedule_version=schedule.version,
        entry_commission_cents=_commission_cents(entry_notional, schedule),
        exit_commission_cents=_commission_cents(exit_notional, schedule),
        entry_spread_slippage_cents=money_to_cents(
            quantity_decimal * (entry_execution - entry_reference)
        ),
        exit_spread_slippage_cents=money_to_cents(
            quantity_decimal * (exit_reference - exit_execution)
        ),
        sell_regulatory_fee_cents=_micros_per_dollar_cents(
            exit_notional,
            schedule.sell_regulatory_micros_per_dollar,
        ),
        sell_taf_fee_cents=taf,
        sell_cat_fee_cents=cat,
        operating_cost_allocation_cents=(
            schedule.operating_cost_allocation_cents_per_round_trip
        ),
    )


@dataclass(frozen=True, slots=True)
class AnnualTaxEstimateScenario:
    """User-supplied annual scenario; it is never a tax return or tax-lot model."""

    version: str = "US_ESTIMATE_2026_07_V1"
    annual_pre_tax_net_pnl_cents: int | None = None
    short_term_income_tax_bps: int = 2_400
    state_income_tax_bps: int = 0
    niit_bps: int = 0

    def __post_init__(self) -> None:
        _require_version(self.version, "tax scenario version")
        if self.annual_pre_tax_net_pnl_cents is not None:
            if isinstance(self.annual_pre_tax_net_pnl_cents, bool) or not isinstance(
                self.annual_pre_tax_net_pnl_cents,
                int,
            ):
                raise CostScheduleError("annual_pre_tax_net_pnl_cents must be an integer")
        for name in (
            "short_term_income_tax_bps",
            "state_income_tax_bps",
            "niit_bps",
        ):
            value = _require_nonnegative_int(getattr(self, name), name)
            if value > 10_000:
                raise CostScheduleError(f"{name} exceeds the scenario bound")
        if self.combined_tax_rate_bps > 10_000:
            raise CostScheduleError("combined annual tax scenario cannot exceed 100 percent")

    @property
    def combined_tax_rate_bps(self) -> int:
        return (
            self.short_term_income_tax_bps
            + self.state_income_tax_bps
            + self.niit_bps
        )


@dataclass(frozen=True, slots=True)
class AnnualAfterTaxEstimate:
    """Reporting-only annual after-tax estimate with explicit limitations."""

    scenario_version: str
    annual_pre_tax_net_pnl_cents: int | None
    estimated_tax_cents: int | None
    annual_after_tax_net_pnl_cents: int | None
    short_term_income_tax_bps: int
    state_income_tax_bps: int
    niit_bps: int
    label: str = "ESTIMATE_ONLY_NOT_TAX_ADVICE"
    wash_sale_treatment: str = "NOT_MODELED_NO_TAX_LOT_EVIDENCE"

    def __post_init__(self) -> None:
        _require_version(self.scenario_version, "tax scenario version")
        if self.label != "ESTIMATE_ONLY_NOT_TAX_ADVICE":
            raise CostScheduleError("tax estimate label must remain explicit")
        if self.wash_sale_treatment != "NOT_MODELED_NO_TAX_LOT_EVIDENCE":
            raise CostScheduleError("wash-sale limitation must remain explicit")
        values = (
            self.annual_pre_tax_net_pnl_cents,
            self.estimated_tax_cents,
            self.annual_after_tax_net_pnl_cents,
        )
        if any(value is None for value in values):
            if any(value is not None for value in values):
                raise CostScheduleError("annual tax estimate values must be all present or absent")
        else:
            assert self.annual_pre_tax_net_pnl_cents is not None
            assert self.estimated_tax_cents is not None
            assert self.annual_after_tax_net_pnl_cents is not None
            if (
                self.annual_after_tax_net_pnl_cents
                != self.annual_pre_tax_net_pnl_cents - self.estimated_tax_cents
            ):
                raise CostScheduleError("annual after-tax estimate lost its arithmetic identity")
        for name in (
            "short_term_income_tax_bps",
            "state_income_tax_bps",
            "niit_bps",
        ):
            _require_nonnegative_int(getattr(self, name), name)

    def to_payload(self) -> dict[str, object]:
        return {
            "label": self.label,
            "scenario_version": self.scenario_version,
            "annual_pre_tax_net_pnl_cents": self.annual_pre_tax_net_pnl_cents,
            "estimated_tax_cents": self.estimated_tax_cents,
            "annual_after_tax_net_pnl_cents": self.annual_after_tax_net_pnl_cents,
            "short_term_income_tax_bps": self.short_term_income_tax_bps,
            "state_income_tax_bps": self.state_income_tax_bps,
            "niit_bps": self.niit_bps,
            "wash_sale_treatment": self.wash_sale_treatment,
            "selection_included": False,
        }


def estimate_annual_after_tax(
    scenario: AnnualTaxEstimateScenario,
) -> AnnualAfterTaxEstimate:
    """Calculate a reporting-only annual estimate from an explicit annual input."""

    pre_tax = scenario.annual_pre_tax_net_pnl_cents
    if pre_tax is None:
        return AnnualAfterTaxEstimate(
            scenario_version=scenario.version,
            annual_pre_tax_net_pnl_cents=None,
            estimated_tax_cents=None,
            annual_after_tax_net_pnl_cents=None,
            short_term_income_tax_bps=scenario.short_term_income_tax_bps,
            state_income_tax_bps=scenario.state_income_tax_bps,
            niit_bps=scenario.niit_bps,
        )
    taxable_profit = max(0, pre_tax)
    tax = int(
        (Decimal(taxable_profit) * Decimal(scenario.combined_tax_rate_bps) / Decimal(10_000)).quantize(
            Decimal("1"),
            rounding=ROUND_HALF_UP,
        )
    )
    return AnnualAfterTaxEstimate(
        scenario_version=scenario.version,
        annual_pre_tax_net_pnl_cents=pre_tax,
        estimated_tax_cents=tax,
        annual_after_tax_net_pnl_cents=pre_tax - tax,
        short_term_income_tax_bps=scenario.short_term_income_tax_bps,
        state_income_tax_bps=scenario.state_income_tax_bps,
        niit_bps=scenario.niit_bps,
    )
