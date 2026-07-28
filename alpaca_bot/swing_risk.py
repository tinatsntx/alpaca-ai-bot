"""SWING_V1 sizing envelope: ATR-stop fixed-fractional risk, paper only.

Long-only, and overnight holds are the point of the lane; live money remains
structurally forbidden.  The registered values stay inside the SWING_V1 upper
limits declared by the registered risk module (risk per trade at most 0.50%,
per-position notional at most 7.5%, gross exposure at most 20%, total open
risk at most 1.50%, same-cluster limits 15%/1.00%, at most 4 concurrent
positions).  Those ceilings are restated here on purpose: this module must
not import the day-strategy risk engine, so the registered SWING_V1 values
below are the single local source of truth and are verified immutably at
construction time.

Percentage values are decimal fractions: ``Decimal("0.0040")`` is 0.40%.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
import hashlib
import json
from typing import Mapping


class SwingRiskError(ValueError):
    """A SWING_V1 policy, account state, or sizing request failed closed."""


SWING_RISK_POLICY_ID = "SWING_V1_REGISTERED_20260728"

# Exact operator-registered SWING_V1 sizing values.  A different value is a
# different policy that needs its own registration, so construction fails.
_REGISTERED_POLICY_VALUES: dict[str, object] = {
    "risk_per_trade_pct": Decimal("0.0040"),
    "max_position_notional_pct": Decimal("0.05"),
    "max_total_gross_exposure_pct": Decimal("0.15"),
    "max_total_open_risk_pct": Decimal("0.0120"),
    "max_concurrent_positions": 3,
}

# Declared SWING_V1 ceilings the registered values must never exceed.
_SWING_V1_UPPER_LIMITS: dict[str, object] = {
    "risk_per_trade_pct": Decimal("0.0050"),
    "max_position_notional_pct": Decimal("0.075"),
    "max_total_gross_exposure_pct": Decimal("0.20"),
    "max_total_open_risk_pct": Decimal("0.0150"),
    "max_concurrent_positions": 4,
}


def _canonical_json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _decimal(value: object, name: str, *, positive: bool = False) -> Decimal:
    if not isinstance(value, Decimal):
        raise SwingRiskError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise SwingRiskError(f"{name} must be finite")
    if positive and value <= 0:
        raise SwingRiskError(f"{name} must be positive")
    if not positive and value < 0:
        raise SwingRiskError(f"{name} cannot be negative")
    return value


def _count(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise SwingRiskError(f"{name} must be a nonnegative integer")
    return value


def _floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    if value <= 0:
        return Decimal("0")
    units = (value / step).to_integral_value(rounding=ROUND_DOWN)
    return units * step


@dataclass(frozen=True, slots=True)
class SwingRiskPolicy:
    """Immutable registered SWING_V1 sizing policy."""

    risk_per_trade_pct: Decimal = Decimal("0.0040")
    max_position_notional_pct: Decimal = Decimal("0.05")
    max_total_gross_exposure_pct: Decimal = Decimal("0.15")
    max_total_open_risk_pct: Decimal = Decimal("0.0120")
    max_concurrent_positions: int = 3
    policy_id: str = SWING_RISK_POLICY_ID
    long_only: bool = True
    shorting_enabled: bool = False
    extended_hours_enabled: bool = False
    overnight_holding_enabled: bool = True
    live_money_enabled: bool = False

    def __post_init__(self) -> None:
        if self.policy_id != SWING_RISK_POLICY_ID:
            raise SwingRiskError("unexpected SWING_V1 risk policy identifier")
        for name in (
            "risk_per_trade_pct",
            "max_position_notional_pct",
            "max_total_gross_exposure_pct",
            "max_total_open_risk_pct",
        ):
            _decimal(getattr(self, name), name, positive=True)
        _count(self.max_concurrent_positions, "max_concurrent_positions")
        for name in (
            "long_only",
            "shorting_enabled",
            "extended_hours_enabled",
            "overnight_holding_enabled",
            "live_money_enabled",
        ):
            if not isinstance(getattr(self, name), bool):
                raise SwingRiskError(f"{name} must be boolean")
        if not self.long_only or not self.overnight_holding_enabled:
            raise SwingRiskError(
                "SWING_V1 is long-only with registered overnight holding"
            )
        if (
            self.shorting_enabled
            or self.extended_hours_enabled
            or self.live_money_enabled
        ):
            raise SwingRiskError(
                "shorting, extended hours, and live money are structurally forbidden"
            )
        changed = [
            name
            for name, expected in _REGISTERED_POLICY_VALUES.items()
            if getattr(self, name) != expected
        ]
        if changed:
            raise SwingRiskError(
                "SWING_V1 registered parameter change requires a new registered "
                "policy: " + ", ".join(changed)
            )
        exceeded = [
            name
            for name, ceiling in _SWING_V1_UPPER_LIMITS.items()
            if getattr(self, name) > ceiling  # type: ignore[operator]
        ]
        if exceeded:
            raise SwingRiskError(
                "SWING_V1 declared upper limits exceeded: " + ", ".join(exceeded)
            )

    def to_dict(self) -> Mapping[str, object]:
        return {
            "policy_id": self.policy_id,
            "strategy_profile": "SWING_V1",
            "sizing_method": "FIXED_FRACTIONAL_ATR_STOP_RISK",
            "risk_per_trade_pct": self.risk_per_trade_pct,
            "max_position_notional_pct": self.max_position_notional_pct,
            "max_total_gross_exposure_pct": self.max_total_gross_exposure_pct,
            "max_total_open_risk_pct": self.max_total_open_risk_pct,
            "max_concurrent_positions": self.max_concurrent_positions,
            "long_only": self.long_only,
            "shorting_enabled": self.shorting_enabled,
            "extended_hours_enabled": self.extended_hours_enabled,
            "overnight_holding_enabled": self.overnight_holding_enabled,
            "live_money_enabled": self.live_money_enabled,
        }

    @property
    def policy_sha256(self) -> str:
        return hashlib.sha256(
            _canonical_json(self.to_dict()).encode("utf-8")
        ).hexdigest()


@dataclass(frozen=True, slots=True)
class SwingAccountState:
    """Causal account facts for one SWING_V1 sizing decision."""

    equity: Decimal
    swing_gross_exposure: Decimal
    swing_open_risk: Decimal
    swing_position_count: int
    cash_available: Decimal

    def __post_init__(self) -> None:
        _decimal(self.equity, "equity", positive=True)
        _decimal(self.swing_gross_exposure, "swing_gross_exposure")
        _decimal(self.swing_open_risk, "swing_open_risk")
        _count(self.swing_position_count, "swing_position_count")
        _decimal(self.cash_available, "cash_available")


@dataclass(frozen=True, slots=True)
class SwingSizeDecision:
    approved: bool
    quantity: Decimal
    notional: Decimal
    stop_risk: Decimal
    reason_codes: tuple[str, ...]
    binding_caps: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.approved, bool):
            raise SwingRiskError("approved must be boolean")
        for name in ("quantity", "notional", "stop_risk"):
            _decimal(getattr(self, name), name)
        if not self.reason_codes or any(
            not isinstance(code, str) or not code.strip()
            for code in self.reason_codes
        ):
            raise SwingRiskError("every decision needs explicit reason codes")
        if any(not isinstance(name, str) for name in self.binding_caps):
            raise SwingRiskError("binding_caps must be cap names")
        if not self.approved and self.quantity != 0:
            raise SwingRiskError("a rejected decision cannot carry a quantity")
        if self.approved and self.quantity <= 0:
            raise SwingRiskError("an approved decision needs a positive quantity")


def _rejected(
    reasons: tuple[str, ...], binding_caps: tuple[str, ...] = ()
) -> SwingSizeDecision:
    return SwingSizeDecision(
        approved=False,
        quantity=Decimal("0"),
        notional=Decimal("0"),
        stop_risk=Decimal("0"),
        reason_codes=reasons,
        binding_caps=binding_caps,
    )


def size_swing_entry(
    *,
    policy: SwingRiskPolicy,
    state: SwingAccountState,
    entry_price: Decimal,
    stop_price: Decimal,
    quantity_step: Decimal = Decimal("0.000001"),
) -> SwingSizeDecision:
    """Size one SWING_V1 long entry with fixed-fractional ATR-stop risk.

    Every cap is floored to ``quantity_step`` before the minimum is taken, so
    an approved quantity can never round up through a registered limit.
    """

    if not isinstance(policy, SwingRiskPolicy):
        raise SwingRiskError("policy must be a SwingRiskPolicy")
    if not isinstance(state, SwingAccountState):
        raise SwingRiskError("state must be a SwingAccountState")
    entry_price = _decimal(entry_price, "entry_price", positive=True)
    stop_price = _decimal(stop_price, "stop_price", positive=True)
    quantity_step = _decimal(quantity_step, "quantity_step", positive=True)
    if state.swing_position_count >= policy.max_concurrent_positions:
        return _rejected(("POSITION_LIMIT",))
    risk_per_share = entry_price - stop_price
    if risk_per_share <= 0:
        return _rejected(("STOP_NOT_BELOW_ENTRY",))
    equity = state.equity
    gross_headroom = max(
        Decimal("0"),
        equity * policy.max_total_gross_exposure_pct - state.swing_gross_exposure,
    )
    open_risk_headroom = max(
        Decimal("0"),
        equity * policy.max_total_open_risk_pct - state.swing_open_risk,
    )
    raw_caps = {
        "risk_budget": equity * policy.risk_per_trade_pct / risk_per_share,
        "position_notional": equity * policy.max_position_notional_pct
        / entry_price,
        "gross": gross_headroom / entry_price,
        "open_risk": open_risk_headroom / risk_per_share,
        "cash": state.cash_available / entry_price,
    }
    caps = {
        name: _floor_to_step(quantity, quantity_step)
        for name, quantity in raw_caps.items()
    }
    quantity = min(caps.values())
    binding_caps = tuple(
        sorted(name for name, value in caps.items() if value == quantity)
    )
    if quantity <= 0 or quantity < quantity_step:
        return _rejected(("SIZE_BELOW_MINIMUM",), binding_caps)
    return SwingSizeDecision(
        approved=True,
        quantity=quantity,
        notional=quantity * entry_price,
        stop_risk=quantity * risk_per_share,
        reason_codes=("APPROVED_SWING_FIXED_FRACTIONAL",),
        binding_caps=binding_caps,
    )


__all__ = [
    "SWING_RISK_POLICY_ID",
    "SwingAccountState",
    "SwingRiskError",
    "SwingRiskPolicy",
    "SwingSizeDecision",
    "size_swing_entry",
]
