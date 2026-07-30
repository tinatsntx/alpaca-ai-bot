"""Fail-closed configuration for the V4 paper-only core."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Mapping
from urllib.parse import urlsplit

from .domain import (
    RiskProfileName,
    RuntimeMode,
    V4RunLabel,
    finite_decimal,
    require_symbol,
    require_utc,
    stable_digest,
)


PAPER_TRADING_HOST = "https://paper-api.alpaca.markets"
APP_ID = "AAB4"
PAPER_SYMBOL_UNIVERSE = frozenset({"SPY", "QQQ", "IWM", "DIA"})
MAX_ARM_TTL = timedelta(minutes=30)
DEFAULT_ARM_TTL = timedelta(minutes=15)
DEFAULT_LEASE_TTL = timedelta(seconds=15)

_FORBIDDEN_OVERRIDE_KEYS = frozenset(
    {
        "url_" + "override",
        "base_" + "url",
        "api_" + "base_url",
        "apca_" + "api_base_url",
        "trading_" + "url",
        "trading_host_override",
        "proxy",
        "proxies",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    }
)


class ConfigurationError(ValueError):
    pass


def validate_paper_host(value: str) -> str:
    """Require the exact, immutable Alpaca paper trading origin."""

    if value != PAPER_TRADING_HOST:
        raise ConfigurationError("only the exact Alpaca paper trading host is allowed")
    parsed = urlsplit(value)
    if (
        parsed.scheme != "https"
        or parsed.hostname != "paper-api.alpaca.markets"
        or parsed.port is not None
        or parsed.path
        or parsed.query
        or parsed.fragment
        or parsed.username
        or parsed.password
    ):
        raise ConfigurationError("paper trading host must be the exact approved origin")
    return value


@dataclass(frozen=True, slots=True)
class RiskProfile:
    name: RiskProfileName
    max_order_notional: Decimal
    max_gross_notional: Decimal
    max_positions: int
    max_submissions_per_day: int
    max_round_trips_per_day: int
    max_daily_loss: Decimal
    regular_hours_only: bool = True
    long_only: bool = True
    max_leverage: Decimal = Decimal("1")
    allow_extended_hours: bool = False
    allow_overnight: bool = False
    policy_version: str = "risk-v4.1"

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", RiskProfileName(self.name))
        for field_name in (
            "max_order_notional",
            "max_gross_notional",
            "max_daily_loss",
            "max_leverage",
        ):
            object.__setattr__(
                self,
                field_name,
                finite_decimal(getattr(self, field_name), field_name, nonnegative=True),
            )
        for field_name in (
            "max_positions",
            "max_submissions_per_day",
            "max_round_trips_per_day",
        ):
            value = getattr(self, field_name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ConfigurationError(f"{field_name} must be a nonnegative integer")
        if self.max_leverage > Decimal("1"):
            raise ConfigurationError("V4 profiles cannot permit leverage above 1.0")
        if self.allow_extended_hours:
            raise ConfigurationError("V4 execution is regular-hours only")
        if self.allow_overnight and self.name is not RiskProfileName.SWING:
            raise ConfigurationError(
                "overnight holding is permitted only for the swing profile"
            )
        if self.name is RiskProfileName.SWING and not self.allow_overnight:
            raise ConfigurationError("the swing profile requires overnight holding")

    @property
    def order_capable(self) -> bool:
        return self.max_order_notional > 0 and self.max_submissions_per_day > 0

    @property
    def policy_hash(self) -> str:
        return "risk_" + stable_digest(
            {
                "name": self.name.value,
                "max_order_notional": self.max_order_notional,
                "max_gross_notional": self.max_gross_notional,
                "max_positions": self.max_positions,
                "max_submissions_per_day": self.max_submissions_per_day,
                "max_round_trips_per_day": self.max_round_trips_per_day,
                "max_daily_loss": self.max_daily_loss,
                "regular_hours_only": self.regular_hours_only,
                "long_only": self.long_only,
                "max_leverage": self.max_leverage,
                "allow_extended_hours": self.allow_extended_hours,
                "allow_overnight": self.allow_overnight,
                "policy_version": self.policy_version,
            }
        )


RISK_PROFILES: Mapping[RiskProfileName, RiskProfile] = {
    RiskProfileName.OFFLINE: RiskProfile(
        RiskProfileName.OFFLINE, Decimal("0"), Decimal("0"), 0, 0, 0, Decimal("0")
    ),
    RiskProfileName.CONNECTIVITY: RiskProfile(
        RiskProfileName.CONNECTIVITY,
        Decimal("0"),
        Decimal("0"),
        0,
        0,
        0,
        Decimal("0"),
    ),
    RiskProfileName.SMOKE: RiskProfile(
        RiskProfileName.SMOKE,
        Decimal("25"),
        Decimal("25"),
        1,
        4,
        1,
        Decimal("5"),
    ),
    RiskProfileName.CANARY: RiskProfile(
        RiskProfileName.CANARY,
        Decimal("25"),
        Decimal("25"),
        1,
        4,
        1,
        Decimal("5"),
    ),
    RiskProfileName.BOUNDED_CHAMPION: RiskProfile(
        RiskProfileName.BOUNDED_CHAMPION,
        Decimal("100"),
        Decimal("100"),
        1,
        12,
        3,
        Decimal("10"),
    ),
    RiskProfileName.SWING: RiskProfile(
        RiskProfileName.SWING,
        Decimal("50000"),
        Decimal("150000"),
        3,
        8,
        4,
        Decimal("12000"),
        allow_overnight=True,
        policy_version="swing-risk-v1",
    ),
}


def get_risk_profile(name: RiskProfileName | str) -> RiskProfile:
    try:
        return RISK_PROFILES[RiskProfileName(name)]
    except (KeyError, ValueError) as exc:
        raise ConfigurationError("unknown V4 risk profile") from exc


@dataclass(frozen=True, slots=True)
class RuntimeConfig:
    mode: RuntimeMode
    profile: RiskProfileName
    run_label: V4RunLabel | None = None
    trading_host: str = PAPER_TRADING_HOST
    feed: str = "iex"
    allowlisted_symbols: tuple[str, ...] = ("SPY",)
    expected_account_id: str | None = field(default=None, repr=False)
    dedicated_account: bool = False
    arm_ttl: timedelta = DEFAULT_ARM_TTL
    lease_ttl: timedelta = DEFAULT_LEASE_TTL
    max_quote_age: timedelta = timedelta(seconds=5)
    max_spread_bps: Decimal = Decimal("25")
    max_order_fraction_of_cash: Decimal = Decimal("0.01")
    policy_version: str = "runtime-v4.1"

    def __post_init__(self) -> None:
        object.__setattr__(self, "mode", RuntimeMode(self.mode))
        object.__setattr__(self, "profile", RiskProfileName(self.profile))
        default_label = {
            (RuntimeMode.OFFLINE, RiskProfileName.OFFLINE): V4RunLabel.OFFLINE_BACKTEST,
            (RuntimeMode.CONNECTIVITY, RiskProfileName.CONNECTIVITY): V4RunLabel.LIVE_DATA_DRY_RUN,
            (RuntimeMode.PAPER_ARMED, RiskProfileName.SMOKE): V4RunLabel.ALPACA_PAPER_SMOKE,
            (RuntimeMode.PAPER_ARMED, RiskProfileName.CANARY): V4RunLabel.ALPACA_PAPER_CANARY,
            (
                RuntimeMode.PAPER_ARMED,
                RiskProfileName.BOUNDED_CHAMPION,
            ): V4RunLabel.ALPACA_PAPER_BOUNDED,
            (
                RuntimeMode.PAPER_ARMED,
                RiskProfileName.SWING,
            ): V4RunLabel.ALPACA_PAPER_SWING,
        }.get((self.mode, self.profile))
        label = default_label if self.run_label is None else V4RunLabel(self.run_label)
        if label is None or authority_mode_for_run_label(label) is not self.mode:
            raise ConfigurationError("run_label does not match its authority mode")
        expected_profile = {
            V4RunLabel.ALPACA_PAPER_SMOKE: RiskProfileName.SMOKE,
            V4RunLabel.ALPACA_PAPER_CANARY: RiskProfileName.CANARY,
            V4RunLabel.ALPACA_PAPER_BOUNDED: RiskProfileName.BOUNDED_CHAMPION,
            V4RunLabel.ALPACA_PAPER_SWING: RiskProfileName.SWING,
        }.get(label)
        if expected_profile is not None and self.profile is not expected_profile:
            raise ConfigurationError("paper run_label does not match its bounded profile")
        object.__setattr__(self, "run_label", label)
        object.__setattr__(self, "trading_host", validate_paper_host(self.trading_host))
        if self.feed not in {"iex", "sip"}:
            raise ConfigurationError("feed must be explicitly iex or sip; delayed_sip is forbidden")
        symbols = tuple(dict.fromkeys(require_symbol(item) for item in self.allowlisted_symbols))
        if not symbols:
            raise ConfigurationError("allowlisted_symbols cannot be empty")
        object.__setattr__(self, "allowlisted_symbols", symbols)
        if self.expected_account_id is not None and not self.expected_account_id.strip():
            raise ConfigurationError("expected_account_id cannot be blank")
        if self.arm_ttl <= timedelta(0) or self.arm_ttl > MAX_ARM_TTL:
            raise ConfigurationError("arm_ttl must be positive and at most 30 minutes")
        if self.lease_ttl <= timedelta(seconds=1) or self.lease_ttl > timedelta(minutes=2):
            raise ConfigurationError("lease_ttl must be over one second and at most two minutes")
        if self.max_quote_age <= timedelta(0) or self.max_quote_age > timedelta(minutes=1):
            raise ConfigurationError("max_quote_age must be positive and at most one minute")
        object.__setattr__(
            self,
            "max_spread_bps",
            finite_decimal(self.max_spread_bps, "max_spread_bps", positive=True),
        )
        object.__setattr__(
            self,
            "max_order_fraction_of_cash",
            finite_decimal(
                self.max_order_fraction_of_cash,
                "max_order_fraction_of_cash",
                positive=True,
            ),
        )
        if self.max_order_fraction_of_cash > Decimal("1"):
            raise ConfigurationError("cash fraction cannot exceed 1.0")
        profile = get_risk_profile(self.profile)
        if self.mode is RuntimeMode.OFFLINE and self.profile is not RiskProfileName.OFFLINE:
            raise ConfigurationError("offline mode requires the offline profile")
        if (
            self.mode is RuntimeMode.CONNECTIVITY
            and self.profile is not RiskProfileName.CONNECTIVITY
        ):
            raise ConfigurationError("connectivity mode requires the connectivity profile")
        if self.mode is RuntimeMode.PAPER_ARMED:
            if not profile.order_capable:
                raise ConfigurationError("paper_armed mode requires a bounded paper profile")
            if not self.expected_account_id:
                raise ConfigurationError("paper_armed mode requires an enrolled account binding")
            if len(symbols) != 1 or symbols[0] not in PAPER_SYMBOL_UNIVERSE:
                raise ConfigurationError(
                    "paper_armed mode requires exactly one approved unleveraged ETF symbol"
                )
            if self.profile in {
                RiskProfileName.CANARY,
                RiskProfileName.BOUNDED_CHAMPION,
                RiskProfileName.SWING,
            } and not self.dedicated_account:
                raise ConfigurationError(
                    "canary/champion/swing modes require a dedicated paper account"
                )
        elif profile.order_capable:
            raise ConfigurationError("order-capable profiles require paper_armed mode")

    @property
    def risk_profile(self) -> RiskProfile:
        return get_risk_profile(self.profile)

    @property
    def configuration_hash(self) -> str:
        # The full account identifier is deliberately excluded.
        return "config_" + stable_digest(
            {
                "mode": self.mode.value,
                "profile": self.profile.value,
                "run_label": self.run_label.value,
                "trading_host": self.trading_host,
                "feed": self.feed,
                "symbols": self.allowlisted_symbols,
                "account_binding": (
                    None
                    if self.expected_account_id is None
                    else stable_digest(self.expected_account_id, 12)
                ),
                "dedicated_account": self.dedicated_account,
                "arm_ttl_seconds": self.arm_ttl.total_seconds(),
                "lease_ttl_seconds": self.lease_ttl.total_seconds(),
                "max_quote_age_seconds": self.max_quote_age.total_seconds(),
                "max_spread_bps": self.max_spread_bps,
                "max_order_fraction_of_cash": self.max_order_fraction_of_cash,
                "policy_version": self.policy_version,
            }
        )


@dataclass(frozen=True, slots=True)
class AccountBinding:
    account_id: str = field(repr=False)
    enrolled_at_utc: datetime
    dedicated: bool
    binding_version: int
    enrollment_process_nonce: str = field(default="legacy", repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.account_id, str) or not self.account_id.strip():
            raise ConfigurationError("account_id cannot be blank")
        object.__setattr__(
            self, "enrolled_at_utc", require_utc(self.enrolled_at_utc, "enrolled_at_utc")
        )
        if isinstance(self.binding_version, bool) or self.binding_version < 1:
            raise ConfigurationError("binding_version must be a positive integer")
        if not isinstance(self.enrollment_process_nonce, str) or not self.enrollment_process_nonce:
            raise ConfigurationError("enrollment_process_nonce cannot be blank")

    @property
    def safe_suffix(self) -> str:
        return self.account_id[-4:] if len(self.account_id) >= 4 else "****"

    @property
    def account_hash(self) -> str:
        return stable_digest(self.account_id, 12)


def runtime_config_from_mapping(values: Mapping[str, Any]) -> RuntimeConfig:
    """Construct settings while rejecting live-capable override vocabulary.

    This helper intentionally does not accept credentials.  A composition root
    may pass credentials directly to a concrete paper adapter, but they cannot
    become part of the printable or hashable runtime configuration.
    """

    lowered = {str(key).lower(): value for key, value in values.items()}
    forbidden = sorted(set(lowered).intersection(_FORBIDDEN_OVERRIDE_KEYS))
    if forbidden:
        raise ConfigurationError(
            "trading endpoint/proxy overrides are forbidden: " + ", ".join(forbidden)
        )
    allowed = {
        "mode",
        "profile",
        "run_label",
        "trading_host",
        "feed",
        "allowlisted_symbols",
        "expected_account_id",
        "dedicated_account",
        "arm_ttl",
        "lease_ttl",
        "max_quote_age",
        "max_spread_bps",
        "max_order_fraction_of_cash",
        "policy_version",
    }
    unknown = sorted(set(lowered).difference(allowed))
    if unknown:
        raise ConfigurationError("unknown runtime settings: " + ", ".join(unknown))
    return RuntimeConfig(**lowered)


def authority_mode_for_run_label(label: V4RunLabel | str) -> RuntimeMode:
    """Map the detailed V4 run labels to the three core authority modes."""

    try:
        normalized = V4RunLabel(label)
    except ValueError as exc:
        raise ConfigurationError("unknown V4 run label") from exc
    if normalized in {V4RunLabel.OFFLINE_BACKTEST, V4RunLabel.HISTORICAL_REPLAY}:
        return RuntimeMode.OFFLINE
    if normalized in {V4RunLabel.LIVE_DATA_SHADOW, V4RunLabel.LIVE_DATA_DRY_RUN}:
        return RuntimeMode.CONNECTIVITY
    if normalized in {
        V4RunLabel.ALPACA_PAPER_SMOKE,
        V4RunLabel.ALPACA_PAPER_CANARY,
        V4RunLabel.ALPACA_PAPER_BOUNDED,
        V4RunLabel.ALPACA_PAPER_SWING,
    }:
        return RuntimeMode.PAPER_ARMED
    raise ConfigurationError("unknown V4 run label")
