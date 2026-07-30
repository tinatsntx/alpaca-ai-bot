"""Typed, immutable records shared by the V4 paper-trading core.

This module deliberately has no broker, storage, or environment dependency.  It
is safe to import from replay, strategy, risk, and execution code.  Money and
quantity values are represented with :class:`~decimal.Decimal`; non-finite
values are rejected at the boundary instead of being allowed to reach sizing or
order code.
"""

from __future__ import annotations

from dataclasses import dataclass, field, fields, is_dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
import hashlib
import json
import re
from typing import Any, Mapping, Sequence


SCHEMA_VERSION = "1"
CLIENT_ORDER_ID_PREFIX = "AAB4:"
MAX_CLIENT_ORDER_ID_LENGTH = 48

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_SYMBOL_RE = re.compile(r"^[A-Z][A-Z0-9.]{0,14}$")
_LEG_RE = re.compile(r"^[A-Za-z0-9]{1,4}$")


class RuntimeMode(str, Enum):
    """The only authority levels understood by the core.

    More specific replay/shadow/canary labels belong in a run manifest.  They
    must map to one of these three authority levels, and only ``PAPER_ARMED``
    can ever pass an order risk gate.
    """

    OFFLINE = "offline"
    CONNECTIVITY = "connectivity"
    PAPER_ARMED = "paper_armed"


# A friendly alias used by a few composition layers.
RunMode = RuntimeMode


class V4RunLabel(str, Enum):
    """The externally visible run labels required by the paper-only contract."""

    OFFLINE_BACKTEST = "offline_backtest"
    HISTORICAL_REPLAY = "historical_replay"
    LIVE_DATA_SHADOW = "live_data_shadow"
    LIVE_DATA_DRY_RUN = "live_data_dry_run"
    ALPACA_PAPER_SMOKE = "alpaca_paper_smoke"
    ALPACA_PAPER_CANARY = "alpaca_paper_canary"
    ALPACA_PAPER_BOUNDED = "alpaca_paper_bounded"
    ALPACA_PAPER_SWING = "alpaca_paper_swing"


ExternalRunMode = V4RunLabel


class RiskProfileName(str, Enum):
    OFFLINE = "offline"
    CONNECTIVITY = "connectivity"
    SMOKE = "smoke"
    CANARY = "canary"
    BOUNDED_CHAMPION = "bounded_champion"
    SWING = "swing"


class OrderSide(str, Enum):
    BUY = "buy"
    SELL = "sell"


class OrderPurpose(str, Enum):
    ENTRY = "entry"
    EXIT = "exit"


class OrderType(str, Enum):
    MARKET = "market"
    LIMIT = "limit"


class TimeInForce(str, Enum):
    DAY = "day"


class OrderState(str, Enum):
    INTENT_CREATED = "intent_created"
    RISK_REJECTED = "risk_rejected"
    RISK_APPROVED = "risk_approved"
    PERSISTED = "persisted"
    SUBMITTING = "submitting"
    SUBMIT_UNKNOWN = "submit_unknown"
    SUBMITTED = "submitted"
    ACCEPTED = "accepted"
    NEW = "new"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCEL_PENDING = "cancel_pending"
    CANCELED = "canceled"
    REPLACE_PENDING = "replace_pending"
    REPLACED = "replaced"
    REJECTED = "rejected"
    EXPIRED = "expired"
    DONE_FOR_DAY = "done_for_day"
    SUSPENDED = "suspended"
    TRADE_CORRECTED = "trade_corrected"
    TRADE_BUSTED = "trade_busted"
    RECONCILED = "reconciled"


TERMINAL_ORDER_STATES = frozenset(
    {
        OrderState.FILLED,
        OrderState.CANCELED,
        OrderState.REJECTED,
        OrderState.EXPIRED,
        OrderState.DONE_FOR_DAY,
    }
)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def require_utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime):
        raise TypeError(f"{name} must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def require_identifier(value: str, name: str) -> str:
    if not isinstance(value, str) or not _ID_RE.fullmatch(value):
        raise ValueError(f"{name} must be a bounded identifier")
    return value


def require_symbol(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError("symbol must be a string")
    normalized = value.strip().upper()
    if not _SYMBOL_RE.fullmatch(normalized):
        raise ValueError("symbol is invalid")
    return normalized


def finite_decimal(
    value: Decimal | int | str,
    name: str,
    *,
    positive: bool = False,
    nonnegative: bool = False,
) -> Decimal:
    """Convert a value to a finite Decimal and enforce its sign.

    Floats are intentionally rejected.  Converting a binary float to a string
    can hide upstream precision mistakes at the broker boundary.
    """

    if isinstance(value, bool) or isinstance(value, float):
        raise TypeError(f"{name} must be Decimal, int, or a decimal string")
    try:
        result = value if isinstance(value, Decimal) else Decimal(value)
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"{name} is not a valid decimal") from exc
    if not result.is_finite():
        raise ValueError(f"{name} must be finite")
    if positive and result <= 0:
        raise ValueError(f"{name} must be positive")
    if nonnegative and result < 0:
        raise ValueError(f"{name} must be nonnegative")
    return result


def _optional_positive_decimal(
    value: Decimal | int | str | None, name: str
) -> Decimal | None:
    return None if value is None else finite_decimal(value, name, positive=True)


def _enum_value(value: Enum | str) -> str:
    return value.value if isinstance(value, Enum) else str(value)


def canonical_json(value: Any) -> str:
    """Return deterministic JSON for IDs, hashes, and durable comparisons."""

    def default(item: Any) -> Any:
        if isinstance(item, Decimal):
            return format(item, "f")
        if isinstance(item, datetime):
            return require_utc(item, "datetime").isoformat().replace("+00:00", "Z")
        if isinstance(item, Enum):
            return item.value
        if hasattr(item, "to_dict"):
            return item.to_dict()
        if is_dataclass(item):
            return {definition.name: getattr(item, definition.name) for definition in fields(item)}
        raise TypeError(f"cannot serialize {type(item).__name__}")

    return json.dumps(
        value,
        default=default,
        ensure_ascii=True,
        separators=(",", ":"),
        sort_keys=True,
    )


def stable_digest(value: Any, length: int = 24) -> str:
    if not 4 <= length <= 64:
        raise ValueError("digest length must be between 4 and 64")
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()[:length]


def deterministic_client_order_id(
    *,
    run_id: str,
    strategy_id: str,
    model_id: str,
    intent_id: str,
    leg: str = "0",
) -> str:
    """Build a stable, non-PII ownership ID within Alpaca's size bound."""

    for name, value in (
        ("run_id", run_id),
        ("strategy_id", strategy_id),
        ("model_id", model_id),
        ("intent_id", intent_id),
    ):
        require_identifier(value, name)
    if not _LEG_RE.fullmatch(leg):
        raise ValueError("leg must be one to four alphanumeric characters")
    value = (
        f"{CLIENT_ORDER_ID_PREFIX}"
        f"{stable_digest(strategy_id, 6)}:"
        f"{stable_digest(model_id, 6)}:"
        f"{stable_digest(run_id, 8)}:"
        f"{stable_digest(intent_id, 12)}:{leg}"
    )
    if len(value) > MAX_CLIENT_ORDER_ID_LENGTH:
        raise AssertionError("client order ID construction exceeded its fixed bound")
    return value


def is_owned_client_order_id(value: str) -> bool:
    if not isinstance(value, str) or len(value) > MAX_CLIENT_ORDER_ID_LENGTH:
        return False
    return value.startswith(CLIENT_ORDER_ID_PREFIX)


@dataclass(frozen=True, slots=True)
class RunContext:
    run_id: str
    correlation_id: str
    mode: RuntimeMode
    profile: RiskProfileName
    strategy_id: str
    strategy_version: str
    model_id: str
    started_at_utc: datetime
    deadline_at_utc: datetime
    account_id: str | None = field(default=None, repr=False)
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in (
            "run_id",
            "correlation_id",
            "strategy_id",
            "strategy_version",
            "model_id",
        ):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        object.__setattr__(self, "mode", RuntimeMode(self.mode))
        object.__setattr__(self, "profile", RiskProfileName(self.profile))
        start = require_utc(self.started_at_utc, "started_at_utc")
        deadline = require_utc(self.deadline_at_utc, "deadline_at_utc")
        if deadline <= start:
            raise ValueError("deadline_at_utc must follow started_at_utc")
        object.__setattr__(self, "started_at_utc", start)
        object.__setattr__(self, "deadline_at_utc", deadline)
        if self.account_id is not None and not str(self.account_id).strip():
            raise ValueError("account_id cannot be blank")

    @property
    def expired(self) -> bool:
        return utc_now() >= self.deadline_at_utc


@dataclass(frozen=True, slots=True)
class TradeCandidate:
    stable_id: str
    strategy_id: str
    strategy_version: str
    symbol: str
    side: OrderSide
    observed_at_utc: datetime
    available_at_utc: datetime
    run_id: str
    correlation_id: str
    source_event_ids: tuple[str, ...] = ()
    feature_snapshot_id: str | None = None
    reason_codes: tuple[str, ...] = ()
    exit_at_utc: datetime | None = None
    label_horizon: timedelta | None = None
    stop_price: Decimal | None = None
    take_profit: Decimal | None = None
    base_notional: Decimal | None = None
    base_quantity: Decimal | None = None
    model_id: str = "NO_TRADE"
    purpose: OrderPurpose = OrderPurpose.ENTRY
    source: str = "strategy"
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in (
            "stable_id",
            "strategy_id",
            "strategy_version",
            "run_id",
            "correlation_id",
            "model_id",
            "source",
        ):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(self, "side", OrderSide(self.side))
        object.__setattr__(self, "purpose", OrderPurpose(self.purpose))
        observed = require_utc(self.observed_at_utc, "observed_at_utc")
        available = require_utc(self.available_at_utc, "available_at_utc")
        if available < observed:
            raise ValueError("available_at_utc cannot precede observed_at_utc")
        object.__setattr__(self, "observed_at_utc", observed)
        object.__setattr__(self, "available_at_utc", available)
        if self.exit_at_utc is not None:
            exit_at = require_utc(self.exit_at_utc, "exit_at_utc")
            if exit_at <= available:
                raise ValueError("exit_at_utc must follow available_at_utc")
            object.__setattr__(self, "exit_at_utc", exit_at)
        if self.label_horizon is not None and self.label_horizon <= timedelta(0):
            raise ValueError("label_horizon must be positive")
        object.__setattr__(
            self, "stop_price", _optional_positive_decimal(self.stop_price, "stop_price")
        )
        object.__setattr__(
            self,
            "take_profit",
            _optional_positive_decimal(self.take_profit, "take_profit"),
        )
        object.__setattr__(
            self,
            "base_notional",
            _optional_positive_decimal(self.base_notional, "base_notional"),
        )
        object.__setattr__(
            self,
            "base_quantity",
            _optional_positive_decimal(self.base_quantity, "base_quantity"),
        )
        if self.base_notional is not None and self.base_quantity is not None:
            raise ValueError("candidate cannot specify both base_notional and base_quantity")
        event_ids = tuple(require_identifier(item, "source_event_id") for item in self.source_event_ids)
        object.__setattr__(self, "source_event_ids", event_ids)
        if self.feature_snapshot_id is not None:
            object.__setattr__(
                self,
                "feature_snapshot_id",
                require_identifier(self.feature_snapshot_id, "feature_snapshot_id"),
            )
        object.__setattr__(
            self,
            "reason_codes",
            tuple(require_identifier(item, "reason_code") for item in self.reason_codes),
        )

    @property
    def candidate_id(self) -> str:
        return self.stable_id

    def to_dict(self) -> dict[str, Any]:
        return {
            "stable_id": self.stable_id,
            "strategy_id": self.strategy_id,
            "strategy_version": self.strategy_version,
            "symbol": self.symbol,
            "side": self.side.value,
            "observed_at_utc": self.observed_at_utc,
            "available_at_utc": self.available_at_utc,
            "run_id": self.run_id,
            "correlation_id": self.correlation_id,
            "source_event_ids": self.source_event_ids,
            "feature_snapshot_id": self.feature_snapshot_id,
            "reason_codes": self.reason_codes,
            "exit_at_utc": self.exit_at_utc,
            "label_horizon_seconds": (
                None if self.label_horizon is None else self.label_horizon.total_seconds()
            ),
            "stop_price": self.stop_price,
            "take_profit": self.take_profit,
            "base_notional": self.base_notional,
            "base_quantity": self.base_quantity,
            "model_id": self.model_id,
            "purpose": self.purpose.value,
            "source": self.source,
            "schema_version": self.schema_version,
        }


# Concise shared name requested by the replay/strategy boundary.
Candidate = TradeCandidate


@dataclass(frozen=True, slots=True)
class RiskDecision:
    decision_id: str
    candidate_id: str
    approved: bool
    reason_codes: tuple[str, ...]
    profile: RiskProfileName
    policy_hash: str
    decided_at_utc: datetime
    approved_notional: Decimal | None = None
    approved_quantity: Decimal | None = None
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in ("decision_id", "candidate_id", "policy_hash"):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        object.__setattr__(self, "profile", RiskProfileName(self.profile))
        object.__setattr__(
            self, "decided_at_utc", require_utc(self.decided_at_utc, "decided_at_utc")
        )
        object.__setattr__(
            self,
            "reason_codes",
            tuple(require_identifier(item, "reason_code") for item in self.reason_codes),
        )
        object.__setattr__(
            self,
            "approved_notional",
            _optional_positive_decimal(self.approved_notional, "approved_notional"),
        )
        object.__setattr__(
            self,
            "approved_quantity",
            _optional_positive_decimal(self.approved_quantity, "approved_quantity"),
        )
        if self.approved_notional is not None and self.approved_quantity is not None:
            raise ValueError("risk decision cannot approve both notional and quantity")
        if self.approved:
            if not self.reason_codes:
                raise ValueError("approved risk decision needs a reason code")
            if self.approved_notional is None and self.approved_quantity is None:
                raise ValueError("approved risk decision needs an approved size")
        elif self.approved_notional is not None or self.approved_quantity is not None:
            raise ValueError("rejected risk decision cannot carry an approved size")


@dataclass(frozen=True, slots=True)
class OrderIntent:
    intent_id: str
    candidate_id: str
    run_id: str
    correlation_id: str
    strategy_id: str
    strategy_version: str
    model_id: str
    symbol: str
    side: OrderSide
    purpose: OrderPurpose
    client_order_id: str
    created_at_utc: datetime
    risk_decision_id: str
    risk_policy_hash: str
    source_event_ids: tuple[str, ...] = ()
    quantity: Decimal | None = None
    notional: Decimal | None = None
    order_type: OrderType = OrderType.MARKET
    limit_price: Decimal | None = None
    time_in_force: TimeInForce = TimeInForce.DAY
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in (
            "intent_id",
            "candidate_id",
            "run_id",
            "correlation_id",
            "strategy_id",
            "strategy_version",
            "model_id",
            "risk_decision_id",
            "risk_policy_hash",
        ):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(self, "side", OrderSide(self.side))
        object.__setattr__(self, "purpose", OrderPurpose(self.purpose))
        object.__setattr__(self, "order_type", OrderType(self.order_type))
        object.__setattr__(self, "time_in_force", TimeInForce(self.time_in_force))
        object.__setattr__(
            self, "created_at_utc", require_utc(self.created_at_utc, "created_at_utc")
        )
        object.__setattr__(
            self, "quantity", _optional_positive_decimal(self.quantity, "quantity")
        )
        object.__setattr__(
            self, "notional", _optional_positive_decimal(self.notional, "notional")
        )
        object.__setattr__(
            self,
            "limit_price",
            _optional_positive_decimal(self.limit_price, "limit_price"),
        )
        if (self.quantity is None) == (self.notional is None):
            raise ValueError("intent must specify exactly one of quantity or notional")
        if self.order_type is OrderType.LIMIT and self.limit_price is None:
            raise ValueError("limit order requires limit_price")
        if self.order_type is OrderType.MARKET and self.limit_price is not None:
            raise ValueError("market order cannot include limit_price")
        if not is_owned_client_order_id(self.client_order_id):
            raise ValueError("client_order_id is outside the AAB4 ownership namespace")
        expected = deterministic_client_order_id(
            run_id=self.run_id,
            strategy_id=self.strategy_id,
            model_id=self.model_id,
            intent_id=self.intent_id,
        )
        if self.client_order_id != expected:
            raise ValueError("client_order_id does not match the deterministic intent mapping")
        object.__setattr__(
            self,
            "source_event_ids",
            tuple(require_identifier(item, "source_event_id") for item in self.source_event_ids),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "intent_id": self.intent_id,
            "candidate_id": self.candidate_id,
            "run_id": self.run_id,
            "correlation_id": self.correlation_id,
            "strategy_id": self.strategy_id,
            "strategy_version": self.strategy_version,
            "model_id": self.model_id,
            "symbol": self.symbol,
            "side": self.side.value,
            "purpose": self.purpose.value,
            "client_order_id": self.client_order_id,
            "created_at_utc": self.created_at_utc,
            "risk_decision_id": self.risk_decision_id,
            "risk_policy_hash": self.risk_policy_hash,
            "source_event_ids": self.source_event_ids,
            "quantity": self.quantity,
            "notional": self.notional,
            "order_type": self.order_type.value,
            "limit_price": self.limit_price,
            "time_in_force": self.time_in_force.value,
            "schema_version": self.schema_version,
        }


@dataclass(frozen=True, slots=True)
class BrokerOrder:
    client_order_id: str
    broker_order_id: str
    symbol: str
    side: OrderSide
    state: OrderState
    updated_at_utc: datetime
    quantity: Decimal | None = None
    notional: Decimal | None = None
    filled_quantity: Decimal = Decimal("0")
    average_fill_price: Decimal | None = None
    run_id: str | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.client_order_id, str)
            or not self.client_order_id
            or len(self.client_order_id) > MAX_CLIENT_ORDER_ID_LENGTH
        ):
            raise ValueError("broker client_order_id is missing or exceeds its bound")
        object.__setattr__(
            self, "broker_order_id", require_identifier(self.broker_order_id, "broker_order_id")
        )
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(self, "side", OrderSide(self.side))
        object.__setattr__(self, "state", OrderState(self.state))
        object.__setattr__(
            self, "updated_at_utc", require_utc(self.updated_at_utc, "updated_at_utc")
        )
        object.__setattr__(
            self, "quantity", _optional_positive_decimal(self.quantity, "quantity")
        )
        object.__setattr__(
            self, "notional", _optional_positive_decimal(self.notional, "notional")
        )
        if self.quantity is not None and self.notional is not None:
            raise ValueError("broker order cannot contain both quantity and notional")
        object.__setattr__(
            self,
            "filled_quantity",
            finite_decimal(self.filled_quantity, "filled_quantity", nonnegative=True),
        )
        object.__setattr__(
            self,
            "average_fill_price",
            _optional_positive_decimal(self.average_fill_price, "average_fill_price"),
        )
        if self.run_id is not None:
            object.__setattr__(self, "run_id", require_identifier(self.run_id, "run_id"))

    @property
    def owned(self) -> bool:
        return is_owned_client_order_id(self.client_order_id)


@dataclass(frozen=True, slots=True)
class PositionSnapshot:
    symbol: str
    quantity: Decimal
    observed_at_utc: datetime
    market_value: Decimal | None = None
    unrealized_intraday_pnl: Decimal | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(
            self, "quantity", finite_decimal(self.quantity, "quantity")
        )
        object.__setattr__(
            self, "observed_at_utc", require_utc(self.observed_at_utc, "observed_at_utc")
        )
        if self.market_value is not None:
            object.__setattr__(
                self,
                "market_value",
                finite_decimal(self.market_value, "market_value", nonnegative=True),
            )
        if self.unrealized_intraday_pnl is not None:
            object.__setattr__(
                self,
                "unrealized_intraday_pnl",
                finite_decimal(
                    self.unrealized_intraday_pnl,
                    "unrealized_intraday_pnl",
                ),
            )


@dataclass(frozen=True, slots=True)
class AccountSnapshot:
    account_id: str = field(repr=False)
    status: str
    equity: Decimal
    last_equity: Decimal
    buying_power: Decimal
    cash: Decimal
    trading_blocked: bool
    account_blocked: bool | None
    observed_at_utc: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.account_id, str) or not self.account_id.strip():
            raise ValueError("account_id cannot be blank")
        object.__setattr__(self, "status", require_identifier(self.status, "status"))
        object.__setattr__(
            self,
            "equity",
            finite_decimal(self.equity, "equity", nonnegative=True),
        )
        object.__setattr__(
            self,
            "last_equity",
            finite_decimal(self.last_equity, "last_equity", nonnegative=True),
        )
        object.__setattr__(
            self,
            "buying_power",
            finite_decimal(self.buying_power, "buying_power", nonnegative=True),
        )
        object.__setattr__(
            self,
            "cash",
            finite_decimal(self.cash, "cash", nonnegative=True),
        )
        if not isinstance(self.trading_blocked, bool):
            raise TypeError("trading_blocked must be a boolean")
        if self.account_blocked is not None and not isinstance(
            self.account_blocked, bool
        ):
            raise TypeError("account_blocked must be a boolean when present")
        if self.account_blocked is True and not self.trading_blocked:
            raise ValueError(
                "account_blocked cannot be true while trading_blocked is false"
            )
        if self.equity == 0 and (self.cash > 0 or self.buying_power > 0):
            raise ValueError("zero equity is inconsistent with available account capital")
        object.__setattr__(
            self, "observed_at_utc", require_utc(self.observed_at_utc, "observed_at_utc")
        )

    @property
    def safe_suffix(self) -> str:
        return self.account_id[-4:] if len(self.account_id) >= 4 else "****"

    @property
    def order_entry_eligible(self) -> bool:
        """Whether current typed broker facts permit evaluating a new entry."""

        return bool(
            self.status.upper() == "ACTIVE"
            and self.equity > 0
            and self.last_equity > 0
            and not self.trading_blocked
            and self.account_blocked is not True
        )


@dataclass(frozen=True, slots=True)
class BrokerClock:
    timestamp_utc: datetime
    is_open: bool
    next_open_utc: datetime
    next_close_utc: datetime

    def __post_init__(self) -> None:
        timestamp = require_utc(self.timestamp_utc, "timestamp_utc")
        next_open = require_utc(self.next_open_utc, "next_open_utc")
        next_close = require_utc(self.next_close_utc, "next_close_utc")
        if next_close <= timestamp:
            raise ValueError("next_close_utc must follow the broker timestamp")
        if not self.is_open and next_open <= timestamp:
            raise ValueError("closed-market next_open_utc must be in the future")
        object.__setattr__(self, "timestamp_utc", timestamp)
        object.__setattr__(self, "next_open_utc", next_open)
        object.__setattr__(self, "next_close_utc", next_close)


@dataclass(frozen=True, slots=True)
class AssetSnapshot:
    symbol: str
    asset_class: str
    status: str
    tradable: bool
    fractionable: bool
    observed_at_utc: datetime
    is_etf: bool = False
    is_leveraged: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        object.__setattr__(
            self, "asset_class", require_identifier(self.asset_class, "asset_class")
        )
        object.__setattr__(self, "status", require_identifier(self.status, "status"))
        if not isinstance(self.is_etf, bool) or not isinstance(self.is_leveraged, bool):
            raise TypeError("ETF and leverage capability flags must be booleans")
        object.__setattr__(
            self, "observed_at_utc", require_utc(self.observed_at_utc, "observed_at_utc")
        )


@dataclass(frozen=True, slots=True)
class AuditEvent:
    event_id: str
    event_type: str
    run_id: str | None
    occurred_at_utc: datetime
    details: Mapping[str, Any]
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_id", require_identifier(self.event_id, "event_id"))
        object.__setattr__(self, "event_type", require_identifier(self.event_type, "event_type"))
        if self.run_id is not None:
            object.__setattr__(self, "run_id", require_identifier(self.run_id, "run_id"))
        object.__setattr__(
            self, "occurred_at_utc", require_utc(self.occurred_at_utc, "occurred_at_utc")
        )
        object.__setattr__(self, "details", dict(self.details))


def build_intent_id(candidate: TradeCandidate, decision: RiskDecision) -> str:
    return "intent_" + stable_digest(
        {
            "candidate_id": candidate.stable_id,
            "risk_decision_id": decision.decision_id,
            "run_id": candidate.run_id,
            "symbol": candidate.symbol,
            "side": candidate.side,
            "purpose": candidate.purpose,
            "approved_notional": decision.approved_notional,
            "approved_quantity": decision.approved_quantity,
        },
        24,
    )


def build_order_intent(
    candidate: TradeCandidate,
    decision: RiskDecision,
    *,
    created_at_utc: datetime | None = None,
    order_type: OrderType = OrderType.MARKET,
    limit_price: Decimal | None = None,
) -> OrderIntent:
    if not decision.approved or decision.candidate_id != candidate.stable_id:
        raise ValueError("an approved decision for this candidate is required")
    intent_id = build_intent_id(candidate, decision)
    client_order_id = deterministic_client_order_id(
        run_id=candidate.run_id,
        strategy_id=candidate.strategy_id,
        model_id=candidate.model_id,
        intent_id=intent_id,
    )
    return OrderIntent(
        intent_id=intent_id,
        candidate_id=candidate.stable_id,
        run_id=candidate.run_id,
        correlation_id=candidate.correlation_id,
        strategy_id=candidate.strategy_id,
        strategy_version=candidate.strategy_version,
        model_id=candidate.model_id,
        symbol=candidate.symbol,
        side=candidate.side,
        purpose=candidate.purpose,
        client_order_id=client_order_id,
        created_at_utc=created_at_utc or utc_now(),
        risk_decision_id=decision.decision_id,
        risk_policy_hash=decision.policy_hash,
        source_event_ids=candidate.source_event_ids,
        quantity=decision.approved_quantity,
        notional=decision.approved_notional,
        order_type=order_type,
        limit_price=limit_price,
    )


def reason_tuple(values: Sequence[str]) -> tuple[str, ...]:
    return tuple(require_identifier(value, "reason_code") for value in values)
