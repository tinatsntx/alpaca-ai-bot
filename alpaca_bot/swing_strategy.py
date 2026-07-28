"""Operator-registered SWING_V1 daily-bar swing signal lane.

Registered 2026-07-28.  Long-only and paper-only: this module evaluates
deterministic end-of-session swing signals — Connors-style RSI(2) pullbacks
above the 200-session trend average with ATR-anchored protective stops — and
nothing else.  It has no broker imports and confers no order authority;
execution wiring lives elsewhere behind the validated paper boundary.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import Enum


class SwingStrategyError(ValueError):
    """Raised for invalid swing inputs rather than turning them into trades."""


SWING_STRATEGY_ID = "SWING_RSI2_SMA200_V1"
SWING_STRATEGY_VERSION = "REGISTERED_SWING_V1"
REGISTERED_SWING_UNIVERSE = frozenset({"SPY", "QQQ", "IWM", "DIA"})

# Exact operator-registered SWING_V1 parameters.  Any deviation is a new
# strategy that requires its own registration, so construction fails closed.
_REGISTERED_SWING_VALUES: dict[str, object] = {
    "trend_sma_lookback": 200,
    "rsi_lookback": 2,
    "rsi_entry_threshold": Decimal("10"),
    "rsi_exit_threshold": Decimal("70"),
    "exit_sma_lookback": 5,
    "atr_lookback": 14,
    "atr_stop_multiple": Decimal("2"),
    "max_holding_sessions": 10,
}


class SwingAction(str, Enum):
    ENTER_LONG = "ENTER_LONG"
    EXIT_LONG = "EXIT_LONG"
    HOLD = "HOLD"
    STAND_ASIDE = "STAND_ASIDE"


def _require_session_date(value: object, name: str) -> date:
    if not isinstance(value, date) or isinstance(value, datetime):
        raise SwingStrategyError(f"{name} must be a datetime.date")
    return value


def _require_decimal(
    value: object, name: str, *, positive: bool = False
) -> Decimal:
    if not isinstance(value, Decimal):
        raise SwingStrategyError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise SwingStrategyError(f"{name} must be finite")
    if positive and value <= 0:
        raise SwingStrategyError(f"{name} must be positive")
    if not positive and value < 0:
        raise SwingStrategyError(f"{name} cannot be negative")
    return value


def _require_lookback(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise SwingStrategyError(f"{name} must be a positive integer")
    return value


@dataclass(frozen=True, slots=True)
class DailyBar:
    """One complete official daily session bar for a single symbol."""

    symbol: str
    session_date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise SwingStrategyError("symbol cannot be blank")
        object.__setattr__(self, "symbol", self.symbol.strip().upper())
        _require_session_date(self.session_date, "session_date")
        for name in ("open", "high", "low", "close"):
            _require_decimal(getattr(self, name), name, positive=True)
        _require_decimal(self.volume, "volume")
        if self.high < self.low:
            raise SwingStrategyError("high cannot be below low")
        if self.high < max(self.open, self.close):
            raise SwingStrategyError("high must be at least open and close")
        if self.low > min(self.open, self.close):
            raise SwingStrategyError("low must be at most open and close")


@dataclass(frozen=True, slots=True)
class SwingConfig:
    """Exact registered SWING_V1 parameters; deviations fail closed."""

    trend_sma_lookback: int = 200
    rsi_lookback: int = 2
    rsi_entry_threshold: Decimal = Decimal("10")
    rsi_exit_threshold: Decimal = Decimal("70")
    exit_sma_lookback: int = 5
    atr_lookback: int = 14
    atr_stop_multiple: Decimal = Decimal("2")
    max_holding_sessions: int = 10
    universe: tuple[str, ...] = ("SPY", "QQQ", "IWM", "DIA")
    strategy_id: str = SWING_STRATEGY_ID
    strategy_version: str = SWING_STRATEGY_VERSION

    def __post_init__(self) -> None:
        for name in (
            "trend_sma_lookback",
            "rsi_lookback",
            "exit_sma_lookback",
            "atr_lookback",
            "max_holding_sessions",
        ):
            _require_lookback(getattr(self, name), name)
        for name in (
            "rsi_entry_threshold",
            "rsi_exit_threshold",
            "atr_stop_multiple",
        ):
            _require_decimal(getattr(self, name), name, positive=True)
        universe = tuple(str(symbol).strip().upper() for symbol in self.universe)
        if not universe or any(not symbol for symbol in universe):
            raise SwingStrategyError("universe must contain at least one symbol")
        if len(universe) != len(set(universe)):
            raise SwingStrategyError("universe cannot contain duplicate symbols")
        if not set(universe).issubset(REGISTERED_SWING_UNIVERSE):
            raise SwingStrategyError("universe cannot expand beyond SPY/QQQ/IWM/DIA")
        object.__setattr__(self, "universe", universe)
        if (
            self.strategy_id != SWING_STRATEGY_ID
            or self.strategy_version != SWING_STRATEGY_VERSION
        ):
            raise SwingStrategyError("SWING_V1 identity is fixed by registration")
        changed = [
            name
            for name, expected in _REGISTERED_SWING_VALUES.items()
            if getattr(self, name) != expected
        ]
        if changed:
            raise SwingStrategyError(
                "REGISTERED_SWING_V1 parameter change requires a new registered "
                "version: " + ", ".join(changed)
            )


def _validated_series(bars: tuple[DailyBar, ...]) -> tuple[DailyBar, ...]:
    ordered = tuple(bars)
    for bar in ordered:
        if not isinstance(bar, DailyBar):
            raise SwingStrategyError("series must contain only DailyBar values")
    if ordered:
        symbol = ordered[0].symbol
        for previous, current in zip(ordered, ordered[1:]):
            if current.symbol != symbol:
                raise SwingStrategyError("series cannot mix symbols")
            if current.session_date <= previous.session_date:
                raise SwingStrategyError(
                    "series must be strictly chronological without duplicates"
                )
    return ordered


def simple_moving_average(
    bars: tuple[DailyBar, ...], lookback: int
) -> Decimal | None:
    """Mean of the last ``lookback`` closes, or None with insufficient history."""

    _require_lookback(lookback, "lookback")
    ordered = _validated_series(bars)
    if len(ordered) < lookback:
        return None
    window = ordered[-lookback:]
    total = sum((bar.close for bar in window), Decimal("0"))
    return total / Decimal(lookback)


def wilder_rsi(bars: tuple[DailyBar, ...], lookback: int) -> Decimal | None:
    """Connors-style RSI over closes using Wilder smoothing.

    Requires at least ``lookback + 1`` closes.  The initial average gain and
    loss come from the first ``lookback`` deltas; every remaining delta is
    Wilder-smoothed.  An all-loss series returns 0, an all-gain series returns
    100, and a perfectly flat series returns the neutral 50 — none of them can
    divide by zero.
    """

    _require_lookback(lookback, "lookback")
    ordered = _validated_series(bars)
    if len(ordered) < lookback + 1:
        return None
    closes = tuple(bar.close for bar in ordered)
    deltas = tuple(later - earlier for earlier, later in zip(closes, closes[1:]))
    gains = tuple(delta if delta > 0 else Decimal("0") for delta in deltas)
    losses = tuple(-delta if delta < 0 else Decimal("0") for delta in deltas)
    period = Decimal(lookback)
    avg_gain = sum(gains[:lookback], Decimal("0")) / period
    avg_loss = sum(losses[:lookback], Decimal("0")) / period
    for gain, loss in zip(gains[lookback:], losses[lookback:]):
        avg_gain = (avg_gain * (period - 1) + gain) / period
        avg_loss = (avg_loss * (period - 1) + loss) / period
    if avg_loss == 0:
        return Decimal("100") if avg_gain > 0 else Decimal("50")
    if avg_gain == 0:
        return Decimal("0")
    return (Decimal("100") * avg_gain) / (avg_gain + avg_loss)


def average_true_range(
    bars: tuple[DailyBar, ...], lookback: int
) -> Decimal | None:
    """Wilder ATR: mean of the first ``lookback`` true ranges, then smoothing."""

    _require_lookback(lookback, "lookback")
    ordered = _validated_series(bars)
    if len(ordered) < lookback + 1:
        return None
    true_ranges = tuple(
        max(
            current.high - current.low,
            abs(current.high - previous.close),
            abs(current.low - previous.close),
        )
        for previous, current in zip(ordered, ordered[1:])
    )
    period = Decimal(lookback)
    atr = sum(true_ranges[:lookback], Decimal("0")) / period
    for true_range in true_ranges[lookback:]:
        atr = (atr * (period - 1) + true_range) / period
    return atr


@dataclass(frozen=True, slots=True)
class SwingSignal:
    symbol: str
    action: SwingAction
    reason_codes: tuple[str, ...]
    close: Decimal
    sma_trend: Decimal | None
    rsi: Decimal | None
    atr: Decimal | None
    stop_price: Decimal | None
    evaluated_session_date: date

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise SwingStrategyError("symbol cannot be blank")
        object.__setattr__(self, "symbol", self.symbol.strip().upper())
        object.__setattr__(self, "action", SwingAction(self.action))
        if not self.reason_codes or any(
            not isinstance(code, str) or not code.strip()
            for code in self.reason_codes
        ):
            raise SwingStrategyError("every signal needs explicit reason codes")
        _require_decimal(self.close, "close", positive=True)
        for name in ("sma_trend", "rsi", "atr", "stop_price"):
            value = getattr(self, name)
            if value is not None:
                _require_decimal(value, name)
        _require_session_date(
            self.evaluated_session_date, "evaluated_session_date"
        )
        if self.action is SwingAction.ENTER_LONG and (
            self.stop_price is None or self.stop_price <= 0
        ):
            raise SwingStrategyError("ENTER_LONG requires a positive stop price")


def evaluate_swing_signal(
    bars: tuple[DailyBar, ...],
    *,
    config: SwingConfig,
    position_open: bool,
    entry_session_date: date | None = None,
    entry_stop_price: Decimal | None = None,
) -> SwingSignal:
    """Evaluate one symbol's registered SWING_V1 signal on the last close.

    Decisions apply to the next session.  Missing history stands aside when
    flat and holds when a position is open — it never forces an exit alone.
    """

    if not isinstance(config, SwingConfig):
        raise SwingStrategyError("config must be a SwingConfig")
    if not isinstance(position_open, bool):
        raise SwingStrategyError("position_open must be boolean")
    ordered = _validated_series(bars)
    if not ordered:
        raise SwingStrategyError("evaluation requires at least one daily bar")
    last = ordered[-1]
    if last.symbol not in config.universe:
        raise SwingStrategyError("symbol is outside the registered universe")
    if not position_open and (
        entry_session_date is not None or entry_stop_price is not None
    ):
        raise SwingStrategyError("entry state is only valid with an open position")
    if entry_session_date is not None:
        _require_session_date(entry_session_date, "entry_session_date")
        if entry_session_date > last.session_date:
            raise SwingStrategyError("entry_session_date cannot postdate the bars")
    if entry_stop_price is not None:
        _require_decimal(entry_stop_price, "entry_stop_price", positive=True)

    sma_trend = simple_moving_average(ordered, config.trend_sma_lookback)
    rsi = wilder_rsi(ordered, config.rsi_lookback)
    atr = average_true_range(ordered, config.atr_lookback)

    def signal(
        action: SwingAction,
        reasons: tuple[str, ...],
        stop_price: Decimal | None,
    ) -> SwingSignal:
        return SwingSignal(
            symbol=last.symbol,
            action=action,
            reason_codes=reasons,
            close=last.close,
            sma_trend=sma_trend,
            rsi=rsi,
            atr=atr,
            stop_price=stop_price,
            evaluated_session_date=last.session_date,
        )

    if sma_trend is None or rsi is None or atr is None:
        if position_open:
            return signal(
                SwingAction.HOLD, ("insufficient_history",), entry_stop_price
            )
        return signal(SwingAction.STAND_ASIDE, ("insufficient_history",), None)

    if not position_open:
        trend_passed = last.close > sma_trend
        oversold = rsi < config.rsi_entry_threshold
        if trend_passed and oversold:
            stop_price = last.close - atr * config.atr_stop_multiple
            if stop_price <= 0:
                return signal(SwingAction.STAND_ASIDE, ("stop_nonpositive",), None)
            return signal(
                SwingAction.ENTER_LONG,
                ("trend_filter_passed", "rsi_oversold_entry"),
                stop_price,
            )
        reasons: list[str] = []
        if not trend_passed:
            reasons.append("below_trend_sma")
        if not oversold:
            reasons.append("rsi_not_oversold")
        return signal(SwingAction.STAND_ASIDE, tuple(reasons), None)

    exit_sma = simple_moving_average(ordered, config.exit_sma_lookback)
    exit_reasons: list[str] = []
    if rsi > config.rsi_exit_threshold:
        exit_reasons.append("rsi_exit")
    if exit_sma is not None and last.close > exit_sma:
        exit_reasons.append("exit_sma_crossed")
    if entry_stop_price is not None and last.close <= entry_stop_price:
        exit_reasons.append("atr_stop_breached")
    if last.close < sma_trend:
        exit_reasons.append("trend_filter_lost")
    if entry_session_date is not None:
        held_sessions = sum(
            1 for bar in ordered if bar.session_date > entry_session_date
        )
        if held_sessions >= config.max_holding_sessions:
            exit_reasons.append("max_holding_sessions_reached")
    if exit_reasons:
        return signal(
            SwingAction.EXIT_LONG, tuple(exit_reasons), entry_stop_price
        )
    return signal(SwingAction.HOLD, ("hold_criteria_met",), entry_stop_price)


__all__ = [
    "REGISTERED_SWING_UNIVERSE",
    "SWING_STRATEGY_ID",
    "SWING_STRATEGY_VERSION",
    "DailyBar",
    "SwingAction",
    "SwingConfig",
    "SwingSignal",
    "SwingStrategyError",
    "average_true_range",
    "evaluate_swing_signal",
    "simple_moving_average",
    "wilder_rsi",
]
