"""Strategy contracts shared by the live engine and the backtester.

Strategies are pure functions of bar history: the same code produces the live
signal and the backtest signal, so research results describe what the engine
actually does.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from typing import ClassVar, Mapping

from trader.data import DailyBars, DayBars
from trader.timeutil import Session

LONG = "long"
SHORT = "short"


@dataclass(frozen=True)
class Range:
    """Allowed numeric values for one setting (inclusive)."""

    lo: float
    hi: float
    integer: bool = False


@dataclass(frozen=True)
class Choice:
    """Allowed values for one categorical or on/off setting."""

    values: tuple


def clean_params(strategy, params: object) -> dict | None:
    """Settings coerced to their declared types, or None if any value is
    missing, unknown, or outside the strategy's declared bounds.

    The nightly study, the AI coach, and the engine's settings loader all go
    through this, so no setting outside the bounds can ever reach trading.
    Numbers may arrive as text (the AI coach answers in strings).
    """
    if not isinstance(params, Mapping) or set(params) != set(strategy.defaults):
        return None
    out: dict = {}
    for key in strategy.defaults:
        bound = strategy.bounds[key]
        value = params[key]
        if isinstance(bound, Choice):
            if any(isinstance(v, bool) for v in bound.values):
                if isinstance(value, str) and value.strip().lower() in ("true", "false"):
                    value = value.strip().lower() == "true"
                if not isinstance(value, bool):
                    return None
            elif not isinstance(value, str):
                return None
            if value not in bound.values:
                return None
            out[key] = value
            continue
        if isinstance(value, bool):
            return None
        try:
            number = float(value)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(number) or not (bound.lo <= number <= bound.hi):
            return None
        if bound.integer:
            if not number.is_integer():
                return None
            out[key] = int(number)
        else:
            out[key] = round(number, 2)
    return out


@dataclass(frozen=True)
class Signal:
    strategy: str
    symbol: str
    side: str  # "long" | "short"
    style: str  # "intraday" | "swing"
    bar_ts: int  # epoch seconds of the signal bar's start (daily: session open)
    decision_ts: int  # epoch seconds when the signal became knowable
    entry_ref: float  # reference price (signal bar close)
    stop: float
    target: float | None
    score: float = 1.0
    reason: str = ""

    @property
    def risk_per_share(self) -> float:
        return abs(self.entry_ref - self.stop)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class DayContext:
    session: Session
    prev_close: float | None = None
    daily_atr: float | None = None


class IntradayStrategy:
    name: ClassVar[str]
    code: ClassVar[str]  # short code used in client order ids
    style: ClassVar[str] = "intraday"
    timeframe: ClassVar[int] = 1  # minutes per bar the strategy reads
    description: ClassVar[str] = ""
    defaults: ClassVar[dict]
    grid: ClassVar[list[dict]]
    bounds: ClassVar[dict[str, Range | Choice]]  # the only settings the nightly study or AI may use
    default_weight: ClassVar[float] = 1.0  # size multiplier before any nightly study has judged it

    def signals(self, bars: DayBars, ctx: DayContext, params: dict) -> list[Signal]:
        """Every causal entry signal for the day, in time order."""
        raise NotImplementedError

    def _signal(self, bars: DayBars, i: int, side: str, stop: float, target: float | None,
                score: float, reason: str) -> Signal:
        return Signal(
            strategy=self.name, symbol=bars.symbol, side=side, style=self.style,
            bar_ts=int(bars.ts[i]), decision_ts=int(bars.ts[i]) + bars.tf_minutes * 60,
            entry_ref=float(bars.c[i]), stop=float(stop),
            target=None if target is None else float(target), score=float(score), reason=reason,
        )


@dataclass(frozen=True)
class SwingEntry:
    index: int
    side: str
    stop: float
    target: float | None
    score: float
    reason: str


class SwingStrategy:
    name: ClassVar[str]
    code: ClassVar[str]
    style: ClassVar[str] = "swing"
    description: ClassVar[str] = ""
    defaults: ClassVar[dict]
    grid: ClassVar[list[dict]]
    bounds: ClassVar[dict[str, Range | Choice]]
    default_weight: ClassVar[float] = 1.0

    def entries(self, daily: DailyBars, params: dict) -> list[SwingEntry]:
        """Causal entries; the entry at index t uses the close of day t."""
        raise NotImplementedError

    def should_exit(self, daily: DailyBars, t: int, side: str, entry_index: int, params: dict) -> bool:
        raise NotImplementedError

    def max_hold(self, params: dict) -> int:
        return int(params.get("max_hold", 20))


def valid_levels(side: str, entry: float, stop: float, target: float | None,
                 min_stop_bps: float = 10.0, max_stop_bps: float = 1500.0) -> bool:
    if entry <= 0 or stop <= 0:
        return False
    risk_bps = abs(entry - stop) / entry * 1e4
    if not (min_stop_bps <= risk_bps <= max_stop_bps):
        return False
    if side == LONG:
        return stop < entry and (target is None or target > entry)
    return stop > entry and (target is None or target < entry)
