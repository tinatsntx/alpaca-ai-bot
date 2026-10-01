"""Strategy registry."""

from __future__ import annotations

from trader.strategies.base import (
    LONG,
    SHORT,
    Choice,
    DayContext,
    IntradayStrategy,
    Range,
    Signal,
    SwingEntry,
    SwingStrategy,
    clean_params,
)
from trader.strategies.late_momentum import LateDayMomentum
from trader.strategies.orb import OpeningRangeBreakout
from trader.strategies.recipe import SwingRecipe
from trader.strategies.swing_breakout import SwingBreakout
from trader.strategies.swing_rsi2 import SwingRsi2
from trader.strategies.vwap_pullback import VwapPullback
from trader.strategies.vwap_reversion import VwapReversion

INTRADAY: dict[str, IntradayStrategy] = {
    s.name: s for s in (OpeningRangeBreakout(), VwapPullback(), VwapReversion(), LateDayMomentum())
}
SWING: dict[str, SwingStrategy] = {s.name: s for s in (SwingRsi2(), SwingBreakout(), SwingRecipe())}
ALL: dict[str, IntradayStrategy | SwingStrategy] = {**INTRADAY, **SWING}
BY_CODE = {s.code: s for s in ALL.values()}

__all__ = [
    "ALL", "BY_CODE", "INTRADAY", "SWING", "LONG", "SHORT", "Choice", "DayContext", "IntradayStrategy",
    "Range", "Signal", "SwingEntry", "SwingStrategy", "clean_params",
]
