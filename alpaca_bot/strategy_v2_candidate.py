"""Preregistered, research-only volatility-scaled opening-range candidate.

This module deliberately has no broker, executor, scheduler, or session-engine
imports.  It shares the causal V1 entry contract for comparable research, then
replaces only the exit-distance hypothesis with a fixed causal ATR rule.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal
from typing import Iterable

from .data import Feed, MarketBar, MarketQuote, canonical_sha256
from .live_bar_gap_normalization import bar_is_imputed
from .market_calendar import OfficialSessionCalendar
from .strategy import (
    OpeningRangeConfig,
    OpeningRangeMomentumStrategy,
    StrategyContext,
    StrategyError,
    StrategyEvaluation,
)


STRATEGY_ID = "ORB_ATR_EXIT_V2_CANDIDATE"
STRATEGY_VERSION = "PREREGISTERED_RESEARCH_V2"
MODEL_ID = "ORB_ATR_EXIT_V2_RESEARCH_ONLY"
EXECUTION_AUTHORITY = "RESEARCH_ONLY_NO_ORDER_AUTHORITY"
EDGE_CLAIM = "NO_EDGE_CLAIM"
ATR_FEATURE_VERSION = "causal_true_range_atr_14_v1"


@dataclass(frozen=True, slots=True)
class StrategyV2Config(OpeningRangeConfig):
    """Exact preregistered V2 parameters.

    ``stop_loss_bps`` and ``take_profit_bps`` remain zero-valued compatibility
    fields for the shared entry implementation.  They never determine a V2
    exit; the fixed ATR multiples below do.
    """

    stop_loss_bps: Decimal = Decimal("0")
    take_profit_bps: Decimal = Decimal("0")
    strategy_id: str = STRATEGY_ID
    strategy_version: str = STRATEGY_VERSION
    atr_lookback: int = 14
    atr_stop_multiple: Decimal = Decimal("1")
    atr_target_multiple: Decimal = Decimal("2")

    def __post_init__(self) -> None:
        OpeningRangeConfig.__post_init__(self)
        if self.strategy_id != STRATEGY_ID or self.strategy_version != STRATEGY_VERSION:
            raise StrategyError("Strategy V2 identity is fixed by preregistration")
        if self.atr_lookback != 14:
            raise StrategyError("Strategy V2 requires the preregistered 14-bar ATR")
        if self.atr_stop_multiple != Decimal("1"):
            raise StrategyError("Strategy V2 requires a 1.0 ATR stop distance")
        if self.atr_target_multiple != Decimal("2"):
            raise StrategyError("Strategy V2 requires a 2.0 ATR target distance")
        if self.stop_loss_bps != 0 or self.take_profit_bps != 0:
            raise StrategyError("Strategy V2 fixed-bps compatibility fields must remain zero")


@dataclass(frozen=True, slots=True)
class CausalAtr:
    value: Decimal
    source_event_ids: tuple[str, ...]
    anchor_event_id: str
    version: str = ATR_FEATURE_VERSION

    def __post_init__(self) -> None:
        if not self.value.is_finite() or self.value <= 0:
            raise StrategyError("ATR must be a finite positive Decimal")
        if len(self.source_event_ids) != 15:
            raise StrategyError("14-bar ATR requires exactly 15 source bars")
        if self.source_event_ids[-1] != self.anchor_event_id:
            raise StrategyError("ATR lineage must terminate at the immutable anchor")

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


def derive_causal_atr(
    bars: Iterable[MarketBar],
    *,
    anchor_event_id: str,
    lookback: int = 14,
) -> CausalAtr | None:
    """Compute ATR from the closed-bar prefix ending at ``anchor_event_id``.

    Fourteen true ranges require the anchor plus fourteen preceding bars.  No
    bar after the immutable anchor can affect the value or its lineage.
    """

    if lookback != 14:
        raise StrategyError("Strategy V2 ATR lookback is fixed at 14")
    ordered = tuple(bars)
    try:
        anchor_index = next(
            index for index, bar in enumerate(ordered) if bar.event_id == anchor_event_id
        )
    except StopIteration:
        return None
    if anchor_index < lookback:
        return None
    window = ordered[anchor_index - lookback : anchor_index + 1]
    if any(bar_is_imputed(bar) for bar in window):
        return None
    true_ranges = tuple(
        max(
            current.high - current.low,
            abs(current.high - previous.close),
            abs(current.low - previous.close),
        )
        for previous, current in zip(window[:-1], window[1:], strict=True)
    )
    value = sum(true_ranges, Decimal("0")) / Decimal(lookback)
    if value <= 0:
        return None
    return CausalAtr(
        value=value,
        source_event_ids=tuple(bar.event_id for bar in window),
        anchor_event_id=anchor_event_id,
    )


class StrategyV2Candidate(OpeningRangeMomentumStrategy):
    """Research-only candidate with the shared V1 entry and causal ATR exits."""

    config: StrategyV2Config

    def __init__(
        self,
        config: StrategyV2Config,
        calendar: OfficialSessionCalendar,
    ) -> None:
        super().__init__(config, calendar, use_context_gates=True)

    def evaluate(
        self,
        *,
        context: StrategyContext,
        symbol: str,
        bars: Iterable[MarketBar],
        quote: MarketQuote,
        decision_event_id: str,
        decision_event_available_at: datetime,
        as_of_utc: datetime,
    ) -> StrategyEvaluation:
        ordered = tuple(bars)
        evaluation = super().evaluate(
            context=context,
            symbol=symbol,
            bars=ordered,
            quote=quote,
            decision_event_id=decision_event_id,
            decision_event_available_at=decision_event_available_at,
            as_of_utc=as_of_utc,
        )
        candidate = evaluation.candidate
        if candidate is None:
            return evaluation
        assert evaluation.signal_event_id is not None
        atr = derive_causal_atr(
            ordered,
            anchor_event_id=evaluation.signal_event_id,
            lookback=self.config.atr_lookback,
        )
        if atr is None:
            return self._reject(
                "atr_history_unavailable",
                evaluation.evaluated_at_utc,
                evaluation.signal_event_id,
                evaluation.signal_created_at_utc,
                evaluation.signal_expires_at_utc,
            )
        stop_price = quote.ask - atr.value * self.config.atr_stop_multiple
        if stop_price <= 0:
            return self._reject(
                "atr_stop_nonpositive",
                evaluation.evaluated_at_utc,
                evaluation.signal_event_id,
                evaluation.signal_created_at_utc,
                evaluation.signal_expires_at_utc,
            )
        take_profit = quote.ask + atr.value * self.config.atr_target_multiple
        source_event_ids = tuple(
            dict.fromkeys((*candidate.source_event_ids, *atr.source_event_ids))
        )
        snapshot_sha256 = canonical_sha256(
            {
                "parent_feature_snapshot_id": candidate.feature_snapshot_id,
                "atr": atr,
                "entry_reference": quote.ask,
                "stop_price": stop_price,
                "take_profit": take_profit,
                "strategy_config_sha256": canonical_sha256(self.config),
                "execution_authority": EXECUTION_AUTHORITY,
                "edge_claim": EDGE_CLAIM,
            }
        )
        return replace(
            evaluation,
            candidate=replace(
                candidate,
                source_event_ids=source_event_ids,
                feature_snapshot_id=f"feature_{snapshot_sha256[:32]}",
                reason_codes=(
                    "opening_range_breakout",
                    "later_event_confirmed",
                    "causal_atr_exit_distances",
                    "research_only_no_order_authority",
                ),
                stop_price=stop_price,
                take_profit=take_profit,
            ),
        )


def default_strategy_v2(
    *,
    expected_feed: Feed | str,
    calendar: OfficialSessionCalendar,
    universe: tuple[str, ...] = ("SPY", "QQQ", "IWM", "DIA"),
) -> StrategyV2Candidate:
    """Construct the exact preregistered candidate for broker-free research."""

    return StrategyV2Candidate(
        StrategyV2Config(expected_feed=expected_feed, universe=universe),
        calendar,
    )


__all__ = [
    "ATR_FEATURE_VERSION",
    "CausalAtr",
    "EDGE_CLAIM",
    "EXECUTION_AUTHORITY",
    "MODEL_ID",
    "STRATEGY_ID",
    "STRATEGY_VERSION",
    "StrategyV2Candidate",
    "StrategyV2Config",
    "default_strategy_v2",
    "derive_causal_atr",
]
