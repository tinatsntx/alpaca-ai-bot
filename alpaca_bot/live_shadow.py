"""Bounded, zero-submit live shadow composition for the V4 ORB strategy.

This module deliberately has no broker or order-transport dependency.  It can
produce broker-neutral counterfactual order economics, but the terminal result
always declares ``active_order_authority == "NO_TRADE"`` and no code here can
route an order anywhere.
"""

from __future__ import annotations

import time as _time
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from types import MappingProxyType
from typing import Callable, Iterable, Mapping, Protocol

from .data import (
    DataIntegrityError,
    EventEnvelope,
    Feed,
    MarketBar,
    MarketQuote,
    canonical_sha256,
    require_feed,
    require_utc,
    stable_journal_hash,
)
from .domain import (
    OrderPurpose,
    OrderSide,
    RiskDecision,
    TradeCandidate,
)
from .market_calendar import MarketSession
from .market_data_adapter import AlpacaEventContext, AlpacaMarketDataRest
from .safety import FixedRiskEngine, PaperArmToken, RiskContext
from .shadow_evidence import (
    ShadowDecisionJournal,
    ShadowDecisionSnapshot,
    ShadowCounterfactualOrder,
    ShadowEventCheckpoint,
    ShadowSignal,
    build_shadow_counterfactual_order,
    build_shadow_decision,
)
from .strategy import (
    CausalFeatureSnapshot,
    OpeningRangeMomentumStrategy,
    REGIME_FEATURE_VERSION as REGIME_FEATURE_VERSION,
    RELATIVE_VOLUME_FEATURE_VERSION as RELATIVE_VOLUME_FEATURE_VERSION,
    StrategyContext,
    StrategyEvaluation,
    derive_causal_features as derive_causal_features,
)


UTC = timezone.utc


class LiveShadowError(RuntimeError):
    pass


class ShadowTerminalStatus(str, Enum):
    COMPLETED = "completed"
    DEADLINE_REACHED = "deadline_reached"
    EVENT_LIMIT_REACHED = "event_limit_reached"
    FAILED_SAFE = "failed_safe"


@dataclass(frozen=True, slots=True)
class ShadowRiskState:
    current_gross_notional: Decimal = Decimal("0")
    current_positions: int = 0
    counterfactual_order_plans_today: int = 0
    owned_quantity: Decimal = Decimal("0")


class ShadowRiskContextFactory(Protocol):
    def __call__(
        self,
        candidate: TradeCandidate,
        quote: MarketQuote,
        now_utc: datetime,
        deadline_at_utc: datetime,
        state: ShadowRiskState,
    ) -> RiskContext: ...


@dataclass(frozen=True, slots=True)
class ShadowLifecycleEvent:
    event_type: str
    candidate_id: str
    symbol: str
    occurred_at_utc: datetime
    price: Decimal
    quantity: Decimal
    reason: str
    realized_pnl: Decimal | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "occurred_at_utc", require_utc(self.occurred_at_utc, "occurred_at_utc")
        )
        if self.event_type not in {"shadow_entry", "shadow_exit", "shadow_exit_blocked"}:
            raise ValueError("unknown shadow lifecycle event")
        if self.price <= 0 or self.quantity <= 0:
            raise ValueError("shadow lifecycle economics must be positive")


@dataclass(frozen=True, slots=True)
class ShadowOpenPosition:
    candidate_id: str
    symbol: str
    quantity: Decimal
    entry_price: Decimal
    mark_price: Decimal
    unrealized_pnl: Decimal
    stop_price: Decimal
    take_profit: Decimal
    scheduled_exit_at_utc: datetime


@dataclass(frozen=True, slots=True)
class LiveShadowResult:
    run_id: str
    symbol: str
    selected_research_model_id: str
    active_order_authority: str
    status: ShadowTerminalStatus
    terminal_reason: str
    started_at_utc: datetime
    ended_at_utc: datetime
    deadline_at_utc: datetime
    events_seen: int
    bar_events: int
    quote_events: int
    fresh_quotes: int
    stale_quotes: int
    average_latency_ms: Decimal | None
    max_latency_ms: Decimal | None
    candidates: tuple[TradeCandidate, ...]
    risk_decisions: tuple[RiskDecision, ...]
    counterfactual_orders: tuple[ShadowCounterfactualOrder, ...]
    decision_snapshots: tuple[ShadowDecisionSnapshot, ...]
    lifecycle: tuple[ShadowLifecycleEvent, ...]
    open_position: ShadowOpenPosition | None
    realized_pnl: Decimal
    strategy_reason_counts: Mapping[str, int]
    feature_reason_counts: Mapping[str, int]
    journal_hash: str
    invariant_checks: tuple[str, ...]

    def __post_init__(self) -> None:
        for field_name in ("started_at_utc", "ended_at_utc", "deadline_at_utc"):
            object.__setattr__(
                self, field_name, require_utc(getattr(self, field_name), field_name)
            )
        if self.active_order_authority != "NO_TRADE":
            raise ValueError("live shadow can only report NO_TRADE authority")
        object.__setattr__(
            self,
            "strategy_reason_counts",
            MappingProxyType(dict(self.strategy_reason_counts)),
        )
        object.__setattr__(
            self,
            "feature_reason_counts",
            MappingProxyType(dict(self.feature_reason_counts)),
        )

    @property
    def candidate_count(self) -> int:
        return len(self.candidates)

    @property
    def approved_risk_count(self) -> int:
        return sum(decision.approved for decision in self.risk_decisions)

    @property
    def rejected_risk_count(self) -> int:
        return len(self.risk_decisions) - self.approved_risk_count

    @property
    def counterfactual_order_plan_count(self) -> int:
        return len(self.counterfactual_orders)

    @property
    def decision_count(self) -> int:
        return len(self.decision_snapshots)

    @property
    def no_trade_decision_count(self) -> int:
        return sum(
            item.signal is ShadowSignal.NO_TRADE for item in self.decision_snapshots
        )


@dataclass(slots=True)
class _Position:
    candidate: TradeCandidate
    entry_decision_id: str
    entry_event_id: str
    position_lineage_sha256: str
    quantity: Decimal
    entry_price: Decimal
    stop_price: Decimal
    take_profit: Decimal
    scheduled_exit_at_utc: datetime
    session_close_utc: datetime


def _decimal(value: object, field_name: str) -> Decimal:
    if isinstance(value, (bool, float)):
        raise LiveShadowError(f"{field_name} must be exact")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise LiveShadowError(f"{field_name} is invalid") from exc
    if not result.is_finite():
        raise LiveShadowError(f"{field_name} must be finite")
    return result


def _parse_time(value: object, field_name: str) -> datetime:
    if isinstance(value, datetime):
        return require_utc(value, field_name)
    if not isinstance(value, str):
        raise LiveShadowError(f"{field_name} is missing")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        return require_utc(datetime.fromisoformat(normalized), field_name)
    except ValueError as exc:
        raise LiveShadowError(f"{field_name} is invalid") from exc


def _decode_bar(event: EventEnvelope) -> MarketBar:
    payload = event.payload
    return MarketBar(
        event_id=event.event_id,
        symbol=event.symbol or str(payload.get("symbol", "")),
        start_at=_parse_time(payload.get("start_at"), "bar.start_at"),
        end_at=_parse_time(payload.get("end_at"), "bar.end_at"),
        available_at=event.available_at,
        open=_decimal(payload.get("open"), "bar.open"),
        high=_decimal(payload.get("high"), "bar.high"),
        low=_decimal(payload.get("low"), "bar.low"),
        close=_decimal(payload.get("close"), "bar.close"),
        volume=_decimal(payload.get("volume"), "bar.volume"),
        feed=event.feed,
        sequence=event.sequence,
    )


def _decode_quote(event: EventEnvelope) -> MarketQuote:
    payload = event.payload
    return MarketQuote(
        event_id=event.event_id,
        symbol=event.symbol or str(payload.get("symbol", "")),
        event_at=_parse_time(
            payload.get("event_at", event.exchange_timestamp), "quote.event_at"
        ),
        available_at=event.available_at,
        bid=_decimal(payload.get("bid"), "quote.bid"),
        ask=_decimal(payload.get("ask"), "quote.ask"),
        bid_size=_decimal(payload.get("bid_size", "0"), "quote.bid_size"),
        ask_size=_decimal(payload.get("ask_size", "0"), "quote.ask_size"),
        feed=event.feed,
        sequence=event.sequence,
    )


def _anchor_features(
    strategy: OpeningRangeMomentumStrategy,
    symbol: str,
    bars: list[MarketBar],
    evaluation: StrategyEvaluation,
) -> CausalFeatureSnapshot:
    """Use the strategy's own immutable signal selection and frozen features."""

    signal_event_id = evaluation.signal_event_id
    if signal_event_id is None:
        return CausalFeatureSnapshot(None, None, ())
    selection = strategy.select_qualifying_signal(
        symbol=symbol,
        bars=tuple(bars),
        as_of_utc=evaluation.evaluated_at_utc,
    )
    if selection.signal is None or selection.signal.event_id != signal_event_id:
        raise LiveShadowError("strategy signal selection changed during shadow evaluation")
    by_name = {feature.name: feature for feature in selection.frozen_features}
    return CausalFeatureSnapshot(
        by_name.get("relative_volume"),
        by_name.get("regime"),
        (),
    )


def _feature_snapshot_payload(
    features: CausalFeatureSnapshot,
    evaluation: StrategyEvaluation,
) -> dict[str, object]:
    return {
        "signal_event_id": evaluation.signal_event_id,
        "signal_created_at_utc": evaluation.signal_created_at_utc,
        "signal_expires_at_utc": evaluation.signal_expires_at_utc,
        "relative_volume": (
            None if features.relative_volume is None else features.relative_volume.value
        ),
        "relative_volume_feature_id": (
            None
            if features.relative_volume is None
            else features.relative_volume.feature_id
        ),
        "relative_volume_source_event_ids": (
            ()
            if features.relative_volume is None
            else features.relative_volume.source_event_ids
        ),
        "regime": None if features.regime is None else features.regime.value,
        "regime_feature_id": (
            None if features.regime is None else features.regime.feature_id
        ),
        "regime_source_event_ids": (
            () if features.regime is None else features.regime.source_event_ids
        ),
    }


class LiveShadowSession:
    """Evaluate canonical Alpaca events with production strategy/risk APIs."""

    def __init__(
        self,
        *,
        strategy: OpeningRangeMomentumStrategy,
        strategy_context: StrategyContext,
        risk_engine: FixedRiskEngine,
        risk_context_factory: ShadowRiskContextFactory,
        arm_token: PaperArmToken | str | None,
        symbol: str,
        expected_feed: Feed | str,
        deadline_at_utc: datetime,
        expected_provider: str = "alpaca_market_data",
        max_events: int = 25_000,
        clock: Callable[[], datetime] | None = None,
        event_checkpoint: ShadowEventCheckpoint | None = None,
        decision_journal: ShadowDecisionJournal | None = None,
    ) -> None:
        selected_symbol = symbol.strip().upper()
        if selected_symbol not in strategy.config.universe:
            raise ValueError("shadow symbol is outside the strategy universe")
        if isinstance(max_events, bool) or not isinstance(max_events, int) or not 1 <= max_events <= 1_000_000:
            raise ValueError("max_events must be in [1, 1000000]")
        self.strategy = strategy
        self.strategy_context = strategy_context
        self.risk_engine = risk_engine
        self.risk_context_factory = risk_context_factory
        self.arm_token = arm_token
        self.symbol = selected_symbol
        self.expected_feed = require_feed(expected_feed)
        if not isinstance(expected_provider, str) or not expected_provider.strip():
            raise ValueError("expected_provider cannot be blank")
        self.expected_provider = expected_provider.strip()
        self.deadline_at_utc = require_utc(deadline_at_utc, "deadline_at_utc")
        self.max_events = max_events
        self.clock = clock or (lambda: datetime.now(UTC))
        self.event_checkpoint = event_checkpoint
        self.decision_journal = decision_journal

    def run(self, events: Iterable[EventEnvelope]) -> LiveShadowResult:
        started = require_utc(self.clock(), "shadow start time")
        if self.deadline_at_utc <= started:
            raise ValueError("shadow deadline must follow its start")
        event_stream: Iterable[EventEnvelope] = events
        if self.event_checkpoint is not None:
            event_stream = self.event_checkpoint.merge(events).events
        consumed: list[EventEnvelope] = []
        bars: list[MarketBar] = []
        bar_envelopes: list[EventEnvelope] = []
        candidates: list[TradeCandidate] = []
        decisions: list[RiskDecision] = []
        counterfactual_orders: list[ShadowCounterfactualOrder] = []
        decision_snapshots: list[ShadowDecisionSnapshot] = []
        lifecycle: list[ShadowLifecycleEvent] = []
        seen_events: dict[str, EventEnvelope] = {}
        seen_deduplication_keys: dict[str, EventEnvelope] = {}
        seen_candidates: set[str] = set()
        strategy_reasons: Counter[str] = Counter()
        feature_reasons: Counter[str] = Counter()
        latencies_ms: list[Decimal] = []
        fresh_quotes = 0
        stale_quotes = 0
        quote_events = 0
        bar_events = 0
        counterfactual_order_plans = 0
        gross = Decimal("0")
        realized_pnl = Decimal("0")
        position: _Position | None = None
        last_quote: MarketQuote | None = None
        last_available: datetime | None = None
        anchor_event_id: str | None = None
        anchor_created_at: datetime | None = None
        anchor_expires_at: datetime | None = None
        anchor_features: CausalFeatureSnapshot | None = None
        attempt_reason_codes: list[str] = []
        entry_emitted = False
        opportunity_terminal = False
        status = ShadowTerminalStatus.COMPLETED
        terminal_reason = "source_exhausted"

        def bind_anchor(evaluation: StrategyEvaluation) -> CausalFeatureSnapshot:
            nonlocal anchor_event_id, anchor_created_at, anchor_expires_at, anchor_features
            if evaluation.signal_event_id is None:
                return CausalFeatureSnapshot(None, None, ())
            if (
                evaluation.signal_created_at_utc is None
                or evaluation.signal_expires_at_utc is None
            ):
                raise LiveShadowError("strategy signal timestamps are incomplete")
            selected_features = _anchor_features(
                self.strategy, self.symbol, bars, evaluation
            )
            selected_identity = (
                evaluation.signal_event_id,
                evaluation.signal_created_at_utc,
                evaluation.signal_expires_at_utc,
            )
            existing_identity = (
                anchor_event_id,
                anchor_created_at,
                anchor_expires_at,
            )
            if anchor_event_id is None:
                anchor_event_id, anchor_created_at, anchor_expires_at = selected_identity
                anchor_features = selected_features
            elif selected_identity != existing_identity:
                raise LiveShadowError("later event attempted to replace the frozen signal")
            elif selected_features != anchor_features:
                raise LiveShadowError("later event attempted to refresh frozen signal features")
            assert anchor_features is not None
            return anchor_features

        try:
            for event in event_stream:
                if len(consumed) >= self.max_events:
                    status = ShadowTerminalStatus.EVENT_LIMIT_REACHED
                    terminal_reason = "event_limit_reached"
                    break
                if require_utc(self.clock(), "shadow clock") >= self.deadline_at_utc:
                    status = ShadowTerminalStatus.DEADLINE_REACHED
                    terminal_reason = "deadline_reached"
                    break
                event.verify_checksum()
                if event.provider != self.expected_provider:
                    raise LiveShadowError("unexpected event provider")
                if event.run_id != self.strategy_context.run_id:
                    raise LiveShadowError("event run_id does not match shadow run")
                if event.feed is not self.expected_feed:
                    raise LiveShadowError("event feed differs from shadow feed")
                if event.symbol != self.symbol:
                    raise LiveShadowError("event symbol differs from shadow symbol")
                prior_event = seen_events.get(event.event_id)
                if prior_event is not None:
                    if not ShadowEventCheckpoint._same_observation(
                        prior_event, event
                    ):
                        raise LiveShadowError("conflicting duplicate event_id")
                    strategy_reasons.update(("duplicate_event_suppressed",))
                    continue
                if event.deduplication_key is not None:
                    prior_semantic = seen_deduplication_keys.get(
                        event.deduplication_key
                    )
                    if prior_semantic is not None:
                        if not ShadowEventCheckpoint._same_observation(
                            prior_semantic, event
                        ):
                            raise LiveShadowError(
                                "conflicting semantic duplicate event"
                            )
                        strategy_reasons.update(
                            ("semantic_duplicate_event_suppressed",)
                        )
                        continue
                if last_available is not None and event.available_at < last_available:
                    raise LiveShadowError("events are out of availability order")
                if event.available_at > self.deadline_at_utc:
                    status = ShadowTerminalStatus.DEADLINE_REACHED
                    terminal_reason = "event_after_deadline"
                    break
                seen_events[event.event_id] = event
                if event.deduplication_key is not None:
                    seen_deduplication_keys[event.deduplication_key] = event
                last_available = event.available_at
                consumed.append(event)
                latency = event.available_at - event.exchange_timestamp
                if latency < timedelta(0):
                    raise LiveShadowError("negative event latency")
                latencies_ms.append(
                    Decimal(latency.days * 86_400_000)
                    + Decimal(latency.seconds * 1000)
                    + Decimal(latency.microseconds) / Decimal("1000")
                )
                if event.event_type == "bar":
                    bar = _decode_bar(event)
                    # Strategy receives official-session bars only.  Pre/post
                    # market lookback may still be captured by other tools.
                    session = self.strategy.calendar.session_for_timestamp(bar.start_at)
                    if session is not None and session.open_utc <= bar.start_at and bar.end_at <= session.close_utc:
                        bars.append(bar)
                        bar_envelopes.append(event)
                    bar_events += 1
                    continue
                if event.event_type != "quote":
                    raise LiveShadowError("shadow accepts only bar and quote events")
                quote = _decode_quote(event)
                last_quote = quote
                quote_events += 1
                quote_age = event.available_at - quote.event_at
                quote_is_fresh = quote_age <= self.strategy.config.max_quote_age
                if quote_is_fresh:
                    fresh_quotes += 1
                else:
                    stale_quotes += 1
                    strategy_reasons.update(("stale_quote",))

                if position is not None and quote_is_fresh:
                    exit_reason: str | None = None
                    if quote.bid <= position.stop_price:
                        exit_reason = "stop_loss"
                    elif quote.bid >= position.take_profit:
                        exit_reason = "take_profit"
                    elif quote.available_at >= position.session_close_utc:
                        exit_reason = "session_close"
                    elif quote.available_at >= position.scheduled_exit_at_utc:
                        exit_reason = "maximum_holding_period"
                    if exit_reason is not None:
                        exit_candidate = self._exit_candidate(position, quote, exit_reason)
                        candidates.append(exit_candidate)
                        exit_state = ShadowRiskState(
                            current_gross_notional=gross,
                            current_positions=1,
                            counterfactual_order_plans_today=counterfactual_order_plans,
                            owned_quantity=position.quantity,
                        )
                        risk_context = self.risk_context_factory(
                            exit_candidate,
                            quote,
                            quote.available_at,
                            self.deadline_at_utc,
                            exit_state,
                        )
                        decision = self.risk_engine.evaluate(
                            exit_candidate, risk_context, self.arm_token
                        )
                        decisions.append(decision)
                        if decision.approved:
                            counterfactual_order = build_shadow_counterfactual_order(
                                exit_candidate,
                                decision,
                                created_at_utc=quote.available_at,
                            )
                            counterfactual_orders.append(counterfactual_order)
                            decision_snapshots.append(
                                build_shadow_decision(
                                    signal=ShadowSignal.EXIT,
                                    decision_event=event,
                                    available_events=(*bar_envelopes, event),
                                    model_id=self.strategy_context.model_id,
                                    strategy_id=self.strategy.config.strategy_id,
                                    strategy_reason_codes=(
                                        "shadow_exit_triggered",
                                        exit_reason,
                                    ),
                                    risk_reason_codes=decision.reason_codes,
                                    intended_order=counterfactual_order,
                                    prior_entry_decision_id=position.entry_decision_id,
                                    prior_entry_event_id=position.entry_event_id,
                                    position_lineage_sha256=position.position_lineage_sha256,
                                    feature_snapshot={
                                        "exit_reason": exit_reason,
                                        "stop_price": position.stop_price,
                                        "take_profit": position.take_profit,
                                        "scheduled_exit_at_utc": position.scheduled_exit_at_utc,
                                    },
                                )
                            )
                            counterfactual_order_plans += 1
                            pnl = (quote.bid - position.entry_price) * position.quantity
                            realized_pnl += pnl
                            lifecycle.append(
                                ShadowLifecycleEvent(
                                    "shadow_exit",
                                    exit_candidate.stable_id,
                                    self.symbol,
                                    quote.available_at,
                                    quote.bid,
                                    position.quantity,
                                    exit_reason,
                                    pnl,
                                )
                            )
                            position = None
                            gross = Decimal("0")
                        else:
                            decision_snapshots.append(
                                build_shadow_decision(
                                    signal=ShadowSignal.NO_TRADE,
                                    decision_event=event,
                                    available_events=(*bar_envelopes, event),
                                    model_id=self.strategy_context.model_id,
                                    strategy_id=self.strategy.config.strategy_id,
                                    strategy_reason_codes=(
                                        "shadow_exit_triggered",
                                        exit_reason,
                                    ),
                                    risk_reason_codes=decision.reason_codes,
                                    no_trade_reason_codes=("exit_risk_rejected",),
                                    feature_snapshot={
                                        "exit_reason": exit_reason,
                                        "stop_price": position.stop_price,
                                        "take_profit": position.take_profit,
                                        "scheduled_exit_at_utc": position.scheduled_exit_at_utc,
                                    },
                                )
                            )
                            lifecycle.append(
                                ShadowLifecycleEvent(
                                    "shadow_exit_blocked",
                                    exit_candidate.stable_id,
                                    self.symbol,
                                    quote.available_at,
                                    quote.bid,
                                    position.quantity,
                                    "risk_rejected",
                                )
                            )

                evaluation = self.strategy.evaluate(
                    context=self.strategy_context,
                    symbol=self.symbol,
                    bars=tuple(bars),
                    quote=quote,
                    decision_event_id=event.event_id,
                    decision_event_available_at=event.available_at,
                    as_of_utc=event.available_at,
                )
                features = bind_anchor(evaluation)
                feature_reasons.update(features.reason_codes)
                feature_snapshot = _feature_snapshot_payload(features, evaluation)
                strategy_reasons.update(evaluation.reason_codes)
                candidate = evaluation.candidate
                if candidate is None:
                    no_trade_reasons = list(evaluation.reason_codes)
                    if not quote_is_fresh:
                        no_trade_reasons.append("stale_quote")
                    if evaluation.signal_event_id is not None:
                        attempt_reason_codes.extend(no_trade_reasons)
                    if "signal_expired" in evaluation.reason_codes and not entry_emitted:
                        no_trade_reasons.append("terminal_no_trade")
                        opportunity_terminal = True
                    decision_snapshots.append(
                        build_shadow_decision(
                            signal=ShadowSignal.NO_TRADE,
                            decision_event=event,
                            available_events=(*bar_envelopes, event),
                            model_id=self.strategy_context.model_id,
                            strategy_id=self.strategy.config.strategy_id,
                            strategy_reason_codes=evaluation.reason_codes,
                            feature_reason_codes=features.reason_codes,
                            no_trade_reason_codes=tuple(dict.fromkeys(no_trade_reasons)),
                            signal_event_id=evaluation.signal_event_id,
                            feature_snapshot=feature_snapshot,
                        )
                    )
                    continue
                if candidate.stable_id in seen_candidates:
                    strategy_reasons.update(("duplicate_signal_suppressed",))
                    if not entry_emitted:
                        attempt_reason_codes.append("duplicate_signal_suppressed")
                    decision_snapshots.append(
                        build_shadow_decision(
                            signal=ShadowSignal.NO_TRADE,
                            decision_event=event,
                            available_events=(*bar_envelopes, event),
                            model_id=self.strategy_context.model_id,
                            strategy_id=self.strategy.config.strategy_id,
                            strategy_reason_codes=evaluation.reason_codes,
                            feature_reason_codes=features.reason_codes,
                            no_trade_reason_codes=("duplicate_signal_suppressed",),
                            signal_event_id=evaluation.signal_event_id,
                            feature_snapshot=feature_snapshot,
                        )
                    )
                    continue
                seen_candidates.add(candidate.stable_id)
                candidates.append(candidate)
                state = ShadowRiskState(
                    current_gross_notional=gross,
                    current_positions=0 if position is None else 1,
                    counterfactual_order_plans_today=counterfactual_order_plans,
                    owned_quantity=Decimal("0") if position is None else position.quantity,
                )
                risk_context = self.risk_context_factory(
                    candidate,
                    quote,
                    quote.available_at,
                    self.deadline_at_utc,
                    state,
                )
                decision = self.risk_engine.evaluate(candidate, risk_context, self.arm_token)
                decisions.append(decision)
                if not decision.approved:
                    attempt_reason_codes.extend(("risk_rejected", *decision.reason_codes))
                    decision_snapshots.append(
                        build_shadow_decision(
                            signal=ShadowSignal.NO_TRADE,
                            decision_event=event,
                            available_events=(*bar_envelopes, event),
                            model_id=self.strategy_context.model_id,
                            strategy_id=self.strategy.config.strategy_id,
                            strategy_reason_codes=evaluation.reason_codes,
                            feature_reason_codes=features.reason_codes,
                            risk_reason_codes=decision.reason_codes,
                            no_trade_reason_codes=("risk_rejected",),
                            signal_event_id=evaluation.signal_event_id,
                            feature_snapshot=feature_snapshot,
                        )
                    )
                    continue
                if position is not None:
                    decision_snapshots.append(
                        build_shadow_decision(
                            signal=ShadowSignal.NO_TRADE,
                            decision_event=event,
                            available_events=(*bar_envelopes, event),
                            model_id=self.strategy_context.model_id,
                            strategy_id=self.strategy.config.strategy_id,
                            strategy_reason_codes=evaluation.reason_codes,
                            feature_reason_codes=features.reason_codes,
                            risk_reason_codes=decision.reason_codes,
                            no_trade_reason_codes=("position_already_open",),
                            signal_event_id=evaluation.signal_event_id,
                            feature_snapshot=feature_snapshot,
                        )
                    )
                    continue
                counterfactual_order = build_shadow_counterfactual_order(
                    candidate,
                    decision,
                    created_at_utc=quote.available_at,
                )
                counterfactual_orders.append(counterfactual_order)
                entry_snapshot = build_shadow_decision(
                        signal=ShadowSignal.ENTRY,
                        decision_event=event,
                        available_events=(*bar_envelopes, event),
                        model_id=self.strategy_context.model_id,
                        strategy_id=self.strategy.config.strategy_id,
                        strategy_reason_codes=evaluation.reason_codes,
                        feature_reason_codes=features.reason_codes,
                        risk_reason_codes=decision.reason_codes,
                        signal_event_id=evaluation.signal_event_id,
                        intended_order=counterfactual_order,
                        feature_snapshot=feature_snapshot,
                )
                decision_snapshots.append(entry_snapshot)
                entry_emitted = True
                counterfactual_order_plans += 1
                quantity = (
                    decision.approved_quantity
                    if decision.approved_quantity is not None
                    else decision.approved_notional / quote.ask
                )
                if candidate.stop_price is None or candidate.take_profit is None or candidate.exit_at_utc is None:
                    raise LiveShadowError("entry candidate lacks deterministic exit fields")
                official_session = self.strategy.calendar.require_open(quote.available_at)
                position = _Position(
                    candidate,
                    entry_snapshot.decision_id,
                    event.event_id,
                    canonical_sha256(
                        {
                            "entry_decision_id": entry_snapshot.decision_id,
                            "entry_event_id": event.event_id,
                            "candidate_id": candidate.stable_id,
                            "quantity": quantity,
                            "entry_price": quote.ask,
                        }
                    ),
                    quantity,
                    quote.ask,
                    candidate.stop_price,
                    candidate.take_profit,
                    candidate.exit_at_utc,
                    official_session.close_utc,
                )
                gross = quantity * quote.ask
                lifecycle.append(
                    ShadowLifecycleEvent(
                        "shadow_entry",
                        candidate.stable_id,
                        self.symbol,
                        quote.available_at,
                        quote.ask,
                        quantity,
                        "risk_approved_counterfactual",
                    )
                )
        except (DataIntegrityError, LiveShadowError, ValueError, RuntimeError) as exc:
            status = ShadowTerminalStatus.FAILED_SAFE
            terminal_reason = "failed_safe_" + type(exc).__name__.lower()

        # A quote-free source can still contain the immutable qualifying bar.
        # Use the strategy's own selector so terminal evidence never invents a
        # second shadow-only definition of the opportunity.
        if (
            status is not ShadowTerminalStatus.FAILED_SAFE
            and anchor_event_id is None
            and bars
            and last_available is not None
        ):
            selection = self.strategy.select_qualifying_signal(
                symbol=self.symbol,
                bars=tuple(bars),
                as_of_utc=last_available,
            )
            if selection.signal is not None:
                selected = StrategyEvaluation(
                    candidate=None,
                    reason_codes=("qualifying_signal_selected",),
                    evaluated_at_utc=last_available,
                    signal_event_id=selection.signal.event_id,
                    signal_created_at_utc=selection.signal.end_at,
                    signal_expires_at_utc=(
                        selection.signal.end_at + self.strategy.config.signal_expiry
                    ),
                )
                bind_anchor(selected)

        if (
            anchor_event_id is not None
            and anchor_created_at is not None
            and anchor_expires_at is not None
            and anchor_features is not None
            and not entry_emitted
            and not opportunity_terminal
            and consumed
        ):
            terminal_event = consumed[-1]
            terminal_clock = max(
                terminal_event.exchange_timestamp, terminal_event.available_at
            )
            if terminal_clock >= anchor_expires_at:
                final_opportunity_reason = "signal_expired"
            elif status is ShadowTerminalStatus.DEADLINE_REACHED:
                final_opportunity_reason = "session_ended_before_entry"
            elif status is ShadowTerminalStatus.FAILED_SAFE:
                final_opportunity_reason = "shadow_failed_safe_before_entry"
            else:
                final_opportunity_reason = "source_exhausted_before_entry"
            terminal_reasons = tuple(
                dict.fromkeys(
                    (
                        *attempt_reason_codes,
                        final_opportunity_reason,
                        "terminal_no_trade",
                    )
                )
            )
            terminal_evaluation = StrategyEvaluation(
                candidate=None,
                reason_codes=("terminal_no_trade", final_opportunity_reason),
                evaluated_at_utc=terminal_event.available_at,
                signal_event_id=anchor_event_id,
                signal_created_at_utc=anchor_created_at,
                signal_expires_at_utc=anchor_expires_at,
            )
            decision_snapshots.append(
                build_shadow_decision(
                    signal=ShadowSignal.NO_TRADE,
                    decision_event=terminal_event,
                    available_events=(*bar_envelopes, terminal_event),
                    model_id=self.strategy_context.model_id,
                    strategy_id=self.strategy.config.strategy_id,
                    strategy_reason_codes=terminal_evaluation.reason_codes,
                    feature_reason_codes=anchor_features.reason_codes,
                    no_trade_reason_codes=terminal_reasons,
                    signal_event_id=anchor_event_id,
                    feature_snapshot=_feature_snapshot_payload(
                        anchor_features, terminal_evaluation
                    ),
                )
            )
            strategy_reasons.update(terminal_evaluation.reason_codes)
            opportunity_terminal = True

        wall_end = require_utc(self.clock(), "shadow end time")
        ended = min(
            max(started, wall_end, last_available or started), self.deadline_at_utc
        )
        open_snapshot: ShadowOpenPosition | None = None
        if position is not None and last_quote is not None:
            unrealized = (last_quote.bid - position.entry_price) * position.quantity
            open_snapshot = ShadowOpenPosition(
                position.candidate.stable_id,
                self.symbol,
                position.quantity,
                position.entry_price,
                last_quote.bid,
                unrealized,
                position.stop_price,
                position.take_profit,
                position.scheduled_exit_at_utc,
            )
        average_latency = (
            None
            if not latencies_ms
            else sum(latencies_ms, Decimal("0")) / Decimal(len(latencies_ms))
        )
        result = LiveShadowResult(
            run_id=self.strategy_context.run_id,
            symbol=self.symbol,
            selected_research_model_id=self.strategy_context.model_id,
            active_order_authority="NO_TRADE",
            status=status,
            terminal_reason=terminal_reason,
            started_at_utc=started,
            ended_at_utc=ended,
            deadline_at_utc=self.deadline_at_utc,
            events_seen=len(consumed),
            bar_events=bar_events,
            quote_events=quote_events,
            fresh_quotes=fresh_quotes,
            stale_quotes=stale_quotes,
            average_latency_ms=average_latency,
            max_latency_ms=None if not latencies_ms else max(latencies_ms),
            candidates=tuple(candidates),
            risk_decisions=tuple(decisions),
            counterfactual_orders=tuple(counterfactual_orders),
            decision_snapshots=tuple(decision_snapshots),
            lifecycle=tuple(lifecycle),
            open_position=open_snapshot,
            realized_pnl=realized_pnl,
            strategy_reason_counts=strategy_reasons,
            feature_reason_counts=feature_reasons,
            journal_hash=stable_journal_hash(consumed),
            invariant_checks=(
                "alpaca_provider_bound",
                "exact_feed_and_symbol",
                "closed_bar_causal_features",
                "production_orb_strategy",
                "production_fixed_risk_engine",
                "broker_neutral_counterfactual_order_builder",
                "one_counterfactual_position_per_symbol",
                "every_quote_has_timestamped_decision_evidence",
                "no_trade_reasons_are_explicit",
                "confidence_unscored_not_invented",
                "restart_replay_duplicate_suppression",
                "no_order_transport_dependency",
                "active_order_authority_no_trade",
                "bounded_deadline_and_event_count",
            ),
        )
        if self.decision_journal is not None:
            self.decision_journal.merge(result.decision_snapshots)
        return result

    def _exit_candidate(
        self, position: _Position, quote: MarketQuote, reason: str
    ) -> TradeCandidate:
        stable_id = "candidate_" + canonical_sha256(
            {
                "entry": position.candidate.stable_id,
                "quote": quote.event_id,
                "reason": reason,
                "purpose": "exit",
            }
        )[:32]
        return TradeCandidate(
            stable_id=stable_id,
            strategy_id=position.candidate.strategy_id,
            strategy_version=position.candidate.strategy_version,
            symbol=position.candidate.symbol,
            side=OrderSide.SELL,
            observed_at_utc=quote.event_at,
            available_at_utc=quote.available_at,
            run_id=position.candidate.run_id,
            correlation_id=position.candidate.correlation_id,
            source_event_ids=(position.candidate.stable_id, quote.event_id),
            reason_codes=(reason, "shadow_counterfactual_exit"),
            base_quantity=position.quantity,
            model_id=position.candidate.model_id,
            purpose=OrderPurpose.EXIT,
            source="shadow_exit",
        )


@dataclass(frozen=True, slots=True)
class RestShadowCapture:
    events: tuple[EventEnvelope, ...]
    terminal_reason: str
    polls: int
    duplicate_quotes_suppressed: int
    duplicate_events_suppressed: int = 0


class BoundedRestShadowSource:
    """Backfill closed bars once, then poll the exact latest-quote endpoint."""

    def __init__(
        self,
        adapter: AlpacaMarketDataRest,
        *,
        poll_interval: timedelta = timedelta(seconds=1),
        max_polls: int = 300,
        clock: Callable[[], datetime] | None = None,
        sleeper: Callable[[float], None] = _time.sleep,
    ) -> None:
        if not timedelta(0) <= poll_interval <= timedelta(seconds=60):
            raise ValueError("poll_interval must be in [0, 60 seconds]")
        if isinstance(max_polls, bool) or not isinstance(max_polls, int) or not 1 <= max_polls <= 10_000:
            raise ValueError("max_polls must be in [1, 10000]")
        self.adapter = adapter
        self.poll_interval = poll_interval
        self.max_polls = max_polls
        self.clock = clock or (lambda: datetime.now(UTC))
        self.sleeper = sleeper

    def collect(
        self,
        *,
        session: MarketSession,
        context: AlpacaEventContext,
        symbol: str,
        feed: Feed | str,
        deadline_at_utc: datetime,
        max_events: int = 25_000,
        checkpoint: ShadowEventCheckpoint | None = None,
    ) -> RestShadowCapture:
        deadline = min(
            require_utc(deadline_at_utc, "deadline_at_utc"), session.close_utc
        )
        now = require_utc(self.clock(), "source start time")
        if deadline <= now:
            return RestShadowCapture((), "deadline_reached", 0, 0)
        if isinstance(max_events, bool) or not isinstance(max_events, int) or not 1 <= max_events <= 1_000_000:
            raise ValueError("max_events must be in [1, 1000000]")
        events: list[EventEnvelope] = [] if checkpoint is None else list(checkpoint.load())
        duplicate_events = 0
        event_ids = {event.event_id for event in events}
        events_by_id = {event.event_id: event for event in events}
        events_by_deduplication_key = {
            event.deduplication_key: event
            for event in events
            if event.deduplication_key is not None
        }

        def merge_observations(incoming: Iterable[EventEnvelope]) -> None:
            nonlocal events, duplicate_events, event_ids, events_by_id, events_by_deduplication_key
            batch_events = tuple(incoming)
            if checkpoint is not None:
                merged = checkpoint.merge(batch_events)
                events = list(merged.events)
                event_ids = {event.event_id for event in events}
                events_by_id = {event.event_id: event for event in events}
                events_by_deduplication_key = {
                    event.deduplication_key: event
                    for event in events
                    if event.deduplication_key is not None
                }
                duplicate_events += merged.duplicates_suppressed
                return
            for item in batch_events:
                semantic_prior = (
                    None
                    if item.deduplication_key is None
                    else events_by_deduplication_key.get(item.deduplication_key)
                )
                identity_prior = events_by_id.get(item.event_id)
                prior = identity_prior or semantic_prior
                if prior is not None:
                    if not ShadowEventCheckpoint._same_observation(prior, item):
                        raise LiveShadowError(
                            "source returned a conflicting semantic duplicate"
                        )
                    duplicate_events += 1
                    continue
                if len(events) >= max_events:
                    break
                if events and item.available_at < events[-1].available_at:
                    raise LiveShadowError("source event precedes an observed shadow event")
                events.append(item)
                event_ids.add(item.event_id)
                events_by_id[item.event_id] = item
                if item.deduplication_key is not None:
                    events_by_deduplication_key[item.deduplication_key] = item

        last_bar_end: datetime | None = None
        queried_closed_through: datetime | None = None
        for existing in events:
            if existing.event_type == "bar":
                end_at = _parse_time(existing.payload.get("end_at"), "bar.end_at")
                last_bar_end = end_at if last_bar_end is None else max(last_bar_end, end_at)

        def capture_newly_closed_bars(observed_at: datetime) -> None:
            nonlocal last_bar_end, queried_closed_through
            if len(events) >= max_events:
                return
            closed_through = observed_at.replace(second=0, microsecond=0) - timedelta(
                microseconds=1
            )
            closed_through = min(closed_through, session.close_utc)
            if (
                queried_closed_through is not None
                and closed_through <= queried_closed_through
            ):
                return
            start_at = session.open_utc if last_bar_end is None else last_bar_end
            if closed_through <= start_at:
                return
            batch = self.adapter.historical_bar_batch(
                symbol,
                feed=feed,
                start_at_utc=start_at,
                end_at_utc=closed_through,
                context=context,
                max_events=max_events - len(events),
                deadline_at_utc=deadline,
            )
            new_bars = batch.require_complete()
            queried_closed_through = closed_through
            merge_observations(new_bars)
            for bar_event in new_bars:
                if bar_event.event_type == "bar":
                    end_at = _parse_time(bar_event.payload.get("end_at"), "bar.end_at")
                    last_bar_end = end_at if last_bar_end is None else max(last_bar_end, end_at)

        # Backfill only bars that were closed at observation time. Additional
        # bars are ingested inside the polling loop as each minute closes.
        capture_newly_closed_bars(now)
        polls = 0
        suppressed = 0
        seen_quotes: set[str] = {
            event.event_id for event in events if event.event_type == "quote"
        }
        terminal = "poll_limit_reached"
        while polls < self.max_polls and len(events) < max_events:
            now = require_utc(self.clock(), "poll time")
            if now >= deadline:
                terminal = "deadline_reached"
                break
            capture_newly_closed_bars(now)
            if len(events) >= max_events:
                terminal = "event_limit_reached"
                break
            quote = self.adapter.latest_quote_event(
                symbol,
                feed=feed,
                context=context,
                sequence=polls,
                deadline_at_utc=deadline,
            )
            polls += 1
            if quote.event_id in seen_quotes:
                suppressed += 1
                if checkpoint is not None:
                    merge_observations((quote,))
            else:
                seen_quotes.add(quote.event_id)
                merge_observations((quote,))
            remaining = (deadline - require_utc(self.clock(), "post-poll time")).total_seconds()
            if remaining <= 0:
                terminal = "deadline_reached"
                break
            sleep_seconds = min(self.poll_interval.total_seconds(), remaining)
            if sleep_seconds > 0:
                self.sleeper(sleep_seconds)
        if len(events) >= max_events:
            terminal = "event_limit_reached"
        if checkpoint is not None and not checkpoint.path.exists():
            checkpoint.merge(())
        return RestShadowCapture(
            tuple(events), terminal, polls, suppressed, duplicate_events
        )
