"""Read-only ORB30 shadow evaluation for a frozen V10 stock watchlist."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import stat
from types import MappingProxyType
from typing import Iterable, Mapping, Sequence, cast

from .data import Feed, MarketBar, MarketQuote, require_feed, require_utc
from .domain import (
    TradeCandidate,
    canonical_json,
    require_identifier,
    require_symbol,
)
from .dynamic_watchlist import AUTHORITY, ENTRY_PARENT, STRATEGY_ID, WatchlistSnapshot
from .market_calendar import OfficialSessionCalendar
from .strategy import (
    OpeningRangeMomentumStrategy,
    OpeningRangeConfig,
    Regime,
    StrategyContext,
    StrategyEvaluation,
)


UTC = timezone.utc
DYNAMIC_SHADOW_DECISION_SCHEMA = "dynamic-watchlist-shadow-decision-v2"
DYNAMIC_SHADOW_POINTER_SCHEMA = "dynamic-watchlist-shadow-decision-pointer-v1"
_SHA256_LENGTH = 64
_MAX_DOCUMENT_BYTES = 32 * 1024 * 1024
_ZERO_AUTHORITY_COUNTERS = {
    "broker_clients": 0,
    "order_intents": 0,
    "client_order_ids": 0,
    "submissions": 0,
    "cancellations": 0,
    "replacements": 0,
    "position_mutations": 0,
}
_SHADOW_POLICY = {
    "dynamic_stock_sizing_authority": "NONE_SHADOW_COUNTERFACTUAL_ONLY",
    "signed_individual_stock_promotion_receipt": "REQUIRED_NOT_PRESENT",
    "automatic_promotion": False,
    "runtime_github_authority": "NONE",
}


class DynamicShadowEvidenceError(RuntimeError):
    """A dynamic shadow artifact is incomplete, ambiguous, or altered."""


def _utc_text(value: datetime) -> str:
    return require_utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _parse_utc(value: object, name: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise DynamicShadowEvidenceError(f"{name} must be an ISO-8601 UTC timestamp")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise DynamicShadowEvidenceError(
            f"{name} must be an ISO-8601 UTC timestamp"
        ) from exc
    try:
        normalized_utc = require_utc(parsed, name)
    except (TypeError, ValueError) as exc:
        raise DynamicShadowEvidenceError(f"{name} must be UTC") from exc
    if value != _utc_text(normalized_utc):
        raise DynamicShadowEvidenceError(f"{name} must use canonical UTC Z form")
    return normalized_utc


def _require_sha256(value: object, name: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) != _SHA256_LENGTH
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise DynamicShadowEvidenceError(f"{name} must be lowercase SHA-256")
    return value


def _sha256(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _artifact_sha256(value: object) -> str:
    return hashlib.sha256((canonical_json(value) + "\n").encode("utf-8")).hexdigest()


def _bar_record(bar: MarketBar) -> dict[str, object]:
    return {
        "schema_version": "dynamic-shadow-market-bar-input-v1",
        "event_type": "BAR",
        "event_id": bar.event_id,
        "symbol": bar.symbol,
        "start_at_utc": _utc_text(bar.start_at),
        "end_at_utc": _utc_text(bar.end_at),
        "available_at_utc": _utc_text(bar.available_at),
        "open": format(bar.open, "f"),
        "high": format(bar.high, "f"),
        "low": format(bar.low, "f"),
        "close": format(bar.close, "f"),
        "volume": format(bar.volume, "f"),
        "feed": require_feed(bar.feed).value.upper(),
        "sequence": bar.sequence,
    }


def _quote_record(quote: MarketQuote) -> dict[str, object]:
    return {
        "schema_version": "dynamic-shadow-market-quote-input-v1",
        "event_type": "QUOTE",
        "event_id": quote.event_id,
        "symbol": quote.symbol,
        "event_at_utc": _utc_text(quote.event_at),
        "available_at_utc": _utc_text(quote.available_at),
        "bid": format(quote.bid, "f"),
        "ask": format(quote.ask, "f"),
        "bid_size": format(quote.bid_size, "f"),
        "ask_size": format(quote.ask_size, "f"),
        "feed": require_feed(quote.feed).value.upper(),
        "sequence": quote.sequence,
    }


def _input_reference(record: Mapping[str, object]) -> dict[str, object]:
    observed_name = "end_at_utc" if record.get("event_type") == "BAR" else "event_at_utc"
    return {
        "event_id": record["event_id"],
        "event_type": record["event_type"],
        "observed_at_utc": record[observed_name],
        "available_at_utc": record["available_at_utc"],
        "record_sha256": _sha256(record),
        "record": dict(record),
    }


def _watchlist_artifact_sha256(snapshot: WatchlistSnapshot) -> str:
    return _artifact_sha256(snapshot.to_dict())


@dataclass(frozen=True, slots=True)
class DynamicShadowOpeningRangeConfig:
    """Exact Phase-A economic mirror of frozen Strategy V1 for selected stocks."""

    expected_feed: Feed | str
    universe: tuple[str, ...]
    opening_range: timedelta = timedelta(minutes=30)
    bar_interval: timedelta = timedelta(minutes=1)
    signal_expiry: timedelta = timedelta(minutes=5)
    breakout_buffer_bps: Decimal = Decimal("2")
    max_quote_age: timedelta = timedelta(seconds=5)
    max_feature_age: timedelta = timedelta(minutes=5)
    max_spread_bps: Decimal = Decimal("20")
    min_relative_volume: Decimal = Decimal("1.25")
    relative_volume_lookback: int = 5
    regime_lookback: int = 5
    regime_trend_threshold_bps: Decimal = Decimal("5")
    allowed_regimes: tuple[Regime, ...] = (Regime.RISK_ON,)
    stop_loss_bps: Decimal = Decimal("40")
    take_profit_bps: Decimal = Decimal("80")
    maximum_holding_period: timedelta = timedelta(minutes=60)
    base_notional: Decimal = Decimal("100")
    strategy_id: str = STRATEGY_ID
    strategy_version: str = "SHADOW_V1"

    def __post_init__(self) -> None:
        object.__setattr__(self, "expected_feed", require_feed(self.expected_feed))
        selected = tuple(require_symbol(symbol) for symbol in self.universe)
        if not selected or len(selected) > 5 or len(set(selected)) != len(selected):
            raise ValueError("dynamic shadow universe must contain one to five unique symbols")
        object.__setattr__(self, "universe", selected)
        frozen = {
            "opening_range": timedelta(minutes=30),
            "bar_interval": timedelta(minutes=1),
            "signal_expiry": timedelta(minutes=5),
            "breakout_buffer_bps": Decimal("2"),
            "max_quote_age": timedelta(seconds=5),
            "max_feature_age": timedelta(minutes=5),
            "max_spread_bps": Decimal("20"),
            "min_relative_volume": Decimal("1.25"),
            "relative_volume_lookback": 5,
            "regime_lookback": 5,
            "regime_trend_threshold_bps": Decimal("5"),
            "allowed_regimes": (Regime.RISK_ON,),
            "stop_loss_bps": Decimal("40"),
            "take_profit_bps": Decimal("80"),
            "maximum_holding_period": timedelta(minutes=60),
            "base_notional": Decimal("100"),
            "strategy_id": STRATEGY_ID,
            "strategy_version": "SHADOW_V1",
        }
        changed = [name for name, expected in frozen.items() if getattr(self, name) != expected]
        if changed:
            raise ValueError("Phase A economic parameter drift: " + ", ".join(changed))


@dataclass(frozen=True, slots=True)
class DynamicShadowDecision:
    symbol: str
    evaluated_at_utc: datetime
    action: str
    reason_codes: tuple[str, ...]
    candidate: TradeCandidate | None
    session_date: date
    watchlist_artifact_sha256: str
    watchlist_source_revision: str
    official_calendar_sha256: str
    official_session_sha256: str
    feed: Feed | str
    entitlement: Mapping[str, object]
    entitlement_sha256: str
    context_run_id: str
    context_correlation_id: str
    context_model_id: str
    decision_at_utc: datetime
    requested_decision_event_id: str
    decision_event_id: str | None
    decision_inputs: tuple[Mapping[str, object], ...]
    decision_input_sha256: str
    signal_event_id: str | None = None
    signal_created_at_utc: datetime | None = None
    signal_expires_at_utc: datetime | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        if isinstance(self.session_date, datetime) or not isinstance(
            self.session_date, date
        ):
            raise DynamicShadowEvidenceError("session_date must be a date")
        evaluated = require_utc(self.evaluated_at_utc, "evaluated_at_utc")
        decision_at = require_utc(self.decision_at_utc, "decision_at_utc")
        if decision_at != evaluated:
            raise DynamicShadowEvidenceError(
                "decision_at_utc must equal the actual evaluation time"
            )
        object.__setattr__(self, "evaluated_at_utc", evaluated)
        object.__setattr__(self, "decision_at_utc", decision_at)
        if self.action not in {"COUNTERFACTUAL_LONG", "NO_TRADE"}:
            raise DynamicShadowEvidenceError("dynamic shadow action is invalid")
        normalized_reasons = tuple(
            dict.fromkeys(
                require_identifier(reason, "reason_code") for reason in self.reason_codes
            )
        )
        if not normalized_reasons:
            raise DynamicShadowEvidenceError("every shadow decision needs a reason code")
        object.__setattr__(self, "reason_codes", normalized_reasons)
        if (self.action == "COUNTERFACTUAL_LONG") != (self.candidate is not None):
            raise DynamicShadowEvidenceError(
                "counterfactual action and candidate presence must agree"
            )
        if self.candidate is not None and self.candidate.symbol != self.symbol:
            raise DynamicShadowEvidenceError("candidate symbol differs from decision")
        _require_sha256(self.watchlist_artifact_sha256, "watchlist_artifact_sha256")
        _require_sha256(self.official_calendar_sha256, "official_calendar_sha256")
        _require_sha256(self.official_session_sha256, "official_session_sha256")
        if not isinstance(self.watchlist_source_revision, str) or not self.watchlist_source_revision:
            raise DynamicShadowEvidenceError("watchlist_source_revision is required")
        selected_feed = require_feed(self.feed)
        object.__setattr__(self, "feed", selected_feed)
        entitlement = dict(self.entitlement)
        if _sha256(entitlement) != _require_sha256(
            self.entitlement_sha256, "entitlement_sha256"
        ):
            raise DynamicShadowEvidenceError("entitlement hash is invalid")
        if entitlement.get("real_time_equity_feed") != selected_feed.value.upper():
            raise DynamicShadowEvidenceError("entitlement feed differs from decision feed")
        object.__setattr__(self, "entitlement", MappingProxyType(entitlement))
        for name in (
            "context_run_id",
            "context_correlation_id",
            "context_model_id",
            "requested_decision_event_id",
        ):
            object.__setattr__(self, name, require_identifier(getattr(self, name), name))
        if self.decision_event_id is not None:
            object.__setattr__(
                self,
                "decision_event_id",
                require_identifier(self.decision_event_id, "decision_event_id"),
            )
        for name in ("signal_event_id",):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, require_identifier(value, name))
        created = self.signal_created_at_utc
        expires = self.signal_expires_at_utc
        if (created is None) != (expires is None):
            raise DynamicShadowEvidenceError("signal creation and expiry must be paired")
        if created is not None and expires is not None:
            normalized_created = require_utc(created, "signal_created_at_utc")
            normalized_expires = require_utc(expires, "signal_expires_at_utc")
            if normalized_expires <= normalized_created:
                raise DynamicShadowEvidenceError("signal expiry must follow creation")
            object.__setattr__(self, "signal_created_at_utc", normalized_created)
            object.__setattr__(self, "signal_expires_at_utc", normalized_expires)

        inputs = tuple(MappingProxyType(dict(item)) for item in self.decision_inputs)
        if _sha256([dict(item) for item in inputs]) != _require_sha256(
            self.decision_input_sha256, "decision_input_sha256"
        ):
            raise DynamicShadowEvidenceError("decision input lineage hash is invalid")
        seen: set[str] = set()
        quote_ids: list[str] = []
        for item in inputs:
            event_id = require_identifier(str(item.get("event_id", "")), "event_id")
            if event_id in seen:
                raise DynamicShadowEvidenceError("decision input event IDs must be unique")
            seen.add(event_id)
            event_type = item.get("event_type")
            if event_type not in {"BAR", "QUOTE"}:
                raise DynamicShadowEvidenceError("decision input event type is invalid")
            record = item.get("record")
            if not isinstance(record, dict):
                raise DynamicShadowEvidenceError("decision input record must be an object")
            if record.get("event_id") != event_id or record.get("event_type") != event_type:
                raise DynamicShadowEvidenceError("decision input reference differs from record")
            if record.get("symbol") != self.symbol or record.get("feed") != selected_feed.value.upper():
                raise DynamicShadowEvidenceError("decision input scope differs")
            if _sha256(record) != _require_sha256(
                item.get("record_sha256"), "input record_sha256"
            ):
                raise DynamicShadowEvidenceError("decision input record hash is invalid")
            available = _parse_utc(item.get("available_at_utc"), "available_at_utc")
            observed = _parse_utc(item.get("observed_at_utc"), "observed_at_utc")
            if available > decision_at or observed > available:
                raise DynamicShadowEvidenceError("decision contains noncausal input")
            if record.get("available_at_utc") != item.get("available_at_utc"):
                raise DynamicShadowEvidenceError("input availability lineage differs")
            if event_type == "QUOTE":
                quote_ids.append(event_id)
        object.__setattr__(self, "decision_inputs", inputs)
        if self.decision_event_id is None:
            if quote_ids:
                raise DynamicShadowEvidenceError(
                    "a missing-quote decision cannot retain a decision quote"
                )
            if (
                set(self.reason_codes)
                & {"SYMBOL_NOT_IN_FROZEN_TOP_FIVE", "WATCHLIST_NOT_CURRENT"}
                and inputs
            ):
                raise DynamicShadowEvidenceError(
                    "policy-only decision cannot retain unused market inputs"
                )
        elif (
            self.decision_event_id != self.requested_decision_event_id
            or quote_ids != [self.decision_event_id]
        ):
            raise DynamicShadowEvidenceError(
                "decision event must be the one retained decision quote"
            )
        if self.candidate is not None and not set(self.candidate.source_event_ids).issubset(seen):
            raise DynamicShadowEvidenceError("candidate lineage is absent from decision inputs")

    @property
    def decision_id(self) -> str:
        material = {
            "watchlist_artifact_sha256": self.watchlist_artifact_sha256,
            "session_date": self.session_date.isoformat(),
            "symbol": self.symbol,
            "decision_at_utc": _utc_text(self.decision_at_utc),
            "requested_decision_event_id": self.requested_decision_event_id,
            "decision_input_sha256": self.decision_input_sha256,
            "run_id": self.context_run_id,
            "correlation_id": self.context_correlation_id,
            "model_id": self.context_model_id,
        }
        return "dynamic_shadow_decision_" + _sha256(material)[:32]

    def to_dict(self) -> dict[str, object]:
        counterfactual = None
        if self.candidate is not None:
            order_material = {
                "watchlist_artifact_sha256": self.watchlist_artifact_sha256,
                "candidate_id": self.candidate.stable_id,
                "decision_input_sha256": self.decision_input_sha256,
            }
            counterfactual = {
                "counterfactual_order_id": "counterfactual_order_"
                + _sha256(order_material)[:32],
                "candidate_id": self.candidate.stable_id,
                "side": "BUY",
                "order_type": "MARKETABLE_MARKET_COUNTERFACTUAL",
                "time_in_force": "DAY",
                "normalized_research_notional": (
                    None
                    if self.candidate.base_notional is None
                    else format(self.candidate.base_notional, "f")
                ),
                "quantity": None,
                "order_intent_id": None,
                "client_order_id": None,
                "submit_authority": "NONE",
                "counterfactual_only": True,
                "stop_price": format(self.candidate.stop_price, "f"),
                "take_profit": format(self.candidate.take_profit, "f"),
                "exit_at_utc": (
                    None
                    if self.candidate.exit_at_utc is None
                    else _utc_text(self.candidate.exit_at_utc)
                ),
                "source_event_ids": list(self.candidate.source_event_ids),
                "feature_snapshot_id": self.candidate.feature_snapshot_id,
                "candidate_reason_codes": list(self.candidate.reason_codes),
            }
        return {
            "schema_version": DYNAMIC_SHADOW_DECISION_SCHEMA,
            "decision_id": self.decision_id,
            "strategy_id": STRATEGY_ID,
            "entry_parent": ENTRY_PARENT,
            "authority": AUTHORITY,
            "edge_claim": "NONE",
            "session_date": self.session_date.isoformat(),
            "watchlist_artifact_sha256": self.watchlist_artifact_sha256,
            "watchlist_source_revision": self.watchlist_source_revision,
            "official_calendar_sha256": self.official_calendar_sha256,
            "official_session_sha256": self.official_session_sha256,
            "feed": require_feed(self.feed).value.upper(),
            "entitlement_sha256": self.entitlement_sha256,
            "entitlement": dict(self.entitlement),
            "symbol": self.symbol,
            "evaluated_at_utc": _utc_text(self.evaluated_at_utc),
            "decision_at_utc": _utc_text(self.decision_at_utc),
            "decision_context": {
                "run_id": self.context_run_id,
                "correlation_id": self.context_correlation_id,
                "model_id": self.context_model_id,
            },
            "requested_decision_event_id": self.requested_decision_event_id,
            "decision_event_id": self.decision_event_id,
            "decision_input_sha256": self.decision_input_sha256,
            "decision_inputs": [dict(item) for item in self.decision_inputs],
            "signal": "LONG_ENTRY" if self.candidate is not None else "NO_TRADE",
            "signal_event_id": self.signal_event_id,
            "signal_created_at_utc": (
                None
                if self.signal_created_at_utc is None
                else _utc_text(self.signal_created_at_utc)
            ),
            "signal_expires_at_utc": (
                None
                if self.signal_expires_at_utc is None
                else _utc_text(self.signal_expires_at_utc)
            ),
            "action": self.action,
            "reason_codes": list(self.reason_codes),
            "confidence": None,
            "confidence_status": "UNSCORED_RULE_BASED",
            "confidence_reason": "PROBABILITY_NOT_CALIBRATED",
            "counterfactual_order": counterfactual,
            **_ZERO_AUTHORITY_COUNTERS,
            **_SHADOW_POLICY,
            "live_money": "STRUCTURALLY_FORBIDDEN",
        }

    @property
    def canonical_bytes(self) -> bytes:
        return (canonical_json(self.to_dict()) + "\n").encode("utf-8")


class DynamicWatchlistShadowEngine:
    """Evaluate only frozen top-five membership through the parent ORB engine."""

    def __init__(
        self,
        *,
        snapshot: WatchlistSnapshot,
        calendar: OfficialSessionCalendar,
        watchlist_artifact_sha256: str | None = None,
    ) -> None:
        symbols = tuple(item.symbol for item in snapshot.selected)
        if snapshot.status != "FROZEN" or not symbols:
            raise ValueError("shadow evaluation requires a nonempty frozen watchlist")
        session = calendar.require_session(snapshot.session_date)
        if (
            calendar.calendar_name != snapshot.calendar_name
            or calendar.calendar_version != snapshot.calendar_version
            or calendar.source != snapshot.calendar_source
            or calendar.checksum != snapshot.official_calendar_sha256
            or session.checksum != snapshot.official_session_sha256
        ):
            raise ValueError("shadow calendar does not match the frozen watchlist")
        self.snapshot = snapshot
        computed_watchlist_sha256 = _watchlist_artifact_sha256(snapshot)
        if (
            watchlist_artifact_sha256 is not None
            and _require_sha256(
                watchlist_artifact_sha256, "watchlist_artifact_sha256"
            )
            != computed_watchlist_sha256
        ):
            raise DynamicShadowEvidenceError(
                "watchlist artifact hash differs from the frozen snapshot"
            )
        self.watchlist_artifact_sha256 = computed_watchlist_sha256
        self.config = DynamicShadowOpeningRangeConfig(
            expected_feed=snapshot.entitlement.real_time_equity_feed.lower(),
            universe=symbols,
        )
        # The frozen implementation is reused directly with a strict duck-typed
        # config containing identical economic values and dynamic membership.
        self._strategy = OpeningRangeMomentumStrategy(
            cast(OpeningRangeConfig, self.config),
            calendar,
            use_context_gates=True,
        )

    def _decision(
        self,
        *,
        symbol: str,
        evaluated_at: datetime,
        context: StrategyContext,
        requested_decision_event_id: str,
        action: str,
        reason_codes: tuple[str, ...],
        candidate: TradeCandidate | None,
        decision_at: datetime,
        decision_event_id: str | None,
        decision_inputs: Sequence[Mapping[str, object]],
        evaluation: StrategyEvaluation | None = None,
    ) -> DynamicShadowDecision:
        inputs = tuple(dict(item) for item in decision_inputs)
        entitlement = self.snapshot.entitlement.to_dict()
        return DynamicShadowDecision(
            symbol=symbol,
            evaluated_at_utc=evaluated_at,
            action=action,
            reason_codes=reason_codes,
            candidate=candidate,
            session_date=self.snapshot.session_date,
            watchlist_artifact_sha256=self.watchlist_artifact_sha256,
            watchlist_source_revision=self.snapshot.source_revision,
            official_calendar_sha256=self.snapshot.official_calendar_sha256,
            official_session_sha256=self.snapshot.official_session_sha256,
            feed=require_feed(self.config.expected_feed),
            entitlement=entitlement,
            entitlement_sha256=_sha256(entitlement),
            context_run_id=context.run_id,
            context_correlation_id=context.correlation_id,
            context_model_id=context.model_id,
            decision_at_utc=decision_at,
            requested_decision_event_id=requested_decision_event_id,
            decision_event_id=decision_event_id,
            decision_inputs=inputs,
            decision_input_sha256=_sha256(list(inputs)),
            signal_event_id=None if evaluation is None else evaluation.signal_event_id,
            signal_created_at_utc=(
                None if evaluation is None else evaluation.signal_created_at_utc
            ),
            signal_expires_at_utc=(
                None if evaluation is None else evaluation.signal_expires_at_utc
            ),
        )

    def evaluate(
        self,
        *,
        symbol: str,
        bars: Iterable[MarketBar],
        quote: MarketQuote | None,
        context: StrategyContext,
        as_of_utc: datetime,
        decision_event_id: str,
    ) -> DynamicShadowDecision:
        selected_symbol = require_symbol(symbol)
        evaluated_at = require_utc(as_of_utc)
        requested_event_id = require_identifier(
            decision_event_id, "decision_event_id"
        )
        if selected_symbol not in self.config.universe:
            return self._decision(
                symbol=selected_symbol,
                evaluated_at=evaluated_at,
                context=context,
                requested_decision_event_id=requested_event_id,
                action="NO_TRADE",
                reason_codes=("SYMBOL_NOT_IN_FROZEN_TOP_FIVE",),
                candidate=None,
                decision_at=evaluated_at,
                decision_event_id=None,
                decision_inputs=(),
            )
        if not self.snapshot.valid_from_utc <= evaluated_at < self.snapshot.expires_at_utc:
            return self._decision(
                symbol=selected_symbol,
                evaluated_at=evaluated_at,
                context=context,
                requested_decision_event_id=requested_event_id,
                action="NO_TRADE",
                reason_codes=("WATCHLIST_NOT_CURRENT",),
                candidate=None,
                decision_at=evaluated_at,
                decision_event_id=None,
                decision_inputs=(),
            )
        ordered_bars = tuple(bars)
        bar_input_records = tuple(
            _input_reference(_bar_record(bar)) for bar in ordered_bars
        )
        if quote is None:
            selection = self._strategy.select_qualifying_signal(
                symbol=selected_symbol,
                bars=ordered_bars,
                as_of_utc=evaluated_at,
            )
            signal = selection.signal
            reason_codes = (
                ("missing_decision_grade_quote",)
                if signal is not None
                else (selection.reason_code,)
            )
            evaluation = StrategyEvaluation(
                candidate=None,
                reason_codes=reason_codes,
                evaluated_at_utc=evaluated_at,
                signal_event_id=None if signal is None else signal.event_id,
                signal_created_at_utc=None if signal is None else signal.end_at,
                signal_expires_at_utc=(
                    None
                    if signal is None
                    else signal.end_at + self.config.signal_expiry
                ),
            )
            return self._decision(
                symbol=selected_symbol,
                evaluated_at=evaluated_at,
                context=context,
                requested_decision_event_id=requested_event_id,
                action="NO_TRADE",
                reason_codes=evaluation.reason_codes,
                candidate=None,
                decision_at=evaluated_at,
                decision_event_id=None,
                decision_inputs=bar_input_records,
                evaluation=evaluation,
            )
        input_records = bar_input_records + (_input_reference(_quote_record(quote)),)
        evaluation: StrategyEvaluation = self._strategy.evaluate(
            symbol=selected_symbol,
            bars=ordered_bars,
            quote=quote,
            context=context,
            as_of_utc=evaluated_at,
            decision_event_id=requested_event_id,
            decision_event_available_at=quote.available_at,
        )
        return self._decision(
            symbol=selected_symbol,
            evaluated_at=evaluated_at,
            context=context,
            requested_decision_event_id=requested_event_id,
            action=(
                "COUNTERFACTUAL_LONG"
                if evaluation.candidate is not None
                else "NO_TRADE"
            ),
            reason_codes=evaluation.reason_codes,
            candidate=evaluation.candidate,
            decision_at=evaluated_at,
            decision_event_id=quote.event_id,
            decision_inputs=input_records,
            evaluation=evaluation,
        )


@dataclass(frozen=True, slots=True)
class PublishedDynamicShadowDecision:
    artifact_path: Path
    scope_pointer_path: Path
    artifact_sha256: str
    decision_id: str
    artifact_bytes: int


_DECISION_KEYS = {
    "schema_version",
    "decision_id",
    "strategy_id",
    "entry_parent",
    "authority",
    "edge_claim",
    "session_date",
    "watchlist_artifact_sha256",
    "watchlist_source_revision",
    "official_calendar_sha256",
    "official_session_sha256",
    "feed",
    "entitlement_sha256",
    "entitlement",
    "symbol",
    "evaluated_at_utc",
    "decision_at_utc",
    "decision_context",
    "requested_decision_event_id",
    "decision_event_id",
    "decision_input_sha256",
    "decision_inputs",
    "signal",
    "signal_event_id",
    "signal_created_at_utc",
    "signal_expires_at_utc",
    "action",
    "reason_codes",
    "confidence",
    "confidence_status",
    "confidence_reason",
    "counterfactual_order",
    *_ZERO_AUTHORITY_COUNTERS,
    *_SHADOW_POLICY,
    "live_money",
}
_INPUT_REFERENCE_KEYS = {
    "event_id",
    "event_type",
    "observed_at_utc",
    "available_at_utc",
    "record_sha256",
    "record",
}
_BAR_RECORD_KEYS = {
    "schema_version",
    "event_type",
    "event_id",
    "symbol",
    "start_at_utc",
    "end_at_utc",
    "available_at_utc",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "feed",
    "sequence",
}
_QUOTE_RECORD_KEYS = {
    "schema_version",
    "event_type",
    "event_id",
    "symbol",
    "event_at_utc",
    "available_at_utc",
    "bid",
    "ask",
    "bid_size",
    "ask_size",
    "feed",
    "sequence",
}
_COUNTERFACTUAL_ORDER_KEYS = {
    "counterfactual_order_id",
    "candidate_id",
    "side",
    "order_type",
    "time_in_force",
    "normalized_research_notional",
    "quantity",
    "order_intent_id",
    "client_order_id",
    "submit_authority",
    "counterfactual_only",
    "stop_price",
    "take_profit",
    "exit_at_utc",
    "source_event_ids",
    "feature_snapshot_id",
    "candidate_reason_codes",
}


def _reject_float(value: str) -> None:
    raise DynamicShadowEvidenceError(f"binary JSON number {value!r} is forbidden")


def _reject_constant(value: str) -> None:
    raise DynamicShadowEvidenceError(f"non-finite JSON constant {value!r} is forbidden")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise DynamicShadowEvidenceError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _load_strict_json(path: Path) -> dict[str, object]:
    if _is_reparse_or_link(path) or not path.is_file():
        raise DynamicShadowEvidenceError("shadow evidence must be a direct regular file")
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise DynamicShadowEvidenceError("shadow evidence could not be read") from exc
    if not raw or len(raw) > _MAX_DOCUMENT_BYTES:
        raise DynamicShadowEvidenceError("shadow evidence size is outside its bound")
    try:
        text = raw.decode("utf-8")
        document = json.loads(
            text,
            object_pairs_hook=_unique_object,
            parse_float=_reject_float,
            parse_constant=_reject_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DynamicShadowEvidenceError("shadow evidence is not strict UTF-8 JSON") from exc
    if not isinstance(document, dict):
        raise DynamicShadowEvidenceError("shadow evidence root must be an object")
    if text != canonical_json(document) + "\n":
        raise DynamicShadowEvidenceError("shadow evidence is not canonical JSON")
    return document


def _validate_decision_document(document: Mapping[str, object]) -> None:
    if set(document) != _DECISION_KEYS:
        raise DynamicShadowEvidenceError("shadow decision schema fields differ")
    if (
        document.get("schema_version") != DYNAMIC_SHADOW_DECISION_SCHEMA
        or document.get("strategy_id") != STRATEGY_ID
        or document.get("entry_parent") != ENTRY_PARENT
        or document.get("authority") != AUTHORITY
        or document.get("edge_claim") != "NONE"
        or document.get("live_money") != "STRUCTURALLY_FORBIDDEN"
    ):
        raise DynamicShadowEvidenceError("shadow decision authority/schema differs")
    for name, expected in _ZERO_AUTHORITY_COUNTERS.items():
        if document.get(name) != expected:
            raise DynamicShadowEvidenceError("shadow decision mutation counter is nonzero")
    for name, expected in _SHADOW_POLICY.items():
        if document.get(name) != expected:
            raise DynamicShadowEvidenceError("shadow decision policy authority differs")
    try:
        selected_session = date.fromisoformat(str(document.get("session_date")))
    except ValueError as exc:
        raise DynamicShadowEvidenceError("shadow decision session date is invalid") from exc
    if str(document.get("session_date")) != selected_session.isoformat():
        raise DynamicShadowEvidenceError("shadow decision session date is noncanonical")
    symbol = require_symbol(str(document.get("symbol", "")))
    feed = require_feed(str(document.get("feed", ""))).value.upper()
    for name in (
        "watchlist_artifact_sha256",
        "official_calendar_sha256",
        "official_session_sha256",
        "entitlement_sha256",
        "decision_input_sha256",
    ):
        _require_sha256(document.get(name), name)
    source_revision = document.get("watchlist_source_revision")
    if not isinstance(source_revision, str) or not source_revision:
        raise DynamicShadowEvidenceError("shadow decision source revision is missing")
    entitlement = document.get("entitlement")
    if not isinstance(entitlement, dict) or _sha256(entitlement) != document.get(
        "entitlement_sha256"
    ):
        raise DynamicShadowEvidenceError("shadow decision entitlement binding is invalid")
    if entitlement.get("real_time_equity_feed") != feed:
        raise DynamicShadowEvidenceError("shadow decision entitlement feed differs")
    evaluated_at = _parse_utc(document.get("evaluated_at_utc"), "evaluated_at_utc")
    decision_at = _parse_utc(document.get("decision_at_utc"), "decision_at_utc")
    if decision_at != evaluated_at:
        raise DynamicShadowEvidenceError(
            "shadow decision time must equal the actual evaluation time"
        )
    context = document.get("decision_context")
    if not isinstance(context, dict) or set(context) != {
        "run_id",
        "correlation_id",
        "model_id",
    }:
        raise DynamicShadowEvidenceError("shadow decision context is invalid")
    for name, value in context.items():
        require_identifier(str(value), name)
    requested_event_id = require_identifier(
        str(document.get("requested_decision_event_id", "")),
        "requested_decision_event_id",
    )
    reason_codes = document.get("reason_codes")
    if not isinstance(reason_codes, list) or not reason_codes:
        raise DynamicShadowEvidenceError("shadow decision reason codes are invalid")
    normalized_reasons = [
        require_identifier(str(value), "reason_code") for value in reason_codes
    ]
    if len(set(normalized_reasons)) != len(normalized_reasons):
        raise DynamicShadowEvidenceError("shadow decision reason codes contain duplicates")
    inputs = document.get("decision_inputs")
    if not isinstance(inputs, list) or _sha256(inputs) != document.get(
        "decision_input_sha256"
    ):
        raise DynamicShadowEvidenceError("shadow decision input set hash differs")
    seen: set[str] = set()
    quote_ids: list[str] = []
    for item in inputs:
        if not isinstance(item, dict) or set(item) != _INPUT_REFERENCE_KEYS:
            raise DynamicShadowEvidenceError("shadow decision input reference is invalid")
        event_id = require_identifier(str(item.get("event_id", "")), "event_id")
        if event_id in seen:
            raise DynamicShadowEvidenceError("shadow decision input IDs are duplicated")
        seen.add(event_id)
        event_type = item.get("event_type")
        record = item.get("record")
        expected_record_keys = (
            _BAR_RECORD_KEYS if event_type == "BAR" else _QUOTE_RECORD_KEYS
        )
        if (
            event_type not in {"BAR", "QUOTE"}
            or not isinstance(record, dict)
            or set(record) != expected_record_keys
            or record.get("event_id") != event_id
            or record.get("event_type") != event_type
            or record.get("symbol") != symbol
            or record.get("feed") != feed
            or record.get("schema_version")
            != (
                "dynamic-shadow-market-bar-input-v1"
                if event_type == "BAR"
                else "dynamic-shadow-market-quote-input-v1"
            )
        ):
            raise DynamicShadowEvidenceError("shadow decision input record scope differs")
        if _sha256(record) != _require_sha256(
            item.get("record_sha256"), "input record_sha256"
        ):
            raise DynamicShadowEvidenceError("shadow decision input record hash differs")
        observed = _parse_utc(item.get("observed_at_utc"), "observed_at_utc")
        available = _parse_utc(item.get("available_at_utc"), "available_at_utc")
        if observed > available or available > decision_at:
            raise DynamicShadowEvidenceError("shadow decision contains a future input")
        observed_key = "end_at_utc" if event_type == "BAR" else "event_at_utc"
        if (
            record.get(observed_key) != item.get("observed_at_utc")
            or record.get("available_at_utc") != item.get("available_at_utc")
        ):
            raise DynamicShadowEvidenceError("shadow decision input timing differs")
        if event_type == "QUOTE":
            quote_ids.append(event_id)
    decision_event_id = document.get("decision_event_id")
    if decision_event_id is None:
        if quote_ids:
            raise DynamicShadowEvidenceError(
                "missing-quote decision retained a decision quote"
            )
        if (
            set(normalized_reasons)
            & {"SYMBOL_NOT_IN_FROZEN_TOP_FIVE", "WATCHLIST_NOT_CURRENT"}
            and inputs
        ):
            raise DynamicShadowEvidenceError("policy-only decision retained unused inputs")
    elif (
        not isinstance(decision_event_id, str)
        or decision_event_id != requested_event_id
        or quote_ids != [decision_event_id]
    ):
        raise DynamicShadowEvidenceError("shadow decision event binding differs")
    action = document.get("action")
    signal = document.get("signal")
    counterfactual = document.get("counterfactual_order")
    if action == "NO_TRADE":
        if signal != "NO_TRADE" or counterfactual is not None:
            raise DynamicShadowEvidenceError("NO_TRADE decision contains an intended order")
    elif action == "COUNTERFACTUAL_LONG":
        if (
            signal != "LONG_ENTRY"
            or not isinstance(counterfactual, dict)
            or set(counterfactual) != _COUNTERFACTUAL_ORDER_KEYS
        ):
            raise DynamicShadowEvidenceError("counterfactual decision is incomplete")
        if (
            counterfactual.get("submit_authority") != "NONE"
            or counterfactual.get("counterfactual_only") is not True
            or counterfactual.get("order_intent_id") is not None
            or counterfactual.get("client_order_id") is not None
        ):
            raise DynamicShadowEvidenceError("counterfactual order gained authority")
        source_ids = counterfactual.get("source_event_ids")
        if (
            not isinstance(source_ids, list)
            or len(source_ids) != len(set(source_ids))
            or not all(isinstance(value, str) for value in source_ids)
            or not set(source_ids).issubset(seen)
        ):
            raise DynamicShadowEvidenceError("counterfactual input lineage is incomplete")
        if (
            counterfactual.get("side") != "BUY"
            or counterfactual.get("order_type") != "MARKETABLE_MARKET_COUNTERFACTUAL"
            or counterfactual.get("time_in_force") != "DAY"
            or counterfactual.get("normalized_research_notional") != "100"
            or counterfactual.get("quantity") is not None
        ):
            raise DynamicShadowEvidenceError("counterfactual order economics drifted")
        candidate_id = require_identifier(
            str(counterfactual.get("candidate_id", "")), "candidate_id"
        )
        order_material = {
            "watchlist_artifact_sha256": document["watchlist_artifact_sha256"],
            "candidate_id": candidate_id,
            "decision_input_sha256": document["decision_input_sha256"],
        }
        if counterfactual.get("counterfactual_order_id") != (
            "counterfactual_order_" + _sha256(order_material)[:32]
        ):
            raise DynamicShadowEvidenceError("counterfactual order ID is invalid")
        for name in ("stop_price", "take_profit"):
            try:
                value = Decimal(str(counterfactual.get(name)))
            except (InvalidOperation, TypeError, ValueError) as exc:
                raise DynamicShadowEvidenceError(
                    f"counterfactual {name} is invalid"
                ) from exc
            if not value.is_finite() or value <= 0:
                raise DynamicShadowEvidenceError(f"counterfactual {name} is invalid")
        _parse_utc(counterfactual.get("exit_at_utc"), "counterfactual exit_at_utc")
        feature_snapshot_id = counterfactual.get("feature_snapshot_id")
        if not isinstance(feature_snapshot_id, str):
            raise DynamicShadowEvidenceError("counterfactual feature lineage is missing")
        require_identifier(feature_snapshot_id, "feature_snapshot_id")
        candidate_reasons = counterfactual.get("candidate_reason_codes")
        if not isinstance(candidate_reasons, list) or not candidate_reasons:
            raise DynamicShadowEvidenceError("counterfactual candidate reasons are missing")
        for reason in candidate_reasons:
            require_identifier(str(reason), "candidate_reason_code")
    else:
        raise DynamicShadowEvidenceError("shadow decision action is invalid")
    if (
        document.get("confidence") is not None
        or document.get("confidence_status") != "UNSCORED_RULE_BASED"
        or document.get("confidence_reason") != "PROBABILITY_NOT_CALIBRATED"
    ):
        raise DynamicShadowEvidenceError("shadow decision invented confidence")
    created = document.get("signal_created_at_utc")
    expires = document.get("signal_expires_at_utc")
    if (created is None) != (expires is None):
        raise DynamicShadowEvidenceError("shadow signal timing is incomplete")
    if created is not None and expires is not None:
        parsed_created = _parse_utc(created, "signal_created_at_utc")
        parsed_expires = _parse_utc(expires, "signal_expires_at_utc")
        if parsed_expires - parsed_created != timedelta(minutes=5):
            raise DynamicShadowEvidenceError("shadow signal expiry is invalid")
    signal_event_id = document.get("signal_event_id")
    if signal_event_id is not None:
        if not isinstance(signal_event_id, str) or signal_event_id not in seen:
            raise DynamicShadowEvidenceError("shadow signal event lineage is absent")
        signal_reference = next(
            item for item in inputs if item.get("event_id") == signal_event_id
        )
        if signal_reference.get("event_type") != "BAR":
            raise DynamicShadowEvidenceError("shadow signal event must be a bar")
    if action == "COUNTERFACTUAL_LONG" and (
        signal_event_id is None or created is None or expires is None
    ):
        raise DynamicShadowEvidenceError("counterfactual signal lineage is incomplete")
    identity = {
        "watchlist_artifact_sha256": document["watchlist_artifact_sha256"],
        "session_date": document["session_date"],
        "symbol": symbol,
        "decision_at_utc": document["decision_at_utc"],
        "requested_decision_event_id": requested_event_id,
        "decision_input_sha256": document["decision_input_sha256"],
        "run_id": context["run_id"],
        "correlation_id": context["correlation_id"],
        "model_id": context["model_id"],
    }
    expected_id = "dynamic_shadow_decision_" + _sha256(identity)[:32]
    if document.get("decision_id") != expected_id:
        raise DynamicShadowEvidenceError("shadow decision ID is invalid")


def _is_reparse_or_link(path: Path) -> bool:
    try:
        metadata = os.lstat(path)
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise DynamicShadowEvidenceError("shadow evidence path could not be inspected") from exc
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    file_attributes = getattr(metadata, "st_file_attributes", 0)
    is_junction = getattr(os.path, "isjunction", lambda _: False)
    return (
        stat.S_ISLNK(metadata.st_mode)
        or bool(reparse_flag and file_attributes & reparse_flag)
        or bool(is_junction(path))
    )


def _reject_linked_components(path: Path) -> None:
    current = Path(path.anchor)
    for part in path.parts[1:]:
        current /= part
        if _is_reparse_or_link(current):
            raise DynamicShadowEvidenceError(
                "shadow evidence path contains a symlink or reparse point"
            )


def _state_root(state_root: Path) -> Path:
    root = Path(os.path.abspath(os.fspath(state_root)))
    _reject_linked_components(root)
    if root.exists() and not root.is_dir():
        raise DynamicShadowEvidenceError("state_root must be a directory")
    return root


def _safe_target(root: Path, path: Path) -> Path:
    normalized = Path(os.path.abspath(os.fspath(path)))
    try:
        normalized.relative_to(root)
    except ValueError as exc:
        raise DynamicShadowEvidenceError("shadow evidence path escaped state_root") from exc
    _reject_linked_components(normalized)
    return normalized


def _write_once(root: Path, path: Path, raw: bytes) -> None:
    _safe_target(root, path)
    path.parent.mkdir(parents=True, exist_ok=True)
    _safe_target(root, path)
    try:
        with path.open("xb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        try:
            existing = path.read_bytes()
        except OSError as exc:
            raise DynamicShadowEvidenceError("shadow evidence conflict") from exc
        if existing != raw:
            raise DynamicShadowEvidenceError("immutable shadow evidence conflict")


def _scope_directory(
    root: Path,
    *,
    session_date: date,
    watchlist_artifact_sha256: str,
    symbol: str,
) -> Path:
    selected_hash = _require_sha256(
        watchlist_artifact_sha256, "watchlist_artifact_sha256"
    )
    selected_symbol = require_symbol(symbol)
    return _safe_target(
        root,
        root
        / "research"
        / "dynamic_shadow_decisions"
        / session_date.isoformat()
        / selected_hash
        / selected_symbol,
    )


def publish_dynamic_shadow_decision(
    decision: DynamicShadowDecision,
    state_root: Path,
) -> PublishedDynamicShadowDecision:
    """Persist one immutable decision for a watchlist/symbol/session scope."""

    root = _state_root(state_root)
    document = decision.to_dict()
    _validate_decision_document(document)
    raw = decision.canonical_bytes
    digest = hashlib.sha256(raw).hexdigest()
    scope = _scope_directory(
        root,
        session_date=decision.session_date,
        watchlist_artifact_sha256=decision.watchlist_artifact_sha256,
        symbol=decision.symbol,
    )
    artifact = _safe_target(
        root,
        scope / digest[:2] / f"decision-{digest}.json",
    )
    pointer = _safe_target(root, scope / "decisions" / f"{decision.decision_id}.json")
    relative_artifact = artifact.relative_to(root).as_posix()
    pointer_document = {
        "schema_version": DYNAMIC_SHADOW_POINTER_SCHEMA,
        "artifact_path": relative_artifact,
        "artifact_sha256": digest,
        "decision_id": decision.decision_id,
        "session_date": decision.session_date.isoformat(),
        "symbol": decision.symbol,
        "watchlist_artifact_sha256": decision.watchlist_artifact_sha256,
        "authority": AUTHORITY,
        **_ZERO_AUTHORITY_COUNTERS,
        **_SHADOW_POLICY,
        "live_money": "STRUCTURALLY_FORBIDDEN",
    }
    pointer_raw = (canonical_json(pointer_document) + "\n").encode("utf-8")
    _write_once(root, artifact, raw)
    _write_once(root, pointer, pointer_raw)
    return PublishedDynamicShadowDecision(
        artifact_path=artifact,
        scope_pointer_path=pointer,
        artifact_sha256=digest,
        decision_id=decision.decision_id,
        artifact_bytes=len(raw),
    )


def evaluate_and_publish_dynamic_shadow(
    engine: DynamicWatchlistShadowEngine,
    state_root: Path,
    *,
    symbol: str,
    bars: Iterable[MarketBar],
    quote: MarketQuote | None,
    context: StrategyContext,
    as_of_utc: datetime,
    decision_event_id: str,
) -> tuple[DynamicShadowDecision, PublishedDynamicShadowDecision]:
    """Evaluate and durably record one timestamped zero-authority decision."""

    decision = engine.evaluate(
        symbol=symbol,
        bars=bars,
        quote=quote,
        context=context,
        as_of_utc=as_of_utc,
        decision_event_id=decision_event_id,
    )
    return decision, publish_dynamic_shadow_decision(decision, state_root)


def load_dynamic_shadow_decision(
    state_root: Path,
    *,
    watchlist_artifact_sha256: str,
    session_date: date,
    symbol: str,
    decision_id: str,
) -> Mapping[str, object] | None:
    """Load one hash-verified decision without following mutable latest state."""

    root = _state_root(state_root)
    scope = _scope_directory(
        root,
        session_date=session_date,
        watchlist_artifact_sha256=watchlist_artifact_sha256,
        symbol=symbol,
    )
    selected_decision_id = require_identifier(decision_id, "decision_id")
    pointer_path = _safe_target(
        root, scope / "decisions" / f"{selected_decision_id}.json"
    )
    if not pointer_path.exists():
        return None
    pointer = _load_strict_json(pointer_path)
    expected_pointer_keys = {
        "schema_version",
        "artifact_path",
        "artifact_sha256",
        "decision_id",
        "session_date",
        "symbol",
        "watchlist_artifact_sha256",
        "authority",
        *_ZERO_AUTHORITY_COUNTERS,
        *_SHADOW_POLICY,
        "live_money",
    }
    if set(pointer) != expected_pointer_keys:
        raise DynamicShadowEvidenceError("shadow decision pointer fields differ")
    if (
        pointer.get("schema_version") != DYNAMIC_SHADOW_POINTER_SCHEMA
        or pointer.get("session_date") != session_date.isoformat()
        or pointer.get("symbol") != require_symbol(symbol)
        or pointer.get("watchlist_artifact_sha256")
        != _require_sha256(watchlist_artifact_sha256, "watchlist_artifact_sha256")
        or pointer.get("decision_id") != selected_decision_id
        or pointer.get("authority") != AUTHORITY
        or pointer.get("live_money") != "STRUCTURALLY_FORBIDDEN"
    ):
        raise DynamicShadowEvidenceError("shadow decision pointer scope differs")
    for name, expected in _ZERO_AUTHORITY_COUNTERS.items():
        if pointer.get(name) != expected:
            raise DynamicShadowEvidenceError("shadow decision pointer gained authority")
    for name, expected in _SHADOW_POLICY.items():
        if pointer.get(name) != expected:
            raise DynamicShadowEvidenceError("shadow decision pointer policy differs")
    digest = _require_sha256(pointer.get("artifact_sha256"), "artifact_sha256")
    expected_relative = (
        scope
        / digest[:2]
        / f"decision-{digest}.json"
    ).relative_to(root).as_posix()
    if pointer.get("artifact_path") != expected_relative:
        raise DynamicShadowEvidenceError("shadow decision pointer path differs")
    artifact = _safe_target(root, root / expected_relative)
    document = _load_strict_json(artifact)
    raw = artifact.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise DynamicShadowEvidenceError("shadow decision artifact hash mismatch")
    _validate_decision_document(document)
    if (
        document.get("decision_id") != pointer.get("decision_id")
        or document.get("session_date") != pointer.get("session_date")
        or document.get("symbol") != pointer.get("symbol")
        or document.get("watchlist_artifact_sha256")
        != pointer.get("watchlist_artifact_sha256")
    ):
        raise DynamicShadowEvidenceError("shadow decision pointer disagrees with artifact")
    return MappingProxyType(document)


def _sequence(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise DynamicShadowEvidenceError("market input sequence is invalid")
    return value


def replay_dynamic_shadow_decision(
    engine: DynamicWatchlistShadowEngine,
    document: Mapping[str, object],
) -> DynamicShadowDecision:
    """Recompute a decision from its exact persisted causal input records."""

    _validate_decision_document(document)
    if document.get("watchlist_artifact_sha256") != engine.watchlist_artifact_sha256:
        raise DynamicShadowEvidenceError("replay watchlist binding differs")
    if document.get("session_date") != engine.snapshot.session_date.isoformat():
        raise DynamicShadowEvidenceError("replay session binding differs")
    raw_inputs = document["decision_inputs"]
    assert isinstance(raw_inputs, list)
    bars: list[MarketBar] = []
    quote: MarketQuote | None = None
    for item in raw_inputs:
        assert isinstance(item, dict)
        record = item["record"]
        assert isinstance(record, dict)
        if record["event_type"] == "BAR":
            bars.append(
                MarketBar(
                    event_id=str(record["event_id"]),
                    symbol=str(record["symbol"]),
                    start_at=_parse_utc(record["start_at_utc"], "start_at_utc"),
                    end_at=_parse_utc(record["end_at_utc"], "end_at_utc"),
                    available_at=_parse_utc(
                        record["available_at_utc"], "available_at_utc"
                    ),
                    open=Decimal(str(record["open"])),
                    high=Decimal(str(record["high"])),
                    low=Decimal(str(record["low"])),
                    close=Decimal(str(record["close"])),
                    volume=Decimal(str(record["volume"])),
                    feed=str(record["feed"]),
                    sequence=_sequence(record["sequence"]),
                )
            )
        else:
            if quote is not None:
                raise DynamicShadowEvidenceError("replay contains multiple decision quotes")
            quote = MarketQuote(
                event_id=str(record["event_id"]),
                symbol=str(record["symbol"]),
                event_at=_parse_utc(record["event_at_utc"], "event_at_utc"),
                available_at=_parse_utc(
                    record["available_at_utc"], "available_at_utc"
                ),
                bid=Decimal(str(record["bid"])),
                ask=Decimal(str(record["ask"])),
                bid_size=Decimal(str(record["bid_size"])),
                ask_size=Decimal(str(record["ask_size"])),
                feed=str(record["feed"]),
                sequence=_sequence(record["sequence"]),
            )
    context = document["decision_context"]
    assert isinstance(context, dict)
    replayed = engine.evaluate(
        symbol=str(document["symbol"]),
        bars=tuple(bars),
        quote=quote,
        context=StrategyContext(
            str(context["run_id"]),
            str(context["correlation_id"]),
            str(context["model_id"]),
        ),
        as_of_utc=_parse_utc(document["evaluated_at_utc"], "evaluated_at_utc"),
        decision_event_id=str(document["requested_decision_event_id"]),
    )
    expected = (canonical_json(dict(document)) + "\n").encode("utf-8")
    if replayed.canonical_bytes != expected:
        raise DynamicShadowEvidenceError("deterministic shadow replay differs")
    return replayed


def shadow_authority_receipt() -> Mapping[str, object]:
    """Static proof that this lane has no mutation capability."""

    return {
        "strategy_id": STRATEGY_ID,
        "authority": AUTHORITY,
        "individual_stock_paper_authority": "DISABLED",
        **_ZERO_AUTHORITY_COUNTERS,
        **_SHADOW_POLICY,
        "live_money": "STRUCTURALLY_FORBIDDEN",
    }


__all__ = [
    "DYNAMIC_SHADOW_DECISION_SCHEMA",
    "DynamicShadowEvidenceError",
    "DynamicShadowDecision",
    "DynamicShadowOpeningRangeConfig",
    "DynamicWatchlistShadowEngine",
    "PublishedDynamicShadowDecision",
    "evaluate_and_publish_dynamic_shadow",
    "load_dynamic_shadow_decision",
    "publish_dynamic_shadow_decision",
    "replay_dynamic_shadow_decision",
    "shadow_authority_receipt",
]
