"""Deterministic opening-range momentum strategy and preregistered baselines."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import Any, Iterable

from .data import (
    DataGapError,
    DataIntegrityError,
    Feed,
    FeedIntegrityError,
    MarketBar,
    MarketQuote,
    StaleDataError,
    canonical_sha256,
    require_feed,
    require_utc,
)
from .domain import OrderSide, TradeCandidate
from .live_bar_gap_normalization import bar_is_imputed
from .market_calendar import MarketSession, OfficialSessionCalendar


class StrategyError(ValueError):
    """Raised for invalid strategy inputs rather than turning them into trades."""


class Regime(str, Enum):
    TRENDING = "trending"
    RISK_ON = "risk_on"
    RANGE_BOUND = "range_bound"
    RISK_OFF = "risk_off"
    UNKNOWN = "unknown"


RESEARCH_UNIVERSE = frozenset({"SPY", "QQQ", "IWM", "DIA"})
RELATIVE_VOLUME_FEATURE_VERSION = "rolling_relative_volume_v1"
REGIME_FEATURE_VERSION = "closed_bar_regime_v1"
REGISTERED_V1R2_STRATEGY_VERSION = "REGISTERED_V1R2"


@dataclass(frozen=True, slots=True)
class PointInTimeFeature:
    feature_id: str
    name: str
    value: Any
    observed_at_utc: datetime
    available_at_utc: datetime
    source_event_ids: tuple[str, ...]
    version: str

    def __post_init__(self) -> None:
        for name in ("feature_id", "name", "version"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise StrategyError(f"{name} cannot be blank")
        observed = require_utc(self.observed_at_utc, "observed_at_utc")
        available = require_utc(self.available_at_utc, "available_at_utc")
        if available < observed:
            raise StrategyError("feature cannot be available before it is observed")
        object.__setattr__(self, "observed_at_utc", observed)
        object.__setattr__(self, "available_at_utc", available)
        if not self.source_event_ids or any(
            not isinstance(value, str) or not value.strip()
            for value in self.source_event_ids
        ):
            raise StrategyError("feature requires nonblank source_event_ids")
        if isinstance(self.value, Decimal) and not self.value.is_finite():
            raise StrategyError("feature Decimal must be finite")
        # Fail during construction if a value cannot participate in a stable hash.
        canonical_sha256(self.value)

    def require_available(self, as_of_utc: datetime, max_age: timedelta) -> None:
        as_of = require_utc(as_of_utc, "as_of_utc")
        if max_age < timedelta(0):
            raise StrategyError("feature max_age cannot be negative")
        if self.available_at_utc > as_of:
            raise StrategyError(f"feature {self.name} is not yet available")
        if as_of - self.available_at_utc > max_age:
            raise StaleDataError(f"feature {self.name} is stale")

    @property
    def checksum(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class StrategyContext:
    run_id: str
    correlation_id: str
    model_id: str

    def __post_init__(self) -> None:
        for name in ("run_id", "correlation_id", "model_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise StrategyError(f"{name} cannot be blank")


@dataclass(frozen=True, slots=True)
class CausalFeatureSnapshot:
    relative_volume: PointInTimeFeature | None
    regime: PointInTimeFeature | None
    reason_codes: tuple[str, ...]


def derive_causal_features(
    bars: Iterable[MarketBar],
    *,
    as_of_utc: datetime,
    relative_volume_lookback: int = 5,
    regime_lookback: int = 5,
    trend_threshold_bps: Decimal = Decimal("5"),
) -> CausalFeatureSnapshot:
    """Derive an exact feature snapshot from one closed-bar prefix.

    The newest bar is always the target. Nothing observed after that target's
    close may participate, which lets the first qualifying post-range bar keep
    immutable feature lineage while later quotes test only decision liquidity.
    """

    as_of = require_utc(as_of_utc, "as_of_utc")
    for name, value in (
        ("relative_volume_lookback", relative_volume_lookback),
        ("regime_lookback", regime_lookback),
    ):
        if isinstance(value, bool) or not isinstance(value, int) or not 2 <= value <= 120:
            raise StrategyError(f"{name} must be in [2, 120]")
    if (
        not isinstance(trend_threshold_bps, Decimal)
        or not trend_threshold_bps.is_finite()
        or trend_threshold_bps < 0
    ):
        raise StrategyError("trend_threshold_bps must be a nonnegative Decimal")
    ordered = tuple(sorted(bars, key=lambda bar: (bar.end_at, bar.event_id)))
    seen: set[str] = set()
    for bar in ordered:
        bar.require_closed(as_of)
        if bar.event_id in seen:
            raise DataIntegrityError("duplicate bar in causal feature input")
        seen.add(bar.event_id)

    reasons: list[str] = []
    relative_volume: PointInTimeFeature | None = None
    regime: PointInTimeFeature | None = None
    if len(ordered) >= relative_volume_lookback + 1:
        target = ordered[-1]
        reference = ordered[-(relative_volume_lookback + 1) : -1]
        relative_volume_window = (*reference, target)
        if any(bar_is_imputed(bar) for bar in relative_volume_window):
            reasons.append("relative_volume_imputed_dependency")
        else:
            mean_volume = sum(
                (bar.volume for bar in reference), Decimal("0")
            ) / Decimal(len(reference))
            if mean_volume > 0:
                value = target.volume / mean_volume
                source_ids = tuple(bar.event_id for bar in relative_volume_window)
                relative_volume = PointInTimeFeature(
                    feature_id="feature_"
                    + canonical_sha256(
                        {
                            "version": RELATIVE_VOLUME_FEATURE_VERSION,
                            "sources": source_ids,
                            "value": value,
                        }
                    )[:32],
                    name="relative_volume",
                    value=value,
                    observed_at_utc=target.end_at,
                    available_at_utc=target.available_at,
                    source_event_ids=source_ids,
                    version=RELATIVE_VOLUME_FEATURE_VERSION,
                )
            else:
                reasons.append("relative_volume_zero_baseline")
    else:
        reasons.append("relative_volume_history_unavailable")

    if len(ordered) >= regime_lookback + 1:
        first = ordered[-(regime_lookback + 1)]
        target = ordered[-1]
        source_bars = ordered[-(regime_lookback + 1) :]
        if any(bar_is_imputed(bar) for bar in source_bars):
            reasons.append("regime_imputed_dependency")
        else:
            move_bps = ((target.close / first.close) - Decimal("1")) * Decimal(
                "10000"
            )
            if move_bps >= trend_threshold_bps:
                regime_value = Regime.RISK_ON
            elif move_bps <= -trend_threshold_bps:
                regime_value = Regime.RISK_OFF
            else:
                regime_value = Regime.RANGE_BOUND
            source_ids = tuple(bar.event_id for bar in source_bars)
            regime = PointInTimeFeature(
                feature_id="feature_"
                + canonical_sha256(
                    {
                        "version": REGIME_FEATURE_VERSION,
                        "sources": source_ids,
                        "value": regime_value,
                    }
                )[:32],
                name="regime",
                value=regime_value,
                observed_at_utc=target.end_at,
                available_at_utc=target.available_at,
                source_event_ids=source_ids,
                version=REGIME_FEATURE_VERSION,
            )
    else:
        reasons.append("regime_history_unavailable")
    if relative_volume is None or regime is None:
        reasons.insert(0, "feature_unavailable")
    return CausalFeatureSnapshot(relative_volume, regime, tuple(dict.fromkeys(reasons)))


@dataclass(frozen=True, slots=True)
class OpeningRangeConfig:
    expected_feed: Feed | str
    universe: tuple[str, ...] = ("SPY", "QQQ", "IWM", "DIA")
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
    allowed_regimes: tuple[Regime | str, ...] = (
        Regime.RISK_ON,
    )
    stop_loss_bps: Decimal = Decimal("40")
    take_profit_bps: Decimal = Decimal("80")
    maximum_holding_period: timedelta = timedelta(minutes=60)
    base_notional: Decimal = Decimal("100")
    strategy_id: str = "ORB_30M_EXPIRY_5M_V1"
    strategy_version: str = "FROZEN_V1"

    def __post_init__(self) -> None:
        object.__setattr__(self, "expected_feed", require_feed(self.expected_feed))
        universe = tuple(str(symbol).strip().upper() for symbol in self.universe)
        if not universe or any(not symbol for symbol in universe):
            raise StrategyError("universe must contain at least one symbol")
        if len(universe) != len(set(universe)):
            raise StrategyError("universe cannot contain duplicate symbols")
        if not set(universe).issubset(RESEARCH_UNIVERSE):
            raise StrategyError("universe cannot expand beyond SPY/QQQ/IWM/DIA")
        object.__setattr__(self, "universe", universe)
        for name in ("strategy_id", "strategy_version"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise StrategyError(f"{name} cannot be blank")
        for name in (
            "opening_range",
            "bar_interval",
            "signal_expiry",
            "maximum_holding_period",
        ):
            if getattr(self, name) <= timedelta(0):
                raise StrategyError(f"{name} must be positive")
        if self.bar_interval != timedelta(minutes=1):
            raise StrategyError("Strategy Specification V1 requires one-minute bars")
        if self.opening_range % self.bar_interval:
            raise StrategyError("opening_range must contain complete bar intervals")
        if self.strategy_version == "FROZEN_V1":
            if self.strategy_id != "ORB_30M_EXPIRY_5M_V1":
                raise StrategyError("FROZEN_V1 requires its registered strategy_id")
            if self.opening_range != timedelta(minutes=30):
                raise StrategyError("FROZEN_V1 requires a 30-minute opening range")
            if self.signal_expiry != timedelta(minutes=5):
                raise StrategyError("FROZEN_V1 requires a five-minute signal expiry")
        if self.strategy_version == REGISTERED_V1R2_STRATEGY_VERSION:
            if self.strategy_id != "ORB_30M_EXPIRY_5M_V1":
                raise StrategyError(
                    "REGISTERED_V1R2 retains the registered V1 strategy family id"
                )
            if self.expected_feed is not Feed.IEX:
                raise StrategyError("REGISTERED_V1R2 requires the IEX feed")
            if self.universe != ("SPY", "QQQ", "IWM", "DIA"):
                raise StrategyError(
                    "REGISTERED_V1R2 requires the exact SPY/QQQ/IWM/DIA universe"
                )
            if self.opening_range != timedelta(minutes=30):
                raise StrategyError(
                    "REGISTERED_V1R2 requires a 30-minute opening range"
                )
            if self.signal_expiry != timedelta(minutes=5):
                raise StrategyError(
                    "REGISTERED_V1R2 requires a five-minute signal expiry"
                )
        for name in ("max_quote_age", "max_feature_age"):
            if getattr(self, name) < timedelta(0):
                raise StrategyError(f"{name} cannot be negative")
        for name in (
            "breakout_buffer_bps",
            "max_spread_bps",
            "regime_trend_threshold_bps",
            "stop_loss_bps",
            "take_profit_bps",
        ):
            value = getattr(self, name)
            if not isinstance(value, Decimal) or not value.is_finite() or value < 0:
                raise StrategyError(f"{name} must be a finite nonnegative Decimal")
        if self.stop_loss_bps >= Decimal("10000"):
            raise StrategyError("stop_loss_bps must be below 10000")
        for name in ("min_relative_volume", "base_notional"):
            value = getattr(self, name)
            if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
                raise StrategyError(f"{name} must be a finite positive Decimal")
        for name in ("relative_volume_lookback", "regime_lookback"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or not 2 <= value <= 120:
                raise StrategyError(f"{name} must be in [2, 120]")
        regimes = tuple(Regime(value) for value in self.allowed_regimes)
        if not regimes or Regime.UNKNOWN in regimes:
            raise StrategyError("allowed_regimes must be explicit and decision-grade")
        object.__setattr__(self, "allowed_regimes", regimes)
        if self.strategy_version == "FROZEN_V1":
            frozen_values = {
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
            }
            changed = [
                name for name, expected in frozen_values.items()
                if getattr(self, name) != expected
            ]
            if changed:
                raise StrategyError(
                    "FROZEN_V1 parameter change requires a separately registered trial: "
                    + ", ".join(changed)
                )
        if self.strategy_version == REGISTERED_V1R2_STRATEGY_VERSION:
            registered_values = {
                "breakout_buffer_bps": Decimal("2"),
                "max_quote_age": timedelta(seconds=5),
                "max_feature_age": timedelta(minutes=5),
                "max_spread_bps": Decimal("20"),
                "min_relative_volume": Decimal("1.10"),
                "relative_volume_lookback": 5,
                "regime_lookback": 5,
                "regime_trend_threshold_bps": Decimal("5"),
                "allowed_regimes": (Regime.RISK_ON, Regime.RANGE_BOUND),
                "stop_loss_bps": Decimal("40"),
                "take_profit_bps": Decimal("80"),
                "maximum_holding_period": timedelta(minutes=60),
                "base_notional": Decimal("100"),
            }
            changed = [
                name
                for name, expected in registered_values.items()
                if getattr(self, name) != expected
            ]
            if changed:
                raise StrategyError(
                    "REGISTERED_V1R2 parameter change requires a new registered "
                    "version: " + ", ".join(changed)
                )


@dataclass(frozen=True, slots=True)
class StrategyEvaluation:
    candidate: TradeCandidate | None
    reason_codes: tuple[str, ...]
    evaluated_at_utc: datetime
    signal_event_id: str | None = None
    signal_created_at_utc: datetime | None = None
    signal_expires_at_utc: datetime | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "evaluated_at_utc", require_utc(self.evaluated_at_utc, "evaluated_at_utc")
        )
        if not self.reason_codes:
            raise StrategyError("every evaluation needs an explicit reason code")
        created = self.signal_created_at_utc
        expires = self.signal_expires_at_utc
        if (created is None) != (expires is None):
            raise StrategyError("signal creation and expiry timestamps must be paired")
        if created is not None and expires is not None:
            created = require_utc(created, "signal_created_at_utc")
            expires = require_utc(expires, "signal_expires_at_utc")
            if expires <= created:
                raise StrategyError("signal expiry must follow signal creation")
            object.__setattr__(self, "signal_created_at_utc", created)
            object.__setattr__(self, "signal_expires_at_utc", expires)


@dataclass(frozen=True, slots=True)
class QualifyingSignalSelection:
    signal: MarketBar | None
    frozen_features: tuple[PointInTimeFeature, ...]
    opening_bars: tuple[MarketBar, ...]
    opening_high: Decimal | None
    breakout_threshold: Decimal | None
    reason_code: str
    session: MarketSession | None
    evaluated_at_utc: datetime

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "evaluated_at_utc",
            require_utc(self.evaluated_at_utc, "evaluated_at_utc"),
        )
        if not self.reason_code:
            raise StrategyError("signal selection requires a reason code")
        if self.signal is None and self.frozen_features:
            raise StrategyError("an absent signal cannot have frozen features")
        if self.signal is not None and self.reason_code != "qualifying_signal_selected":
            raise StrategyError("selected signal has inconsistent reason code")


class NoTradeStrategy:
    strategy_id = "no_trade"
    strategy_version = "4"

    def evaluate(self, *, as_of_utc: datetime, **_: Any) -> StrategyEvaluation:
        return StrategyEvaluation(
            candidate=None,
            reason_codes=("baseline_no_trade",),
            evaluated_at_utc=require_utc(as_of_utc, "as_of_utc"),
        )


class OpeningRangeMomentumStrategy:
    """Long-only, closed-bar breakout with a strict later-event decision."""

    def __init__(
        self,
        config: OpeningRangeConfig,
        calendar: OfficialSessionCalendar,
        *,
        use_context_gates: bool = True,
    ) -> None:
        self.config = config
        self.calendar = calendar
        self.use_context_gates = use_context_gates

    def _reject(
        self,
        code: str,
        as_of: datetime,
        signal: str | None = None,
        signal_created_at: datetime | None = None,
        signal_expires_at: datetime | None = None,
    ) -> StrategyEvaluation:
        return StrategyEvaluation(
            None,
            (code,),
            as_of,
            signal,
            signal_created_at,
            signal_expires_at,
        )

    def select_qualifying_signal(
        self,
        *,
        symbol: str,
        bars: Iterable[MarketBar],
        as_of_utc: datetime,
    ) -> QualifyingSignalSelection:
        """Select the immutable V1 anchor without requiring a decision quote."""

        as_of = require_utc(as_of_utc, "as_of_utc")
        symbol = symbol.strip().upper()
        if not symbol:
            raise StrategyError("symbol cannot be blank")
        ordered = tuple(bars)
        if not ordered:
            return QualifyingSignalSelection(
                None, (), (), None, None, "missing_closed_bars", None, as_of
            )
        session = self.calendar.session_for_timestamp(ordered[0].start_at)
        if session is None:
            return QualifyingSignalSelection(
                None, (), (), None, None, "market_closed", None, as_of
            )
        if len({bar.event_id for bar in ordered}) != len(ordered):
            raise DataIntegrityError("duplicate bar events")
        for index, bar in enumerate(ordered):
            if bar.symbol != symbol:
                raise StrategyError("bar symbol mismatch")
            if bar.feed is not self.config.expected_feed:
                raise FeedIntegrityError("bar feed differs from configured feed")
            bar.require_closed(as_of)
            if bar.end_at - bar.start_at != self.config.bar_interval:
                return QualifyingSignalSelection(
                    None,
                    (),
                    (),
                    None,
                    None,
                    "invalid_bar_interval",
                    session,
                    as_of,
                )
            if not session.open_utc <= bar.start_at < bar.end_at <= session.close_utc:
                raise StrategyError("bar is outside the official session")
            if index and bar.start_at < ordered[index - 1].end_at:
                raise StrategyError("bars are out of order or overlapping")
            if index and bar.start_at != ordered[index - 1].end_at:
                raise DataGapError("bar stream has a gap")

        opening_end = session.open_utc + self.config.opening_range
        opening_bars = tuple(
            bar for bar in ordered if session.open_utc <= bar.start_at < opening_end
        )
        if not opening_bars or opening_bars[0].start_at != session.open_utc:
            return QualifyingSignalSelection(
                None,
                (),
                opening_bars,
                None,
                None,
                "opening_range_incomplete",
                session,
                as_of,
            )
        for left, right in zip(opening_bars, opening_bars[1:]):
            if left.end_at != right.start_at:
                return QualifyingSignalSelection(
                    None,
                    (),
                    opening_bars,
                    None,
                    None,
                    "opening_range_gap",
                    session,
                    as_of,
                )
        if opening_bars[-1].end_at != opening_end:
            return QualifyingSignalSelection(
                None,
                (),
                opening_bars,
                None,
                None,
                "opening_range_incomplete",
                session,
                as_of,
            )
        if any(bar_is_imputed(bar) for bar in opening_bars):
            return QualifyingSignalSelection(
                None,
                (),
                opening_bars,
                None,
                None,
                "opening_range_imputed_no_trade",
                session,
                as_of,
            )
        signal_bars = tuple(bar for bar in ordered if bar.start_at >= opening_end)
        opening_high = max(bar.high for bar in opening_bars)
        threshold = opening_high * (
            Decimal("1") + self.config.breakout_buffer_bps / Decimal("10000")
        )
        if not signal_bars:
            return QualifyingSignalSelection(
                None,
                (),
                opening_bars,
                opening_high,
                threshold,
                "no_post_range_closed_bar",
                session,
                as_of,
            )

        breakout_seen = False
        last_gate_failure: str | None = None
        for index, candidate_bar in enumerate(ordered):
            if candidate_bar.start_at < opening_end:
                continue
            if bar_is_imputed(candidate_bar):
                last_gate_failure = "imputed_candidate_anchor_no_trade"
                continue
            if candidate_bar.close <= threshold:
                continue
            breakout_seen = True
            if not self.use_context_gates:
                return QualifyingSignalSelection(
                    candidate_bar,
                    (),
                    opening_bars,
                    opening_high,
                    threshold,
                    "qualifying_signal_selected",
                    session,
                    as_of,
                )
            dependency_lookback = max(
                self.config.relative_volume_lookback,
                self.config.regime_lookback,
            )
            dependency_window = ordered[
                max(0, index - dependency_lookback) : index + 1
            ]
            if any(bar_is_imputed(bar) for bar in dependency_window):
                last_gate_failure = "imputed_feature_window_no_trade"
                continue
            feature_snapshot = derive_causal_features(
                ordered[: index + 1],
                as_of_utc=candidate_bar.available_at,
                relative_volume_lookback=self.config.relative_volume_lookback,
                regime_lookback=self.config.regime_lookback,
                trend_threshold_bps=self.config.regime_trend_threshold_bps,
            )
            relative_volume = feature_snapshot.relative_volume
            regime = feature_snapshot.regime
            if relative_volume is None or regime is None:
                last_gate_failure = "missing_anchor_feature"
                continue
            if not isinstance(relative_volume.value, Decimal):
                raise StrategyError("relative_volume must be a Decimal")
            if relative_volume.value < self.config.min_relative_volume:
                last_gate_failure = "relative_volume_too_low"
                continue
            try:
                regime_value = Regime(regime.value)
            except ValueError as exc:
                raise StrategyError("unknown regime value") from exc
            if regime_value not in self.config.allowed_regimes:
                last_gate_failure = "regime_blocked"
                continue
            return QualifyingSignalSelection(
                candidate_bar,
                (relative_volume, regime),
                opening_bars,
                opening_high,
                threshold,
                "qualifying_signal_selected",
                session,
                as_of,
            )
        reason = last_gate_failure or ("no_breakout" if not breakout_seen else None)
        return QualifyingSignalSelection(
            None,
            (),
            opening_bars,
            opening_high,
            threshold,
            reason or "no_qualifying_breakout",
            session,
            as_of,
        )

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
        as_of = require_utc(as_of_utc, "as_of_utc")
        decision_at = require_utc(
            decision_event_available_at, "decision_event_available_at"
        )
        if decision_at > as_of:
            raise StrategyError("decision event is not available at as_of")
        symbol = symbol.strip().upper()
        if not symbol or quote.symbol != symbol:
            raise StrategyError("symbol mismatch")
        if symbol not in self.config.universe:
            return self._reject("symbol_outside_research_universe", as_of)
        if quote.feed is not self.config.expected_feed:
            raise FeedIntegrityError("quote feed differs from configured feed")
        try:
            session = self.calendar.require_open(decision_at)
        except ValueError:
            return self._reject("outside_official_entry_window", as_of)
        if not session.contains(quote.event_at):
            return self._reject("quote_outside_official_session", as_of)

        ordered = tuple(bars)
        selection = self.select_qualifying_signal(
            symbol=symbol,
            bars=ordered,
            as_of_utc=decision_at,
        )
        if selection.session is not None and selection.session != session:
            raise StrategyError("bar session differs from decision session")
        if selection.signal is None:
            return self._reject(selection.reason_code, as_of)
        signal = selection.signal
        features = list(selection.frozen_features)
        opening_bars = selection.opening_bars
        assert selection.opening_high is not None
        assert selection.breakout_threshold is not None
        opening_high = selection.opening_high
        threshold = selection.breakout_threshold
        # One pre-registered opportunity per session: the first closed bar that
        # passes price plus its own prefix-derived volume/regime gates is the
        # immutable anchor. Later bars cannot replace or refresh it; later
        # quotes may only complete decision-liquidity gates before expiry.
        signal_created_at = signal.end_at
        signal_expires_at = signal_created_at + self.config.signal_expiry

        if quote.event_id != decision_event_id or quote.available_at != decision_at:
            return self._reject(
                "decision_event_quote_mismatch",
                as_of,
                signal.event_id,
                signal_created_at,
                signal_expires_at,
            )
        # Specification V1 fixes the clock to the anchor's market close. Both
        # quote event time and causal decision availability must fall inside
        # the half-open interval; a late-delivered quote cannot enter
        # retrospectively or extend/restart the clock.
        if quote.event_at < signal_created_at:
            return self._reject(
                "decision_quote_precedes_signal",
                as_of,
                signal.event_id,
                signal_created_at,
                signal_expires_at,
            )
        if quote.event_at >= signal_expires_at or decision_at >= signal_expires_at:
            return self._reject(
                "signal_expired",
                as_of,
                signal.event_id,
                signal_created_at,
                signal_expires_at,
            )
        # Signal construction and order decision cannot share an event.  A
        # strict availability comparison also prevents zero-latency aliases.
        if decision_event_id == signal.event_id or decision_at <= signal.available_at:
            return self._reject(
                "awaiting_later_event",
                as_of,
                signal.event_id,
                signal_created_at,
                signal_expires_at,
            )
        try:
            quote.require_fresh(decision_at, self.config.max_quote_age)
        except StaleDataError:
            return self._reject(
                "stale_decision_quote",
                as_of,
                signal.event_id,
                signal_created_at,
                signal_expires_at,
            )
        if quote.spread_bps > self.config.max_spread_bps:
            return self._reject(
                "spread_too_wide",
                as_of,
                signal.event_id,
                signal_created_at,
                signal_expires_at,
            )

        for feature in features:
            if feature.observed_at_utc > signal_created_at:
                raise StrategyError("anchor feature postdates its source bar")
            if feature.available_at_utc > decision_at:
                return self._reject(
                    "context_feature_unavailable",
                    as_of,
                    signal.event_id,
                    signal_created_at,
                    signal_expires_at,
                )
            if decision_at - feature.available_at_utc > self.config.max_feature_age:
                return self._reject(
                    "stale_context_feature",
                    as_of,
                    signal.event_id,
                    signal_created_at,
                    signal_expires_at,
                )

        source_ids = tuple(
            dict.fromkeys(
                [
                    *(bar.event_id for bar in opening_bars),
                    signal.event_id,
                    quote.event_id,
                    *(source for feature in features for source in feature.source_event_ids),
                ]
            )
        )
        snapshot = {
            "symbol": symbol,
            "opening_high": opening_high,
            "breakout_threshold": threshold,
            "signal_close": signal.close,
            "signal_created_at_utc": signal_created_at,
            "signal_expires_at_utc": signal_expires_at,
            "quote": quote.checksum,
            "features": [feature.checksum for feature in features],
            "calendar_hash": self.calendar.checksum,
            "config": self.config,
            "source_event_ids": source_ids,
        }
        snapshot_digest = canonical_sha256(snapshot)
        stable_id = "candidate_" + canonical_sha256(
            {
                "run_id": context.run_id,
                "strategy_id": self.config.strategy_id,
                "strategy_version": self.config.strategy_version,
                "strategy_config_sha256": canonical_sha256(self.config),
                "symbol": symbol,
                "side": "buy",
                "signal_event_id": signal.event_id,
            }
        )[:32]
        entry_reference = quote.ask
        stop = entry_reference * (
            Decimal("1") - self.config.stop_loss_bps / Decimal("10000")
        )
        target = entry_reference * (
            Decimal("1") + self.config.take_profit_bps / Decimal("10000")
        )
        configured_exit = decision_at + self.config.maximum_holding_period
        exit_at = min(configured_exit, session.close_utc)
        if exit_at <= decision_at:
            return self._reject("no_exit_window", as_of, signal.event_id)
        candidate = TradeCandidate(
            stable_id=stable_id,
            strategy_id=self.config.strategy_id,
            strategy_version=self.config.strategy_version,
            symbol=symbol,
            side=OrderSide.BUY,
            observed_at_utc=signal.end_at,
            available_at_utc=decision_at,
            run_id=context.run_id,
            correlation_id=context.correlation_id,
            source_event_ids=source_ids,
            feature_snapshot_id="feature_" + snapshot_digest[:32],
            reason_codes=("opening_range_breakout", "later_event_confirmed"),
            exit_at_utc=exit_at,
            label_horizon=exit_at - decision_at,
            stop_price=stop,
            take_profit=target,
            base_notional=self.config.base_notional,
            model_id=context.model_id,
        )
        return StrategyEvaluation(
            candidate=candidate,
            reason_codes=("candidate_emitted",),
            evaluated_at_utc=as_of,
            signal_event_id=signal.event_id,
            signal_created_at_utc=signal_created_at,
            signal_expires_at_utc=signal_expires_at,
        )


class PriceOnlyOpeningRangeStrategy(OpeningRangeMomentumStrategy):
    """Predeclared price-only baseline using identical causal timing rules."""

    def __init__(
        self, config: OpeningRangeConfig, calendar: OfficialSessionCalendar
    ) -> None:
        baseline_config = replace(
            config,
            strategy_id="PRICE_ONLY_ORB_30M_EXPIRY_5M_BASELINE_V1",
            strategy_version="BASELINE_V1",
        )
        super().__init__(baseline_config, calendar, use_context_gates=False)


def registered_v1r2_config(
    *,
    expected_feed: Feed | str = Feed.IEX,
    universe: tuple[str, ...] = ("SPY", "QQQ", "IWM", "DIA"),
) -> OpeningRangeConfig:
    """Return the exact human-authorized V1R2 day-strategy configuration.

    The causal timing and exit contract is unchanged from FROZEN_V1. V1R2
    changes only the two registered admission gates for the diversified ETF
    universe on IEX: minimum relative volume is 1.10 and RANGE_BOUND joins
    RISK_ON as an eligible regime.
    """

    return OpeningRangeConfig(
        expected_feed=expected_feed,
        universe=universe,
        min_relative_volume=Decimal("1.10"),
        allowed_regimes=(Regime.RISK_ON, Regime.RANGE_BOUND),
        strategy_version=REGISTERED_V1R2_STRATEGY_VERSION,
    )
