from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from alpaca_bot.data import DataGapError, EventEnvelope, MarketBar, MarketQuote
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.replay import BASE, ReplayClock, ReplayEngine, ReplayRiskSnapshot
from alpaca_bot.strategy import (
    NoTradeStrategy,
    OpeningRangeConfig,
    OpeningRangeMomentumStrategy,
    PointInTimeFeature,
    PriceOnlyOpeningRangeStrategy,
    Regime,
    StrategyContext,
    StrategyError,
)


UTC = timezone.utc
OPEN = datetime(2026, 7, 20, 13, 30, tzinfo=UTC)
HASH = "a" * 64


def official_calendar() -> OfficialSessionCalendar:
    session = session_from_eastern(
        date(2026, 7, 20),
        calendar_version="official_fixture_1",
        source="official_fixture",
    )
    return OfficialSessionCalendar(
        (session,),
        covered_dates=(date(2026, 7, 20),),
        calendar_name="XNYS",
        calendar_version="official_fixture_1",
        source="official_fixture",
    )


def config(**overrides: object) -> OpeningRangeConfig:
    values: dict[str, object] = {
        "expected_feed": "iex",
        "opening_range": timedelta(minutes=30),
        "bar_interval": timedelta(minutes=1),
        "signal_expiry": timedelta(minutes=5),
        "breakout_buffer_bps": Decimal("2"),
        "max_quote_age": timedelta(seconds=5),
        "max_feature_age": timedelta(minutes=5),
        "max_spread_bps": Decimal("20"),
        "min_relative_volume": Decimal("1.25"),
        "allowed_regimes": (Regime.RISK_ON,),
        "stop_loss_bps": Decimal("40"),
        "take_profit_bps": Decimal("80"),
        "maximum_holding_period": timedelta(minutes=60),
        "base_notional": Decimal("100"),
    }
    values.update(overrides)
    return OpeningRangeConfig(**values)


def typed_inputs() -> tuple[
    tuple[MarketBar, ...], MarketQuote, PointInTimeFeature, PointInTimeFeature
]:
    opening = tuple(
        MarketBar(
            f"bar_open_{index:02d}",
            "SPY",
            OPEN + timedelta(minutes=index),
            OPEN + timedelta(minutes=index + 1),
            OPEN + timedelta(minutes=index + 1),
            Decimal("99"),
            Decimal("100"),
            Decimal("98.5"),
            Decimal("99.8"),
            Decimal("1000"),
            "iex",
            index,
        )
        for index in range(30)
    )
    signal = MarketBar(
        "bar_signal", "SPY", OPEN + timedelta(minutes=30),
        OPEN + timedelta(minutes=31), OPEN + timedelta(minutes=31),
        Decimal("99.8"), Decimal("101.2"), Decimal("99.7"),
        Decimal("101"), Decimal("3000"), "iex", 30,
    )
    decision_at = OPEN + timedelta(minutes=31, seconds=1)
    quote = MarketQuote(
        "quote_decision", "SPY", decision_at - timedelta(milliseconds=100),
        decision_at, Decimal("100.95"), Decimal("101.05"),
        Decimal("100"), Decimal("100"), "iex", 0,
    )
    relvol = PointInTimeFeature(
        "feature_rv_0", "relative_volume", Decimal("1.5"),
        OPEN + timedelta(minutes=30, seconds=59),
        OPEN + timedelta(minutes=31, milliseconds=100),
        ("rv_0",), "1",
    )
    regime = PointInTimeFeature(
        "feature_regime_0", "regime", Regime.TRENDING,
        OPEN + timedelta(minutes=30, seconds=59),
        OPEN + timedelta(minutes=31, milliseconds=200),
        ("regime_0",), "1",
    )
    return (*opening, signal), quote, relvol, regime


def context() -> StrategyContext:
    return StrategyContext("run_replay_1", "corr_replay_1", "price_model_v4")


def evaluate(
    strategy: OpeningRangeMomentumStrategy,
    *,
    bars: tuple[MarketBar, ...] | None = None,
    quote: MarketQuote | None = None,
):
    default_bars, default_quote, _, _ = typed_inputs()
    quote = quote or default_quote
    return strategy.evaluate(
        context=context(), symbol="SPY", bars=default_bars if bars is None else bars, quote=quote,
        decision_event_id=quote.event_id,
        decision_event_available_at=quote.available_at,
        as_of_utc=quote.available_at,
    )


def event(
    event_id: str,
    event_type: str,
    available_at: datetime,
    payload: dict[str, object],
    *,
    sequence: int = 0,
    symbol: str | None = "SPY",
) -> EventEnvelope:
    exchange_at = available_at - timedelta(milliseconds=3)
    return EventEnvelope(
        event_id=event_id,
        event_type=event_type,
        schema_version="1",
        provider="alpaca",
        feed="iex",
        exchange_timestamp=exchange_at,
        provider_received_at=available_at - timedelta(milliseconds=2),
        ingested_at=available_at - timedelta(milliseconds=1),
        available_at=available_at,
        run_id="run_replay_1",
        session_id="2026_07_20",
        code_version="v4",
        config_hash=HASH,
        risk_policy_hash=HASH,
        payload=payload,
        symbol=symbol,
        sequence=sequence,
    )


def replay_events() -> tuple[EventEnvelope, ...]:
    bars, quote, relvol, regime = typed_inputs()
    events = [
        event(
            bar.event_id, "bar", bar.available_at,
            {
                "start_at": bar.start_at, "end_at": bar.end_at,
                "open": bar.open, "high": bar.high, "low": bar.low,
                "close": bar.close, "volume": bar.volume,
            }, sequence=bar.sequence or 0,
        )
        for bar in bars
    ]
    events.extend(
        (
        event(
            "rv_0", "relative_volume", relvol.available_at_utc,
            {"value": relvol.value, "observed_at": relvol.observed_at_utc, "version": "1"},
        ),
        event(
            "regime_0", "regime", regime.available_at_utc,
            {"value": Regime.TRENDING.value, "observed_at": regime.observed_at_utc, "version": "1"},
        ),
        event(
            quote.event_id, "quote", quote.available_at,
            {
                "event_at": quote.event_at, "bid": quote.bid, "ask": quote.ask,
                "bid_size": quote.bid_size, "ask_size": quote.ask_size,
            },
        ),
        event("heartbeat_0", "heartbeat", quote.available_at + timedelta(seconds=1), {}, sequence=0, symbol=None),
        event("heartbeat_1", "heartbeat", quote.available_at + timedelta(seconds=2), {}, sequence=1, symbol=None),
        event("heartbeat_2", "heartbeat", quote.available_at + timedelta(seconds=3), {}, sequence=2, symbol=None),
        event("heartbeat_3", "heartbeat", quote.available_at + timedelta(seconds=4), {}, sequence=3, symbol=None),
        )
    )
    return tuple(events)


class StrategyGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.strategy = OpeningRangeMomentumStrategy(config(), official_calendar())

    def test_candidate_is_deterministic_and_has_declared_exits(self) -> None:
        first = evaluate(self.strategy).candidate
        second = evaluate(self.strategy).candidate
        self.assertIsNotNone(first)
        self.assertEqual(first, second)
        assert first is not None
        self.assertIsNotNone(first.stop_price)
        self.assertIsNotNone(first.take_profit)
        self.assertIsNotNone(first.exit_at_utc)
        self.assertGreater(first.take_profit, first.stop_price)
        self.assertIn("bar_signal", first.source_event_ids)

    def test_quote_free_selection_exposes_same_frozen_anchor(self) -> None:
        bars, quote, _, _ = typed_inputs()
        selection = self.strategy.select_qualifying_signal(
            symbol="SPY",
            bars=bars,
            as_of_utc=quote.available_at,
        )
        evaluation = evaluate(self.strategy)
        self.assertIsNotNone(selection.signal)
        self.assertEqual("qualifying_signal_selected", selection.reason_code)
        self.assertEqual(evaluation.signal_event_id, selection.signal.event_id)
        self.assertEqual(2, len(selection.frozen_features))
        self.assertTrue(
            all(
                "bar_signal" in feature.source_event_ids
                for feature in selection.frozen_features
            )
        )

    def test_candidate_identity_binds_frozen_config(self) -> None:
        original = evaluate(self.strategy).candidate
        alternate_trial = OpeningRangeMomentumStrategy(
            config(
                signal_expiry=timedelta(minutes=4),
                strategy_id="ORB_30M_EXPIRY_4M_TRIAL",
                strategy_version="REGISTERED_TRIAL_EXPIRY_4M",
            ),
            official_calendar(),
        )
        alternate = evaluate(alternate_trial).candidate
        self.assertIsNotNone(original)
        self.assertIsNotNone(alternate)
        assert original is not None and alternate is not None
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", original.strategy_id)
        self.assertEqual("FROZEN_V1", original.strategy_version)
        self.assertNotEqual(original.stable_id, alternate.stable_id)

    def test_frozen_v1_parameters_cannot_be_silently_tuned(self) -> None:
        with self.assertRaisesRegex(StrategyError, "separately registered trial"):
            config(max_spread_bps=Decimal("21"))

    def test_frozen_v1_range_and_expiry_boundaries(self) -> None:
        bars, quote, _, _ = typed_inputs()
        range_end = OPEN + timedelta(minutes=30)
        signal_created = OPEN + timedelta(minutes=31)
        signal_expires = signal_created + timedelta(minutes=5)

        immediately_before_range = replace(
            quote,
            event_id="quote_before_range_complete",
            event_at=range_end - timedelta(microseconds=1),
            available_at=range_end - timedelta(microseconds=1),
            sequence=1,
        )
        before_result = evaluate(
            self.strategy,
            bars=bars[:29],
            quote=immediately_before_range,
        )
        self.assertEqual(("opening_range_incomplete",), before_result.reason_codes)

        exact_range = replace(
            quote,
            event_id="quote_at_range_complete",
            event_at=range_end,
            available_at=range_end,
            sequence=2,
        )
        range_result = evaluate(
            self.strategy,
            bars=bars[:30],
            quote=exact_range,
        )
        self.assertEqual(("no_post_range_closed_bar",), range_result.reason_codes)

        first_eligible = evaluate(self.strategy)
        self.assertIsNotNone(first_eligible.candidate)
        self.assertEqual(signal_created, first_eligible.signal_created_at_utc)
        self.assertEqual(signal_expires, first_eligible.signal_expires_at_utc)

        before_expiry = replace(
            quote,
            event_id="quote_immediately_before_expiry",
            event_at=signal_expires - timedelta(microseconds=1),
            available_at=signal_expires - timedelta(microseconds=1),
            sequence=3,
        )
        before_expiry_result = evaluate(
            self.strategy,
            quote=before_expiry,
        )
        self.assertIsNotNone(before_expiry_result.candidate)

        at_expiry = replace(
            quote,
            event_id="quote_at_exact_expiry",
            event_at=signal_expires,
            available_at=signal_expires,
            sequence=4,
        )
        expiry_result = evaluate(
            self.strategy,
            quote=at_expiry,
        )
        self.assertIsNone(expiry_result.candidate)
        self.assertEqual(("signal_expired",), expiry_result.reason_codes)
        self.assertEqual("bar_signal", expiry_result.signal_event_id)
        self.assertEqual(signal_created, expiry_result.signal_created_at_utc)
        self.assertEqual(signal_expires, expiry_result.signal_expires_at_utc)

        delivered_at_expiry = replace(
            quote,
            event_id="quote_preexpiry_event_delivered_at_expiry",
            event_at=signal_expires - timedelta(microseconds=1),
            available_at=signal_expires,
            sequence=5,
        )
        delivered_late_result = evaluate(self.strategy, quote=delivered_at_expiry)
        self.assertEqual(("signal_expired",), delivered_late_result.reason_codes)

    def test_bar_interval_is_exactly_one_minute(self) -> None:
        with self.assertRaises(StrategyError):
            config(bar_interval=timedelta(seconds=30))
        bars, _, _, _ = typed_inputs()
        aggregate = replace(
            bars[0],
            end_at=bars[0].end_at + timedelta(minutes=1),
            available_at=bars[0].available_at + timedelta(minutes=1),
        )
        result = evaluate(self.strategy, bars=(aggregate, *bars[2:]))
        self.assertEqual(("invalid_bar_interval",), result.reason_codes)

    def test_research_universe_can_only_narrow(self) -> None:
        with self.assertRaises(StrategyError):
            config(universe=("SPY", "AAPL"))
        narrowed = OpeningRangeMomentumStrategy(
            config(universe=("QQQ",)), official_calendar()
        )
        self.assertEqual(
            evaluate(narrowed).reason_codes,
            ("symbol_outside_research_universe",),
        )

    def test_signal_and_candidate_require_distinct_later_event(self) -> None:
        bars, quote, _, _ = typed_inputs()
        same_time_quote = replace(
            quote,
            event_id="bar_signal",
            event_at=bars[-1].end_at,
            available_at=bars[-1].available_at,
        )
        result = self.strategy.evaluate(
            context=context(), symbol="SPY", bars=bars, quote=same_time_quote,
            decision_event_id="bar_signal",
            decision_event_available_at=bars[-1].available_at,
            as_of_utc=bars[-1].available_at,
        )
        self.assertIsNone(result.candidate)
        self.assertEqual(result.reason_codes, ("awaiting_later_event",))

    def test_quote_spread_relative_volume_regime_and_freshness_gate(self) -> None:
        bars, quote, _, _ = typed_inputs()
        wide = replace(quote, bid=Decimal("100"), ask=Decimal("101"))
        self.assertEqual(evaluate(self.strategy, quote=wide).reason_codes, ("spread_too_wide",))
        low_rv_signal = replace(bars[-1], volume=Decimal("100"))
        self.assertEqual(
            evaluate(self.strategy, bars=(*bars[:-1], low_rv_signal)).reason_codes,
            ("relative_volume_too_low",),
        )
        range_reference = replace(bars[-6], close=Decimal("100"))
        range_signal = replace(
            bars[-1], high=Decimal("100.04"), close=Decimal("100.03")
        )
        range_bars = (*bars[:-6], range_reference, *bars[-5:-1], range_signal)
        self.assertEqual(
            evaluate(self.strategy, bars=range_bars).reason_codes,
            ("regime_blocked",),
        )
        stale = replace(
            quote,
            event_id="quote_stale",
            event_at=OPEN + timedelta(minutes=31, milliseconds=100),
            available_at=OPEN + timedelta(minutes=31, seconds=10, milliseconds=200),
        )
        self.assertEqual(
            evaluate(self.strategy, quote=stale).reason_codes,
            ("stale_decision_quote",),
        )
        zero_reference = tuple(replace(bar, volume=Decimal("0")) for bar in bars[-6:-1])
        missing_feature_bars = (*bars[:-6], *zero_reference, bars[-1])
        self.assertEqual(
            evaluate(self.strategy, bars=missing_feature_bars).reason_codes,
            ("missing_anchor_feature",),
        )

    def test_bar_gap_fails_closed(self) -> None:
        bars, _, _, _ = typed_inputs()
        gapped_signal = replace(
            bars[-1],
            start_at=bars[-1].start_at + timedelta(seconds=1),
            end_at=bars[-1].end_at + timedelta(seconds=1),
            available_at=bars[-1].available_at + timedelta(seconds=1),
        )
        with self.assertRaises(DataGapError):
            evaluate(self.strategy, bars=(*bars[:-1], gapped_signal))

    def test_same_signal_has_one_stable_candidate_id(self) -> None:
        first = evaluate(self.strategy).candidate
        _, quote, _, _ = typed_inputs()
        later_quote = replace(
            quote,
            event_id="quote_later",
            event_at=quote.event_at + timedelta(seconds=1),
            available_at=quote.available_at + timedelta(seconds=1),
            bid=quote.bid + Decimal("0.01"),
            ask=quote.ask + Decimal("0.01"),
            sequence=1,
        )
        second = self.strategy.evaluate(
            context=context(), symbol="SPY", bars=typed_inputs()[0], quote=later_quote,
            decision_event_id=later_quote.event_id,
            decision_event_available_at=later_quote.available_at,
            as_of_utc=later_quote.available_at,
        ).candidate
        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        self.assertEqual(first.stable_id, second.stable_id)

        *opening, first_signal = typed_inputs()[0]
        later_signal = replace(
            first_signal,
            event_id="bar_later_breakout",
            start_at=first_signal.end_at,
            end_at=first_signal.end_at + timedelta(minutes=1),
            available_at=first_signal.available_at + timedelta(minutes=1),
            high=Decimal("102.10"),
            close=Decimal("102"),
            sequence=2,
        )
        later_bar_quote = replace(
            later_quote,
            event_id="quote_after_later_bar",
            event_at=later_signal.end_at + timedelta(milliseconds=900),
            available_at=later_signal.end_at + timedelta(seconds=1),
            sequence=2,
        )
        after_later_bar = self.strategy.evaluate(
            context=context(),
            symbol="SPY",
            bars=(*opening, first_signal, later_signal),
            quote=later_bar_quote,
            decision_event_id=later_bar_quote.event_id,
            decision_event_available_at=later_bar_quote.available_at,
            as_of_utc=later_bar_quote.available_at,
        ).candidate
        self.assertIsNotNone(after_later_bar)
        assert first is not None and after_later_bar is not None
        self.assertEqual(first.stable_id, after_later_bar.stable_id)
        self.assertIn("bar_signal", after_later_bar.source_event_ids)
        self.assertNotIn("bar_later_breakout", after_later_bar.source_event_ids)

    def test_later_breakout_cannot_replace_expired_first_anchor(self) -> None:
        bars, quote, _, _ = typed_inputs()
        first_signal = bars[-1]
        later_signal = replace(
            first_signal,
            event_id="bar_later_breakout_after_anchor",
            start_at=first_signal.end_at,
            end_at=first_signal.end_at + timedelta(minutes=1),
            available_at=first_signal.available_at + timedelta(minutes=1),
            high=Decimal("103"),
            close=Decimal("102.5"),
            sequence=31,
        )
        first_expiry = first_signal.end_at + timedelta(minutes=5)
        expiry_quote = replace(
            quote,
            event_id="quote_after_later_breakout_at_first_expiry",
            event_at=first_expiry,
            available_at=first_expiry,
            sequence=5,
        )
        result = evaluate(
            self.strategy,
            bars=(*bars, later_signal),
            quote=expiry_quote,
        )
        self.assertEqual(("signal_expired",), result.reason_codes)
        self.assertEqual(first_signal.event_id, result.signal_event_id)
        self.assertNotEqual(later_signal.event_id, result.signal_event_id)

    def test_failed_spread_does_not_replace_or_restart_anchor(self) -> None:
        bars, quote, _, _ = typed_inputs()
        wide = replace(
            quote,
            event_id="quote_first_wide",
            bid=Decimal("100"),
            ask=Decimal("101"),
        )
        rejected = evaluate(self.strategy, quote=wide)
        self.assertEqual(("spread_too_wide",), rejected.reason_codes)
        self.assertEqual("bar_signal", rejected.signal_event_id)

        later = replace(
            quote,
            event_id="quote_later_usable",
            event_at=quote.event_at + timedelta(seconds=1),
            available_at=quote.available_at + timedelta(seconds=1),
            sequence=1,
        )
        accepted = evaluate(
            self.strategy,
            bars=bars,
            quote=later,
        )
        self.assertIsNotNone(accepted.candidate)
        self.assertEqual(rejected.signal_event_id, accepted.signal_event_id)
        self.assertEqual(rejected.signal_created_at_utc, accepted.signal_created_at_utc)
        self.assertEqual(rejected.signal_expires_at_utc, accepted.signal_expires_at_utc)

    def test_first_price_breakout_that_fails_bar_gates_is_not_the_anchor(self) -> None:
        bars, quote, _, _ = typed_inputs()
        failed_price_breakout = replace(bars[-1], volume=Decimal("100"))
        later_qualifying = replace(
            failed_price_breakout,
            event_id="bar_first_fully_qualifying",
            start_at=failed_price_breakout.end_at,
            end_at=failed_price_breakout.end_at + timedelta(minutes=1),
            available_at=failed_price_breakout.available_at + timedelta(minutes=1),
            high=Decimal("102.10"),
            close=Decimal("102"),
            volume=Decimal("3000"),
            sequence=31,
        )
        later_quote = replace(
            quote,
            event_id="quote_for_first_fully_qualifying",
            event_at=later_qualifying.end_at + timedelta(milliseconds=900),
            available_at=later_qualifying.end_at + timedelta(seconds=1),
        )
        result = evaluate(
            self.strategy,
            bars=(*bars[:-1], failed_price_breakout, later_qualifying),
            quote=later_quote,
        )
        self.assertIsNotNone(result.candidate)
        self.assertEqual(later_qualifying.event_id, result.signal_event_id)

    def test_no_breakout_and_baselines(self) -> None:
        bars, quote, _, _ = typed_inputs()
        flat = replace(bars[-1], close=Decimal("99.9"), high=Decimal("100.1"))
        self.assertEqual(
            evaluate(self.strategy, bars=(*bars[:-1], flat)).reason_codes,
            ("no_breakout",),
        )
        no_trade = NoTradeStrategy().evaluate(as_of_utc=quote.available_at)
        self.assertIsNone(no_trade.candidate)
        price_only = PriceOnlyOpeningRangeStrategy(config(), official_calendar())
        result = price_only.evaluate(
            context=context(), symbol="SPY", bars=bars, quote=quote,
            decision_event_id=quote.event_id,
            decision_event_available_at=quote.available_at,
            as_of_utc=quote.available_at,
        )
        self.assertIsNotNone(result.candidate)
        assert result.candidate is not None
        self.assertEqual(
            "PRICE_ONLY_ORB_30M_EXPIRY_5M_BASELINE_V1",
            result.candidate.strategy_id,
        )


class SharedLiveReplayContractTests(unittest.TestCase):
    def test_live_and_replay_produce_identical_shared_candidate(self) -> None:
        strategy = OpeningRangeMomentumStrategy(config(), official_calendar())
        live = evaluate(strategy).candidate
        events = replay_events()
        replay = ReplayEngine(
            strategy=strategy,
            expected_feed="iex",
            scenario=BASE,
            clock=ReplayClock(events[0].available_at),
            risk_snapshot=ReplayRiskSnapshot(
                arm_ttl=timedelta(minutes=30),
                run_ttl=timedelta(minutes=60),
            ),
        ).run(events, context=context(), seed=17)
        self.assertEqual(replay.candidates, (live,))
        self.assertEqual(len(replay.risk_decisions), 1)
        self.assertTrue(replay.risk_decisions[0].approved)
        self.assertEqual(len(replay.intents), 1)
        self.assertEqual(len(replay.executions), 1)
        self.assertEqual(
            replay.intents[0].candidate_id,
            replay.executions[0].candidate_id,
        )

    def test_no_trade_baseline_yields_zero_order_sequence(self) -> None:
        events = replay_events()
        result = ReplayEngine(
            strategy=NoTradeStrategy(),  # type: ignore[arg-type]
            expected_feed="iex",
            scenario=BASE,
            clock=ReplayClock(events[0].available_at),
        ).run(events, context=context(), seed=17)
        self.assertEqual(result.candidates, ())
        self.assertEqual(result.intents, ())
        self.assertEqual(result.executions, ())

    def test_repeated_later_quotes_do_not_duplicate_one_signal(self) -> None:
        events = replay_events()
        _, quote, _, _ = typed_inputs()
        later_at = quote.available_at + timedelta(milliseconds=500)
        later_quote = event(
            "quote_later", "quote", later_at,
            {
                "event_at": later_at - timedelta(milliseconds=100),
                "bid": Decimal("100.96"), "ask": Decimal("101.06"),
                "bid_size": Decimal("100"), "ask_size": Decimal("100"),
            }, sequence=1,
        )
        quote_index = next(
            index for index, item in enumerate(events) if item.event_id == quote.event_id
        )
        journal = events[: quote_index + 1] + (later_quote,) + events[quote_index + 1 :]
        result = ReplayEngine(
            strategy=OpeningRangeMomentumStrategy(config(), official_calendar()),
            expected_feed="iex", scenario=BASE,
            clock=ReplayClock(journal[0].available_at),
            risk_snapshot=ReplayRiskSnapshot(
                arm_ttl=timedelta(minutes=30),
                run_ttl=timedelta(minutes=60),
            ),
        ).run(journal, context=context(), seed=17)
        self.assertEqual(len(result.candidates), 1)
        self.assertEqual(len(result.risk_decisions), 1)
        self.assertEqual(len(result.intents), 1)
        self.assertEqual(len(result.executions), 1)
        self.assertEqual(
            result.intents[0].candidate_id,
            result.candidates[0].stable_id,
        )


if __name__ == "__main__":
    unittest.main()
