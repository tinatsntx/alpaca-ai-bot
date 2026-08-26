from __future__ import annotations

import asyncio
from dataclasses import replace
import json
import threading
import unittest
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, cast
from unittest.mock import patch

from alpaca_bot.data import (
    EventEnvelope,
    Feed,
    MarketBar,
    MarketQuote,
    canonical_sha256,
)
from alpaca_bot.market_calendar import (
    MarketSession,
    OfficialSessionCalendar,
    session_from_eastern,
)
from alpaca_bot.market_data_adapter import EventBatch
from alpaca_bot.live_bar_gap_normalization import (
    LiveBarGapError,
    bar_is_imputed,
)
from alpaca_bot.percent_equity_risk import (
    RiskBudgetSnapshot,
    paper_canary_policy,
    paper_standard_policy,
)
from alpaca_bot.production_session_market_data import (
    FROZEN_STREAM_UNIVERSE,
    HYBRID_MODE,
    REST_AUTHORITY,
    STREAM_ASSISTED_AUTHORITY,
    ProductionSessionMarketDataCoordinator,
    ProductionSessionMarketDataError,
    load_verified_hybrid_health,
)
from alpaca_bot.session_market_stream import (
    BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION,
    BarEvidenceSource,
    PersistentIexEventBuffer,
)
from alpaca_bot.session_stream_supervisor import SessionStreamSupervisorError


UTC = timezone.utc
SESSION_DATE = date(2026, 7, 21)
SESSION = session_from_eastern(
    SESSION_DATE,
    calendar_version="test-calendar-v1",
    source="unit_test",
)
OPEN = SESSION.open_utc
SPECIFICATION_SHA256 = "a" * 64
MANIFEST_BYTE_SHA256 = "b" * 64
STRATEGY_ID = "ORB_30M_EXPIRY_5M_V1"
MODEL_ID = "CONTEXT_GATED_ORB_FROZEN_V1"


def bar_evidence_state_lineage(
    sources: tuple[dict[str, str], ...],
) -> str:
    lineage = canonical_sha256(
        {
            "schema_version": BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION,
            "source_count": 0,
        }
    )
    for source in sources:
        lineage = canonical_sha256(
            {
                "schema_version": BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION,
                "previous_lineage_sha256": lineage,
                "source_identity_sha256": canonical_sha256(source),
            }
        )
    return lineage


class MutableClock:
    def __init__(self, value: datetime) -> None:
        self._lock = threading.Lock()
        self.value = value

    def __call__(self) -> datetime:
        with self._lock:
            return self.value

    def advance(self, duration: timedelta) -> None:
        with self._lock:
            self.value += duration


def make_bar(index: int, symbol: str) -> MarketBar:
    start = OPEN + timedelta(minutes=index)
    return MarketBar(
        event_id=f"bar-{symbol}-{index}",
        symbol=symbol,
        start_at=start,
        end_at=start + timedelta(minutes=1),
        available_at=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("101"),
        low=Decimal("99"),
        close=Decimal("100.5"),
        volume=Decimal("1000"),
        feed=Feed.IEX,
        sequence=index,
    )


def make_quote(clock: MutableClock, symbol: str = "SPY") -> MarketQuote:
    observed = clock() - timedelta(seconds=1)
    return MarketQuote(
        event_id=f"quote-{symbol}-{observed.isoformat()}",
        symbol=symbol,
        event_at=observed,
        available_at=observed,
        bid=Decimal("100"),
        ask=Decimal("100.1"),
        bid_size=Decimal("10"),
        ask_size=Decimal("12"),
        feed=Feed.IEX,
    )


def make_snapshot(clock: MutableClock, policy) -> RiskBudgetSnapshot:
    return RiskBudgetSnapshot(
        account_identity_fingerprint="a" * 12,
        session_date=SESSION_DATE,
        observed_at_utc=clock(),
        start_of_day_equity=Decimal("100000"),
        current_equity=Decimal("100000"),
        buying_power=Decimal("200000"),
        cash=Decimal("100000"),
        owned_gross_exposure=Decimal("0"),
        total_account_gross_exposure=Decimal("0"),
        symbol_gross_exposure=Decimal("0"),
        cluster_gross_exposure=Decimal("0"),
        owned_open_risk=Decimal("0"),
        total_account_open_risk=Decimal("0"),
        symbol_open_risk=Decimal("0"),
        cluster_open_risk=Decimal("0"),
        pending_entry_notional=Decimal("0"),
        pending_symbol_notional=Decimal("0"),
        pending_cluster_notional=Decimal("0"),
        pending_order_risk=Decimal("0"),
        pending_symbol_risk=Decimal("0"),
        pending_cluster_risk=Decimal("0"),
        realized_session_pnl=Decimal("0"),
        unrealized_session_pnl=Decimal("0"),
        execution_cost_reserve=Decimal("0"),
        high_water_equity=Decimal("100000"),
        policy=policy,
        paper_risk_capital_ceiling=Decimal("1000"),
        current_positions=0,
        completed_round_trips=0,
        account_reconciled=True,
        broker_state_consistent=True,
        trading_blocked=False,
        account_blocked=False,
    )


class FakeRestSessionSource:
    def __init__(self, clock: MutableClock) -> None:
        self.clock = clock
        self.calendar_calls = 0
        self.bar_calls = 0
        self.quote_calls = 0
        self.bars_value: tuple[MarketBar, ...] | None = None
        self.bar_fetch_latency = timedelta(0)
        self.stamp_availability_at_fetch = False
        self.calendar_value = OfficialSessionCalendar(
            (SESSION,),
            covered_dates=(SESSION_DATE,),
            calendar_name="XNYS",
            calendar_version="test-calendar-v1",
            source="unit_test",
        )

    def calendar(self, *_args: Any, **_kwargs: Any) -> OfficialSessionCalendar:
        self.calendar_calls += 1
        return self.calendar_value

    def closed_bars(self, symbol: str, **_kwargs: Any) -> tuple[MarketBar, ...]:
        self.bar_calls += 1
        if self.bar_fetch_latency:
            self.clock.advance(self.bar_fetch_latency)
        if self.bars_value is not None:
            bars = self.bars_value
        else:
            bars = (make_bar(0, symbol), make_bar(1, symbol))
        if self.stamp_availability_at_fetch:
            bars = tuple(replace(bar, available_at=self.clock()) for bar in bars)
        return bars

    def latest_quote(self, symbol: str, **_kwargs: Any) -> MarketQuote:
        self.quote_calls += 1
        return make_quote(self.clock, symbol)


class FakeRiskSource:
    def __init__(self, clock: MutableClock) -> None:
        self.clock = clock
        self.startup_calls = 0
        self.startup_sessions: list[MarketSession] = []
        self.decision_calls = 0
        self.management_calls = 0
        self.flat_calls = 0
        self.returned_policy = paper_canary_policy()
        self.fail_startup = False

    def capture_and_persist_startup(self, session, _policy) -> RiskBudgetSnapshot:
        self.startup_calls += 1
        self.startup_sessions.append(session)
        if self.fail_startup:
            raise RuntimeError("sanitized startup failure")
        return make_snapshot(self.clock, self.returned_policy)

    def capture_decision_snapshot(
        self, startup_anchor: RiskBudgetSnapshot, *_args: Any
    ) -> RiskBudgetSnapshot:
        self.decision_calls += 1
        return startup_anchor

    def capture_management_snapshot(
        self, startup_anchor: RiskBudgetSnapshot, *_args: Any
    ) -> RiskBudgetSnapshot:
        self.management_calls += 1
        return startup_anchor

    def capture_flat_drawdown_recovery_observation(self) -> dict[str, object]:
        self.flat_calls += 1
        return {"status": "flat"}


class FakeMarketDataRest:
    def __init__(self) -> None:
        self.bar_calls = 0
        self.quote_batch_calls = 0
        self.bars_value: tuple[MarketBar, ...] | None = None

    def historical_bar_batch(
        self,
        symbol: str,
        *,
        start_at_utc: datetime,
        end_at_utc: datetime,
        **_kwargs: Any,
    ) -> EventBatch:
        self.bar_calls += 1
        candidates = (
            tuple(make_bar(index, symbol) for index in range(2))
            if self.bars_value is None
            else self.bars_value
        )
        values = tuple(
            bar
            for bar in candidates
            if bar.symbol == symbol
            and start_at_utc <= bar.start_at
            and bar.end_at <= end_at_utc
        )
        return EventBatch(
            events=cast(tuple[EventEnvelope, ...], values),
            pages_read=1,
            complete=True,
            next_page_token=None,
            endpoint="fake-bars",
        )

    def historical_quote_batch(self, *_args: Any, **_kwargs: Any) -> EventBatch:
        self.quote_batch_calls += 1
        return EventBatch(
            events=(),
            pages_read=1,
            complete=True,
            next_page_token=None,
            endpoint="fake-quotes",
        )

    def latest_quote(self, *_args: Any, **_kwargs: Any) -> MarketQuote:
        raise AssertionError("stream source quote fallback is forbidden in production")


class ControlledBarAdapter:
    def __init__(self, on_bar) -> None:
        self.on_bar = on_bar
        self.running = threading.Event()
        self.stop_event = threading.Event()
        self.run_finished = threading.Event()
        self.stop_calls = 0

    def run(self) -> None:
        self.running.set()
        try:
            self.stop_event.wait(5)
        finally:
            self.run_finished.set()

    def stop(self) -> None:
        self.stop_calls += 1
        self.stop_event.set()

    def join(self, timeout_seconds: float) -> None:
        self.run_finished.wait(timeout_seconds)

    def is_alive(self) -> bool:
        return not self.run_finished.is_set()

    def emit_all(self, index: int = 1) -> None:
        for symbol in FROZEN_STREAM_UNIVERSE:
            asyncio.run(self.on_bar(make_bar(index, symbol)))


class FakeBarStreamFactory:
    def __init__(self) -> None:
        self.adapters: list[ControlledBarAdapter] = []
        self.created = threading.Event()

    def __call__(self, on_bar) -> ControlledBarAdapter:
        adapter = ControlledBarAdapter(on_bar)
        self.adapters.append(adapter)
        self.created.set()
        return adapter


class BlockingCleanupBarAdapter:
    def __init__(self) -> None:
        self.running = threading.Event()
        self.stop_entered = threading.Event()
        self.allow_stop = threading.Event()
        self.run_finished = threading.Event()
        self.stop_calls = 0

    def run(self) -> None:
        self.running.set()
        try:
            raise TimeoutError("socket receive timed out")
        finally:
            self.run_finished.set()

    def stop(self) -> None:
        self.stop_calls += 1
        self.stop_entered.set()
        self.allow_stop.wait(3)

    def join(self, timeout_seconds: float) -> None:
        self.run_finished.wait(timeout_seconds)

    def is_alive(self) -> bool:
        return not self.run_finished.is_set()


class BlockingCleanupBarStreamFactory:
    def __init__(self) -> None:
        self.adapters: list[BlockingCleanupBarAdapter] = []
        self.created = threading.Event()

    def __call__(self, _on_bar) -> BlockingCleanupBarAdapter:
        adapter = BlockingCleanupBarAdapter()
        self.adapters.append(adapter)
        self.created.set()
        return adapter


def make_coordinator(
    root: Path,
    clock: MutableClock,
    *,
    symbols=FROZEN_STREAM_UNIVERSE,
) -> tuple[
    ProductionSessionMarketDataCoordinator,
    FakeRestSessionSource,
    FakeRiskSource,
    FakeMarketDataRest,
    FakeBarStreamFactory,
]:
    rest = FakeRestSessionSource(clock)
    risk = FakeRiskSource(clock)
    market = FakeMarketDataRest()
    streams = FakeBarStreamFactory()
    coordinator = ProductionSessionMarketDataCoordinator(
        rest_source=rest,
        risk_source=risk,
        market_data_rest=market,
        bar_stream_factory=streams,
        state_root=root,
        specification_sha256=SPECIFICATION_SHA256,
        manifest_byte_sha256=MANIFEST_BYTE_SHA256,
        strategy_id=STRATEGY_ID,
        model_id=MODEL_ID,
        symbols=symbols,
        clock=clock,
        stop_timeout=timedelta(seconds=1),
    )
    return coordinator, rest, risk, market, streams


class ProductionSessionMarketDataCoordinatorTests(unittest.TestCase):
    def test_bar_evidence_head_methods_require_and_forward_exact_run_buffer(
        self,
    ) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as temporary:
            coordinator, _rest, _risk, market, _streams = make_coordinator(
                Path(temporary), clock
            )
            with self.assertRaisesRegex(
                ProductionSessionMarketDataError,
                "exact active session buffer",
            ):
                coordinator.load_bar_evidence_head(
                    run_id="head-forward-run",
                    symbol="SPY",
                )

            market.bars_value = ()
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
            bars = coordinator.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=clock(),
                run_id="head-forward-run",
            )
            source = BarEvidenceSource(
                source_kind="OBSERVED",
                event_id=bars[0].event_id,
                record_sha256=bars[0].checksum,
            )
            state = (source.material(),)
            head = coordinator.compare_and_swap_bar_evidence_head(
                run_id="head-forward-run",
                symbol="SPY",
                expected_revision=0,
                expected_head_sha256=None,
                head_sha256="a" * 64,
                state_count=1,
                state_lineage_sha256=bar_evidence_state_lineage(state),
                state=state,
            )
            self.assertEqual(1, head.revision)
            self.assertEqual(
                head,
                coordinator.load_bar_evidence_head(
                    run_id="head-forward-run",
                    symbol="SPY",
                ),
            )
            self.assertEqual(
                (head,),
                coordinator.bar_evidence_heads(run_id="head-forward-run"),
            )
            with self.assertRaisesRegex(
                ProductionSessionMarketDataError,
                "exact active session buffer",
            ):
                coordinator.bar_evidence_heads(run_id="different-run")
            coordinator.close()

    def test_rest_fallback_reference_resolves_after_buffer_reopen(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            coordinator, _rest, _risk, market, _streams = make_coordinator(
                root, clock
            )
            market.bars_value = ()
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
            bars = coordinator.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=clock(),
                run_id="durable-reference-run",
            )
            reference = coordinator.exact_bar_batch_reference(
                symbol="SPY",
                session=SESSION,
                run_id="durable-reference-run",
                bars=bars,
            )
            generation = coordinator._generation
            assert generation is not None
            lineage = generation.binding.lineage
            relative = Path(str(reference["buffer_relative_path"]))
            coordinator.close()

            reopened = PersistentIexEventBuffer(
                root / relative,
                symbols=FROZEN_STREAM_UNIVERSE,
                lineage=lineage,
                max_quotes_per_symbol=1,
                clock=clock,
            )
            try:
                exact = reopened.exact_bar_reference("SPY", bars)
                material = {
                    key: value
                    for key, value in exact.items()
                    if key != "reference_sha256"
                }
                material["buffer_relative_path"] = relative.as_posix()
                self.assertEqual(
                    reference["reference_sha256"],
                    canonical_sha256(material),
                )
                self.assertEqual(reference["event_ids"], exact["event_ids"])
                self.assertEqual(
                    reference["record_sha256s"], exact["record_sha256s"]
                )
            finally:
                reopened.close()

    def test_rest_bars_use_causal_post_fetch_observation_time(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as temporary:
            coordinator, rest, _risk, market, _streams = make_coordinator(
                Path(temporary), clock
            )
            market.bars_value = ()
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
            requested_as_of = clock()
            rest.bar_fetch_latency = timedelta(milliseconds=250)
            rest.stamp_availability_at_fetch = True

            bars = coordinator.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=requested_as_of,
                run_id="post_fetch_causal_clock",
            )

            self.assertEqual(1, len(bars))
            self.assertTrue(all(bar.available_at > requested_as_of for bar in bars))
            self.assertTrue(all(bar.available_at <= clock() for bar in bars))
            self.assertEqual(1, rest.bar_calls)
            coordinator.close()

    def test_gap_bound_failure_is_latched_for_the_symbol_session(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=14))
        with TemporaryDirectory() as temporary:
            coordinator, rest, _risk, market, _streams = make_coordinator(
                Path(temporary), clock
            )
            market.bars_value = ()
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
            rest.bars_value = (make_bar(0, "SPY"), make_bar(12, "SPY"))

            with self.assertRaisesRegex(LiveBarGapError, "consecutive bound"):
                coordinator.closed_bars(
                    "SPY",
                    session=SESSION,
                    as_of_utc=clock(),
                    run_id="gap_exclusion_latch",
                )

            rest.bars_value = tuple(make_bar(index, "SPY") for index in range(13))
            with self.assertRaisesRegex(LiveBarGapError, "consecutive bound"):
                coordinator.closed_bars(
                    "SPY",
                    session=SESSION,
                    as_of_utc=clock(),
                    run_id="gap_exclusion_latch",
                )
            coordinator.close()

    def test_rest_gap_is_normalized_before_strategy_with_imputed_identity(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        with TemporaryDirectory() as temporary:
            coordinator, rest, _risk, market, _streams = make_coordinator(
                Path(temporary), clock
            )
            market.bars_value = ()
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
            rest.bars_value = (
                make_bar(0, "SPY"),
                make_bar(2, "SPY"),
                make_bar(3, "SPY"),
            )

            bars = coordinator.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=clock(),
                run_id="rest_gap_normalization",
            )

            self.assertEqual(4, len(bars))
            self.assertEqual(
                [False, True, False, False], [bar_is_imputed(bar) for bar in bars]
            )
            self.assertEqual(Feed.IEX, bars[1].feed)
            coordinator.close()

    def test_pre_anchor_bars_fail_closed_without_durable_session_buffer(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as temporary:
            coordinator, rest, _risk, _market, streams = make_coordinator(
                Path(temporary), clock
            )

            coordinator.calendar(
                SESSION_DATE,
                SESSION_DATE,
                deadline_at_utc=clock() + timedelta(seconds=5),
            )
            with self.assertRaisesRegex(
                ProductionSessionMarketDataError,
                "durable session buffer",
            ):
                coordinator.closed_bars(
                    "SPY",
                    session=SESSION,
                    as_of_utc=clock(),
                    run_id="pre_anchor_run",
                )
            quote = coordinator.latest_quote(
                "SPY", deadline_at_utc=clock() + timedelta(seconds=5)
            )

            self.assertEqual(1, rest.calendar_calls)
            self.assertEqual(0, rest.bar_calls)
            self.assertEqual(1, rest.quote_calls)
            self.assertEqual("SPY", quote.symbol)
            self.assertEqual([], streams.adapters)
            self.assertEqual(
                "DURABLE_SESSION_BUFFER_UNAVAILABLE",
                coordinator.health().degraded_reason,
            )
            coordinator.close()

    def test_startup_uses_returned_policy_and_defers_stream_until_real_run_id(
        self,
    ) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as temporary:
            coordinator, _rest, risk, _market, streams = make_coordinator(
                Path(temporary), clock
            )

            anchor = coordinator.capture_and_persist_startup(
                SESSION, paper_standard_policy()
            )

            self.assertEqual(
                paper_canary_policy().policy_sha256, anchor.policy.policy_sha256
            )
            self.assertEqual([], streams.adapters)
            health = coordinator.health()
            self.assertEqual(
                paper_canary_policy().policy_sha256, health.risk_policy_sha256
            )
            self.assertEqual(MANIFEST_BYTE_SHA256, health.manifest_byte_sha256)
            self.assertEqual(1, risk.startup_calls)
            self.assertEqual([SESSION], risk.startup_sessions)

            coordinator.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=clock(),
                run_id="actual_session_run",
            )
            self.assertTrue(streams.created.wait(1))
            self.assertEqual(1, len(streams.adapters))
            coordinator.close()

    def test_startup_canonicalizes_range_derived_calendar_version(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        range_session = MarketSession(
            session_date=SESSION.session_date,
            open_utc=SESSION.open_utc,
            close_utc=SESSION.close_utc,
            calendar_name=SESSION.calendar_name,
            calendar_version="range-derived-calendar-version",
            source=SESSION.source,
            is_early_close=SESSION.is_early_close,
        )
        with TemporaryDirectory() as temporary:
            coordinator, rest, risk, _market, _streams = make_coordinator(
                Path(temporary), clock
            )

            anchor = coordinator.capture_and_persist_startup(
                range_session, paper_canary_policy()
            )

            self.assertEqual(SESSION_DATE, anchor.session_date)
            self.assertEqual(1, rest.calendar_calls)
            self.assertEqual([SESSION], risk.startup_sessions)
            bars = coordinator.closed_bars(
                "SPY",
                session=range_session,
                as_of_utc=clock(),
                run_id="range-session-lineage",
            )
            self.assertEqual((make_bar(0, "SPY"),), bars)
            coordinator.close()

    def test_startup_rejects_single_session_schedule_disagreement(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        changed_session = MarketSession(
            session_date=SESSION.session_date,
            open_utc=SESSION.open_utc,
            close_utc=SESSION.close_utc - timedelta(minutes=30),
            calendar_name=SESSION.calendar_name,
            calendar_version=SESSION.calendar_version,
            source=SESSION.source,
            is_early_close=True,
        )
        with TemporaryDirectory() as temporary:
            coordinator, _rest, risk, _market, _streams = make_coordinator(
                Path(temporary), clock
            )

            with self.assertRaisesRegex(
                ProductionSessionMarketDataError,
                "session-scoped startup calendar disagrees",
            ):
                coordinator.capture_and_persist_startup(
                    changed_session, paper_canary_policy()
                )

            self.assertEqual(0, risk.startup_calls)
            coordinator.close()

    def test_minute_edge_stays_rest_then_transitions_to_fresh_stream_assist(
        self,
    ) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as temporary:
            coordinator, rest, _risk, market, streams = make_coordinator(
                Path(temporary), clock
            )
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())

            first = coordinator.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=clock(),
                run_id="minute_edge_run",
            )
            self.assertEqual((make_bar(0, "SPY"),), first)
            self.assertEqual(1, rest.bar_calls)
            self.assertEqual(REST_AUTHORITY, coordinator.health().decision_authority)

            self.assertTrue(streams.created.wait(1))
            self.assertTrue(streams.adapters[0].running.wait(1))
            clock.advance(timedelta(seconds=2))
            streams.adapters[0].emit_all()
            second = coordinator.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=clock(),
                run_id="minute_edge_run",
            )

            self.assertEqual((make_bar(0, "SPY"), make_bar(1, "SPY")), second)
            self.assertEqual(1, rest.bar_calls)
            self.assertEqual(0, market.quote_batch_calls)
            health = coordinator.health()
            self.assertTrue(health.stream_ready)
            self.assertEqual(STREAM_ASSISTED_AUTHORITY, health.decision_authority)
            self.assertTrue(all(item.bar_fresh for item in health.per_symbol_freshness))
            coordinator.close()

    def test_quotes_always_use_fresh_fixed_origin_rest_after_stream_ready(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=3))
        with TemporaryDirectory() as temporary:
            coordinator, rest, _risk, market, streams = make_coordinator(
                Path(temporary), clock
            )
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
            coordinator.closed_bars(
                "SPY", session=SESSION, as_of_utc=clock(), run_id="quote_run"
            )
            self.assertTrue(streams.created.wait(1))
            self.assertTrue(streams.adapters[0].running.wait(1))
            streams.adapters[0].emit_all()
            coordinator.closed_bars(
                "SPY", session=SESSION, as_of_utc=clock(), run_id="quote_run"
            )

            quote = coordinator.latest_quote(
                "SPY", deadline_at_utc=clock() + timedelta(seconds=5)
            )

            self.assertEqual("SPY", quote.symbol)
            self.assertEqual(1, rest.quote_calls)
            self.assertEqual(0, market.quote_batch_calls)
            coordinator.close()

    def test_bounded_provider_ahead_quote_uses_causal_availability_clock(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=3))
        with TemporaryDirectory() as temporary:
            coordinator, rest, _risk, _market, _streams = make_coordinator(
                Path(temporary), clock
            )
            provider_at = clock() + timedelta(seconds=2)
            provider_quote = MarketQuote(
                event_id="quote-SPY-bounded-provider-ahead",
                symbol="SPY",
                event_at=provider_at,
                available_at=provider_at,
                bid=Decimal("100"),
                ask=Decimal("100.1"),
                bid_size=Decimal("10"),
                ask_size=Decimal("12"),
                feed=Feed.IEX,
            )

            def bounded_provider_ahead_quote(
                symbol: str, **_kwargs: Any
            ) -> MarketQuote:
                rest.quote_calls += 1
                self.assertEqual("SPY", symbol)
                return provider_quote

            rest.latest_quote = bounded_provider_ahead_quote  # type: ignore[method-assign]

            observed = coordinator.latest_quote(
                "SPY", deadline_at_utc=clock() + timedelta(seconds=5)
            )

            self.assertEqual(provider_quote, observed)
            self.assertGreater(observed.available_at, clock())
            self.assertEqual(1, rest.quote_calls)
            self.assertIsNone(coordinator.health().last_error_code)
            coordinator.close()

    def test_integrity_hashed_latest_health_loader_rejects_tampering(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as temporary:
            coordinator, *_ = make_coordinator(Path(temporary), clock)
            evidence = load_verified_hybrid_health(coordinator.health_artifact_path)
            self.assertEqual(HYBRID_MODE, evidence.mode)
            self.assertEqual(evidence.checksum, coordinator.health().checksum)

            payload = json.loads(
                coordinator.health_artifact_path.read_text(encoding="utf-8")
            )
            payload["health"]["mode"] = "TAMPERED"
            coordinator.health_artifact_path.write_text(
                json.dumps(payload), encoding="utf-8"
            )
            with self.assertRaises(ProductionSessionMarketDataError):
                load_verified_hybrid_health(coordinator.health_artifact_path)
            coordinator.close()

    def test_health_write_failure_cannot_break_a_successful_rest_read(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as temporary:
            coordinator, *_ = make_coordinator(Path(temporary), clock)
            with patch.object(
                coordinator,
                "_write_health",
                side_effect=OSError("sanitized write failure"),
            ):
                quote = coordinator.latest_quote(
                    "SPY", deadline_at_utc=clock() + timedelta(seconds=5)
                )
            self.assertEqual("SPY", quote.symbol)
            self.assertEqual(
                "HEALTH_ARTIFACT_WRITE_OSERROR",
                coordinator.health().last_error_code,
            )
            coordinator.close()

    def test_universe_order_normalizes_to_sealed_binding_deterministically(
        self,
    ) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as first_root, TemporaryDirectory() as second_root:
            first, *_ = make_coordinator(
                Path(first_root), clock, symbols=tuple(reversed(FROZEN_STREAM_UNIVERSE))
            )
            second, *_ = make_coordinator(
                Path(second_root), clock, symbols=frozenset(FROZEN_STREAM_UNIVERSE)
            )
            first.capture_and_persist_startup(SESSION, paper_canary_policy())
            second.capture_and_persist_startup(SESSION, paper_canary_policy())

            self.assertEqual(("SPY", "QQQ", "IWM", "DIA"), FROZEN_STREAM_UNIVERSE)
            self.assertEqual(
                first.health().binding_sha256,
                second.health().binding_sha256,
            )
            self.assertEqual(
                FROZEN_STREAM_UNIVERSE,
                tuple(item.symbol for item in first.health().per_symbol_freshness),
            )
            first.close()
            second.close()

    def test_composite_close_stops_stream_before_buffer_close(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=3))
        with TemporaryDirectory() as temporary:
            coordinator, *_rest, streams = make_coordinator(Path(temporary), clock)
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
            coordinator.closed_bars(
                "SPY", session=SESSION, as_of_utc=clock(), run_id="close_run"
            )
            self.assertTrue(streams.created.wait(1))
            self.assertTrue(streams.adapters[0].running.wait(1))
            generation = coordinator._generation
            assert generation is not None

            coordinator.close()

            self.assertGreaterEqual(streams.adapters[0].stop_calls, 1)
            self.assertTrue(generation.buffer_closed)

    def test_unresolved_stream_cleanup_keeps_generation_buffer_open(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=3))
        with TemporaryDirectory() as temporary:
            rest = FakeRestSessionSource(clock)
            risk = FakeRiskSource(clock)
            market = FakeMarketDataRest()
            streams = BlockingCleanupBarStreamFactory()
            coordinator = ProductionSessionMarketDataCoordinator(
                rest_source=rest,
                risk_source=risk,
                market_data_rest=market,
                bar_stream_factory=streams,
                state_root=Path(temporary),
                specification_sha256=SPECIFICATION_SHA256,
                manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                strategy_id=STRATEGY_ID,
                model_id=MODEL_ID,
                symbols=FROZEN_STREAM_UNIVERSE,
                clock=clock,
                stop_timeout=timedelta(milliseconds=50),
            )
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
            coordinator.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=clock(),
                run_id="blocking_cleanup_run",
            )
            self.assertTrue(streams.created.wait(1))
            adapter = streams.adapters[0]
            self.assertTrue(adapter.stop_entered.wait(1))
            generation = coordinator._generation
            assert generation is not None
            self.assertTrue(generation.supervisor.wait_until_terminal(1))

            with self.assertRaises(SessionStreamSupervisorError):
                coordinator.close()

            self.assertIs(generation, coordinator._generation)
            self.assertFalse(generation.buffer_closed)
            self.assertEqual(1, len(streams.adapters))
            self.assertEqual(1, adapter.stop_calls)

            adapter.allow_stop.set()
            coordinator.close()
            self.assertTrue(generation.buffer_closed)

    def test_close_persists_health_without_querying_closed_buffer(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=3))
        with TemporaryDirectory() as temporary:
            coordinator, *_rest, streams = make_coordinator(Path(temporary), clock)
            coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
            coordinator.closed_bars(
                "SPY", session=SESSION, as_of_utc=clock(), run_id="close_health_run"
            )
            self.assertTrue(streams.created.wait(1))
            self.assertTrue(streams.adapters[0].running.wait(1))

            coordinator.close()
            coordinator.close()

            health = load_verified_hybrid_health(coordinator.health_artifact_path)
            self.assertEqual("COORDINATOR_CLOSED", health.degraded_reason)
            self.assertNotEqual("HEALTH_PROGRAMMINGERROR", health.last_error_code)
            self.assertEqual("NOT_STARTED", health.stream_status)


if __name__ == "__main__":
    unittest.main()
