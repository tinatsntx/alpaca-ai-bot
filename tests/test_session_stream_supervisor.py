from __future__ import annotations

import asyncio
import threading
import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from alpaca_bot.data import Feed, MarketBar, MarketQuote
from alpaca_bot.market_calendar import session_from_eastern
from alpaca_bot.session_market_stream import (
    SessionMarketBufferEvidence,
    SessionMarketLineage,
)
from alpaca_bot.session_stream_supervisor import (
    ReconnectBackoffPolicy,
    SessionStreamStatus,
    SessionStreamSupervisor,
    SessionStreamSupervisorError,
)


UTC = timezone.utc
SESSION_DATE = date(2026, 7, 21)
SESSION = session_from_eastern(
    SESSION_DATE,
    calendar_version="test-calendar-v1",
    source="unit_test",
)
OPEN = SESSION.open_utc
LINEAGE = SessionMarketLineage(
    session_date=SESSION_DATE,
    session_checksum=SESSION.checksum,
    specification_sha256="a" * 64,
    manifest_byte_sha256="d" * 64,
    risk_policy_sha256="b" * 64,
    strategy_id="opening_range_v1",
    model_id="deterministic_rules_v1",
)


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


def make_bar() -> MarketBar:
    return MarketBar(
        event_id="supervisor-bar-SPY",
        symbol="SPY",
        start_at=OPEN,
        end_at=OPEN + timedelta(minutes=1),
        available_at=OPEN + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("101"),
        low=Decimal("99"),
        close=Decimal("100.5"),
        volume=Decimal("1000"),
        feed=Feed.IEX,
        sequence=1,
    )


def make_quote() -> MarketQuote:
    observed = OPEN + timedelta(minutes=1)
    return MarketQuote(
        event_id="supervisor-quote-SPY",
        symbol="SPY",
        event_at=observed,
        available_at=observed,
        bid=Decimal("100"),
        ask=Decimal("100.1"),
        bid_size=Decimal("10"),
        ask_size=Decimal("12"),
        feed=Feed.IEX,
        sequence=1,
    )


class FakeSessionSource:
    symbols = ("SPY",)

    def __init__(self, clock: MutableClock) -> None:
        self.clock = clock
        self._lock = threading.Lock()
        self.bootstrap_calls = 0
        self.repair_calls = 0
        self.post_start_calls = 0
        self.connect_calls = 0
        self.disconnect_reasons: list[str] = []
        self.bars: list[MarketBar] = []
        self.quotes: list[MarketQuote] = []
        self.fail_bootstrap = False
        self.fail_repair = False
        self.fail_bar = False
        self.fail_quote = False

    def bootstrap(self, **_kwargs: Any) -> object:
        with self._lock:
            self.bootstrap_calls += 1
        if self.fail_bootstrap:
            raise RuntimeError("sanitized bootstrap failure")
        return object()

    def backfill_after_reconnect(self, **_kwargs: Any) -> object:
        with self._lock:
            self.repair_calls += 1
        if self.fail_repair:
            raise RuntimeError("sanitized repair failure")
        return object()

    def post_start_catch_up(self, **_kwargs: Any) -> object:
        with self._lock:
            self.post_start_calls += 1
        return object()

    def ingest_stream_bar(self, bar: MarketBar) -> object:
        if self.fail_bar:
            raise ValueError("bar conflict")
        with self._lock:
            self.bars.append(bar)
        return object()

    def ingest_stream_quote(self, quote: MarketQuote) -> object:
        if self.fail_quote:
            raise ValueError("quote conflict")
        with self._lock:
            self.quotes.append(quote)
        return object()

    def note_stream_connection_attempt(self) -> str:
        with self._lock:
            self.connect_calls += 1
        return f"connected-{self.connect_calls}"

    def note_stream_disconnected(self, reason: str = "stream_disconnected") -> str:
        with self._lock:
            self.disconnect_reasons.append(reason)
        return f"disconnected-{len(self.disconnect_reasons)}"

    def evidence(self) -> SessionMarketBufferEvidence:
        with self._lock:
            bar_count = len(self.bars)
            quote_count = len(self.quotes)
            connects = self.connect_calls
            disconnects = len(self.disconnect_reasons)
        return SessionMarketBufferEvidence(
            observed_at_utc=self.clock(),
            feed=Feed.IEX.value,
            symbols=self.symbols,
            lineage=LINEAGE,
            retained_bar_count=bar_count,
            retained_quote_count=quote_count,
            duplicate_bar_count=0,
            duplicate_quote_count=0,
            evicted_bar_count=0,
            evicted_quote_count=0,
            connection_count=connects,
            disconnect_count=disconnects,
            reconnect_count=max(0, connects - 1),
            connection_evidence_level="SDK_ATTEMPT_ONLY",
            open_gaps=(),
            resolved_gap_count=0,
            completed_batch_count=(
                self.bootstrap_calls + self.post_start_calls + self.repair_calls
            ),
            failed_batch_count=0,
            snapshot_sha256="c" * 64,
        )


class AdapterTracker:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.created = 0
        self.active = 0
        self.maximum_active = 0
        self.created_events = [threading.Event() for _ in range(6)]

    def note_created(self) -> int:
        with self._lock:
            index = self.created
            self.created += 1
            if index < len(self.created_events):
                self.created_events[index].set()
            return index

    def enter(self) -> None:
        with self._lock:
            self.active += 1
            self.maximum_active = max(self.maximum_active, self.active)

    def leave(self) -> None:
        with self._lock:
            self.active -= 1


class FakeBlockingAdapter:
    def __init__(
        self,
        behavior: str,
        tracker: AdapterTracker,
        on_bar,
        on_quote,
    ) -> None:
        self.behavior = behavior
        self.tracker = tracker
        self.on_bar = on_bar
        self.on_quote = on_quote
        self.stop_event = threading.Event()
        self.running = threading.Event()
        self.stop_calls = 0

    def run(self) -> None:
        self.tracker.enter()
        try:
            if self.behavior == "disconnect":
                raise ConnectionError("provider disconnected")
            if self.behavior == "bar_callback":
                asyncio.run(self.on_bar(make_bar()))
                return
            if self.behavior == "emit_then_block":
                asyncio.run(self.on_bar(make_bar()))
                asyncio.run(self.on_quote(make_quote()))
            self.running.set()
            if not self.stop_event.wait(3):
                raise TimeoutError("test adapter was not stopped")
        finally:
            self.tracker.leave()

    async def stop(self) -> None:
        self.stop_calls += 1
        self.stop_event.set()


class FakeStreamFactory:
    def __init__(self, behaviors: list[str]) -> None:
        self.behaviors = behaviors
        self.tracker = AdapterTracker()
        self.adapters: list[FakeBlockingAdapter] = []

    def __call__(self, on_bar, on_quote) -> FakeBlockingAdapter:
        index = self.tracker.note_created()
        behavior = (
            self.behaviors[index]
            if index < len(self.behaviors)
            else self.behaviors[-1]
        )
        adapter = FakeBlockingAdapter(
            behavior, self.tracker, on_bar, on_quote
        )
        self.adapters.append(adapter)
        return adapter


class DeterministicBackoff:
    def __init__(self, clock: MutableClock) -> None:
        self.clock = clock
        self.delays: list[timedelta] = []

    def __call__(self, stop_event: threading.Event, delay: timedelta) -> bool:
        self.delays.append(delay)
        self.clock.advance(delay)
        return stop_event.is_set()


def supervisor(
    source: FakeSessionSource,
    factory: FakeStreamFactory,
    clock: MutableClock,
    *,
    max_reconnects: int = 2,
    backoff: DeterministicBackoff | None = None,
) -> SessionStreamSupervisor:
    return SessionStreamSupervisor(
        source=source,
        stream_factory=factory,
        session=SESSION,
        run_id="supervisor_test_run",
        clock=clock,
        backoff_policy=ReconnectBackoffPolicy(
            max_reconnects=max_reconnects,
            initial_delay=timedelta(seconds=1),
            maximum_delay=timedelta(seconds=10),
            multiplier=Decimal("2"),
        ),
        backoff_waiter=backoff or DeterministicBackoff(clock),
        stop_timeout=timedelta(seconds=2),
    )


class SessionStreamSupervisorTests(unittest.TestCase):
    def test_bootstraps_once_delivers_callbacks_and_stops_cleanly(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = FakeStreamFactory(["emit_then_block"])
        managed = supervisor(source, factory, clock)

        managed.start()
        self.assertTrue(factory.tracker.created_events[0].wait(1))
        self.assertTrue(factory.adapters[0].running.wait(1))
        self.assertTrue(managed.wait_until_ready(1))
        health = managed.health()
        self.assertIs(SessionStreamStatus.RUNNING, health.status)
        self.assertTrue(health.ready)
        self.assertEqual(1, health.bars_received)
        self.assertEqual(1, health.quotes_received)
        self.assertEqual(64, len(health.checksum))
        with self.assertRaises(SessionStreamSupervisorError):
            managed.start()

        stopped = managed.stop()
        self.assertIs(SessionStreamStatus.STOPPED, stopped.status)
        self.assertFalse(stopped.thread_alive)
        self.assertEqual(1, source.bootstrap_calls)
        self.assertEqual(1, source.post_start_calls)
        self.assertEqual(1, source.connect_calls)
        self.assertEqual(["supervisor_stop"], source.disconnect_reasons)
        self.assertEqual(1, factory.tracker.maximum_active)

    def test_bar_only_readiness_requires_every_symbol_and_expires_when_stale(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        source.symbols = ("SPY", "QQQ")
        factory = FakeStreamFactory(["emit_then_block"])
        managed = SessionStreamSupervisor(
            source=source,
            stream_factory=factory,
            session=SESSION,
            run_id="multi_symbol_bar_test",
            clock=clock,
            backoff_waiter=DeterministicBackoff(clock),
            stop_timeout=timedelta(seconds=2),
            required_event_kinds=("bar",),
            bar_freshness_max_age=timedelta(seconds=90),
        )

        managed.start()
        self.assertTrue(factory.tracker.created_events[0].wait(1))
        self.assertTrue(factory.adapters[0].running.wait(1))
        self.assertFalse(managed.health().ready)

        asyncio.run(
            managed.on_stream_bar(
                replace(make_bar(), event_id="supervisor-bar-QQQ", symbol="QQQ")
            )
        )
        self.assertTrue(managed.health().ready)

        clock.advance(timedelta(seconds=91))
        stale = managed.health()
        self.assertFalse(stale.ready)
        self.assertTrue(all(not item.bar_fresh for item in stale.symbol_freshness))
        managed.stop()

    def test_disconnect_reconnect_uses_deterministic_backoff_and_repairs(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = FakeStreamFactory(["disconnect", "emit_then_block"])
        backoff = DeterministicBackoff(clock)
        managed = supervisor(source, factory, clock, backoff=backoff)

        managed.start()
        self.assertTrue(factory.tracker.created_events[1].wait(1))
        self.assertTrue(factory.adapters[1].running.wait(1))
        health = managed.health()
        self.assertIs(SessionStreamStatus.RUNNING, health.status)
        self.assertTrue(health.ready)
        self.assertEqual(2, health.stream_attempts)
        self.assertEqual(1, health.reconnect_attempts)
        self.assertEqual(1, health.repair_attempts)
        self.assertEqual(1, health.successful_repairs)
        self.assertEqual([timedelta(seconds=1)], backoff.delays)
        self.assertEqual(1, source.bootstrap_calls)
        self.assertEqual(1, source.repair_calls)
        self.assertEqual(1, factory.tracker.maximum_active)
        managed.stop()

    def test_retry_exhaustion_is_finite_and_never_multiplies_threads(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = FakeStreamFactory(["disconnect"])
        backoff = DeterministicBackoff(clock)
        managed = supervisor(source, factory, clock, backoff=backoff)

        managed.start()
        self.assertTrue(managed.wait_until_terminal(1))
        health = managed.stop()
        self.assertIs(SessionStreamStatus.FAILED, health.status)
        self.assertEqual(3, health.stream_attempts)
        self.assertEqual(2, health.reconnect_attempts)
        self.assertEqual(2, health.repair_attempts)
        self.assertEqual(3, health.disconnect_count)
        self.assertEqual(
            [timedelta(seconds=1), timedelta(seconds=2)], backoff.delays
        )
        self.assertEqual(3, factory.tracker.created)
        self.assertEqual(1, factory.tracker.maximum_active)

    def test_callback_failure_is_terminal_and_does_not_reconnect(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        source.fail_bar = True
        factory = FakeStreamFactory(["bar_callback", "block"])
        managed = supervisor(source, factory, clock, max_reconnects=3)

        managed.start()
        self.assertTrue(managed.wait_until_terminal(1))
        health = managed.stop()
        self.assertIs(SessionStreamStatus.FAILED, health.status)
        self.assertEqual(1, health.callback_failures)
        self.assertEqual(1, health.stream_attempts)
        self.assertEqual(0, health.reconnect_attempts)
        self.assertEqual("BAR_CALLBACK_VALUEERROR", health.last_error_code)
        self.assertEqual(1, factory.tracker.created)
        self.assertEqual(1, factory.adapters[0].stop_calls)

    def test_bootstrap_failure_never_constructs_stream_adapter(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        source.fail_bootstrap = True
        factory = FakeStreamFactory(["block"])
        managed = supervisor(source, factory, clock)

        managed.start()
        self.assertTrue(managed.wait_until_terminal(1))
        health = managed.stop()
        self.assertIs(SessionStreamStatus.FAILED, health.status)
        self.assertTrue(health.bootstrap_attempted)
        self.assertFalse(health.bootstrap_succeeded)
        self.assertEqual("BOOTSTRAP_RUNTIMEERROR", health.last_error_code)
        self.assertEqual(0, factory.tracker.created)

    def test_reconnect_repair_failure_blocks_second_stream_run(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        source.fail_repair = True
        factory = FakeStreamFactory(["disconnect", "block"])
        managed = supervisor(source, factory, clock, max_reconnects=1)

        managed.start()
        self.assertTrue(managed.wait_until_terminal(1))
        health = managed.stop()
        self.assertIs(SessionStreamStatus.FAILED, health.status)
        self.assertEqual(2, health.stream_attempts)
        self.assertEqual(1, health.repair_attempts)
        self.assertEqual(0, health.successful_repairs)
        self.assertEqual("RECONNECT_REPAIR_RUNTIMEERROR", health.last_error_code)
        self.assertFalse(factory.adapters[1].running.is_set())

    def test_stop_before_start_is_terminal_and_does_not_spawn_thread(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = FakeStreamFactory(["block"])
        managed = supervisor(source, factory, clock)

        health = managed.stop()
        self.assertIs(SessionStreamStatus.STOPPED, health.status)
        self.assertFalse(health.thread_alive)
        self.assertEqual(0, factory.tracker.created)


if __name__ == "__main__":
    unittest.main()
