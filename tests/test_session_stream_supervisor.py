from __future__ import annotations

import asyncio
import threading
import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch

from alpaca_bot.data import Feed, MarketBar, MarketQuote
from alpaca_bot.market_calendar import session_from_eastern
from alpaca_bot.session_market_stream import (
    SessionMarketBufferEvidence,
    SessionMarketLineage,
)
from alpaca_bot.session_stream_supervisor import (
    ReconnectBackoffPolicy,
    SessionStreamCallbackError,
    SessionStreamStatus,
    SessionStreamSupervisor,
    SessionStreamSupervisorError,
)
from alpaca_bot.storage import CoreStore, SQLiteLease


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
        self.prior_cleanup_complete_at_creation: list[bool] = []

    def note_created(self) -> int:
        with self._lock:
            index = self.created
            self.created += 1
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
        self.run_finished = threading.Event()
        self.joined = threading.Event()
        self.stop_entered = threading.Event()
        self.allow_stop = threading.Event()
        self.stop_calls = 0
        self.join_calls = 0

    def run(self) -> None:
        self.tracker.enter()
        try:
            if self.behavior == "disconnect":
                raise ConnectionError("provider disconnected")
            if self.behavior == "socket_timeout":
                raise TimeoutError("socket receive timed out")
            if self.behavior == "emit_then_disconnect":
                asyncio.run(self.on_bar(make_bar()))
                asyncio.run(self.on_quote(make_quote()))
                raise ConnectionError("provider disconnected")
            if self.behavior == "connection_limit":
                raise ConnectionError(
                    {
                        "T": "error",
                        "code": 406,
                        "msg": "connection limit exceeded",
                    }
                )
            if self.behavior == "cleanup_block":
                raise TimeoutError("socket receive timed out")
            if self.behavior == "bar_callback":
                asyncio.run(self.on_bar(make_bar()))
                return
            if self.behavior == "callback_stop_race":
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
            self.run_finished.set()

    async def stop(self) -> None:
        self.stop_calls += 1
        self.stop_entered.set()
        if self.behavior in {
            "cleanup_block",
            "callback_stop_race",
            "manual_callback_stop_race",
        }:
            self.allow_stop.wait(3)
        self.stop_event.set()

    def join(self, timeout_seconds: float) -> None:
        self.join_calls += 1
        self.run_finished.wait(timeout_seconds)
        if self.run_finished.is_set():
            self.joined.set()

    def is_alive(self) -> bool:
        return not self.run_finished.is_set()


class FakeStreamFactory:
    def __init__(self, behaviors: list[str]) -> None:
        self.behaviors = behaviors
        self.tracker = AdapterTracker()
        self.adapters: list[FakeBlockingAdapter] = []

    def __call__(self, on_bar, on_quote) -> FakeBlockingAdapter:
        if self.adapters:
            self.tracker.prior_cleanup_complete_at_creation.append(
                self.adapters[-1].joined.is_set()
            )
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
        if index < len(self.tracker.created_events):
            self.tracker.created_events[index].set()
        return adapter


class ReusingStreamFactory(FakeStreamFactory):
    def __init__(self) -> None:
        super().__init__(["disconnect"])
        self.calls = 0

    def __call__(self, on_bar, on_quote) -> FakeBlockingAdapter:
        self.calls += 1
        if self.adapters:
            return self.adapters[0]
        return super().__call__(on_bar, on_quote)


class NonJoinableAdapter:
    def __init__(self) -> None:
        self.run_calls = 0
        self.stop_calls = 0

    def run(self) -> None:
        self.run_calls += 1

    def stop(self) -> None:
        self.stop_calls += 1


class NonJoinableFactory:
    def __init__(self) -> None:
        self.calls = 0
        self.adapter = NonJoinableAdapter()

    def __call__(self, _on_bar, _on_quote) -> NonJoinableAdapter:
        self.calls += 1
        return self.adapter


class DeterministicBackoff:
    def __init__(self, clock: MutableClock) -> None:
        self.clock = clock
        self.delays: list[timedelta] = []

    def __call__(self, stop_event: threading.Event, delay: timedelta) -> bool:
        self.delays.append(delay)
        self.clock.advance(delay)
        return stop_event.is_set()


class RecordingLease:
    def __init__(self) -> None:
        self.acquired = False
        self.acquire_calls = 0
        self.heartbeat_calls = 0
        self.release_calls = 0

    def acquire(self) -> bool:
        self.acquire_calls += 1
        self.acquired = True
        return True

    def heartbeat(self) -> bool:
        self.heartbeat_calls += 1
        return self.acquired

    def require_held(self) -> None:
        if not self.acquired:
            raise RuntimeError("lease is not held")

    def release(self) -> bool:
        self.release_calls += 1
        was_acquired = self.acquired
        self.acquired = False
        return was_acquired


class LostHeartbeatLease(RecordingLease):
    def __init__(self) -> None:
        super().__init__()
        self.lose_heartbeat = threading.Event()

    def heartbeat(self) -> bool:
        self.heartbeat_calls += 1
        if not self.lose_heartbeat.is_set():
            return self.acquired
        self.acquired = False
        return False


def supervisor(
    source: FakeSessionSource,
    factory: FakeStreamFactory,
    clock: MutableClock,
    *,
    max_reconnects: int = 2,
    backoff: DeterministicBackoff | None = None,
    ownership_lease: Any | None = None,
    ownership_heartbeat_interval: timedelta = timedelta(milliseconds=25),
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
        ownership_lease=ownership_lease,
        ownership_heartbeat_interval=ownership_heartbeat_interval,
    )


class SessionStreamSupervisorTests(unittest.TestCase):
    def test_nonjoinable_adapter_is_rejected_before_run_and_retains_lease(
        self,
    ) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = NonJoinableFactory()
        lease = RecordingLease()
        managed = SessionStreamSupervisor(
            source=source,
            stream_factory=factory,  # type: ignore[arg-type]
            session=SESSION,
            run_id="nonjoinable_adapter_test",
            clock=clock,
            backoff_policy=ReconnectBackoffPolicy(max_reconnects=3),
            backoff_waiter=DeterministicBackoff(clock),
            stop_timeout=timedelta(milliseconds=50),
            ownership_lease=lease,
            ownership_heartbeat_interval=timedelta(milliseconds=10),
        )

        managed.start()
        self.assertTrue(managed.wait_until_terminal(1))
        health = managed.health()

        self.assertIs(SessionStreamStatus.FAILED, health.status)
        self.assertEqual(
            "STREAM_ADAPTER_LIFECYCLE_UNSUPPORTED", health.last_error_code
        )
        self.assertEqual(1, health.stream_attempts)
        self.assertEqual(0, health.reconnect_attempts)
        self.assertEqual(1, factory.calls)
        self.assertEqual(0, factory.adapter.run_calls)
        self.assertEqual(0, factory.adapter.stop_calls)
        self.assertIsNone(managed._active_adapter)
        self.assertTrue(lease.acquired)
        self.assertEqual(0, lease.release_calls)
        with self.assertRaises(SessionStreamSupervisorError):
            managed.stop()
        self.assertTrue(lease.acquired)
        self.assertEqual(0, lease.release_calls)

        # Test-process cleanup only: production recovery is process restart,
        # after which SQLite's bounded TTL makes the orphan lease reclaimable.
        managed._adapter_lifecycle_unresolved = False
        managed.stop()

    def test_lost_stream_lease_stops_the_owned_adapter(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = FakeStreamFactory(["emit_then_block"])
        lease = LostHeartbeatLease()
        managed = supervisor(
            source,
            factory,
            clock,
            ownership_lease=lease,
        )

        managed.start()
        self.assertTrue(factory.tracker.created_events[0].wait(1))
        self.assertTrue(factory.adapters[0].running.wait(1))
        lease.lose_heartbeat.set()
        self.assertTrue(managed.wait_until_terminal(1))
        health = managed.stop()

        self.assertIs(SessionStreamStatus.STOPPED, health.status)
        self.assertEqual("STREAM_OWNERSHIP_LEASE_LOST", health.last_error_code)
        self.assertGreaterEqual(lease.heartbeat_calls, 1)
        self.assertEqual(1, lease.release_calls)
        self.assertEqual(1, factory.adapters[0].stop_calls)
        self.assertEqual(1, factory.adapters[0].join_calls)

    def test_sqlite_stream_lease_excludes_second_supervisor_before_factory(
        self,
    ) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        with TemporaryDirectory() as temporary_root:
            database = Path(temporary_root) / "core.sqlite3"
            first_store = CoreStore(database)
            second_store = CoreStore(database)
            first_factory = FakeStreamFactory(["emit_then_block"])
            second_factory = FakeStreamFactory(["emit_then_block"])
            first = supervisor(
                FakeSessionSource(clock),
                first_factory,
                clock,
                ownership_lease=SQLiteLease(
                    first_store,
                    owner_id="first_stream_process",
                    name="session_market_data_stream",
                    ttl=timedelta(seconds=15),
                    clock=clock,
                ),
            )
            second = supervisor(
                FakeSessionSource(clock),
                second_factory,
                clock,
                ownership_lease=SQLiteLease(
                    second_store,
                    owner_id="second_stream_process",
                    name="session_market_data_stream",
                    ttl=timedelta(seconds=15),
                    clock=clock,
                ),
            )
            try:
                first.start()
                self.assertTrue(first_factory.tracker.created_events[0].wait(1))
                self.assertTrue(first_factory.adapters[0].running.wait(1))

                with self.assertRaises(SessionStreamSupervisorError):
                    second.start()

                second_health = second.health()
                self.assertIs(SessionStreamStatus.FAILED, second_health.status)
                self.assertEqual(
                    "STREAM_OWNERSHIP_LEASE_UNAVAILABLE",
                    second_health.last_error_code,
                )
                self.assertEqual(0, second_factory.tracker.created)
                held = second_store.get_lease("session_market_data_stream")
                self.assertIsNotNone(held)
                assert held is not None
                self.assertEqual("first_stream_process", held.owner_id)

                first.stop()
                self.assertIsNone(
                    second_store.get_lease("session_market_data_stream")
                )
            finally:
                try:
                    first.stop()
                except SessionStreamSupervisorError:
                    pass
                first_store.close()
                second_store.close()

    def test_expired_lease_takeover_fences_old_generation_callback(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        with TemporaryDirectory() as temporary_root:
            database = Path(temporary_root) / "core.sqlite3"
            first_store = CoreStore(database)
            second_store = CoreStore(database)
            first_source = FakeSessionSource(clock)
            second_source = FakeSessionSource(clock)
            first_factory = FakeStreamFactory(["block"])
            second_factory = FakeStreamFactory(["block"])
            first = supervisor(
                first_source,
                first_factory,
                clock,
                ownership_lease=SQLiteLease(
                    first_store,
                    owner_id="expired_stream_process",
                    name="session_market_data_stream",
                    ttl=timedelta(milliseconds=100),
                    clock=clock,
                ),
                ownership_heartbeat_interval=timedelta(seconds=10),
            )
            second = supervisor(
                second_source,
                second_factory,
                clock,
                ownership_lease=SQLiteLease(
                    second_store,
                    owner_id="takeover_stream_process",
                    name="session_market_data_stream",
                    ttl=timedelta(milliseconds=100),
                    clock=clock,
                ),
                ownership_heartbeat_interval=timedelta(seconds=10),
            )
            try:
                first.start()
                self.assertTrue(first_factory.tracker.created_events[0].wait(1))
                self.assertTrue(first_factory.adapters[0].running.wait(1))
                clock.advance(timedelta(milliseconds=101))
                second.start()
                self.assertTrue(second_factory.tracker.created_events[0].wait(1))
                self.assertTrue(second_factory.adapters[0].running.wait(1))

                with self.assertRaises(SessionStreamCallbackError):
                    asyncio.run(first_factory.adapters[0].on_bar(make_bar()))

                self.assertTrue(first.wait_until_terminal(1))
                self.assertEqual([], first_source.bars)
                self.assertEqual(1, first_factory.adapters[0].stop_calls)
                self.assertTrue(first_factory.adapters[0].joined.is_set())
                self.assertIs(
                    SessionStreamStatus.FAILED,
                    first.health().status,
                )
                self.assertEqual(
                    "STREAM_OWNERSHIP_LEASE_LOST",
                    first.health().last_error_code,
                )
                self.assertIs(
                    SessionStreamStatus.RUNNING,
                    second.health().status,
                )
            finally:
                try:
                    first.stop()
                except SessionStreamSupervisorError:
                    pass
                second.stop()
                first_store.close()
                second_store.close()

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
        self.assertEqual([True], factory.tracker.prior_cleanup_complete_at_creation)
        self.assertEqual(1, factory.adapters[0].stop_calls)
        self.assertEqual(1, factory.adapters[0].join_calls)
        managed.stop()

    def test_reconnect_invalidates_freshness_and_rejects_late_prior_callback(
        self,
    ) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = FakeStreamFactory(["emit_then_disconnect", "block"])
        managed = supervisor(source, factory, clock)

        managed.start()
        self.assertTrue(factory.tracker.created_events[1].wait(1))
        self.assertTrue(factory.adapters[1].running.wait(1))
        after_reconnect = managed.health()
        self.assertFalse(after_reconnect.ready)
        self.assertEqual(1, after_reconnect.bars_received)
        self.assertEqual(1, after_reconnect.quotes_received)
        self.assertFalse(after_reconnect.symbol_freshness[0].bar_fresh)
        self.assertFalse(after_reconnect.symbol_freshness[0].quote_fresh)

        with self.assertRaises(SessionStreamCallbackError):
            asyncio.run(factory.adapters[0].on_bar(make_bar()))
        self.assertEqual(1, len(source.bars))
        self.assertEqual(0, managed.health().callback_failures)

        asyncio.run(factory.adapters[1].on_bar(make_bar()))
        asyncio.run(factory.adapters[1].on_quote(make_quote()))
        self.assertTrue(managed.health().ready)
        managed.stop()

    def test_factory_cannot_reuse_retired_adapter_identity(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = ReusingStreamFactory()
        backoff = DeterministicBackoff(clock)
        managed = SessionStreamSupervisor(
            source=source,
            stream_factory=factory,
            session=SESSION,
            run_id="reused_adapter_identity_test",
            clock=clock,
            backoff_policy=ReconnectBackoffPolicy(
                max_reconnects=3,
                initial_delay=timedelta(seconds=1),
                maximum_delay=timedelta(seconds=4),
                multiplier=Decimal("2"),
            ),
            backoff_waiter=backoff,
            stop_timeout=timedelta(seconds=2),
        )

        managed.start()
        self.assertTrue(managed.wait_until_terminal(1))
        health = managed.stop()

        self.assertIs(SessionStreamStatus.FAILED, health.status)
        self.assertEqual("STREAM_FACTORY_REUSED_ADAPTER", health.last_error_code)
        self.assertEqual(2, health.stream_attempts)
        self.assertEqual(1, health.reconnect_attempts)
        self.assertEqual(2, factory.calls)
        self.assertEqual(1, factory.tracker.created)
        self.assertEqual(1, source.connect_calls)
        self.assertEqual(1, factory.adapters[0].stop_calls)

    def test_socket_timeout_then_connection_limit_stops_without_restart_storm(
        self,
    ) -> None:
        """Regression for the 2026-08-24 Windows stream failure sequence."""

        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = FakeStreamFactory(["socket_timeout", "connection_limit", "block"])
        backoff = DeterministicBackoff(clock)
        managed = supervisor(
            source,
            factory,
            clock,
            max_reconnects=5,
            backoff=backoff,
        )
        with patch("alpaca_bot.execution.OrderExecutor.submit_intent") as submit:
            managed.start()
            self.assertTrue(managed.wait_until_terminal(1))
            health = managed.stop()
            submit.assert_not_called()

        self.assertIs(SessionStreamStatus.FAILED, health.status)
        self.assertEqual("STREAM_CONNECTION_LIMIT_EXHAUSTED", health.last_error_code)
        self.assertEqual(2, health.stream_attempts)
        self.assertEqual(1, health.reconnect_attempts)
        self.assertEqual(1, health.repair_attempts)
        self.assertEqual([timedelta(seconds=1)], backoff.delays)
        self.assertEqual(2, factory.tracker.created)
        self.assertEqual(1, factory.tracker.maximum_active)
        self.assertEqual([True], factory.tracker.prior_cleanup_complete_at_creation)
        self.assertTrue(all(adapter.joined.is_set() for adapter in factory.adapters))
        self.assertTrue(all(adapter.stop_calls == 1 for adapter in factory.adapters))
        self.assertTrue(all(adapter.join_calls == 1 for adapter in factory.adapters))
        self.assertEqual(
            [
                "stream_run_timeouterror",
                "stream_connection_limit_exhausted",
            ],
            source.disconnect_reasons,
        )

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

    def test_cleanup_timeout_retains_owner_and_blocks_successor(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        factory = FakeStreamFactory(["cleanup_block", "block"])
        lease = RecordingLease()
        managed = SessionStreamSupervisor(
            source=source,
            stream_factory=factory,
            session=SESSION,
            run_id="cleanup_timeout_owner_test",
            clock=clock,
            backoff_policy=ReconnectBackoffPolicy(
                max_reconnects=3,
                initial_delay=timedelta(milliseconds=1),
                maximum_delay=timedelta(milliseconds=4),
                multiplier=Decimal("2"),
            ),
            backoff_waiter=DeterministicBackoff(clock),
            stop_timeout=timedelta(milliseconds=50),
            ownership_lease=lease,
            ownership_heartbeat_interval=timedelta(milliseconds=10),
        )

        managed.start()
        self.assertTrue(factory.tracker.created_events[0].wait(1))
        self.assertTrue(factory.adapters[0].stop_entered.wait(1))
        self.assertTrue(managed.wait_until_terminal(1))
        self.assertIs(SessionStreamStatus.FAILED, managed.health().status)
        self.assertEqual(1, factory.tracker.created)
        self.assertIsNotNone(managed._active_adapter)
        with self.assertRaises(SessionStreamSupervisorError):
            managed.stop(timeout=timedelta(milliseconds=50))
        self.assertIsNotNone(managed._active_adapter)
        self.assertEqual(1, factory.adapters[0].stop_calls)
        self.assertTrue(lease.acquired)
        self.assertEqual(0, lease.release_calls)

        factory.adapters[0].allow_stop.set()
        self.assertIs(SessionStreamStatus.FAILED, managed.stop().status)
        self.assertIsNone(managed._active_adapter)
        self.assertFalse(lease.acquired)
        self.assertEqual(1, lease.release_calls)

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

    def test_callback_and_external_stop_share_one_cleanup_claim(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        source.fail_bar = True
        factory = FakeStreamFactory(["callback_stop_race"])
        managed = supervisor(source, factory, clock, max_reconnects=3)

        managed.start()
        self.assertTrue(factory.tracker.created_events[0].wait(1))
        adapter = factory.adapters[0]
        self.assertTrue(adapter.stop_entered.wait(1))
        results: list[object] = []

        def external_stop() -> None:
            try:
                results.append(managed.stop())
            except Exception as exc:  # pragma: no cover - asserted below
                results.append(exc)

        stopper = threading.Thread(target=external_stop)
        stopper.start()
        adapter.allow_stop.set()
        stopper.join(2)

        self.assertFalse(stopper.is_alive())
        self.assertEqual(1, len(results))
        self.assertFalse(isinstance(results[0], Exception))
        self.assertEqual(1, adapter.stop_calls)
        self.assertEqual(1, adapter.join_calls)
        self.assertTrue(adapter.joined.is_set())
        self.assertEqual(1, factory.tracker.created)

    def test_concurrent_failed_callbacks_do_not_block_the_event_loop(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        source.fail_bar = True
        factory = FakeStreamFactory(["manual_callback_stop_race"])
        managed = supervisor(source, factory, clock, max_reconnects=3)

        managed.start()
        self.assertTrue(factory.tracker.created_events[0].wait(1))
        adapter = factory.adapters[0]
        self.assertTrue(adapter.running.wait(1))
        callback_results: list[object] = []

        async def invoke_both() -> None:
            callback_results.extend(
                await asyncio.gather(
                    adapter.on_bar(make_bar()),
                    adapter.on_bar(make_bar()),
                    return_exceptions=True,
                )
            )

        callback_thread = threading.Thread(
            target=lambda: asyncio.run(invoke_both())
        )
        callback_thread.start()
        self.assertTrue(adapter.stop_entered.wait(1))
        adapter.allow_stop.set()
        callback_thread.join(2)

        self.assertFalse(callback_thread.is_alive())
        self.assertEqual(2, len(callback_results))
        self.assertTrue(
            all(
                isinstance(result, SessionStreamCallbackError)
                for result in callback_results
            )
        )
        self.assertTrue(managed.wait_until_terminal(1))
        health = managed.stop()
        self.assertIs(SessionStreamStatus.FAILED, health.status)
        self.assertEqual(1, health.callback_failures)
        self.assertEqual(1, adapter.stop_calls)
        self.assertEqual(1, adapter.join_calls)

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
