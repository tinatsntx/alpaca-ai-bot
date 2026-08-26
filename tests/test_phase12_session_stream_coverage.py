from __future__ import annotations

import asyncio
import unittest
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, cast
from unittest.mock import patch

from alpaca_bot.data import MarketBar
from alpaca_bot.session_market_stream import (
    BarEvidenceDeltaPlanV3,
    BarEvidenceHead,
    BarEvidenceHeadV3,
    BarEvidenceReplacementV3,
    BarEvidenceSource,
    PersistentIexEventBuffer,
    RestBatchStatus,
    SessionDataBatchEvidence,
    SessionMarketConflict,
    SessionMarketLineage,
)
from alpaca_bot.session_stream_supervisor import (
    ReconnectBackoffPolicy,
    SessionStreamCallbackError,
    SessionStreamStatus,
    SessionStreamSupervisor,
    SessionStreamSupervisorError,
)
from tests.test_session_market_stream import (
    LINEAGE,
    OPEN,
    SESSION,
    SESSION_DATE,
    MutableClock as MarketClock,
    make_bar,
    make_quote,
)
from tests.test_session_stream_supervisor import (
    DeterministicBackoff,
    FakeSessionSource,
    FakeStreamFactory,
    MutableClock as SupervisorClock,
)


class _AcquireLease:
    def __init__(
        self,
        *,
        acquire_result: bool = True,
        acquire_error: BaseException | None = None,
    ) -> None:
        self.acquire_result = acquire_result
        self.acquire_error = acquire_error
        self.release_calls = 0
        self.held = False

    @property
    def acquired(self) -> bool:
        return self.held

    def acquire(self) -> bool:
        if self.acquire_error is not None:
            raise self.acquire_error
        self.held = self.acquire_result
        return self.held

    def heartbeat(self) -> bool:
        return True

    def require_held(self) -> None:
        return None

    def release(self) -> bool:
        self.release_calls += 1
        self.held = False
        return True


def _managed(
    source: FakeSessionSource,
    factory: Any,
    clock: SupervisorClock,
    *,
    lease: _AcquireLease | None = None,
    waiter: Any | None = None,
    reconnects: int = 0,
) -> SessionStreamSupervisor:
    return SessionStreamSupervisor(
        source=source,
        stream_factory=factory,
        session=SESSION,
        run_id="phase12_coverage",
        clock=clock,
        backoff_policy=ReconnectBackoffPolicy(
            max_reconnects=reconnects,
            initial_delay=timedelta(milliseconds=1),
            maximum_delay=timedelta(milliseconds=2),
            multiplier=Decimal("2"),
        ),
        backoff_waiter=waiter or DeterministicBackoff(clock),
        stop_timeout=timedelta(seconds=1),
        ownership_lease=lease,
        ownership_heartbeat_interval=timedelta(milliseconds=50),
    )


class SessionMarketStreamCoverageTests(unittest.TestCase):
    def test_normalized_evidence_models_reject_inconsistent_delta_state(self) -> None:
        observed = BarEvidenceSource("OBSERVED", "observed_1", "a" * 64)
        derived = BarEvidenceSource("DERIVED", "derived_1", "b" * 64, "c" * 64)
        self.assertNotIn("evidence_sha256", observed.material())
        self.assertEqual("c" * 64, derived.material()["evidence_sha256"])

        invalid_sources = (
            ("UNKNOWN", "event", "a" * 64, None),
            ("OBSERVED", "event", "a" * 64, "b" * 64),
            ("DERIVED", "event", "a" * 64, None),
        )
        for source_kind, event_id, record_sha256, evidence_sha256 in invalid_sources:
            with self.subTest(source_kind=source_kind, evidence=evidence_sha256):
                with self.assertRaises(ValueError):
                    BarEvidenceSource(
                        source_kind,
                        event_id,
                        record_sha256,
                        evidence_sha256,
                    )

        state = (observed.material(),)
        valid_head = BarEvidenceHead(
            run_id="coverage_run",
            symbol="spy",
            revision=1,
            head_sha256="d" * 64,
            state_count=1,
            state_lineage_sha256="e" * 64,
            state=state,
        )
        self.assertEqual("SPY", valid_head.symbol)
        for changes in (
            {"symbol": "NOPE"},
            {"revision": 0},
            {"state_count": 2},
        ):
            with self.subTest(changes=changes):
                with self.assertRaises(ValueError):
                    replace(valid_head, **changes)

        valid_v3 = BarEvidenceHeadV3(
            run_id="coverage_run",
            symbol="SPY",
            revision=1,
            head_sha256="f" * 64,
            state_count=1,
            state_lineage_sha256="1" * 64,
            observed_bar_count=1,
            imputed_bar_count=0,
            maximum_consecutive_imputed_bars=0,
            observed_rowid_cursor=1,
            state=state,
        )
        invalid_v3 = (
            {"symbol": "NOPE"},
            {"revision": True},
            {"revision": 2_049},
            {"observed_bar_count": 0},
            {"maximum_consecutive_imputed_bars": 1},
            {"state": (derived.material(),)},
        )
        for changes in invalid_v3:
            with self.subTest(changes=changes):
                with self.assertRaises(ValueError):
                    replace(valid_v3, **changes)

        replacement = BarEvidenceReplacementV3(0, "2" * 64, make_bar(0))
        for changes, error in (
            ({"index": True}, ValueError),
            ({"index": 500}, ValueError),
            ({"bar": cast(MarketBar, object())}, TypeError),
        ):
            with self.subTest(changes=changes):
                with self.assertRaises(error):
                    replace(replacement, **changes)

        plan = BarEvidenceDeltaPlanV3(
            prior_head=None,
            observed_rowid_cursor=1,
            replacements=(),
            appended_bars=(make_bar(0),),
            observed_bar_count=1,
            imputed_bar_count=0,
            maximum_consecutive_imputed_bars=0,
        )
        self.assertFalse(plan.unchanged)
        for changes in (
            {"observed_rowid_cursor": True},
            {"replacements": (replacement,) * 121},
            {"appended_bars": (make_bar(0),) * 501},
            {"observed_bar_count": 0},
            {"imputed_bar_count": 0, "maximum_consecutive_imputed_bars": 1},
        ):
            with self.subTest(changes=tuple(changes)):
                with self.assertRaises(ValueError):
                    replace(plan, **changes)

    def test_lineage_and_buffer_inputs_fail_closed_before_persistence(self) -> None:
        valid = replace(
            LINEAGE,
            session_date=cast(date, {"$date": SESSION_DATE.isoformat()}),
        )
        self.assertEqual(SESSION_DATE, valid.session_date)
        self.assertEqual(64, len(valid.checksum))
        with self.assertRaises(ValueError):
            replace(LINEAGE, session_date=cast(date, "not-a-date"))
        with self.assertRaises(TypeError):
            replace(LINEAGE, session_date=cast(date, 7))

        with TemporaryDirectory() as root:
            path = Path(root) / "buffer.sqlite3"
            bad_constructors = (
                {"symbols": ()},
                {"lineage": cast(SessionMarketLineage, object())},
                {"max_bars_per_symbol": 389},
                {"max_quotes_per_symbol": True},
                {"quote_gap_after": timedelta(milliseconds=999)},
            )
            for changes in bad_constructors:
                kwargs: dict[str, Any] = {
                    "symbols": ("SPY",),
                    "lineage": LINEAGE,
                    **changes,
                }
                with self.subTest(changes=tuple(changes)):
                    with self.assertRaises((TypeError, ValueError)):
                        PersistentIexEventBuffer(path, **kwargs)

    def test_persisted_evidence_models_reject_noncanonical_batch_material(
        self,
    ) -> None:
        observed = BarEvidenceSource("OBSERVED", "observed_1", "a" * 64)
        valid_head = BarEvidenceHead(
            run_id="coverage_run",
            symbol="SPY",
            revision=1,
            head_sha256="d" * 64,
            state_count=1,
            state_lineage_sha256="e" * 64,
            state=(observed.material(),),
        )
        malformed_states: tuple[Any, ...] = (
            "not-a-sequence",
            ({"source_kind": "OBSERVED", "extra": "field"},),
            (object(),),
            (observed.material(), observed.material()),
        )
        for state in malformed_states:
            with self.subTest(state=state):
                with self.assertRaises((TypeError, ValueError)):
                    replace(valid_head, state=cast(Any, state))
        with self.assertRaises(ValueError):
            replace(LINEAGE, session_checksum="g" * 64)

        clock = MarketClock(OPEN + timedelta(minutes=5))
        valid_batch = SessionDataBatchEvidence(
            batch_id="coverage_batch",
            run_id="coverage_run",
            session_date=SESSION_DATE,
            kind="incremental_backfill",
            status=RestBatchStatus.COMPLETED,
            started_at_utc=clock(),
            completed_at_utc=clock(),
            requested_through_utc=clock(),
            symbols=("SPY",),
            inserted_bars=0,
            duplicate_bars=0,
            inserted_quotes=0,
            duplicate_quotes=0,
            open_gaps_before=0,
            open_gaps_after=0,
            lineage=LINEAGE,
        )
        wrong_date_lineage = replace(
            LINEAGE, session_date=SESSION_DATE + timedelta(days=1)
        )
        invalid_batches: tuple[tuple[dict[str, Any], type[BaseException]], ...] = (
            ({"batch_id": "bad id"}, ValueError),
            ({"session_date": cast(date, "not-a-date")}, ValueError),
            ({"session_date": cast(date, 7)}, TypeError),
            ({"kind": "unbounded"}, ValueError),
            (
                {"requested_through_utc": clock() + timedelta(seconds=1)},
                ValueError,
            ),
            ({"symbols": ()}, ValueError),
            ({"lineage": cast(SessionMarketLineage, object())}, TypeError),
            ({"lineage": wrong_date_lineage}, ValueError),
            ({"inserted_bars": -1}, ValueError),
            ({"status": RestBatchStatus.FAILED}, ValueError),
            ({"error_code": "FAILED_WITHOUT_FAILED_STATUS"}, ValueError),
            ({"schema_version": "future"}, ValueError),
        )
        for changes, error in invalid_batches:
            with self.subTest(changes=tuple(changes)):
                with self.assertRaises(error):
                    replace(valid_batch, **changes)

        evidence = FakeSessionSource(
            SupervisorClock(OPEN + timedelta(minutes=5))
        ).evidence()
        for changes, error in (
            ({"feed": "sip"}, ValueError),
            ({"lineage": cast(SessionMarketLineage, object())}, TypeError),
            ({"connection_evidence_level": "AUTHENTICATED"}, ValueError),
            ({"snapshot_sha256": "A" * 64}, ValueError),
        ):
            with self.subTest(changes=changes):
                with self.assertRaises(error):
                    replace(evidence, **changes)

    def test_buffer_connection_and_batch_records_round_trip_then_detect_tamper(
        self,
    ) -> None:
        clock = MarketClock(OPEN + timedelta(minutes=5))
        with TemporaryDirectory() as root:
            with PersistentIexEventBuffer(
                Path(root) / "buffer.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            ) as buffer:
                self.assertIsNone(buffer.latest_bar("SPY"))
                self.assertIsNone(buffer.latest_quote("SPY", as_of_utc=clock()))
                bar = make_bar(0)
                quote = make_quote(299)
                buffer.ingest_bar(bar, origin="stream")
                buffer.ingest_quote(quote, origin="stream")
                self.assertEqual(bar, buffer.latest_bar("SPY"))
                self.assertEqual(
                    quote,
                    buffer.latest_quote("SPY", as_of_utc=clock()),
                )

                attempt = buffer.note_stream_connection_attempt(observed_at_utc=clock())
                connected = buffer.note_stream_connected(observed_at_utc=clock())
                disconnected = buffer.note_stream_disconnected(
                    observed_at_utc=clock(), reason="coverage_disconnect"
                )
                self.assertTrue(attempt.startswith("connection_"))
                self.assertTrue(connected.startswith("connection_"))
                self.assertTrue(disconnected.startswith("connection_"))

                batch = SessionDataBatchEvidence(
                    batch_id="coverage_batch",
                    run_id="coverage_run",
                    session_date=SESSION_DATE,
                    kind="incremental_backfill",
                    status=RestBatchStatus.COMPLETED,
                    started_at_utc=clock(),
                    completed_at_utc=clock(),
                    requested_through_utc=clock(),
                    symbols=("SPY",),
                    inserted_bars=1,
                    duplicate_bars=0,
                    inserted_quotes=1,
                    duplicate_quotes=0,
                    open_gaps_before=0,
                    open_gaps_after=0,
                    lineage=LINEAGE,
                )
                buffer.record_batch(batch)
                self.assertEqual(batch, buffer.last_batch())

                buffer._connection.execute(
                    "UPDATE batches SET record_sha256=? WHERE batch_id=?",
                    ("0" * 64, batch.batch_id),
                )
                buffer._connection.commit()
                with self.assertRaises(SessionMarketConflict):
                    buffer.last_batch()
                with self.assertRaises(ValueError):
                    buffer.open_gaps(event_type="trade")


class SessionStreamSupervisorCoverageTests(unittest.TestCase):
    def test_durable_lease_acquire_failures_stop_before_factory(self) -> None:
        clock = SupervisorClock(OPEN + timedelta(minutes=5))
        for lease, code in (
            (
                _AcquireLease(acquire_error=RuntimeError("lease backend failed")),
                "STREAM_OWNERSHIP_LEASE_ACQUIRE_FAILED",
            ),
            (
                _AcquireLease(acquire_result=False),
                "STREAM_OWNERSHIP_LEASE_UNAVAILABLE",
            ),
        ):
            source = FakeSessionSource(clock)
            factory = FakeStreamFactory(["block"])
            managed = _managed(source, factory, clock, lease=lease)
            with self.subTest(code=code):
                with self.assertRaises(SessionStreamSupervisorError):
                    managed.start()
                self.assertEqual(code, managed.health().last_error_code)
                self.assertEqual(0, factory.tracker.created)

    def test_watchdog_start_failure_releases_acquired_lease(self) -> None:
        clock = SupervisorClock(OPEN + timedelta(minutes=5))
        lease = _AcquireLease()
        managed = _managed(
            FakeSessionSource(clock),
            FakeStreamFactory(["block"]),
            clock,
            lease=lease,
        )
        with patch.object(
            managed,
            "_start_ownership_watchdog",
            side_effect=RuntimeError("thread unavailable"),
        ):
            with self.assertRaises(SessionStreamSupervisorError):
                managed.start()
        self.assertEqual(
            "STREAM_OWNERSHIP_WATCHDOG_START_FAILED",
            managed.health().last_error_code,
        )
        self.assertEqual(1, lease.release_calls)

    def test_factory_connection_limit_and_stopping_backoff_are_terminal(self) -> None:
        clock = SupervisorClock(OPEN + timedelta(minutes=5))

        def limited(_on_bar: Any, _on_quote: Any) -> object:
            raise ConnectionError({"msg": "connection limit exceeded"})

        limited_supervisor = _managed(
            FakeSessionSource(clock), limited, clock, reconnects=3
        )
        limited_supervisor.start()
        self.assertTrue(limited_supervisor.wait_until_terminal(1))
        self.assertEqual(
            "STREAM_CONNECTION_LIMIT_EXHAUSTED",
            limited_supervisor.stop().last_error_code,
        )

        def stop_waiter(_event: Any, _delay: timedelta) -> bool:
            return True

        stopped = _managed(
            FakeSessionSource(clock),
            FakeStreamFactory(["disconnect"]),
            clock,
            waiter=stop_waiter,
            reconnects=2,
        )
        stopped.start()
        self.assertTrue(stopped.wait_until_terminal(1))
        self.assertIs(SessionStreamStatus.STOPPED, stopped.stop().status)

    def test_callbacks_without_owner_and_async_stop_fail_safely(self) -> None:
        clock = SupervisorClock(OPEN + timedelta(minutes=5))
        managed = _managed(
            FakeSessionSource(clock), FakeStreamFactory(["block"]), clock
        )
        with self.assertRaises(SessionStreamCallbackError):
            asyncio.run(managed.on_stream_bar(make_bar(0)))
        with self.assertRaises(SessionStreamCallbackError):
            asyncio.run(managed.on_stream_quote(make_quote(0)))

        async def exercise() -> None:
            with self.assertRaises(SessionStreamSupervisorError):
                managed.stop()
            evidence = await managed.astop()
            self.assertIs(SessionStreamStatus.STOPPED, evidence.status)

        asyncio.run(exercise())

    def test_health_sanitizes_source_evidence_failure(self) -> None:
        clock = SupervisorClock(OPEN + timedelta(minutes=5))
        source = FakeSessionSource(clock)
        managed = _managed(source, FakeStreamFactory(["block"]), clock)
        with patch.object(
            source, "evidence", side_effect=RuntimeError("private payload")
        ):
            health = managed.health()
        self.assertIsNone(health.source_snapshot_sha256)
        self.assertEqual("SOURCE_EVIDENCE_RUNTIMEERROR", health.last_error_code)


if __name__ == "__main__":
    unittest.main()
