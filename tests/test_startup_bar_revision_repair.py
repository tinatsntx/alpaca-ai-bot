from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from alpaca_bot.bar_revision_quarantine import build_revision, validate_revision
from alpaca_bot.data import canonical_sha256
from alpaca_bot.production_session_market_data import ProductionSessionMarketDataError
from alpaca_bot.session_market_stream import (
    IngestDisposition, PersistentIexEventBuffer, SessionBarRevision,
    SessionMarketConflict, StreamFirstSessionDataSource,
)
from alpaca_bot.session_stream_supervisor import SessionStreamStatus
from tests.test_session_market_stream import LINEAGE, OPEN, MutableClock, make_bar
from tests.test_production_session_engine import (
    SESSION, CapturingEvidence, ReceiptStampedSource,
    MutableClock as EngineClock, make_engine, make_strategy,
)
from tests.test_production_session_market_data import (
    SESSION as COORDINATOR_SESSION, make_coordinator,
    MutableClock as CoordinatorClock,
)
from alpaca_bot.percent_equity_risk import paper_canary_policy


class BarRevisionBufferTests(unittest.TestCase):
    def test_each_ohlcv_revision_is_durable_without_overwriting_original(self):
        for field, value in {"open": "100.1", "high": "102", "low": "98", "close": "100.6", "volume": "1001"}.items():
            with self.subTest(field=field), TemporaryDirectory() as temporary:
                path = Path(temporary) / "buffer.sqlite3"
                clock = MutableClock(OPEN + timedelta(minutes=2))
                original = make_bar(0)
                with PersistentIexEventBuffer(path, symbols=("SPY", "QQQ"), lineage=LINEAGE, clock=clock) as buffer:
                    buffer.ingest_bar(original)
                    with self.assertRaises(SessionBarRevision) as caught:
                        buffer.ingest_bar(replace(original, event_id="rest-revision", **{field: Decimal(value)}), origin="rest_freshness_fallback")
                    evidence = caught.exception.to_market_evidence()["quarantine"]
                    self.assertEqual([field], evidence["changed_fields"])
                    self.assertEqual("stream", evidence["original_origin"])
                    self.assertEqual("rest_freshness_fallback", evidence["incoming_origin"])
                    self.assertEqual(original, buffer.bars("SPY", as_of_utc=clock())[0])
                    self.assertEqual(IngestDisposition.INSERTED, buffer.ingest_bar(make_bar(0, symbol="QQQ")))
                with PersistentIexEventBuffer(path, symbols=("SPY", "QQQ"), lineage=LINEAGE, clock=clock) as restarted:
                    with self.assertRaises(SessionBarRevision) as again:
                        restarted.require_symbol_not_quarantined("SPY")
                    self.assertEqual(caught.exception.quarantine_sha256, again.exception.quarantine_sha256)
                    restarted.require_symbol_not_quarantined("QQQ")

    def test_decimal_scale_is_not_a_revision(self):
        with TemporaryDirectory() as temporary, PersistentIexEventBuffer(Path(temporary) / "b", symbols=("SPY",), lineage=LINEAGE) as buffer:
            original = make_bar(0)
            buffer.ingest_bar(original)
            result = buffer.ingest_bar(replace(original, event_id="rest-duplicate", volume=Decimal("1000.0")), origin="rest_backfill")
            self.assertEqual(IngestDisposition.DUPLICATE, result)
            self.assertIsNone(buffer.bar_revision_evidence("SPY"))

    def test_identity_collision_and_corruption_are_not_revision_outcomes(self):
        for mode in ("scope", "checksum", "future"):
            with self.subTest(mode=mode), TemporaryDirectory() as temporary:
                clock = MutableClock(OPEN + timedelta(minutes=2))
                with PersistentIexEventBuffer(Path(temporary) / "b", symbols=("SPY", "QQQ"), lineage=LINEAGE, clock=clock) as buffer:
                    original = make_bar(0)
                    buffer.ingest_bar(original)
                    incoming = replace(original, volume=Decimal("1001"))
                    if mode == "scope":
                        incoming = replace(incoming, symbol="QQQ")
                    elif mode == "checksum":
                        with buffer._connection:
                            buffer._connection.execute("UPDATE bars SET record_sha256=?", ("a" * 64,))
                    else:
                        incoming = replace(incoming, available_at=clock() + timedelta(seconds=1))
                    with self.assertRaises(SessionMarketConflict) as caught:
                        buffer.ingest_bar(incoming)
                    self.assertNotIsInstance(caught.exception, SessionBarRevision)
                    self.assertIsNone(buffer.bar_revision_evidence("SPY"))

    def test_concurrent_incidents_keep_one_identical_first_receipt(self):
        with TemporaryDirectory() as temporary:
            clock = MutableClock(OPEN + timedelta(minutes=2))
            path = Path(temporary) / "b"
            with PersistentIexEventBuffer(path, symbols=("SPY",), lineage=LINEAGE, clock=clock) as first, PersistentIexEventBuffer(path, symbols=("SPY",), lineage=LINEAGE, clock=clock) as second:
                first.ingest_bar(make_bar(0))
                barrier = threading.Barrier(2)
                def attempt(args):
                    buffer, volume = args
                    barrier.wait(timeout=5)
                    try:
                        buffer.ingest_bar(replace(make_bar(0), volume=Decimal(volume)), origin="rest_backfill")
                    except SessionBarRevision as error:
                        return error.quarantine_sha256
                    self.fail("revision did not quarantine")
                with ThreadPoolExecutor(max_workers=2) as pool:
                    hashes = list(pool.map(attempt, ((first, "1001"), (second, "1002"))))
                self.assertEqual(hashes[0], hashes[1])
                self.assertEqual(1, first._counter("quarantined_symbol_count"))

    def test_deleted_tampered_or_missing_quarantine_fails_closed(self):
        for mutation in ("DELETE FROM bar_revision_quarantines_v1", "UPDATE bar_revision_quarantines_v1 SET evidence_json='{}'", "DROP TABLE bar_revision_quarantines_v1"):
            with self.subTest(mutation=mutation), TemporaryDirectory() as temporary:
                path = Path(temporary) / "b"
                with PersistentIexEventBuffer(path, symbols=("SPY",), lineage=LINEAGE) as buffer:
                    buffer.ingest_bar(make_bar(0))
                    with self.assertRaises(SessionBarRevision):
                        buffer.ingest_bar(replace(make_bar(0), volume=Decimal("1001")))
                    with buffer._connection:
                        buffer._connection.execute(mutation)
                with self.assertRaises(SessionMarketConflict):
                    PersistentIexEventBuffer(path, symbols=("SPY",), lineage=LINEAGE)

    def test_version_mismatch_rejects_without_in_place_migration(self):
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "b"
            with PersistentIexEventBuffer(path, symbols=("SPY",), lineage=LINEAGE):
                pass
            before = path.read_bytes()
            with patch("alpaca_bot.session_market_stream.BUFFER_SCHEMA_VERSION", "iex-session-event-buffer-v2"):
                with self.assertRaisesRegex(SessionMarketConflict, "scope differs"):
                    PersistentIexEventBuffer(path, symbols=("SPY",), lineage=LINEAGE)
            self.assertEqual(before, path.read_bytes())

    def test_stream_callback_does_not_kill_unaffected_symbols(self):
        with TemporaryDirectory() as temporary, PersistentIexEventBuffer(Path(temporary) / "b", symbols=("SPY", "QQQ"), lineage=LINEAGE) as buffer:
            source = object.__new__(StreamFirstSessionDataSource)
            source.buffer = buffer
            self.assertEqual(IngestDisposition.INSERTED, source.ingest_stream_bar(make_bar(0)))
            self.assertEqual(IngestDisposition.QUARANTINED, source.ingest_stream_bar(replace(make_bar(0), volume=Decimal("1001"))))
            self.assertEqual(IngestDisposition.INSERTED, source.ingest_stream_bar(make_bar(0, symbol="QQQ")))


class StartupEmptyAndRevisionTests(unittest.TestCase):
    def test_empty_batch_requires_durable_protocol_and_valid_grace(self):
        for missing_protocol in (True, False):
            with self.subTest(missing_protocol=missing_protocol):
                clock = EngineClock(SESSION.open_utc + timedelta(seconds=65))
                source = ReceiptStampedSource(clock)
                source.bar_count = 0
                if missing_protocol:
                    source.load_bar_evidence_head_v3 = None
                else:
                    source.bar_arrival_grace = "unverified"
                engine = make_engine(clock, source, CapturingEvidence())
                with self.assertRaisesRegex(RuntimeError, "durable v3|grace differs"):
                    engine._scan_universe(session=SESSION, strategy=make_strategy(), run_id="causal-production-run", now=clock())
                self.assertEqual([], engine.sessions.lock_calls)

    def test_revision_at_evidence_commit_is_still_symbol_scoped(self):
        clock = EngineClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
        source = ReceiptStampedSource(clock)
        engine = make_engine(clock, source, CapturingEvidence())
        original = make_bar(0)
        revision = SessionBarRevision(build_revision(
            original, replace(original, volume=Decimal("1001")), original_origin="stream",
            incoming_origin="rest_backfill", observed_at_utc=clock(),
            session_date=SESSION.session_date, lineage=LINEAGE,
        ))
        append = engine._append_bar_batch_evidence
        def commit(**kwargs):
            if kwargs["symbol"] == "SPY":
                raise revision
            return append(**kwargs)
        with patch.object(engine, "_append_bar_batch_evidence", side_effect=commit):
            selections, _ = engine._scan_universe(session=SESSION, strategy=make_strategy(), run_id="causal-production-run", now=clock())
        self.assertEqual("bar_revision_no_trade", selections["SPY"].reason_code)
        self.assertEqual(["QQQ"], [call["symbol"] for call in engine.sessions.lock_calls])

    def test_empty_wait_retry_and_confirmed_gap_do_not_create_bar_heads(self):
        for seconds, reason in ((30, "market_data_waiting_no_trade"), (61, "market_data_waiting_no_trade"), (65, "market_data_availability_retry_no_trade"), (120, "bar_gap_no_trade")):
            with self.subTest(seconds=seconds):
                clock = EngineClock(SESSION.open_utc + timedelta(seconds=seconds))
                source = ReceiptStampedSource(clock)
                source.bar_count = 0
                evidence = CapturingEvidence()
                engine = make_engine(clock, source, evidence)
                selections, _ = engine._scan_universe(session=SESSION, strategy=make_strategy(), run_id="causal-production-run", now=clock())
                self.assertTrue(all(s.reason_code == reason and s.signal is None for s in selections.values()))
                self.assertFalse(any(kind == "bar_batch" for kind, *_ in evidence.rows))
                self.assertEqual([], engine.sessions.lock_calls)
                self.assertEqual(0, getattr(source, "_test_v3_plan_calls", 0))

    def test_empty_after_an_established_head_is_terminal(self):
        clock = EngineClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
        source = ReceiptStampedSource(clock)
        engine = make_engine(clock, source, CapturingEvidence())
        engine._scan_universe(session=SESSION, strategy=make_strategy(), run_id="causal-production-run", now=clock())
        source.bar_count = 0
        with self.assertRaisesRegex(SessionMarketConflict, "cannot shrink"):
            engine._scan_universe(session=SESSION, strategy=make_strategy(), run_id="causal-production-run", now=clock())

    def test_revision_is_per_symbol_and_all_revisions_cannot_lock(self):
        for symbols in (("SPY",), ("SPY", "QQQ", "IWM", "DIA")):
            with self.subTest(symbols=symbols):
                clock = EngineClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
                source = ReceiptStampedSource(clock)
                for symbol in symbols:
                    original = make_bar(0, symbol=symbol)
                    material = build_revision(original, replace(original, volume=Decimal("1001")), original_origin="stream", incoming_origin="rest_backfill", observed_at_utc=clock(), session_date=SESSION.session_date, lineage=LINEAGE)
                    source.failures[symbol] = SessionBarRevision(material)
                engine = make_engine(clock, source, CapturingEvidence())
                selections, _ = engine._scan_universe(session=SESSION, strategy=make_strategy(), run_id="causal-production-run", now=clock())
                for symbol in symbols:
                    self.assertEqual("bar_revision_no_trade", selections[symbol].reason_code)
                if len(symbols) == 1:
                    self.assertEqual("QQQ", engine.sessions.lock_calls[0]["symbol"])
                else:
                    self.assertEqual([], engine.sessions.lock_calls)

    def test_close_preserves_causal_error_and_exception_metadata_is_sanitized(self):
        with TemporaryDirectory() as temporary:
            clock = CoordinatorClock(OPEN + timedelta(seconds=100))
            coordinator, *_ = make_coordinator(Path(temporary), clock)
            coordinator._set_degraded("REST_BAR_FALLBACK_PERSIST_FAILED", error_code="REST_BAR_PERSIST_SESSIONMARKETCONFLICT")
            coordinator.close()
            self.assertEqual("REST_BAR_FALLBACK_PERSIST_FAILED", coordinator._degraded_reason)
            self.assertEqual("REST_BAR_PERSIST_SESSIONMARKETCONFLICT", coordinator._last_error_code)
        error = ProductionSessionMarketDataError("raw provider detail", reason_code="REST_BAR_FALLBACK_PERSIST_FAILED", error_code="REST_BAR_PERSIST_SESSIONMARKETCONFLICT")
        self.assertNotIn("raw provider detail", json.dumps(error.to_market_evidence()))
        self.assertEqual({}, ProductionSessionMarketDataError("private").to_market_evidence())

    def test_rest_fallback_surfaces_revision_and_other_symbol_continues(self):
        with TemporaryDirectory() as temporary:
            clock = CoordinatorClock(OPEN + timedelta(seconds=100))
            coordinator, rest, *_ = make_coordinator(Path(temporary), clock)
            coordinator.capture_and_persist_startup(COORDINATOR_SESSION, paper_canary_policy())
            binding = coordinator._binding
            buffer = PersistentIexEventBuffer(coordinator._buffer_path(binding), symbols=("SPY", "QQQ", "IWM", "DIA"), lineage=binding.lineage, clock=clock)
            original = make_bar(0)
            buffer.ingest_bar(original)
            health = SimpleNamespace(status=SessionStreamStatus.FAILED, ready=False, last_error_code=None)
            coordinator._generation = SimpleNamespace(run_id="r57-test", binding=binding, buffer=buffer, supervisor=SimpleNamespace(health=lambda: health), close=buffer.close)
            rest.closed_bars = lambda symbol, **_: (replace(original, volume=Decimal("1001")),) if symbol == "SPY" else (make_bar(0, symbol=symbol),)
            with patch.object(coordinator, "persist_health"):
                with self.assertRaises(SessionBarRevision):
                    coordinator.closed_bars("SPY", session=COORDINATOR_SESSION, as_of_utc=clock(), run_id="r57-test")
                bars = coordinator.closed_bars("QQQ", session=COORDINATOR_SESSION, as_of_utc=clock(), run_id="r57-test")
                self.assertEqual("QQQ", bars[0].symbol)
                coordinator.close()


class RevisionValidationTests(unittest.TestCase):
    def test_malformed_revision_metadata_is_rejected(self):
        original = make_bar(0)
        material = build_revision(original, replace(original, volume=Decimal("1001")), original_origin="stream", incoming_origin="rest_backfill", observed_at_utc=OPEN + timedelta(minutes=2), session_date=LINEAGE.session_date, lineage=LINEAGE)
        for key, value in (("incoming_origin", "unknown"), ("feed", "sip"), ("changed_fields", []), ("changed_fields", ["volume", "volume"]), ("original_record_sha256", "x"), ("start_at_utc", "invalid"), ("incoming_record_sha256", material["original_record_sha256"]), ("raw_response", "not allowed")):
            with self.subTest(key=key), self.assertRaises((TypeError, ValueError)):
                validate_revision({**material, key: value}, symbol="SPY", session_date=LINEAGE.session_date, lineage_sha256=canonical_sha256(LINEAGE))
