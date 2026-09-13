from __future__ import annotations

import json
from contextlib import nullcontext
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from alpaca_bot.autonomous_session import (
    FROZEN_UNIVERSE,
    ScheduledPaperSessionEngine,
    SessionEngineError,
    SessionStatus,
)
from alpaca_bot.bar_revision_quarantine import build_revision
from alpaca_bot.broker import FakeBroker
from alpaca_bot.domain import OrderPurpose
from alpaca_bot.production_session_engine import ProductionCausalSessionEngine
from alpaca_bot.production_session_market_data import ProductionSessionMarketDataError
from alpaca_bot.session_market_stream import SessionBarRevision
from tests.test_autonomous_session import (
    ACCOUNT_ID,
    MANIFEST_BYTE_SHA256,
    SPECIFICATION_SHA256,
    FakeSessionData,
    FakeRiskSnapshotSource,
    FakeTradeUpdates,
    PersistentFakeStackFactory,
    SESSION_DATE,
    ready_controller,
)
from tests.test_production_session_engine import (
    SESSION,
    AdvancingSessionData,
    CapturingEvidence,
    ReceiptStampedSource,
    MutableClock,
    make_engine,
    make_strategy,
)
from tests.test_session_market_stream import LINEAGE, make_bar


class RevisionAfterCandidateLockData(FakeSessionData):
    """Offline source that reports a typed, durable SPY revision after lock."""

    def __init__(self, clock: MutableClock) -> None:
        super().__init__(clock)
        self.raise_revision = False
        self.revision_raise_count = 0

    def closed_bars(self, symbol, *, session, as_of_utc, run_id):
        bars = super().closed_bars(
            symbol,
            session=session,
            as_of_utc=as_of_utc,
            run_id=run_id,
        )
        if self.raise_revision and symbol == "SPY":
            self.revision_raise_count += 1
            original = bars[0]
            material = build_revision(
                original,
                replace(
                    original,
                    event_id="offline-rest-revision",
                    volume=original.volume + Decimal("1"),
                ),
                original_origin="stream",
                incoming_origin="rest_freshness_fallback",
                observed_at_utc=self.clock(),
                session_date=session.session_date,
                lineage=LINEAGE,
            )
            raise SessionBarRevision(material)
        return bars


def durable_revision(symbol: str, observed_at) -> SessionBarRevision:
    original = make_bar(0, symbol=symbol)
    return SessionBarRevision(
        build_revision(
            original,
            replace(original, volume=Decimal("1001")),
            original_origin="stream",
            incoming_origin="rest_backfill",
            observed_at_utc=observed_at,
            session_date=SESSION.session_date,
            lineage=LINEAGE,
        )
    )


class RevisionFailingCausalSource(AdvancingSessionData):
    def __init__(self, clock: MutableClock) -> None:
        super().__init__(clock)
        self.failures: dict[str, SessionBarRevision] = {}

    def closed_bars(self, symbol, **kwargs):
        failure = self.failures.get(symbol)
        if failure is not None:
            raise failure
        return super().closed_bars(symbol, **kwargs)


class AdmissionRevisionSource(ReceiptStampedSource):
    def __init__(self, clock: MutableClock) -> None:
        super().__init__(clock)
        self.integrity_failures: dict[str, SessionBarRevision] = {}

    def latest_quote(self, symbol, **kwargs):
        quote = super().latest_quote(symbol, **kwargs)
        if symbol == "SPY":
            self.integrity_failures[symbol] = durable_revision(symbol, self.clock())
        return quote


class IntegrityAwareSessionData(FakeSessionData):
    def __init__(self, clock: MutableClock) -> None:
        super().__init__(clock)
        self.integrity_failures: dict[str, SessionBarRevision] = {}

    def require_symbol_data_integrity(self, *, run_id, session, symbol) -> None:
        del run_id, session
        failure = self.integrity_failures.get(symbol)
        if failure is not None:
            raise failure


class PreEntryIntegrityHarness(ScheduledPaperSessionEngine):
    """Exercise the base pre-submit integrity fence with an offline source."""

    def _require_symbol_data_integrity(self, *, run_id, session, symbol) -> None:
        self.data_source.require_symbol_data_integrity(
            run_id=run_id,
            session=session,
            symbol=symbol,
        )

    def _risk_context(self, *args, **kwargs):
        context = super()._risk_context(*args, **kwargs)
        probe = getattr(self, "risk_context_probe", None)
        if callable(probe):
            probe()
        return context


class NoIntegrityReceiptSource(ReceiptStampedSource):
    require_symbol_data_integrity = None


class MalformedMarketEvidenceError(RuntimeError):
    def to_market_evidence(self) -> dict[str, object]:
        return {
            "reason_code": "REST_BAR_FALLBACK_PERSIST_FAILED",
            "error_code": "REST_BAR_PERSIST_SESSIONMARKETCONFLICT",
            "exception_message_recorded": False,
            "raw_provider_payload_recorded": False,
            "provider_payload": {"private": "offline-provider-secret"},
        }


class StartupRevisionRecoveryTests(unittest.TestCase):
    def test_pre_stack_revision_is_symbol_scoped_no_trade_and_other_symbol_locks(self):
        clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
        source = ReceiptStampedSource(clock)
        original = make_bar(0, symbol="SPY")
        source.failures["SPY"] = SessionBarRevision(
            build_revision(
                original,
                replace(original, volume=Decimal("1001")),
                original_origin="stream",
                incoming_origin="rest_backfill",
                observed_at_utc=clock(),
                session_date=SESSION.session_date,
                lineage=LINEAGE,
            )
        )
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, _ = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=clock(),
        )

        self.assertEqual("bar_revision_no_trade", selections["SPY"].reason_code)
        self.assertEqual(["QQQ"], [call["symbol"] for call in engine.sessions.lock_calls])
        spy_row = next(
            payload
            for kind, payload in evidence.rows
            if kind == "symbol_data_no_trade" and payload["symbol"] == "SPY"
        )
        self.assertEqual(
            "BAR_REVISION_SESSION_QUARANTINED",
            spy_row["market_data_diagnostics"]["reason_code"],
        )

    def test_post_lock_revision_uses_owner_recovery_without_switching_candidate(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = RevisionAfterCandidateLockData(clock)
            data.broker = broker
            risk = FakeRiskSnapshotSource(clock, broker)
            factory = PersistentFakeStackFactory(
                clock=clock,
                controller=controller,
                root=root,
                broker=broker,
            )
            try:
                trade_updates = FakeTradeUpdates(clock, broker, fill_mode="none")
                engine = ScheduledPaperSessionEngine(
                    state_root=root,
                    controller=controller,
                    data_source=data,
                    risk_snapshot_source=risk,
                    stack_factory=factory,
                    trade_updates=trade_updates,
                    specification_sha256=SPECIFICATION_SHA256,
                    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                    now=clock,
                    sleeper=clock.sleep,
                )
                first = engine.run(max_iterations=1)
                record = engine.sessions.get(SESSION_DATE)
                self.assertEqual(SessionStatus.SCANNING, first.status)
                self.assertIsNotNone(record)
                assert record is not None
                self.assertEqual("ENTRY_ACTIVE", record.state)
                self.assertEqual("SPY", record.selected_symbol)
                entry = next(
                    item
                    for item in factory.store.list_intents(run_id=record.run_id)
                    if item.intent.purpose is OrderPurpose.ENTRY
                )
                broker.fill_order(
                    entry.intent.client_order_id,
                    filled_quantity=entry.intent.quantity,
                    fill_price=Decimal("100.20"),
                )
                self.assertTrue(broker.list_positions())
                submissions_before_revision = list(broker.submission_history)
                data.raise_revision = True

                result = engine.run(max_iterations=1)

                self.assertEqual(SessionStatus.RECOVERY_DUE, result.status)
                self.assertGreaterEqual(data.revision_raise_count, 1)
                self.assertEqual([False, True], factory.recovery_flags)
                self.assertEqual(submissions_before_revision, broker.submission_history)
                persisted = engine.sessions.get(SESSION_DATE)
                self.assertIsNotNone(persisted)
                assert persisted is not None
                self.assertEqual("SPY", persisted.selected_symbol)
                self.assertEqual(("SPY",), persisted.locked_symbols)
                self.assertNotEqual("SCANNING", persisted.state)
            finally:
                factory.close()

    def test_all_quarantined_symbols_terminalize_without_sleep_or_stack(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = RevisionFailingCausalSource(clock)
            data.broker = broker
            data.failures = {
                symbol: durable_revision(symbol, clock())
                for symbol in FROZEN_UNIVERSE
            }
            factory = PersistentFakeStackFactory(
                clock=clock,
                controller=controller,
                root=root,
                broker=broker,
            )
            sleep_calls: list[float] = []
            try:
                engine = ProductionCausalSessionEngine(
                    state_root=root,
                    controller=controller,
                    data_source=data,
                    risk_snapshot_source=FakeRiskSnapshotSource(clock, broker),
                    stack_factory=factory,
                    trade_updates=FakeTradeUpdates(clock, broker),
                    specification_sha256=SPECIFICATION_SHA256,
                    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                    now=clock,
                    sleeper=sleep_calls.append,
                )

                result = engine.run(max_iterations=None)

                self.assertEqual(SessionStatus.NO_TRADE, result.status)
                self.assertEqual(
                    ("ALL_SYMBOLS_QUARANTINED_NO_TRADE",), result.reason_codes
                )
                self.assertEqual([], sleep_calls)
                self.assertEqual(0, factory.count)
                self.assertEqual([], broker.submission_history)
                record = engine.sessions.get(SESSION.session_date)
                self.assertIsNotNone(record)
                assert record is not None
                self.assertIsNone(record.selected_symbol)
            finally:
                factory.close()

    def test_quote_admission_revision_skips_symbol_before_candidate_lock(self):
        clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
        source = AdmissionRevisionSource(clock)
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, _ = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=clock(),
        )

        self.assertEqual("bar_revision_no_trade", selections["SPY"].reason_code)
        self.assertEqual(["QQQ"], [call["symbol"] for call in engine.sessions.lock_calls])
        self.assertIn("SPY", source.integrity_failures)

    def test_pre_entry_integrity_revision_blocks_first_submission_and_is_sanitized(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
            controller = ready_controller(root / "autonomy.sqlite3", clock)
            broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
            data = IntegrityAwareSessionData(clock)
            data.broker = broker
            risk = FakeRiskSnapshotSource(clock, broker)
            risk.decision_probe = lambda: data.integrity_failures.__setitem__(
                "SPY", durable_revision("SPY", clock())
            )
            factory = PersistentFakeStackFactory(
                clock=clock,
                controller=controller,
                root=root,
                broker=broker,
            )
            try:
                engine = PreEntryIntegrityHarness(
                    state_root=root,
                    controller=controller,
                    data_source=data,
                    risk_snapshot_source=risk,
                    stack_factory=factory,
                    trade_updates=FakeTradeUpdates(clock, broker),
                    specification_sha256=SPECIFICATION_SHA256,
                    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                    now=clock,
                    sleeper=clock.sleep,
                )

                result = engine.run(max_iterations=1)

                self.assertEqual(SessionStatus.BLOCKED_SAFE, result.status)
                self.assertEqual([], broker.submission_history)
                self.assertEqual([False], factory.recovery_flags)
                record = engine.sessions.get(SESSION_DATE)
                self.assertIsNotNone(record)
                assert record is not None
                self.assertEqual("SPY", record.selected_symbol)
                self.assertEqual(("SPY",), record.locked_symbols)
                failure_path = next(
                    (root / "autonomy" / "session_evidence" / "session_engine_failure").rglob("*.json")
                )
                diagnostics = json.loads(failure_path.read_text(encoding="utf-8"))["payload"]["market_data_diagnostics"]
                self.assertEqual("BAR_REVISION_SESSION_QUARANTINED", diagnostics["reason_code"])
                self.assertNotIn("raw_provider_payload", diagnostics["quarantine"])
            finally:
                factory.close()

    def test_final_pre_submit_integrity_fence_catches_intervening_read_revisions(self):
        for boundary in ("startup_reconcile", "risk_context"):
            with self.subTest(boundary=boundary), TemporaryDirectory() as temporary:
                root = Path(temporary)
                clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
                controller = ready_controller(root / "autonomy.sqlite3", clock)
                broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
                data = IntegrityAwareSessionData(clock)
                data.broker = broker
                factory = PersistentFakeStackFactory(
                    clock=clock,
                    controller=controller,
                    root=root,
                    broker=broker,
                )
                try:
                    engine = PreEntryIntegrityHarness(
                        state_root=root,
                        controller=controller,
                        data_source=data,
                        risk_snapshot_source=FakeRiskSnapshotSource(clock, broker),
                        stack_factory=factory,
                        trade_updates=FakeTradeUpdates(clock, broker),
                        specification_sha256=SPECIFICATION_SHA256,
                        manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                        now=clock,
                        sleeper=clock.sleep,
                    )
                    if boundary == "startup_reconcile":
                        original_factory = factory

                        def stack_factory(**kwargs):
                            stack = original_factory(**kwargs)
                            original_reconcile = stack.canary.startup_reconcile

                            def commit_revision(**reconcile_kwargs):
                                result = original_reconcile(**reconcile_kwargs)
                                data.integrity_failures["SPY"] = durable_revision(
                                    "SPY", clock()
                                )
                                return result

                            stack.canary.startup_reconcile = commit_revision
                            return stack

                        engine.stack_factory = stack_factory
                    else:
                        engine.risk_context_probe = lambda: data.integrity_failures.__setitem__(
                            "SPY", durable_revision("SPY", clock())
                        )

                    result = engine.run(max_iterations=1)

                    # The new final fence is inside the already-established
                    # recovery boundary, so the existing conservative cleanup
                    # path remains authoritative even though no entry submits.
                    self.assertEqual(SessionStatus.SAFE_DISABLED, result.status)
                    self.assertIn("SPY", data.integrity_failures)
                    self.assertEqual([], broker.submission_history)
                    self.assertEqual([False], factory.recovery_flags)
                    record = engine.sessions.get(SESSION_DATE)
                    self.assertIsNotNone(record)
                    assert record is not None
                    self.assertEqual("SPY", record.selected_symbol)
                    self.assertEqual(("SPY",), record.locked_symbols)
                    self.assertNotEqual("ENTRY_ACTIVE", record.state)
                finally:
                    factory.close()

    def test_production_integrity_capability_is_required_before_admission_lock(self):
        clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
        engine = make_engine(clock, NoIntegrityReceiptSource(clock), CapturingEvidence())

        with self.assertRaisesRegex(
            SessionEngineError, "production symbol integrity capability is unavailable"
        ):
            engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="causal-production-run",
                now=clock(),
            )
        self.assertEqual([], engine.sessions.lock_calls)

    def test_terminal_market_diagnostics_are_bounded_and_reject_malformed_evidence(self):
        oversized = {
            "reason_code": "REST_BAR_FALLBACK_PERSIST_FAILED",
            "error_code": "REST_BAR_PERSIST_SESSIONMARKETCONFLICT",
            "exception_message_recorded": False,
            "raw_provider_payload_recorded": False,
            "bounded_but_too_large": "x" * 4096,
        }
        for error, expected, metadata_patch in (
            (
                ProductionSessionMarketDataError(
                    "private exception detail",
                    reason_code="REST_BAR_FALLBACK_PERSIST_FAILED",
                    error_code="REST_BAR_PERSIST_SESSIONMARKETCONFLICT",
                ),
                {
                    "reason_code": "REST_BAR_FALLBACK_PERSIST_FAILED",
                    "error_code": "REST_BAR_PERSIST_SESSIONMARKETCONFLICT",
                    "exception_message_recorded": False,
                    "raw_provider_payload_recorded": False,
                },
                None,
            ),
            (MalformedMarketEvidenceError("private exception detail"), {}, None),
            (
                ProductionSessionMarketDataError(
                    "private exception detail",
                    reason_code="REST_BAR_FALLBACK_PERSIST_FAILED",
                    error_code="REST_BAR_PERSIST_SESSIONMARKETCONFLICT",
                ),
                {},
                patch.object(
                    ProductionSessionMarketDataError,
                    "to_market_evidence",
                    return_value=oversized,
                ),
            ),
            (
                ProductionSessionMarketDataError(
                    "private exception detail",
                    reason_code="REST_BAR_FALLBACK_PERSIST_FAILED",
                    error_code="REST_BAR_PERSIST_SESSIONMARKETCONFLICT",
                ),
                {},
                patch.object(
                    ProductionSessionMarketDataError,
                    "to_market_evidence",
                    side_effect=RuntimeError("metadata method must not escape"),
                ),
            ),
        ):
            with self.subTest(error=type(error).__name__), TemporaryDirectory() as temporary:
                root = Path(temporary)
                clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
                controller = ready_controller(root / "autonomy.sqlite3", clock)
                broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
                data = AdvancingSessionData(clock)
                data.broker = broker
                factory = PersistentFakeStackFactory(
                    clock=clock,
                    controller=controller,
                    root=root,
                    broker=broker,
                )
                try:
                    engine = ProductionCausalSessionEngine(
                        state_root=root,
                        controller=controller,
                        data_source=data,
                        risk_snapshot_source=FakeRiskSnapshotSource(clock, broker),
                        stack_factory=factory,
                        trade_updates=FakeTradeUpdates(clock, broker),
                        specification_sha256=SPECIFICATION_SHA256,
                        manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                        now=clock,
                        sleeper=clock.sleep,
                    )

                    def fail_scan(**_kwargs):
                        raise error

                    engine._scan_universe = fail_scan  # type: ignore[method-assign]
                    with nullcontext() if metadata_patch is None else metadata_patch:
                        engine.run(max_iterations=1)

                    failure_path = next(
                        (root / "autonomy" / "session_evidence" / "session_engine_failure").rglob("*.json")
                    )
                    failure_text = failure_path.read_text(encoding="utf-8")
                    failure = json.loads(failure_text)["payload"]
                    self.assertEqual(expected, failure["market_data_diagnostics"])
                    self.assertNotIn("private exception detail", failure_text)
                    self.assertNotIn("offline-provider-secret", failure_text)
                finally:
                    factory.close()


if __name__ == "__main__":
    unittest.main()
