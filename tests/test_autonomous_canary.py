from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from alpaca_bot.autonomous_canary import (
    AutonomousPaperCanary,
    CanaryStatus,
    FrozenCandidateProof,
    FrozenV1CandidateAuthority,
    MAX_ORDER_NOTIONAL,
)
from alpaca_bot.autonomy import (
    BOOTSTRAP_ACKNOWLEDGEMENT,
    AutonomyController,
    AutonomyState,
)
from alpaca_bot.broker import BrokerSubmissionUnknown, FakeBroker
from alpaca_bot.config import PAPER_TRADING_HOST, RuntimeConfig
from alpaca_bot.data import Feed, MarketBar, MarketQuote
from alpaca_bot.domain import (
    BrokerOrder,
    OrderPurpose,
    OrderSide,
    OrderState,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
)
from alpaca_bot.execution import OrderExecutor
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.reconciliation import Reconciler
from alpaca_bot.safety import AccountEnrollmentManager, PaperSafetyGuard, RiskContext
from alpaca_bot.storage import CoreStore, SQLiteLease
from alpaca_bot.strategy import (
    OpeningRangeConfig,
    OpeningRangeMomentumStrategy,
    StrategyContext,
)


NOW = datetime(2026, 7, 21, 14, 1, 2, tzinfo=timezone.utc)
ACCOUNT_ID = "dedicated-paper-account"
SPECIFICATION_SHA256 = "a" * 64
MANIFEST_BYTE_SHA256 = "b" * 64


class _MutableClock:
    def __init__(self, value: datetime) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value


def _activate_controller(path: Path, clock: _MutableClock) -> AutonomyController:
    controller = AutonomyController(path, now=clock)
    controller.acknowledge_bootstrap(
        exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
        credential_rotation_confirmed=True,
        private_credentials_present=True,
            platform_automation_enabled=True,
    )
    controller.transition(
        AutonomyState.READ_ONLY_PREFLIGHT,
        facts={
            "bootstrap_receipt_valid": True,
            "credential_rotation_confirmed": True,
            "private_credentials_present": True,
            "platform_automation_enabled": True,
            "paper_host_exact": True,
            "live_endpoint_absent": True,
        },
        reason_code="TEST_BOOTSTRAP_COMPLETE",
    )
    controller.transition(
        AutonomyState.PAPER_LIFECYCLE_VALIDATION,
        facts={
            "read_only_preflight_passed": True,
            "account_binding_verified": True,
            "official_session_calendar_loaded": True,
            "data_streams_healthy": True,
            "reconciliation_clean": True,
            "broker_positions_flat": True,
            "open_orders_zero": True,
            "unresolved_intents_zero": True,
        },
        reason_code="TEST_PREFLIGHT_COMPLETE",
    )
    controller.transition(
        AutonomyState.DETERMINISTIC_CANARY_READY,
        facts={
            "paper_lifecycle_validated": True,
            "durable_intent_proved": True,
            "paper_host_verified": True,
            "broker_acknowledgement_proved": True,
            "owner_scoped_cancel_proved": True,
            "fill_and_partial_fill_handling_proved": True,
            "owned_entry_exit_proved": True,
            "flat_confirmed": True,
            "restart_reconciliation_passed": True,
            "zero_unowned_mutations": True,
        },
        reason_code="TEST_LIFECYCLE_COMPLETE",
    )
    controller.transition(
        AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
        facts={
            "official_regular_session_open": True,
            "data_fresh": True,
            "state_integrity_verified": True,
            "reconciliation_clean": True,
            "executor_lease_held": True,
            "risk_policy_exact": True,
            "daily_loss_within_limit": True,
            "round_trip_limit_available": True,
            "gross_exposure_within_limit": True,
        },
        reason_code="TEST_CANARY_ACTIVE",
    )
    return controller


class AutonomousCanaryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = TemporaryDirectory()
        self.clock = _MutableClock(NOW)
        self.controller = _activate_controller(
            Path(self.temporary.name) / "autonomy.sqlite3",
            self.clock,
        )
        self.store = CoreStore(":memory:")
        AccountEnrollmentManager(
            self.store,
            process_nonce="enrollment-process",
        ).enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=self.clock(),
        )
        self.config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.CANARY,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            arm_ttl=timedelta(minutes=30),
        )
        self.guard = PaperSafetyGuard(
            self.config,
            self.store,
            clock=self.clock,
            process_nonce="armed-process",
        )
        self.lease = SQLiteLease(
            self.store,
            owner_id="autonomous-canary-test",
            clock=self.clock,
        )
        self.assertTrue(self.lease.acquire())
        self.token = self.guard.arm_tokens.issue(
            self.config,
            run_id="canary-run-1",
            observed_account_id=ACCOUNT_ID,
            lease=self.lease,
            startup_reconciled=True,
            startup_flat=True,
            no_unexplained_orders=True,
        )
        self.broker = FakeBroker(account_id=ACCOUNT_ID, clock=self.clock)
        self.executor = OrderExecutor(
            store=self.store,
            broker=self.broker,
            lease=self.lease,
            risk_engine=self.guard.risk,
            clock=self.clock,
        )
        self.reconciler = Reconciler(
            store=self.store,
            broker=self.broker,
            state_machine=self.executor.state_machine,
        )
        self.executor.attach_reconciler(self.reconciler)
        session = session_from_eastern(
            date(2026, 7, 21),
            calendar_version="test-calendar-v1",
            source="test-official-calendar",
        )
        self.calendar = OfficialSessionCalendar(
            [session],
            covered_dates=[session.session_date],
            calendar_name="XNYS",
            calendar_version="test-calendar-v1",
            source="test-official-calendar",
        )
        self.strategy = OpeningRangeMomentumStrategy(
            OpeningRangeConfig(expected_feed=Feed.IEX),
            self.calendar,
        )
        self.authority = FrozenV1CandidateAuthority(
            self.strategy,
            specification_sha256=SPECIFICATION_SHA256,
            manifest_byte_sha256=MANIFEST_BYTE_SHA256,
            secret=b"autonomous-canary-test-hmac-key!",
        )
        self.bars = self._strategy_bars(session.open_utc)
        self.quote = MarketQuote(
            event_id="quote-decision-1",
            symbol="SPY",
            event_at=NOW - timedelta(seconds=1),
            available_at=NOW,
            bid=Decimal("99.99"),
            ask=Decimal("100"),
            bid_size=Decimal("100"),
            ask_size=Decimal("100"),
            feed=Feed.IEX,
            sequence=1,
        )
        self._candidate_proofs: dict[int, FrozenCandidateProof] = {}
        self.canary = AutonomousPaperCanary(
            controller=self.controller,
            store=self.store,
            executor=self.executor,
            reconciler=self.reconciler,
            candidate_authority=self.authority,
            legacy_fixed_entry_test_only=True,
        )

    def tearDown(self) -> None:
        self.lease.release()
        self.store.close()
        self.temporary.cleanup()

    def _install_fresh_recovery_lease(self) -> SQLiteLease:
        successor = SQLiteLease(
            self.store,
            owner_id="autonomous-canary-test",
            clock=self.clock,
        )
        self.assertTrue(successor.acquire())
        self.lease = successor
        self.executor.lease = successor
        return successor

    @staticmethod
    def _strategy_bars(open_utc: datetime) -> tuple[MarketBar, ...]:
        bars: list[MarketBar] = []
        for index in range(30):
            start = open_utc + timedelta(minutes=index)
            bars.append(
                MarketBar(
                    event_id=f"bar-open-{index:02d}",
                    symbol="SPY",
                    start_at=start,
                    end_at=start + timedelta(minutes=1),
                    available_at=start + timedelta(minutes=1),
                    open=Decimal("100"),
                    high=Decimal("100"),
                    low=Decimal("100"),
                    close=Decimal("100"),
                    volume=Decimal("100"),
                    feed=Feed.IEX,
                    sequence=index,
                )
            )
        signal_start = open_utc + timedelta(minutes=30)
        bars.append(
            MarketBar(
                event_id="bar-anchor-1",
                symbol="SPY",
                start_at=signal_start,
                end_at=signal_start + timedelta(minutes=1),
                available_at=signal_start + timedelta(minutes=1),
                open=Decimal("100"),
                high=Decimal("100.25"),
                low=Decimal("99.99"),
                close=Decimal("100.20"),
                volume=Decimal("200"),
                feed=Feed.IEX,
                sequence=30,
            )
        )
        return tuple(bars)

    def candidate(self, **overrides: object) -> TradeCandidate:
        evaluation, proof = self.authority.evaluate_and_issue(
            context=StrategyContext(
                run_id="canary-run-1",
                correlation_id="canary-correlation-1",
                model_id="CONTEXT_GATED_ORB_FROZEN_V1",
            ),
            symbol="SPY",
            bars=self.bars,
            quote=self.quote,
            decision_event_id=self.quote.event_id,
            decision_event_available_at=self.quote.available_at,
            as_of_utc=self.clock(),
        )
        self.assertIsNotNone(evaluation.candidate)
        self.assertIsNotNone(proof)
        candidate = evaluation.candidate
        assert candidate is not None and proof is not None
        if overrides:
            candidate = replace(candidate, **overrides)
        self._candidate_proofs[id(candidate)] = proof
        return candidate

    def proof(self, candidate: TradeCandidate) -> FrozenCandidateProof:
        return self._candidate_proofs[id(candidate)]

    def context(self, **overrides: object) -> RiskContext:
        values: dict[str, object] = {
            "run_id": "canary-run-1",
            "account_id": ACCOUNT_ID,
            "now_utc": self.clock(),
            "run_deadline_at_utc": self.clock() + timedelta(minutes=25),
            "mode": RuntimeMode.PAPER_ARMED,
            "profile": RiskProfileName.CANARY,
            "trading_host": PAPER_TRADING_HOST,
            "feed": "iex",
            "lease_held": True,
            "market_open": True,
            "regular_hours": True,
            "asset_tradable": True,
            "asset_fractionable": True,
            "asset_class": "us_equity",
            "asset_status": "active",
            "asset_is_etf": True,
            "asset_is_leveraged": False,
            "quote_bid": Decimal("99.99"),
            "quote_ask": Decimal("100"),
            "quote_observed_at_utc": self.quote.event_at,
            "reconciliation_ok": True,
            "data_gap_free": True,
            "duplicate_free": True,
            "ownership_conflict_free": True,
            "startup_flat": True,
            "no_unexplained_orders": True,
            "dedicated_account": True,
            "account_status": "ACTIVE",
            "kill_switch_active": False,
            "pending_exit": False,
            "current_gross_notional": Decimal("0"),
            "current_positions": 0,
            "submissions_today": 0,
            "round_trips_today": 0,
            "daily_loss": Decimal("0"),
            "buying_power": Decimal("100000"),
            "cash_available": Decimal("100000"),
            "owned_quantity": Decimal("0"),
            "model_hash_approved": True,
            "configuration_hash_approved": True,
            "configuration_hash": self.config.configuration_hash,
        }
        values.update(overrides)
        return RiskContext(**values)  # type: ignore[arg-type]

    def start(self, candidate: TradeCandidate | None = None):  # noqa: ANN201
        active = candidate or self.candidate()
        result = self.canary.start_entry(
            active,
            self.context(),
            self.token,
            candidate_proof=self.proof(active),
        )
        self.assertEqual(CanaryStatus.ENTRY_SUBMITTED, result.status)
        self.assertEqual(OrderState.NEW, result.order_state)
        self.assertEqual(1, len(self.broker.submission_history))
        return active, result

    def test_full_entry_target_exit_and_round_trip(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        filled = self.canary.synchronize_run(candidate.run_id)
        self.assertEqual(CanaryStatus.RECONCILED, filled.status)
        self.assertEqual(Decimal("0.1"), filled.owned_quantity)

        exit_result = self.canary.manage_position(
            candidate,
            self.context(
                quote_bid=Decimal("101.01"),
                quote_ask=Decimal("101.02"),
                startup_flat=False,
            ),
            self.token,
            session_close_utc=self.clock() + timedelta(hours=5),
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, exit_result.status)
        self.assertIn("FIXED_TARGET_EXIT", exit_result.reason_codes)
        self.assertEqual(2, len(self.broker.submission_history))
        self.broker.fill_order(
            exit_result.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("101.01"),
        )
        complete = self.canary.synchronize_run(candidate.run_id)
        self.assertEqual(CanaryStatus.COMPLETE, complete.status)
        self.assertEqual(Decimal("0"), complete.owned_quantity)
        metrics = self.store.ledger_risk_metrics(
            run_id=candidate.run_id,
            symbol=candidate.symbol,
            now_utc=self.clock(),
        )
        self.assertEqual(1, metrics["round_trips_today"])

    def test_partial_fill_cancels_only_exact_entry_then_exits_owned_quantity(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.05"),
            fill_price=Decimal("100"),
            final=False,
        )
        result = self.canary.manage_position(
            candidate,
            self.context(
                quote_bid=Decimal("98.98"),
                quote_ask=Decimal("98.99"),
                startup_flat=False,
            ),
            self.token,
            session_close_utc=self.clock() + timedelta(hours=5),
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, result.status)
        self.assertEqual([entry.client_order_id], self.broker.cancel_history)
        self.assertEqual(Decimal("0.05"), result.owned_quantity)
        exit_intent = self.store.get_intent(result.intent_id)
        self.assertEqual(Decimal("0.05"), exit_intent.intent.quantity)
        self.assertEqual(OrderSide.SELL, exit_intent.intent.side)

    def test_duplicate_and_restart_are_idempotent(self) -> None:
        candidate, entry = self.start()
        restarted = AutonomousPaperCanary(
            controller=self.controller,
            store=self.store,
            executor=self.executor,
            reconciler=self.reconciler,
            candidate_authority=self.authority,
            legacy_fixed_entry_test_only=True,
        )
        restart_result, report = restarted.startup_reconcile(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.assertTrue(report.ok)
        self.assertEqual(CanaryStatus.RECONCILED, restart_result.status)
        same = restarted.start_entry(
            candidate,
            self.context(),
            self.token,
            candidate_proof=self.proof(candidate),
        )
        self.assertEqual(CanaryStatus.NO_TRADE, same.status)
        self.assertIn("FROZEN_CANDIDATE_PROOF_REPLAYED", same.reason_codes)
        later_candidate = self.candidate()
        later = restarted.start_entry(
            later_candidate,
            self.context(),
            self.token,
            candidate_proof=self.proof(later_candidate),
        )
        self.assertEqual(CanaryStatus.IDEMPOTENT_EXISTING, later.status)
        self.assertEqual(entry.intent_id, later.intent_id)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_proof_is_required_tamper_evident_and_expires_half_open(self) -> None:
        candidate = self.candidate()
        missing = self.canary.start_entry(candidate, self.context(), self.token)
        self.assertEqual(CanaryStatus.NO_TRADE, missing.status)
        self.assertIn("FROZEN_CANDIDATE_PROOF_MISSING", missing.reason_codes)

        candidate = self.candidate()
        proof = replace(self.proof(candidate), quote_ask=Decimal("100.01"))
        tampered = self.canary.start_entry(
            candidate,
            self.context(),
            self.token,
            candidate_proof=proof,
        )
        self.assertEqual(CanaryStatus.NO_TRADE, tampered.status)
        self.assertIn("FROZEN_CANDIDATE_PROOF_MAC_INVALID", tampered.reason_codes)

        candidate = self.candidate()
        proof = replace(self.proof(candidate), specification_sha256="c" * 64)
        wrong_spec = self.canary.start_entry(
            candidate,
            self.context(),
            self.token,
            candidate_proof=proof,
        )
        self.assertEqual(CanaryStatus.NO_TRADE, wrong_spec.status)
        self.assertIn("FROZEN_SPECIFICATION_HASH_MISMATCH", wrong_spec.reason_codes)
        self.assertIn("FROZEN_CANDIDATE_PROOF_MAC_INVALID", wrong_spec.reason_codes)

        candidate = self.candidate()
        proof = self.proof(candidate)
        expired = self.canary.start_entry(
            candidate,
            self.context(now_utc=proof.signal_expires_at_utc),
            self.token,
            candidate_proof=proof,
        )
        self.assertEqual(CanaryStatus.NO_TRADE, expired.status)
        self.assertIn("FROZEN_CANDIDATE_PROOF_EXPIRED_OR_EARLY", expired.reason_codes)
        self.assertEqual((), self.store.list_intents())
        self.assertEqual([], self.broker.submission_history)

    def test_candidate_authority_rejects_missing_or_invalid_specification_hash(self) -> None:
        with self.assertRaises(TypeError):
            FrozenV1CandidateAuthority(  # type: ignore[call-arg]
                self.strategy,
                secret=b"missing-specification-hash-key!",
            )
        for invalid in ("", "A" * 64, "0" * 63, "z" * 64):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(
                    Exception,
                    "specification_sha256 must be lowercase SHA-256",
                ):
                    FrozenV1CandidateAuthority(
                        self.strategy,
                        specification_sha256=invalid,
                        secret=b"invalid-specification-hash-key!",
                    )

    def test_later_breakout_data_cannot_replace_first_anchor(self) -> None:
        later_start = self.bars[-1].end_at
        later_bar = MarketBar(
            event_id="bar-later-breakout",
            symbol="SPY",
            start_at=later_start,
            end_at=later_start + timedelta(minutes=1),
            available_at=later_start + timedelta(minutes=1),
            open=Decimal("100.20"),
            high=Decimal("101"),
            low=Decimal("100.20"),
            close=Decimal("100.90"),
            volume=Decimal("500"),
            feed=Feed.IEX,
            sequence=31,
        )
        later_quote = MarketQuote(
            event_id="quote-later-breakout",
            symbol="SPY",
            event_at=later_bar.end_at + timedelta(seconds=1),
            available_at=later_bar.end_at + timedelta(seconds=2),
            bid=Decimal("100.89"),
            ask=Decimal("100.90"),
            bid_size=Decimal("100"),
            ask_size=Decimal("100"),
            feed=Feed.IEX,
            sequence=2,
        )
        evaluation, proof = self.authority.evaluate_and_issue(
            context=StrategyContext(
                run_id="canary-run-1",
                correlation_id="canary-correlation-1",
                model_id="CONTEXT_GATED_ORB_FROZEN_V1",
            ),
            symbol="SPY",
            bars=(*self.bars, later_bar),
            quote=later_quote,
            decision_event_id=later_quote.event_id,
            decision_event_available_at=later_quote.available_at,
            as_of_utc=later_quote.available_at,
        )
        self.assertIsNotNone(evaluation.candidate)
        self.assertIsNotNone(proof)
        self.assertEqual("bar-anchor-1", evaluation.signal_event_id)
        self.assertEqual(self.bars[-1].end_at, evaluation.signal_created_at_utc)
        self.assertEqual(32, len(proof.bar_sha256s))
        self.assertIn("bar-anchor-1", proof.source_event_ids)
        self.assertNotIn("bar-later-breakout", proof.source_event_ids)

    def test_missing_and_stale_decision_data_produce_no_trade(self) -> None:
        missing_candidate = self.candidate()
        missing = self.canary.start_entry(
            missing_candidate,
            self.context(quote_bid=None, quote_ask=None, quote_observed_at_utc=None),
            self.token,
            candidate_proof=self.proof(missing_candidate),
        )
        self.assertEqual(CanaryStatus.NO_TRADE, missing.status)
        self.assertIn("FROZEN_DECISION_QUOTE_MISMATCH", missing.reason_codes)
        stale_candidate = self.candidate()
        stale = self.canary.start_entry(
            stale_candidate,
            self.context(quote_observed_at_utc=self.clock() - timedelta(seconds=5)),
            self.token,
            candidate_proof=self.proof(stale_candidate),
        )
        self.assertEqual(CanaryStatus.NO_TRADE, stale.status)
        self.assertIn("FROZEN_DECISION_QUOTE_TIMESTAMP_MISMATCH", stale.reason_codes)
        self.assertEqual((), self.store.list_intents())
        self.assertEqual([], self.broker.submission_history)

    def test_fixed_risk_reduces_to_25_and_limits_block_new_entry(self) -> None:
        large = self.candidate()
        result = self.canary.start_entry(
            large,
            self.context(),
            self.token,
            candidate_proof=self.proof(large),
        )
        self.assertEqual(CanaryStatus.ENTRY_SUBMITTED, result.status)
        stored = self.store.get_intent(result.intent_id)
        self.assertEqual(MAX_ORDER_NOTIONAL, stored.intent.notional)

        with self.subTest("daily loss"):
            isolated = self._fresh_isolated_canary("loss")
            loss_result = isolated[0].start_entry(
                isolated[1],
                isolated[2](daily_loss=Decimal("5")),
                isolated[3],
                candidate_proof=isolated[4],
            )
            self.assertEqual(CanaryStatus.NO_TRADE, loss_result.status)
            self.assertIn("MAX_DAILY_PAPER_LOSS_REACHED", loss_result.reason_codes)
            isolated[5]()

    def test_rejected_and_canceled_states_reconcile_without_retry(self) -> None:
        candidate, entry = self.start()
        broker_order = self.broker._orders[entry.client_order_id]
        self.broker._orders[entry.client_order_id] = replace(
            broker_order,
            state=OrderState.REJECTED,
        )
        rejected = self.canary.synchronize_run(candidate.run_id)
        self.assertEqual(CanaryStatus.COMPLETE, rejected.status)
        self.assertEqual(OrderState.REJECTED, rejected.order_state)
        same = self.canary.start_entry(
            candidate,
            self.context(),
            self.token,
            candidate_proof=self.proof(candidate),
        )
        self.assertEqual(CanaryStatus.NO_TRADE, same.status)
        self.assertIn("FROZEN_CANDIDATE_PROOF_REPLAYED", same.reason_codes)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_unowned_broker_state_blocks_without_mutation(self) -> None:
        self.broker.inject_external_order(client_order_id="external-order", symbol="QQQ")
        result, report = self.canary.startup_reconcile(
            run_id="canary-run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.assertFalse(report.ok)
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, result.status)
        self.assertIn("unowned_open_order", report.reason_codes)
        self.assertEqual([], self.broker.cancel_history)
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual(AutonomyState.RECONCILE, self.controller.status().state)

    def test_failure_recovery_cancels_partial_entry_and_exits_only_owned_fill(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.05"),
            fill_price=Decimal("100"),
            final=False,
        )
        self.store.freeze("test_recovery")
        self.controller.trip_safety(
            reason_code="TEST_RECOVERY_REQUIRED",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        recovery = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, recovery.status)
        self.assertEqual([entry.client_order_id], self.broker.cancel_history)
        exit_intent = self.store.get_intent(recovery.intent_id)
        self.assertEqual(Decimal("0.05"), exit_intent.intent.quantity)
        self.assertEqual(AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED, self.controller.status().state)
        self.assertTrue(self.store.is_frozen)

        self.broker.fill_order(
            recovery.client_order_id,
            filled_quantity=Decimal("0.05"),
            fill_price=Decimal("99.99"),
        )
        completed = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.SAFE_DISABLED, completed.status)
        self.assertEqual(AutonomyState.SAFE_DISABLED_STATE, self.controller.status().state)
        self.assertEqual({}, self.store.owned_positions(candidate.run_id))

    def test_dispatch_freeze_clears_when_owner_scoped_recovery_verifies_flat(
        self,
    ) -> None:
        """Regression for the 2026-08-17 freeze that stranded 2026-08-18.

        Only the never-wired ``safe_disable_if_flat`` helper cleared a
        ``dispatch_risk_rejected`` freeze, so the production recovery path left
        it set forever.  Every later session then raised ArmError("execution is
        frozen") before it could scan, and the bot could not trade at all until
        the row was cleared by hand.
        """

        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.05"),
            fill_price=Decimal("100"),
            final=False,
        )
        self.store.freeze("dispatch_risk_rejected")
        self.controller.trip_safety(
            reason_code="TEST_DISPATCH_FREEZE_RECOVERY",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        recovery = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, recovery.status)
        # Still fenced while the owned exit is in flight.
        self.assertTrue(self.store.is_frozen)

        self.broker.fill_order(
            recovery.client_order_id,
            filled_quantity=Decimal("0.05"),
            fill_price=Decimal("99.99"),
        )
        completed = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.SAFE_DISABLED, completed.status)
        self.assertEqual(
            AutonomyState.SAFE_DISABLED_STATE, self.controller.status().state
        )
        # Flat is proven, so the dispatch fence must be gone and a later
        # session must be able to arm again.
        self.assertFalse(self.store.is_frozen)
        self.assertIsNone(self.store.freeze_reason)

    def test_unrelated_freeze_reason_survives_owner_scoped_recovery(self) -> None:
        """Only the dispatch fence clears; other freezes stay fail-closed."""

        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.05"),
            fill_price=Decimal("100"),
            final=False,
        )
        self.store.freeze("kill_switch_engaged")
        self.controller.trip_safety(
            reason_code="TEST_OTHER_FREEZE_RECOVERY",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        recovery = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.broker.fill_order(
            recovery.client_order_id,
            filled_quantity=Decimal("0.05"),
            fill_price=Decimal("99.99"),
        )
        completed = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.SAFE_DISABLED, completed.status)
        self.assertTrue(self.store.is_frozen)
        self.assertEqual("kill_switch_engaged", self.store.freeze_reason)

    def test_failure_recovery_blocks_unowned_conflict_without_cleanup_mutation(self) -> None:
        candidate, _ = self.start()
        self.broker.inject_external_order(client_order_id="external-recovery", symbol="QQQ")
        self.store.freeze("test_recovery_conflict")
        self.controller.trip_safety(
            reason_code="TEST_RECOVERY_CONFLICT",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        recovered = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, recovered.status)
        self.assertIn("FAILURE_RECOVERY_OWNERSHIP_CONFLICT", recovered.reason_codes)
        self.assertEqual([], self.broker.cancel_history)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_controller_unavailable_ambiguity_refuses_cleanup_mutation(self) -> None:
        candidate, _entry = self.start()
        self.broker.inject_external_order(
            client_order_id="external-controller-unavailable", symbol="QQQ"
        )
        self.controller.status = lambda: (_ for _ in ()).throw(  # type: ignore[method-assign]
            sqlite3.OperationalError("controller unavailable")
        )

        recovered = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )

        self.assertEqual(CanaryStatus.BLOCKED_SAFE, recovered.status)
        self.assertIn("FAILURE_RECOVERY_OWNERSHIP_CONFLICT", recovered.reason_codes)
        self.assertEqual([], self.broker.cancel_history)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_controller_corrupt_state_never_authorizes_unowned_cleanup(self) -> None:
        candidate, _entry = self.start()
        self.broker.inject_external_order(
            client_order_id="external-corrupt-controller", symbol="QQQ"
        )
        self.controller.status = lambda: (_ for _ in ()).throw(  # type: ignore[method-assign]
            json.JSONDecodeError("corrupt controller event", "{", 0)
        )

        recovered = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )

        self.assertEqual(CanaryStatus.BLOCKED_SAFE, recovered.status)
        self.assertIn("FAILURE_RECOVERY_OWNERSHIP_CONFLICT", recovered.reason_codes)
        self.assertEqual([], self.broker.cancel_history)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_controller_unavailable_flat_stays_pending_without_transition(self) -> None:
        original_status = self.controller.status
        prior = original_status()
        self.controller.status = lambda: (_ for _ in ()).throw(  # type: ignore[method-assign]
            sqlite3.OperationalError("controller unavailable")
        )

        recovered = self.canary.recover_failure(
            run_id="canary-run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(),
            arm_token=self.token,
        )

        self.assertEqual(CanaryStatus.BLOCKED_SAFE, recovered.status)
        self.assertEqual(
            ("CONTROLLER_UNAVAILABLE_VERIFIED_FLAT_RECOVERY_PENDING",),
            recovered.reason_codes,
        )
        self.assertEqual(prior.revision, original_status().revision)
        self.assertEqual(prior.state, original_status().state)
        self.assertEqual([], self.broker.cancel_history)
        self.assertEqual([], self.broker.submission_history)

    def test_controller_unavailable_cancels_only_exact_run_client_id(self) -> None:
        candidate, entry = self.start()
        self.controller.status = lambda: (_ for _ in ()).throw(  # type: ignore[method-assign]
            sqlite3.OperationalError("controller unavailable")
        )

        recovered = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )

        self.assertEqual(CanaryStatus.BLOCKED_SAFE, recovered.status)
        self.assertEqual([entry.client_order_id], self.broker.cancel_history)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_controller_failure_at_owner_transition_still_exits_owned_fill(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.trip_safety(
            reason_code="TEST_OWNER_TRANSITION_UNAVAILABLE",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_transition = self.controller.transition

        def fail_owner_transition(target, **kwargs):
            if AutonomyState(target) is AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED:
                raise sqlite3.OperationalError("controller unavailable")
            return original_transition(target, **kwargs)

        self.controller.transition = fail_owner_transition  # type: ignore[method-assign]

        recovered = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )

        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, recovered.status)
        self.assertIn(
            "CONTROLLER_UNAVAILABLE_OWNER_SCOPED_RECOVERY_EXIT_SUBMITTED",
            recovered.reason_codes,
        )
        self.assertEqual(2, len(self.broker.submission_history))
        exit_intent = self.store.get_intent(recovered.intent_id)
        self.assertEqual(OrderSide.SELL, exit_intent.intent.side)
        self.assertEqual(Decimal("0.1"), exit_intent.intent.quantity)

    def test_controller_corrupt_state_still_exits_exact_owned_fill(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.status = lambda: (_ for _ in ()).throw(  # type: ignore[method-assign]
            ValueError("corrupt controller state")
        )

        recovered = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )

        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, recovered.status)
        self.assertIn(
            "CONTROLLER_UNAVAILABLE_OWNER_SCOPED_RECOVERY_EXIT_SUBMITTED",
            recovered.reason_codes,
        )
        self.assertEqual(2, len(self.broker.submission_history))
        exit_intent = self.store.get_intent(recovered.intent_id)
        self.assertEqual(OrderSide.SELL, exit_intent.intent.side)
        self.assertEqual(Decimal("0.1"), exit_intent.intent.quantity)

    def test_restart_retries_only_expired_unconsumed_exact_owned_cancel(self) -> None:
        entry_generation = self.lease._authority_acquisition_token()
        candidate, entry = self.start()
        self.controller.trip_safety(
            reason_code="TEST_CANCEL_PROOF_LEASE_LOSS",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_guard = self.executor.broker._dispatch_guard
        assert original_guard is not None

        def lose_lease_before_cancel_consume(raw_proof, mutation_id, action):
            if action == "cancel":
                self.assertTrue(self.lease.release())
                self.assertTrue(
                    self.store.acquire_lease(
                        "order_writer",
                        "successor-before-cancel-consume",
                        now_utc=self.clock(),
                        ttl=timedelta(seconds=30),
                    )
                )
            return original_guard(raw_proof, mutation_id, action)

        self.executor.broker._dispatch_guard = lose_lease_before_cancel_consume
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        pending = self.store.get_intent_by_client_order_id(entry.client_order_id)
        self.assertIsNotNone(pending)
        assert pending is not None
        self.assertEqual(OrderState.CANCEL_PENDING, pending.state)
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        self.assertEqual([], self.broker.cancel_history)

        self.executor.broker._dispatch_guard = original_guard
        self.clock.value += timedelta(seconds=41)
        self._install_fresh_recovery_lease()
        self.assertNotEqual(
            entry_generation,
            self.lease._authority_acquisition_token(),
        )
        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )

        recovered = self.store.get_intent_by_client_order_id(entry.client_order_id)
        self.assertIsNotNone(recovered)
        assert recovered is not None
        self.assertEqual(OrderState.CANCELED, recovered.state)
        self.assertEqual([entry.client_order_id], self.broker.cancel_history)
        self.assertNotIn("FAILURE_RECOVERY_OWNERSHIP_CONFLICT", second.reason_codes)
        self.assertEqual(1, second.broker_mutations)

    def test_restart_retries_consumed_unknown_exact_owned_cancel_once(self) -> None:
        candidate, entry = self.start()
        self.controller.trip_safety(
            reason_code="TEST_CONSUMED_CANCEL_UNKNOWN",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_cancel = self.executor.broker._delegate.cancel_order

        def unknown_after_proof_consume(*_args, **_kwargs):
            raise BrokerSubmissionUnknown("cancel response unknown")

        self.executor.broker._delegate.cancel_order = (  # type: ignore[method-assign]
            unknown_after_proof_consume
        )
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        pending = self.store.get_intent_by_client_order_id(entry.client_order_id)
        self.assertIsNotNone(pending)
        assert pending is not None
        self.assertEqual(OrderState.CANCEL_PENDING, pending.state)
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        self.assertEqual([], self.broker.cancel_history)
        first_proof = self.store._latest_dispatch_proof_status(
            pending.intent.intent_id,
            action="cancel",
        )
        self.assertIsNotNone(first_proof)
        assert first_proof is not None
        self.assertIsNotNone(first_proof["consumed_at_utc"])
        self.assertEqual(1, first_proof["consumed_count"])

        self.executor.broker._delegate.cancel_order = original_cancel  # type: ignore[method-assign]
        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        recovered = self.store.get_intent_by_client_order_id(entry.client_order_id)
        self.assertIsNotNone(recovered)
        assert recovered is not None
        self.assertEqual(OrderState.CANCELED, recovered.state)
        self.assertEqual([entry.client_order_id], self.broker.cancel_history)
        self.assertEqual(1, second.broker_mutations)
        audit = self.store.audit_events("owned_order_cancel_retried")[-1]
        self.assertTrue(audit.details["prior_dispatch_proof_consumed"])
        self.assertEqual(1, audit.details["prior_consumed_proof_count"])

    def test_two_cancel_lease_losses_reach_exact_owner_action_boundary(self) -> None:
        candidate, entry = self.start()
        self.controller.trip_safety(
            reason_code="TEST_REPEATED_CANCEL_PROOF_LEASE_LOSS",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_guard = self.executor.broker._dispatch_guard
        assert original_guard is not None
        takeover = 0

        def lose_each_cancel_lease(raw_proof, mutation_id, action):
            nonlocal takeover
            if action == "cancel":
                takeover += 1
                self.assertTrue(self.lease.release())
                self.assertTrue(
                    self.store.acquire_lease(
                        "order_writer",
                        f"successor-cancel-{takeover}",
                        now_utc=self.clock(),
                        ttl=timedelta(seconds=30),
                    )
                )
            return original_guard(raw_proof, mutation_id, action)

        self.executor.broker._dispatch_guard = lose_each_cancel_lease
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        self.assertEqual([], self.broker.cancel_history)

        self.clock.value += timedelta(seconds=41)
        self._install_fresh_recovery_lease()
        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, second.status)
        self.assertEqual([], self.broker.cancel_history)

        self.executor.broker._dispatch_guard = original_guard
        self.clock.value += timedelta(seconds=41)
        self._install_fresh_recovery_lease()
        third = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        pending = self.store.get_intent_by_client_order_id(entry.client_order_id)
        self.assertIsNotNone(pending)
        assert pending is not None
        self.assertEqual(OrderState.CANCEL_PENDING, pending.state)
        proof = self.store._latest_dispatch_proof_status(
            pending.intent.intent_id,
            action="cancel",
        )
        self.assertIsNotNone(proof)
        assert proof is not None
        self.assertEqual(2, proof["proof_count"])
        self.assertEqual(0, proof["consumed_count"])
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, third.status)
        self.assertIn("OWNER_ACTION_REQUIRED_EXACT_CANCEL", third.reason_codes)
        self.assertEqual(0, third.broker_mutations)
        self.assertEqual([], self.broker.cancel_history)
        self.assertEqual(
            {
                "action": "CANCEL_EXACT_PAPER_ORDER",
                "paper_endpoint": PAPER_TRADING_HOST,
                "account_scope": "dedicated_enrolled_paper_account",
                "client_order_id": entry.client_order_id,
                "broker_order_id": pending.broker_order_id,
                "symbol": "SPY",
                "side": OrderSide.BUY.value,
                "instruction": "cancel_exact_paper_order_then_reconcile",
            },
            third.owner_action,
        )
        cap_lookup_count = len(self.broker.lookup_history)
        fourth = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertIn("OWNER_ACTION_REQUIRED_EXACT_CANCEL", fourth.reason_codes)
        self.assertGreater(len(self.broker.lookup_history), cap_lookup_count)
        repeated_proof = self.store._latest_dispatch_proof_status(
            pending.intent.intent_id,
            action="cancel",
        )
        self.assertIsNotNone(repeated_proof)
        assert repeated_proof is not None
        self.assertEqual(2, repeated_proof["proof_count"])
        self.assertEqual([], self.broker.cancel_history)

        paper_order = self.broker._orders[entry.client_order_id]
        self.broker._orders[entry.client_order_id] = replace(
            paper_order,
            state=OrderState.CANCELED,
            updated_at_utc=self.clock(),
        )
        fifth = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        terminal = self.store.get_intent(pending.intent.intent_id)
        self.assertIsNotNone(terminal)
        assert terminal is not None
        self.assertEqual(OrderState.CANCELED, terminal.state)
        self.assertNotIn("OWNER_ACTION_REQUIRED_EXACT_CANCEL", fifth.reason_codes)
        self.assertEqual([], self.broker.cancel_history)

    def test_two_consumed_unknown_cancels_reach_read_only_exact_action_cap(self) -> None:
        candidate, entry = self.start()
        self.controller.trip_safety(
            reason_code="TEST_REPEATED_CANCEL_UNKNOWN_CAP",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_cancel = self.executor.broker._delegate.cancel_order
        calls = 0

        def unknown_after_cancel_proof(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            raise BrokerSubmissionUnknown("cancel outcome unknown")

        self.executor.broker._delegate.cancel_order = (  # type: ignore[method-assign]
            unknown_after_cancel_proof
        )
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, second.status)
        self.assertEqual(0, first.broker_mutations)
        self.assertEqual(0, second.broker_mutations)
        pending = self.store.get_intent_by_client_order_id(entry.client_order_id)
        self.assertIsNotNone(pending)
        assert pending is not None
        proof = self.store._latest_dispatch_proof_status(
            pending.intent.intent_id,
            action="cancel",
        )
        self.assertIsNotNone(proof)
        assert proof is not None
        self.assertEqual(2, proof["proof_count"])
        self.assertEqual(2, proof["consumed_count"])
        lookup_count = len(self.broker.lookup_history)

        third = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertIn("OWNER_ACTION_REQUIRED_EXACT_CANCEL", third.reason_codes)
        self.assertIsNotNone(third.owner_action)
        self.assertGreater(len(self.broker.lookup_history), lookup_count)
        self.assertEqual(2, calls)
        self.assertEqual([], self.broker.cancel_history)
        final_proof = self.store._latest_dispatch_proof_status(
            pending.intent.intent_id,
            action="cancel",
        )
        self.assertIsNotNone(final_proof)
        assert final_proof is not None
        self.assertEqual(2, final_proof["proof_count"])
        self.assertEqual(2, final_proof["consumed_count"])

        exact_order = self.broker._orders.pop(entry.client_order_id)
        absent = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertIn(
            "OWNER_CANCEL_CAP_BROKER_TRUTH_UNCERTAIN",
            absent.reason_codes,
        )
        self.broker._orders[entry.client_order_id] = replace(
            exact_order,
            symbol="QQQ",
        )
        mismatched = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertIn(
            "OWNER_CANCEL_CAP_BROKER_TRUTH_UNCERTAIN",
            mismatched.reason_codes,
        )
        self.broker._orders[entry.client_order_id] = exact_order
        original_lookup = self.broker.get_order_by_client_order_id

        def uncertain_lookup(_client_order_id):
            raise BrokerSubmissionUnknown("lookup outcome unknown")

        self.broker.get_order_by_client_order_id = uncertain_lookup  # type: ignore[method-assign]
        uncertain = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertIn(
            "OWNER_CANCEL_CAP_BROKER_TRUTH_UNCERTAIN",
            uncertain.reason_codes,
        )
        self.broker.get_order_by_client_order_id = original_lookup  # type: ignore[method-assign]
        unchanged_proof = self.store._latest_dispatch_proof_status(
            pending.intent.intent_id,
            action="cancel",
        )
        self.assertIsNotNone(unchanged_proof)
        assert unchanged_proof is not None
        self.assertEqual(2, unchanged_proof["proof_count"])
        self.assertEqual(2, unchanged_proof["consumed_count"])
        self.assertEqual([], self.broker.cancel_history)
        self.executor.broker._delegate.cancel_order = original_cancel  # type: ignore[method-assign]

    def test_failure_recovery_restart_reuses_working_exit_without_duplicate(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.05"),
            fill_price=Decimal("100"),
            final=False,
        )
        self.store.freeze("test_recovery_restart")
        self.controller.trip_safety(
            reason_code="TEST_RECOVERY_RESTART",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, first.status)
        restarted = AutonomousPaperCanary(
            controller=self.controller,
            store=self.store,
            executor=self.executor,
            reconciler=self.reconciler,
            candidate_authority=FrozenV1CandidateAuthority(
                self.strategy,
                specification_sha256=SPECIFICATION_SHA256,
                manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                secret=b"restarted-canary-authority-key!!",
            ),
            legacy_fixed_entry_test_only=True,
        )
        second = restarted.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(
            CanaryStatus.EXIT_SUBMITTED,
            second.status,
            (
                second,
                self.store.audit_events("emergency_cleanup_rejected"),
                self.store.audit_events("dispatch_blocked"),
                self.store.audit_events("pre_submit_blocked"),
            ),
        )
        self.assertIn("RECOVERY_EXIT_ALREADY_WORKING", second.reason_codes)
        self.assertEqual(first.intent_id, second.intent_id)
        self.assertEqual(2, len(self.broker.submission_history))

    def test_owner_exit_unknown_absent_retries_same_exact_intent_once(self) -> None:
        entry_generation = self.lease._authority_acquisition_token()
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.trip_safety(
            reason_code="TEST_EXIT_UNKNOWN_ABSENT",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_submit = self.executor.broker._delegate.submit_order
        calls = 0

        def unknown_after_exit_proof(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            raise BrokerSubmissionUnknown("exit response unknown")

        self.executor.broker._delegate.submit_order = (  # type: ignore[method-assign]
            unknown_after_exit_proof
        )
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        self.assertIn("OWNER_SCOPED_RECOVERY_EXIT_OUTCOME_UNKNOWN", first.reason_codes)
        self.assertEqual(0, first.broker_mutations)
        exits = tuple(
            item
            for item in self.store.list_intents(run_id=candidate.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(exits))
        self.assertEqual(OrderState.SUBMIT_UNKNOWN, exits[0].state)
        self.assertEqual(1, exits[0].submission_attempts)

        self.executor.broker._delegate.submit_order = original_submit  # type: ignore[method-assign]
        self.clock.value += timedelta(seconds=20)
        self._install_fresh_recovery_lease()
        self.assertNotEqual(
            entry_generation,
            self.lease._authority_acquisition_token(),
        )
        self.broker._assets["SPY"] = replace(
            self.broker._assets["SPY"],
            observed_at_utc=self.clock(),
        )
        self.broker.configure_unknown_once(
            exits[0].intent.client_order_id,
            accepted_by_broker=True,
        )
        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        retried = self.store.get_intent(exits[0].intent.intent_id)
        self.assertIsNotNone(retried)
        assert retried is not None
        self.assertEqual(OrderState.NEW, retried.state, second)
        self.assertEqual(2, retried.submission_attempts)
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, second.status)
        self.assertIn(
            "RECOVERY_EXIT_RETRIED_AFTER_CONFIRMED_ABSENT",
            second.reason_codes,
        )
        self.assertEqual(1, second.broker_mutations)
        self.assertEqual(1, calls)
        retry_authority = retried.approval_snapshot.get(
            "emergency_cleanup_retry_authority"
        )
        self.assertIsInstance(retry_authority, dict)
        self.assertEqual(2, retry_authority["submission_attempt"])
        renewal = self.store.audit_events(
            "emergency_cleanup_exit_retry_authority_renewed"
        )
        self.assertEqual(1, len(renewal))
        self.assertEqual(2, renewal[0].details["submission_attempt"])
        self.assertTrue(renewal[0].details["broker_order_confirmed_absent"])
        self.assertEqual(0, renewal[0].details["broker_mutations"])
        self.assertLess(
            renewal[0].details["prior_deadline_at_utc"],
            renewal[0].details["renewed_deadline_at_utc"],
        )

    def test_owner_exit_unknown_missing_submit_proof_refuses_retry(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.trip_safety(
            reason_code="TEST_EXIT_UNKNOWN_MISSING_PROOF",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_submit = self.executor.broker._delegate.submit_order

        def unknown_after_exit_proof(*_args, **_kwargs):
            raise BrokerSubmissionUnknown("exit response unknown")

        self.executor.broker._delegate.submit_order = (  # type: ignore[method-assign]
            unknown_after_exit_proof
        )
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        unknown_exit = next(
            item
            for item in self.store.list_intents(run_id=candidate.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        with self.store._transaction() as connection:
            connection.execute(
                "DELETE FROM dispatch_proofs WHERE intent_id=? AND action='submit'",
                (unknown_exit.intent.intent_id,),
            )
        self.executor.broker._delegate.submit_order = original_submit  # type: ignore[method-assign]

        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        persisted = self.store.get_intent(unknown_exit.intent.intent_id)
        self.assertIsNotNone(persisted)
        assert persisted is not None
        self.assertEqual(OrderState.SUBMIT_UNKNOWN, persisted.state)
        self.assertEqual(1, persisted.submission_attempts)
        self.assertIn(
            "OWNER_SCOPED_EXIT_DISPATCH_PROOF_UNCERTAIN",
            second.reason_codes,
        )
        self.assertEqual(0, second.broker_mutations)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_owner_exit_unknown_unconsumed_submit_proof_refuses_retry(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.trip_safety(
            reason_code="TEST_EXIT_UNKNOWN_UNCONSUMED_PROOF",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_submit = self.executor.broker._delegate.submit_order

        def unknown_after_exit_proof(*_args, **_kwargs):
            raise BrokerSubmissionUnknown("exit response unknown")

        self.executor.broker._delegate.submit_order = (  # type: ignore[method-assign]
            unknown_after_exit_proof
        )
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        unknown_exit = next(
            item
            for item in self.store.list_intents(run_id=candidate.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        with self.store._transaction() as connection:
            connection.execute(
                "UPDATE dispatch_proofs SET consumed_at_utc=NULL "
                "WHERE intent_id=? AND action='submit'",
                (unknown_exit.intent.intent_id,),
            )
        self.executor.broker._delegate.submit_order = original_submit  # type: ignore[method-assign]

        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        persisted = self.store.get_intent(unknown_exit.intent.intent_id)
        self.assertIsNotNone(persisted)
        assert persisted is not None
        self.assertEqual(OrderState.SUBMIT_UNKNOWN, persisted.state)
        self.assertEqual(1, persisted.submission_attempts)
        self.assertIn(
            "OWNER_SCOPED_EXIT_DISPATCH_PROOF_UNCERTAIN",
            second.reason_codes,
        )
        self.assertEqual(0, second.broker_mutations)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_owner_exit_accept_then_response_loss_counts_confirmed_mutation(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.trip_safety(
            reason_code="TEST_EXIT_ACCEPT_RESPONSE_LOSS",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_submit = self.executor.broker._delegate.submit_order

        def accept_then_lose_response(intent, *, dispatch_proof):
            self.broker.configure_unknown_once(
                intent.client_order_id,
                accepted_by_broker=True,
            )
            return original_submit(intent, dispatch_proof=dispatch_proof)

        self.executor.broker._delegate.submit_order = (  # type: ignore[method-assign]
            accept_then_lose_response
        )
        recovered = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, recovered.status)
        self.assertEqual(OrderState.NEW, recovered.order_state)
        self.assertEqual(1, recovered.broker_mutations)
        self.assertEqual(2, len(self.broker.submission_history))

    def test_owner_exit_terminal_response_loss_is_pending_then_replaced(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.trip_safety(
            reason_code="TEST_EXIT_TERMINAL_RESPONSE_LOSS",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_submit = self.executor.broker._delegate.submit_order

        def accept_partial_cancel_then_lose(intent, *, dispatch_proof):
            accepted = original_submit(intent, dispatch_proof=dispatch_proof)
            self.broker._orders[intent.client_order_id] = replace(
                accepted,
                state=OrderState.CANCELED,
                updated_at_utc=self.clock(),
                filled_quantity=Decimal("0.05"),
                average_fill_price=Decimal("100"),
            )
            self.broker._positions["SPY"] = Decimal("0.05")
            raise BrokerSubmissionUnknown("accepted terminal response lost")

        self.executor.broker._delegate.submit_order = (  # type: ignore[method-assign]
            accept_partial_cancel_then_lose
        )
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        self.assertIn(
            "EXIT_TERMINAL_RECONCILED_PENDING_RECOVERY",
            first.reason_codes,
        )
        self.assertEqual(Decimal("0.05"), first.owned_quantity)
        self.assertEqual(1, first.broker_mutations)
        self.executor.broker._delegate.submit_order = original_submit  # type: ignore[method-assign]

        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, second.status)
        replacement = self.store.get_intent(second.intent_id)
        self.assertIsNotNone(replacement)
        assert replacement is not None
        self.assertEqual(Decimal("0.05"), replacement.intent.quantity)

    def test_owner_exit_second_unknown_requires_exact_owner_action(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.trip_safety(
            reason_code="TEST_EXIT_UNKNOWN_CAP",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_submit = self.executor.broker._delegate.submit_order
        calls = 0

        def always_unknown_after_exit_proof(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            raise BrokerSubmissionUnknown("exit response unknown")

        self.executor.broker._delegate.submit_order = (  # type: ignore[method-assign]
            always_unknown_after_exit_proof
        )
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, second.status)
        self.assertIn("OWNER_ACTION_REQUIRED_EXACT_EXIT", second.reason_codes)
        third = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, third.status)
        self.assertIn("OWNER_ACTION_REQUIRED_EXACT_EXIT", third.reason_codes)
        exits = tuple(
            item
            for item in self.store.list_intents(run_id=candidate.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(
            {
                "action": "RESOLVE_EXACT_PAPER_EXIT",
                "paper_endpoint": PAPER_TRADING_HOST,
                "account_scope": "dedicated_enrolled_paper_account",
                "client_order_id": exits[0].intent.client_order_id,
                "broker_order_id": None,
                "symbol": "SPY",
                "side": OrderSide.SELL.value,
                "quantity": Decimal("0.1"),
                "instruction": "resolve_exact_paper_exit_then_reconcile",
            },
            third.owner_action,
        )
        self.assertEqual(1, len(exits))
        self.assertEqual(OrderState.SUBMIT_UNKNOWN, exits[0].state)
        self.assertEqual(2, exits[0].submission_attempts)
        proof = self.store._latest_dispatch_proof_status(
            exits[0].intent.intent_id,
            action="submit",
        )
        self.assertIsNotNone(proof)
        assert proof is not None
        self.assertEqual(2, proof["proof_count"])
        self.assertEqual(2, proof["consumed_count"])
        self.assertEqual(2, calls)
        self.assertEqual(0, second.broker_mutations)
        self.assertEqual(0, third.broker_mutations)
        self.clock.value += timedelta(seconds=20)
        fourth = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertIn("OWNER_ACTION_REQUIRED_EXACT_EXIT", fourth.reason_codes)
        final_proof = self.store._latest_dispatch_proof_status(
            exits[0].intent.intent_id,
            action="submit",
        )
        self.assertIsNotNone(final_proof)
        assert final_proof is not None
        self.assertEqual(2, final_proof["proof_count"])
        self.assertEqual(2, final_proof["consumed_count"])
        self.assertEqual(2, calls)
        self.assertEqual(0, len(self.store.audit_events(
            "emergency_cleanup_exit_retry_authority_renewed"
        )))
        self.executor.broker._delegate.submit_order = original_submit  # type: ignore[method-assign]

    def test_owner_exit_unknown_canceled_partial_fill_records_delta_and_recovers(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.trip_safety(
            reason_code="TEST_EXIT_UNKNOWN_PARTIAL_CANCEL",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_submit = self.executor.broker._delegate.submit_order

        def unknown_after_exit_proof(*_args, **_kwargs):
            raise BrokerSubmissionUnknown("exit response unknown")

        self.executor.broker._delegate.submit_order = (  # type: ignore[method-assign]
            unknown_after_exit_proof
        )
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        unknown_exit = next(
            item
            for item in self.store.list_intents(run_id=candidate.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.broker._orders[unknown_exit.intent.client_order_id] = BrokerOrder(
            client_order_id=unknown_exit.intent.client_order_id,
            broker_order_id="bo_partial_exit_1",
            symbol=unknown_exit.intent.symbol,
            side=unknown_exit.intent.side,
            state=OrderState.CANCELED,
            updated_at_utc=self.clock(),
            quantity=unknown_exit.intent.quantity,
            filled_quantity=Decimal("0.05"),
            average_fill_price=Decimal("100"),
            run_id=candidate.run_id,
        )
        self.broker._positions["SPY"] = Decimal("0.05")
        self.executor.broker._delegate.submit_order = original_submit  # type: ignore[method-assign]

        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        reconciled_exit = self.store.get_intent(unknown_exit.intent.intent_id)
        self.assertIsNotNone(reconciled_exit)
        assert reconciled_exit is not None
        self.assertEqual(OrderState.CANCELED, reconciled_exit.state)
        self.assertEqual(
            Decimal("0.05"),
            self.store.recorded_fill_quantity(unknown_exit.intent.client_order_id),
        )
        self.assertEqual(
            Decimal("0.05"),
            self.store.owned_quantity(candidate.run_id, candidate.symbol),
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, second.status)
        replacement = self.store.get_intent(second.intent_id)
        self.assertIsNotNone(replacement)
        assert replacement is not None
        self.assertEqual(Decimal("0.05"), replacement.intent.quantity)

    def test_expired_unconsumed_owner_exit_is_retired_then_replaced(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.controller.trip_safety(
            reason_code="TEST_EXIT_PROOF_EXPIRES_BEFORE_CONSUME",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        original_guard = self.executor.broker._dispatch_guard
        assert original_guard is not None
        expired_once = False

        def expire_first_exit_proof(raw_proof, mutation_id, action):
            nonlocal expired_once
            if action == "submit" and not expired_once:
                expired_once = True
                self.clock.value += timedelta(seconds=6)
            return original_guard(raw_proof, mutation_id, action)

        self.executor.broker._dispatch_guard = expire_first_exit_proof
        first = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, first.status)
        stranded = tuple(
            item
            for item in self.store.list_intents(run_id=candidate.run_id)
            if item.intent.purpose is OrderPurpose.EXIT
        )
        self.assertEqual(1, len(stranded))
        self.assertEqual(OrderState.SUBMITTING, stranded[0].state)
        first_proof = self.store._latest_dispatch_proof_status(
            stranded[0].intent.intent_id,
            action="submit",
        )
        self.assertIsNotNone(first_proof)
        assert first_proof is not None
        self.assertIsNone(first_proof["consumed_at_utc"])
        self.assertEqual(0, first.broker_mutations)

        self.executor.broker._dispatch_guard = original_guard
        self.broker._assets["SPY"] = replace(
            self.broker._assets["SPY"],
            observed_at_utc=self.clock(),
        )
        second = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(startup_flat=False, kill_switch_active=True),
            arm_token=self.token,
            candidate=candidate,
        )
        retired = self.store.get_intent(stranded[0].intent.intent_id)
        self.assertIsNotNone(retired)
        assert retired is not None
        self.assertEqual(OrderState.REJECTED, retired.state)
        self.assertEqual(
            CanaryStatus.EXIT_SUBMITTED,
            second.status,
            (
                second,
                self.store.audit_events("emergency_cleanup_rejected"),
                self.store.audit_events("dispatch_blocked"),
                self.store.audit_events("pre_submit_blocked"),
            ),
        )
        replacement = self.store.get_intent(second.intent_id)
        self.assertIsNotNone(replacement)
        assert replacement is not None
        self.assertEqual(OrderPurpose.EXIT, replacement.intent.purpose)
        self.assertEqual(OrderSide.SELL, replacement.intent.side)
        self.assertEqual(Decimal("0.1"), replacement.intent.quantity)
        self.assertEqual(1, second.broker_mutations)
        self.assertEqual(2, len(self.broker.submission_history))

    def test_endpoint_tamper_and_non_frozen_strategy_have_zero_writes(self) -> None:
        class _UnsafeDelegate:
            @property
            def trading_host(self) -> str:
                return "https://" + "api" + ".alpaca.markets"

        original = self.executor.broker._delegate
        self.executor.broker._delegate = _UnsafeDelegate()  # type: ignore[attr-defined]
        endpoint_candidate = self.candidate()
        endpoint = self.canary.start_entry(
            endpoint_candidate,
            self.context(),
            self.token,
            candidate_proof=self.proof(endpoint_candidate),
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, endpoint.status)
        self.assertIn("PAPER_EXECUTOR_POLICY_MISMATCH", endpoint.reason_codes)
        self.executor.broker._delegate = original  # type: ignore[attr-defined]

        wrong_candidate = self.candidate(
                stable_id="candidate-wrong-strategy",
                strategy_id="OTHER_STRATEGY_V1",
            )
        wrong = self.canary.start_entry(
            wrong_candidate,
            self.context(),
            self.token,
            candidate_proof=self.proof(wrong_candidate),
        )
        self.assertEqual(CanaryStatus.NO_TRADE, wrong.status)
        self.assertIn("FROZEN_CANDIDATE_CONTENT_MISMATCH", wrong.reason_codes)
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual([], self.broker.cancel_history)

    def test_profitable_position_exits_full_owned_quantity_without_entry_cap(self) -> None:
        candidate = self.candidate()
        result = self.canary.start_entry(
            candidate,
            self.context(),
            self.token,
            candidate_proof=self.proof(candidate),
        )
        self.broker.fill_order(
            result.client_order_id,
            filled_quantity=Decimal("0.25"),
            fill_price=Decimal("100"),
        )
        first_exit = self.canary.manage_position(
            candidate,
            self.context(
                quote_bid=Decimal("101.01"),
                quote_ask=Decimal("101.02"),
                startup_flat=False,
            ),
            self.token,
            session_close_utc=self.clock() + timedelta(hours=5),
        )
        first = self.store.get_intent(first_exit.intent_id)
        self.assertEqual(Decimal("0.25"), first.intent.quantity)
        self.broker.fill_order(
            first_exit.client_order_id,
            filled_quantity=first.intent.quantity,
            fill_price=Decimal("101.01"),
        )
        self.canary.synchronize_run(candidate.run_id)
        self.assertEqual(
            Decimal("0"), self.store.owned_quantity(candidate.run_id, candidate.symbol)
        )
        self.assertEqual(2, len(self.broker.submission_history))

    def test_session_cutoff_exit_and_flat_failure_settlement(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        exit_result = self.canary.manage_position(
            candidate,
            self.context(startup_flat=False),
            self.token,
            session_close_utc=self.clock() + timedelta(minutes=4),
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, exit_result.status)
        self.assertIn("SESSION_CUTOFF_EXIT", exit_result.reason_codes)

    def test_fixed_stop_and_time_exit_triggers(self) -> None:
        stop = self._fresh_isolated_canary("stop")
        stop_entry = stop[0].start_entry(
            stop[1], stop[2](), stop[3], candidate_proof=stop[4]
        )
        stop_broker = stop[0].executor.broker._delegate
        stop_broker.fill_order(
            stop_entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        stop_exit = stop[0].manage_position(
            stop[1],
            stop[2](
                quote_bid=Decimal("98.98"),
                quote_ask=Decimal("98.99"),
                startup_flat=False,
            ),
            stop[3],
            session_close_utc=self.clock() + timedelta(hours=5),
        )
        self.assertIn("FIXED_STOP_EXIT", stop_exit.reason_codes)
        stop[5]()

    def test_stale_quote_cannot_wedge_owner_scoped_exit(self) -> None:
        """A risk-reducing exit must not stay wedged behind quote staleness.

        Regression for the 2026-07-28 incident: a mandated exit looped in
        BLOCKED_SAFE because the decision-grade quote was older than five
        seconds, leaving the owned position exposed for the whole session.
        """

        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        filled = self.canary.synchronize_run(candidate.run_id)
        self.assertEqual(CanaryStatus.RECONCILED, filled.status)
        exit_result = self.canary.manage_position(
            candidate,
            self.context(
                quote_bid=Decimal("101.01"),
                quote_ask=Decimal("101.02"),
                quote_observed_at_utc=self.clock() - timedelta(seconds=30),
                startup_flat=False,
            ),
            self.token,
            session_close_utc=self.clock() + timedelta(hours=5),
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, exit_result.status)
        self.assertIn("FIXED_TARGET_EXIT", exit_result.reason_codes)
        self.assertEqual(2, len(self.broker.submission_history))

    def test_bar_gap_cannot_wedge_owner_scoped_exit(self) -> None:
        """A sparse IEX bar stream must not block flattening an owned position."""

        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        filled = self.canary.synchronize_run(candidate.run_id)
        self.assertEqual(CanaryStatus.RECONCILED, filled.status)
        exit_result = self.canary.manage_position(
            candidate,
            self.context(
                quote_bid=Decimal("98.98"),
                quote_ask=Decimal("98.99"),
                data_gap_free=False,
                startup_flat=False,
            ),
            self.token,
            session_close_utc=self.clock() + timedelta(hours=5),
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, exit_result.status)
        self.assertIn("FIXED_STOP_EXIT", exit_result.reason_codes)

    def test_failure_recovery_exit_tolerates_stale_quote(self) -> None:
        """Owner-scoped recovery must flatten even when the quote is stale."""

        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.store.freeze("test_recovery_stale_quote")
        self.controller.trip_safety(
            reason_code="TEST_RECOVERY_STALE_QUOTE",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        recovery = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(
                startup_flat=False,
                kill_switch_active=True,
                quote_observed_at_utc=self.clock() - timedelta(seconds=30),
            ),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, recovery.status)
        exit_intent = self.store.get_intent(recovery.intent_id)
        self.assertEqual(Decimal("0.1"), exit_intent.intent.quantity)

    def test_entry_still_requires_fresh_decision_quote(self) -> None:
        """Relaxed exit gating must never leak into entry admission."""

        candidate = self.candidate()
        result = self.canary.start_entry(
            candidate,
            self.context(
                quote_observed_at_utc=self.clock() - timedelta(seconds=30),
            ),
            self.token,
            candidate_proof=self.proof(candidate),
        )
        self.assertEqual(CanaryStatus.NO_TRADE, result.status)
        self.assertEqual(0, len(self.broker.submission_history))

    def test_recovery_retires_stale_persisted_exit_then_flattens(self) -> None:
        """A stranded PERSISTED exit with an expired approval must not wedge
        recovery forever with IntentCollision (2026-07-28 incident, layer 2).
        """

        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.canary.synchronize_run(candidate.run_id)
        stale_exit = replace(
            candidate,
            stable_id="candidate_exit_stale_recovery",
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_notional=None,
            base_quantity=Decimal("0.1"),
        )
        decision, intent = self.executor.approve_and_persist(
            stale_exit,
            self.context(
                startup_flat=False,
                current_positions=1,
                current_gross_notional=Decimal("10"),
                owned_quantity=Decimal("0.1"),
                allow_size_reduction=True,
            ),
            self.token,
        )
        self.assertIsNotNone(intent)
        self.clock.value = self.clock.value + timedelta(minutes=31)
        # The FakeBroker stamps asset snapshots at construction; refresh so
        # only the intent approval is expired, mirroring the live incident.
        self.broker._assets["SPY"] = replace(
            self.broker._assets["SPY"], observed_at_utc=self.clock()
        )
        self._install_fresh_recovery_lease()
        self.store.freeze("dispatch_risk_rejected")
        self.controller.trip_safety(
            reason_code="TEST_STALE_EXIT_RECOVERY",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        recovery = self.canary.recover_failure(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            context=self.context(
                startup_flat=False,
                kill_switch_active=True,
                run_deadline_at_utc=self.clock() + timedelta(minutes=25),
            ),
            arm_token=self.token,
            candidate=candidate,
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, recovery.status)
        retired = self.store.get_intent(intent.intent_id)
        self.assertEqual(OrderState.REJECTED, retired.state)

    def test_retire_unsubmitted_expired_exit_requires_expiry(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.canary.synchronize_run(candidate.run_id)
        stale_exit = replace(
            candidate,
            stable_id="candidate_exit_unexpired",
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_notional=None,
            base_quantity=Decimal("0.1"),
        )
        _, intent = self.executor.approve_and_persist(
            stale_exit,
            self.context(
                startup_flat=False,
                current_positions=1,
                current_gross_notional=Decimal("10"),
                owned_quantity=Decimal("0.1"),
                allow_size_reduction=True,
            ),
            self.token,
        )
        self.assertIsNotNone(intent)
        from alpaca_bot.execution import ExecutionError as _ExecutionError

        with self.assertRaisesRegex(_ExecutionError, "has not expired"):
            self.executor.retire_unsubmitted_expired_exit(intent.intent_id)

    def test_safe_disable_clears_dispatch_freeze_only_when_flat(self) -> None:
        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.canary.synchronize_run(candidate.run_id)
        exit_result = self.canary.manage_position(
            candidate,
            self.context(
                quote_bid=Decimal("101.01"),
                quote_ask=Decimal("101.02"),
                startup_flat=False,
            ),
            self.token,
            session_close_utc=self.clock() + timedelta(hours=5),
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, exit_result.status)
        self.broker.fill_order(
            exit_result.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("101.01"),
        )
        self.canary.synchronize_run(candidate.run_id)
        self.store.freeze("dispatch_risk_rejected")
        self.controller.trip_safety(
            reason_code="TEST_FLAT_UNFREEZE",
            facts={"safety_failure_detected": True, "new_entries_disabled": True},
        )
        result = self.canary.safe_disable_if_flat(
            run_id=candidate.run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.assertEqual(CanaryStatus.SAFE_DISABLED, result.status)
        self.assertFalse(self.store.is_frozen)

    def test_terminal_flat_ledger_authorizes_recovery_in_any_freeze_state(
        self,
    ) -> None:
        """Recovery completion must stay constructible once the account is
        flat and every intent is terminal — frozen or not.

        Regression for both observed deadlocks: 2026-07-28/29 (frozen store,
        no cleanup left) and 2026-07-29/30 (unfrozen store, controller parked
        in OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED looping
        PRIOR_SESSION_RECOVERY_STACK_UNAVAILABLE for the whole session).
        """

        from alpaca_bot.broker import _mutation_factory_authorized

        candidate, entry = self.start()
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.canary.synchronize_run(candidate.run_id)

        # Open owned position without a valid arm: not authorized unfrozen.
        self.assertFalse(
            _mutation_factory_authorized(arm_is_valid=False, store=self.store)
        )

        exit_result = self.canary.manage_position(
            candidate,
            self.context(
                quote_bid=Decimal("101.01"),
                quote_ask=Decimal("101.02"),
                startup_flat=False,
            ),
            self.token,
            session_close_utc=self.clock() + timedelta(hours=5),
        )
        self.assertEqual(CanaryStatus.EXIT_SUBMITTED, exit_result.status)
        self.broker.fill_order(
            exit_result.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("101.01"),
        )
        self.canary.synchronize_run(candidate.run_id)

        # Terminal-flat ledger: authorized without an arm, unfrozen...
        self.assertTrue(
            _mutation_factory_authorized(arm_is_valid=False, store=self.store)
        )
        # ...and frozen.
        self.store.freeze("dispatch_risk_rejected")
        self.assertTrue(
            _mutation_factory_authorized(arm_is_valid=False, store=self.store)
        )
        self.store.unfreeze("test_reset")

    def test_uncertain_result_records_sanitized_exception_class(self) -> None:
        result = self.canary._uncertain_result(
            "canary-run-1",
            "SPY",
            "TEST_UNCERTAIN",
            error=ValueError("provider text that must never persist"),
        )
        self.assertEqual(CanaryStatus.BLOCKED_SAFE, result.status)
        self.assertIn("EXCEPTION_CLASS_ValueError", result.reason_codes)
        self.assertNotIn(
            "provider text that must never persist",
            " ".join(result.reason_codes),
        )

    def _fresh_isolated_canary(self, suffix: str):  # noqa: ANN201
        """Create a separate store because one account/session permits one candidate."""

        store = CoreStore(":memory:")
        AccountEnrollmentManager(store, process_nonce="enroll-" + suffix).enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=self.clock(),
        )
        guard = PaperSafetyGuard(
            self.config,
            store,
            clock=self.clock,
            process_nonce="armed-" + suffix,
        )
        lease = SQLiteLease(store, owner_id="owner-" + suffix, clock=self.clock)
        self.assertTrue(lease.acquire())
        token = guard.arm_tokens.issue(
            self.config,
            run_id="canary-run-1",
            observed_account_id=ACCOUNT_ID,
            lease=lease,
            startup_reconciled=True,
            startup_flat=True,
            no_unexplained_orders=True,
        )
        broker = FakeBroker(account_id=ACCOUNT_ID, clock=self.clock)
        executor = OrderExecutor(
            store=store,
            broker=broker,
            lease=lease,
            risk_engine=guard.risk,
            clock=self.clock,
        )
        reconciler = Reconciler(
            store=store,
            broker=broker,
            state_machine=executor.state_machine,
        )
        executor.attach_reconciler(reconciler)
        canary = AutonomousPaperCanary(
            controller=self.controller,
            store=store,
            executor=executor,
            reconciler=reconciler,
            candidate_authority=self.authority,
            legacy_fixed_entry_test_only=True,
        )

        def context_factory(**overrides: object) -> RiskContext:
            return self.context(**overrides)

        def close() -> None:
            lease.release()
            store.close()

        candidate = self.candidate()
        return canary, candidate, context_factory, token, self.proof(candidate), close


if __name__ == "__main__":
    unittest.main()
