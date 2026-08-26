from __future__ import annotations

import ast
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import inspect
import textwrap
import threading
import unittest
from unittest.mock import patch

import alpaca_bot.broker as broker_module
from alpaca_bot.broker import (
    AlpacaPaperPreflightClient,
    BrokerError,
    FakeBroker,
)
from alpaca_bot.config import ConfigurationError, PAPER_TRADING_HOST, RuntimeConfig
from alpaca_bot.domain import (
    BrokerOrder,
    OrderPurpose,
    OrderSide,
    OrderState,
    OrderType,
    PositionSnapshot,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
)
from alpaca_bot.execution import (
    ExecutionFrozen,
    InvalidOrderTransition,
    OrderExecutor,
    OwnershipViolation,
)
from alpaca_bot.reconciliation import Reconciler, ReconciliationStatus
from alpaca_bot.safety import AccountEnrollmentManager, PaperSafetyGuard, RiskContext
from alpaca_bot.storage import (
    CoreStore,
    DispatchProofError,
    IntentCollision,
    SQLiteLease,
    StorageError,
)


NOW = datetime(2026, 7, 20, 15, 0, tzinfo=timezone.utc)
ACCOUNT_ID = "paper-account-1234"


class ExecutionFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.now = NOW
        self.store = CoreStore(":memory:")
        AccountEnrollmentManager(
            self.store, process_nonce="enrollment-process"
        ).enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=self.now,
        )
        self.config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.SMOKE,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.guard = PaperSafetyGuard(
            self.config,
            self.store,
            clock=lambda: self.now,
            process_nonce="armed-process",
        )
        self.lease = SQLiteLease(
            self.store, owner_id="writer-1", clock=lambda: self.now
        )
        self.assertTrue(self.lease.acquire())
        self.token = self.guard.arm_tokens.issue(
            self.config,
            run_id="run-1",
            observed_account_id=ACCOUNT_ID,
            lease=self.lease,
            startup_reconciled=True,
            startup_flat=True,
            no_unexplained_orders=True,
        )
        self.broker = FakeBroker(account_id=ACCOUNT_ID, clock=lambda: self.now)
        self.executor = OrderExecutor(
            store=self.store,
            broker=self.broker,
            lease=self.lease,
            risk_engine=self.guard.risk,
            clock=lambda: self.now,
        )
        self.reconciler = Reconciler(
            store=self.store,
            broker=self.broker,
            state_machine=self.executor.state_machine,
        )
        self.executor.attach_reconciler(self.reconciler)

    def tearDown(self) -> None:
        self.lease.release()
        self.store.close()

    def lease_authority(self) -> dict[str, object]:
        return {
            "required_lease_name": self.lease.name,
            "required_lease_owner_id": self.lease.owner_id,
            "required_lease_acquisition_token": (
                self.lease._authority_acquisition_token()
            ),
            "clock": lambda: self.now,
        }

    def candidate(self, **overrides: object) -> TradeCandidate:
        values: dict[str, object] = {
            "stable_id": "candidate-1",
            "strategy_id": "strategy-1",
            "strategy_version": "v1",
            "symbol": "SPY",
            "side": OrderSide.BUY,
            "observed_at_utc": self.now,
            "available_at_utc": self.now,
            "run_id": "run-1",
            "correlation_id": "corr-1",
            "source_event_ids": ("event-1",),
            "base_notional": Decimal("10"),
            "model_id": "model-1",
        }
        values.update(overrides)
        return TradeCandidate(**values)  # type: ignore[arg-type]

    def context(self, **overrides: object) -> RiskContext:
        values: dict[str, object] = {
            "run_id": "run-1",
            "account_id": ACCOUNT_ID,
            "now_utc": self.now,
            "run_deadline_at_utc": self.now + timedelta(minutes=10),
            "mode": RuntimeMode.PAPER_ARMED,
            "profile": RiskProfileName.SMOKE,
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
            "quote_observed_at_utc": self.now,
            "reconciliation_ok": True,
            "data_gap_free": True,
            "duplicate_free": True,
            "ownership_conflict_free": True,
            "startup_flat": True,
            "no_unexplained_orders": True,
            "dedicated_account": True,
            "account_status": "ACTIVE",
            "kill_switch_active": False,
            "current_gross_notional": Decimal("0"),
            "current_positions": 0,
            "submissions_today": 0,
            "round_trips_today": 0,
            "daily_loss": Decimal("0"),
            "buying_power": Decimal("100000"),
            "cash_available": Decimal("10000"),
            "owned_quantity": Decimal("0"),
            "model_hash_approved": True,
            "configuration_hash_approved": True,
            "configuration_hash": self.config.configuration_hash,
        }
        values.update(overrides)
        return RiskContext(**values)  # type: ignore[arg-type]

    def persist(
        self,
        candidate: TradeCandidate | None = None,
        context: RiskContext | None = None,
    ):
        decision, intent = self.executor.approve_and_persist(
            candidate or self.candidate(), context or self.context(), self.token
        )
        self.assertTrue(decision.approved)
        self.assertIsNotNone(intent)
        return intent

    def assert_dispatch_risk_rejected(
        self, expected_reasons: str | tuple[str, ...], **context_overrides: object
    ) -> None:
        intent = self.persist()
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(**context_overrides),
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_risk_rejected", self.store.freeze_reason)
        reason_codes = {
            reason
            for event in self.store.audit_events("risk_decision")
            for reason in event.details["reason_codes"]
        }
        expected = (
            (expected_reasons,)
            if isinstance(expected_reasons, str)
            else expected_reasons
        )
        for reason in expected:
            self.assertIn(reason, reason_codes)


class ExecutionAndRecoveryTests(ExecutionFixture):
    def persist_zero_submit_validation_probe(self):  # noqa: ANN201
        candidate = self.candidate(
            stable_id="validation-probe-candidate",
            strategy_id="paper_execution_validation",
            strategy_version="v1",
            model_id="PAPER_EXECUTION_TEST_ONLY",
            source="execution_validation",
            reason_codes=("nonmarketable_probe", "broker_plumbing_only"),
            base_notional=None,
            base_quantity=Decimal("0.1"),
        )
        decision, intent = self.executor.approve_and_persist(
            candidate,
            self.context(),
            self.token,
            order_type=OrderType.LIMIT,
            limit_price=Decimal("99"),
        )
        self.assertTrue(decision.approved)
        self.assertIsNotNone(intent)
        self.store.append_audit(
            "paper_execution_validation_session_started",
            "run-1",
            {"broker_mutations": 0},
            occurred_at_utc=self.now,
        )
        self.store.append_audit(
            "paper_validation_intent_persisted",
            "run-1",
            {
                "intent_id": intent.intent_id,
                "client_order_id": intent.client_order_id,
            },
            occurred_at_utc=self.now,
        )
        return intent

    def test_preflight_recovers_only_provider_absent_zero_submit_validation_probe(self) -> None:
        intent = self.persist_zero_submit_validation_probe()
        self.store.freeze("paper_validation_failed_safe", now_utc=self.now)
        self.store.append_audit(
            "paper_validation_failed_safe",
            "run-1",
            {"error_type": "ValidationBlocked", "broker_mutations": 0},
            occurred_at_utc=self.now,
        )

        report = self.reconciler.clear_freeze_after_verified_match(
            run_id="preflight_smoke_spy",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )

        self.assertTrue(report.ok)
        recovered = self.store.get_intent(intent.intent_id)
        self.assertIsNotNone(recovered)
        self.assertEqual(OrderState.REJECTED, recovered.state)
        self.assertEqual(0, recovered.submission_attempts)
        self.assertIsNone(recovered.broker_order_id)
        self.assertEqual(
            "broker_confirmed_never_submitted", recovered.last_error_code
        )
        outbox = self.store._connection.execute(
            "SELECT status FROM outbox WHERE intent_id = ?", (intent.intent_id,)
        ).fetchone()
        self.assertEqual("blocked", outbox["status"])
        self.assertFalse(self.store.is_frozen)
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual([], self.broker.cancel_history)
        self.assertEqual(
            "zero_submit_validation_recovery",
            self.store.order_events(intent.intent_id)[-1]["source"],
        )
        self.assertEqual(
            ReconciliationStatus.CONFIRMED_ABSENT,
            self.reconciler.reconcile_intent(intent.intent_id).status,
        )
        self.assertFalse(self.store.is_frozen)
        self.assertEqual(
            1,
            len(self.store.audit_events("paper_validation_zero_submit_recovered")),
        )

    def test_zero_submit_recovery_never_clears_an_unrelated_freeze(self) -> None:
        intent = self.persist_zero_submit_validation_probe()
        self.store.freeze("operator_kill_switch", now_utc=self.now)
        self.store.append_audit(
            "paper_validation_failed_safe",
            "run-1",
            {"error_type": "ValidationBlocked", "broker_mutations": 0},
            occurred_at_utc=self.now,
        )

        self.reconciler.clear_freeze_after_verified_match(
            run_id="preflight_smoke_spy",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )

        self.assertEqual("operator_kill_switch", self.store.freeze_reason)
        self.assertEqual(
            OrderState.PERSISTED, self.store.get_intent(intent.intent_id).state
        )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual([], self.broker.cancel_history)

    def test_zero_submit_recovery_rejects_non_probe_validation_intent(self) -> None:
        candidate = self.candidate(
            stable_id="validation-entry-candidate",
            strategy_id="paper_execution_validation",
            strategy_version="v1",
            model_id="PAPER_EXECUTION_TEST_ONLY",
            source="execution_validation",
            reason_codes=("fillable_entry", "broker_plumbing_only"),
        )
        intent = self.persist(candidate)
        self.store.freeze("paper_validation_failed_safe", now_utc=self.now)
        self.store.append_audit(
            "paper_validation_failed_safe",
            "run-1",
            {"error_type": "ValidationBlocked", "broker_mutations": 0},
            occurred_at_utc=self.now,
        )

        self.reconciler.clear_freeze_after_verified_match(
            run_id="preflight_smoke_spy",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )

        self.assertEqual("paper_validation_failed_safe", self.store.freeze_reason)
        self.assertEqual(
            OrderState.PERSISTED, self.store.get_intent(intent.intent_id).state
        )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual([], self.broker.cancel_history)

    def test_same_candidate_cannot_create_two_durable_intents(self) -> None:
        first = self.persist()
        later = self.now + timedelta(seconds=1)
        with self.assertRaises(IntentCollision):
            self.executor.approve_and_persist(
                self.candidate(),
                self.context(now_utc=later, quote_observed_at_utc=later),
                self.token,
            )
        self.assertEqual(1, len(self.store.list_intents(run_id="run-1")))
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual(first.candidate_id, self.candidate().stable_id)

    def test_pending_same_symbol_entry_is_atomically_blocked(self) -> None:
        self.persist()
        with self.assertRaises(IntentCollision):
            self.persist(self.candidate(stable_id="candidate-2"))
        self.assertEqual(1, len(self.store.list_intents(run_id="run-1")))

    def test_dispatch_uses_durable_submission_counter(self) -> None:
        for index in range(4):
            intent = self.persist(
                self.candidate(stable_id=f"candidate-count-{index}")
            )
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(submissions_today=0),
                arm_token=self.token,
            )
            self.executor.cancel_owned_order(intent.client_order_id, run_id="run-1")

        blocked = self.persist(self.candidate(stable_id="candidate-count-blocked"))
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                blocked.intent_id,
                dispatch_context=self.context(submissions_today=0),
                arm_token=self.token,
            )
        self.assertEqual("dispatch_risk_rejected", self.store.freeze_reason)
        self.assertEqual(4, len(self.broker.submission_history))

    def test_dispatch_uses_durable_position_and_exposure(self) -> None:
        entry = self.persist(self.candidate(stable_id="candidate-position-1"))
        self.executor.submit_intent(
            entry.intent_id,
            dispatch_context=self.context(current_positions=0),
            arm_token=self.token,
        )
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.reconciler.reconcile_intent(entry.intent_id)

        blocked = self.persist(self.candidate(stable_id="candidate-position-2"))
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                blocked.intent_id,
                dispatch_context=self.context(
                    current_positions=0,
                    current_gross_notional=Decimal("0"),
                    owned_quantity=Decimal("0"),
                    quote_bid=Decimal("40"),
                    quote_ask=Decimal("40.01"),
                ),
                arm_token=self.token,
            )
        self.assertEqual("dispatch_risk_rejected", self.store.freeze_reason)
        self.assertEqual(1, len(self.broker.submission_history))
        all_reasons = {
            reason
            for event in self.store.audit_events("risk_decision")
            for reason in event.details["reason_codes"]
        }
        self.assertIn("position_limit", all_reasons)
        self.assertIn("daily_loss_limit", all_reasons)

    def test_changed_kill_switch_blocks_after_approval(self) -> None:
        self.assert_dispatch_risk_rejected(
            "kill_switch_active", kill_switch_active=True
        )

    def test_changed_official_session_or_quote_blocks_after_approval(self) -> None:
        self.assert_dispatch_risk_rejected(
            ("market_closed", "outside_regular_hours"),
            market_open=False,
            regular_hours=False,
        )

    def test_changed_data_or_duplicate_state_blocks_after_approval(self) -> None:
        self.assert_dispatch_risk_rejected(
            (
                "feed_not_allowed",
                "data_gap",
                "reconciliation_required",
                "duplicate_intent",
            ),
            feed="sip",
            data_gap_free=False,
            reconciliation_ok=False,
            duplicate_free=False,
        )

    def test_changed_submission_loss_or_position_caps_block_after_approval(self) -> None:
        self.assert_dispatch_risk_rejected(
            ("position_limit", "submission_limit", "daily_loss_limit"),
            current_positions=1,
            submissions_today=4,
            daily_loss=Decimal("5"),
        )

    def test_changed_model_or_configuration_approval_blocks_after_approval(self) -> None:
        self.assert_dispatch_risk_rejected(
            "model_or_config_unapproved", configuration_hash_approved=False
        )

    def test_stale_dispatch_quote_blocks_after_approval(self) -> None:
        self.assert_dispatch_risk_rejected(
            "quote_stale",
            quote_observed_at_utc=self.now - timedelta(seconds=6),
        )

    def _dispatch_quote(
        self,
        *,
        bid: Decimal = Decimal("100.01"),
        ask: Decimal = Decimal("100.02"),
        event_at: datetime | None = None,
    ):
        from alpaca_bot.data import Feed as _Feed
        from alpaca_bot.data import MarketQuote as _MarketQuote

        observed = event_at or self.now
        return _MarketQuote(
            event_id="quote-dispatch-refresh",
            symbol="SPY",
            event_at=observed,
            available_at=observed,
            bid=bid,
            ask=ask,
            bid_size=Decimal("100"),
            ask_size=Decimal("100"),
            feed=_Feed.IEX,
            sequence=99,
        )

    def _submit_with_stale_decision_quote(self, refresher):  # noqa: ANN001
        """Persist, then dispatch with a decision quote already aged out."""

        intent = self.persist()
        self.executor.quote_refresher = refresher
        stale = self.now - timedelta(seconds=6)
        return self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(quote_observed_at_utc=stale),
            arm_token=self.token,
        )

    def test_stale_decision_quote_refreshes_and_submits(self) -> None:
        """Regression for 2026-08-17.

        A fully risk-approved entry was rejected with quote_stale because the
        executor's own pipeline spent the five-second freshness budget: the
        decision quote was 5.453s old at the final gate. A fresh in-tolerance
        quote must now let that approved entry reach the broker.
        """

        result = self._submit_with_stale_decision_quote(
            lambda symbol: self._dispatch_quote()
        )
        self.assertIsNotNone(result.broker_order)
        self.assertEqual(1, len(self.broker.submission_history))
        self.assertFalse(self.store.is_frozen)
        refreshed = self.store.audit_events("dispatch_quote_refreshed")
        self.assertEqual(1, len(refreshed))
        details = refreshed[0].details
        self.assertEqual("SPY", details["symbol"])
        self.assertEqual("quote-dispatch-refresh", details["dispatch_quote_event_id"])

    def test_aug21_5204970ms_stale_quote_refreshes_before_dispatch(self) -> None:
        """Exact-age regression for the zero-submit SPY incident on Aug. 21.

        The decision quote was observed at 15:35:13.077196Z and dispatch was
        blocked at 15:35:18.282166Z, an age of 5.204970 seconds.  Current
        source must refresh that quote rather than reject it as quote_stale.
        """

        intent = self.persist()
        self.executor.quote_refresher = lambda symbol: self._dispatch_quote()
        result = self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(
                quote_observed_at_utc=(
                    self.now - timedelta(seconds=5, microseconds=204970)
                ),
            ),
            arm_token=self.token,
        )

        self.assertIsNotNone(result.broker_order)
        self.assertEqual(1, len(self.broker.submission_history))
        self.assertFalse(self.store.is_frozen)
        self.assertEqual(1, len(self.store.audit_events("dispatch_quote_refreshed")))

    def test_absent_refresher_keeps_stale_quote_fail_closed(self) -> None:
        self.assertIsNone(self.executor.quote_refresher)
        self.assert_dispatch_risk_rejected(
            "quote_stale",
            quote_observed_at_utc=self.now - timedelta(seconds=6),
        )

    def test_dispatch_quote_refresh_failure_blocks_submission(self) -> None:
        def _raise(symbol: str):  # noqa: ANN202
            raise TimeoutError("provider unavailable")

        with self.assertRaises(ExecutionFrozen):
            self._submit_with_stale_decision_quote(_raise)
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_quote_refresh_failed", self.store.freeze_reason)

    def test_refreshed_quote_must_itself_be_fresh(self) -> None:
        with self.assertRaises(ExecutionFrozen):
            self._submit_with_stale_decision_quote(
                lambda symbol: self._dispatch_quote(
                    event_at=self.now - timedelta(seconds=7)
                )
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_risk_rejected", self.store.freeze_reason)

    def test_refreshed_quote_spread_bound_still_applies(self) -> None:
        with self.assertRaises(ExecutionFrozen):
            self._submit_with_stale_decision_quote(
                lambda symbol: self._dispatch_quote(
                    bid=Decimal("99.00"), ask=Decimal("100.02")
                )
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_risk_rejected", self.store.freeze_reason)

    def test_refreshed_quote_beyond_drift_tolerance_blocks(self) -> None:
        # Approved reference ask is 100; 0.30% above it exceeds the 0.25% bound.
        with self.assertRaises(ExecutionFrozen):
            self._submit_with_stale_decision_quote(
                lambda symbol: self._dispatch_quote(
                    bid=Decimal("100.29"), ask=Decimal("100.30")
                )
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_quote_drift_exceeded", self.store.freeze_reason)

    def test_favorable_refreshed_quote_submits(self) -> None:
        result = self._submit_with_stale_decision_quote(
            lambda symbol: self._dispatch_quote(
                bid=Decimal("99.50"), ask=Decimal("99.51")
            )
        )
        self.assertIsNotNone(result.broker_order)
        self.assertEqual(1, len(self.broker.submission_history))

    def test_refreshed_quote_symbol_mismatch_blocks(self) -> None:
        from alpaca_bot.data import Feed as _Feed
        from alpaca_bot.data import MarketQuote as _MarketQuote

        other = _MarketQuote(
            event_id="quote-wrong-symbol",
            symbol="QQQ",
            event_at=self.now,
            available_at=self.now,
            bid=Decimal("100.01"),
            ask=Decimal("100.02"),
            bid_size=Decimal("100"),
            ask_size=Decimal("100"),
            feed=_Feed.IEX,
            sequence=99,
        )
        with self.assertRaises(ExecutionFrozen):
            self._submit_with_stale_decision_quote(lambda symbol: other)
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_quote_refresh_invalid", self.store.freeze_reason)

    def test_context_clock_ahead_of_executor_clock_still_refreshes(self) -> None:
        """Regression for 2026-08-19.

        The risk gate measures quote age against ``context.now_utc`` while this
        refresh gate measured it against the executor clock, and dispatch
        tolerates the two differing.  A quote 4.9s old by the executor clock but
        5.1s old by the context clock therefore read "fresh" here, skipped the
        refresh entirely, and was then rejected as ``quote_stale`` one call
        later -- which is exactly how a live SPY entry died with zero refresh
        events ever recorded.
        """

        intent = self.persist()
        self.executor.quote_refresher = lambda symbol: self._dispatch_quote()
        result = self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(
                # Fresh by the executor clock, stale by the context clock.
                now_utc=self.now + timedelta(milliseconds=200),
                quote_observed_at_utc=self.now - timedelta(milliseconds=4900),
            ),
            arm_token=self.token,
        )
        self.assertIsNotNone(result.broker_order)
        self.assertEqual(1, len(self.broker.submission_history))
        self.assertFalse(self.store.is_frozen)
        self.assertEqual(1, len(self.store.audit_events("dispatch_quote_refreshed")))

    def test_refreshed_quote_stale_against_context_clock_blocks(self) -> None:
        """The replacement quote must satisfy the downstream basis too."""

        intent = self.persist()
        # Refresher returns a quote that is fresh against the executor clock but
        # already aged out against the further-ahead context clock.
        self.executor.quote_refresher = lambda symbol: self._dispatch_quote(
            event_at=self.now - timedelta(milliseconds=4800)
        )
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(
                    now_utc=self.now + timedelta(milliseconds=900),
                    quote_observed_at_utc=self.now - timedelta(seconds=6),
                ),
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_risk_rejected", self.store.freeze_reason)

    def test_pre_submit_truth_reads_run_concurrently(self) -> None:
        """The five dispatch truth reads must overlap, not queue.

        Each instrumented read holds until a second read is observed in
        flight, so a regression to sequential reads leaves the recorded
        peak at one and fails the final assertion.
        """

        intent = self.persist()
        gate = threading.Event()
        lock = threading.Lock()
        inflight = {"current": 0, "peak": 0}

        def instrumented(read):  # noqa: ANN001, ANN202
            def call(*args):  # noqa: ANN002, ANN202
                with lock:
                    inflight["current"] += 1
                    inflight["peak"] = max(inflight["peak"], inflight["current"])
                    if inflight["current"] >= 2:
                        gate.set()
                try:
                    gate.wait(timeout=5.0)
                    return read(*args)
                finally:
                    with lock:
                        inflight["current"] -= 1

            return call

        for name in (
            "get_account",
            "get_clock",
            "get_asset",
            "list_open_orders",
            "list_positions",
        ):
            setattr(self.broker, name, instrumented(getattr(self.broker, name)))
        result = self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.assertIsNotNone(result.broker_order)
        self.assertEqual(1, len(self.broker.submission_history))
        self.assertGreaterEqual(inflight["peak"], 2)

    def test_single_truth_read_failure_freezes_before_submission(self) -> None:
        intent = self.persist()

        def failing_positions():  # noqa: ANN202
            raise BrokerError("positions endpoint unavailable")

        self.broker.list_positions = failing_positions
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(),
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("pre_submit_broker_read_failed", self.store.freeze_reason)

    def test_dispatch_rechecks_arm_expiry_before_network_mutation(self) -> None:
        approval_context = self.context(
            run_deadline_at_utc=self.now + timedelta(minutes=20)
        )
        intent = self.persist(context=approval_context)
        self.executor.clock = lambda: self.token.expires_at_utc
        dispatch_context = self.context(
            now_utc=self.token.expires_at_utc,
            quote_observed_at_utc=self.token.expires_at_utc,
            run_deadline_at_utc=self.now + timedelta(minutes=20),
        )
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=dispatch_context,
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_approval_expired", self.store.freeze_reason)

    def test_forged_old_context_cannot_extend_expired_dispatch_approval(self) -> None:
        approval_context = self.context(
            run_deadline_at_utc=self.now + timedelta(seconds=1)
        )
        intent = self.persist(context=approval_context)
        self.executor.clock = lambda: self.now + timedelta(seconds=2)
        # The supplied evidence still claims the pre-deadline instant and is
        # within the normal freshness tolerance.  The executor clock wins.
        forged_old_context = self.context(
            now_utc=self.now,
            quote_observed_at_utc=self.now,
            run_deadline_at_utc=self.now + timedelta(seconds=1),
        )
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=forged_old_context,
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_approval_expired", self.store.freeze_reason)

    def test_context_skew_cannot_stack_with_quote_age(self) -> None:
        intent = self.persist(self.candidate(stable_id="candidate-skewed-quote"))
        self.executor.clock = lambda: self.now + timedelta(seconds=8)
        compounded_context = self.context(
            now_utc=self.now + timedelta(seconds=4),
            quote_observed_at_utc=self.now,
        )
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=compounded_context,
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_risk_rejected", self.store.freeze_reason)
        reasons = {
            reason
            for event in self.store.audit_events("risk_decision")
            for reason in event.details["reason_codes"]
        }
        self.assertIn("quote_stale", reasons)

    def test_broker_reads_cannot_run_past_dispatch_deadline(self) -> None:
        approval_context = self.context(
            run_deadline_at_utc=self.now + timedelta(seconds=2)
        )
        intent = self.persist(
            self.candidate(stable_id="candidate-read-toctou"),
            approval_context,
        )
        moving_clock = {"now": self.now}
        self.executor.clock = lambda: moving_clock["now"]
        self.broker._clock = lambda: moving_clock["now"]
        original_list_positions = self.broker.list_positions

        def advancing_list_positions():
            positions = original_list_positions()
            moving_clock["now"] += timedelta(seconds=3)
            return positions

        self.broker.list_positions = advancing_list_positions  # type: ignore[method-assign]
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=approval_context,
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("dispatch_approval_expired", self.store.freeze_reason)
        self.assertEqual(OrderState.PERSISTED, self.store.get_intent(intent.intent_id).state)

    def test_bounded_future_broker_clock_passes_both_dispatch_checks(self) -> None:
        intent = self.persist(
            self.candidate(stable_id="candidate-bounded-broker-clock")
        )
        original_get_clock = self.broker.get_clock

        def bounded_future_clock():  # noqa: ANN202
            return replace(
                original_get_clock(),
                timestamp_utc=self.now + timedelta(seconds=5),
            )

        self.broker.get_clock = bounded_future_clock  # type: ignore[method-assign]
        result = self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )

        self.assertEqual(OrderState.NEW, result.stored.state)
        self.assertEqual([intent.client_order_id], self.broker.submission_history)

    def test_broker_clock_beyond_future_bound_freezes_before_submit(self) -> None:
        intent = self.persist(
            self.candidate(stable_id="candidate-future-broker-clock")
        )
        original_get_clock = self.broker.get_clock

        def excessive_future_clock():  # noqa: ANN202
            return replace(
                original_get_clock(),
                timestamp_utc=self.now + timedelta(seconds=5, microseconds=1),
            )

        self.broker.get_clock = excessive_future_clock  # type: ignore[method-assign]
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(),
                arm_token=self.token,
            )

        self.assertEqual("pre_submit_snapshot_stale", self.store.freeze_reason)
        self.assertEqual([], self.broker.submission_history)

    def test_final_dispatch_rejects_broker_clock_beyond_future_bound(self) -> None:
        intent = self.persist(
            self.candidate(stable_id="candidate-final-future-broker-clock")
        )
        excessive_clock = replace(
            self.broker.get_clock(),
            timestamp_utc=self.now + timedelta(seconds=5, microseconds=1),
        )

        with self.assertRaises(ExecutionFrozen):
            self.executor._require_final_dispatch_window(
                self.store.get_intent(intent.intent_id),
                self.context(),
                broker_clock=excessive_clock,
                now_utc=self.now,
            )

        self.assertEqual("pre_submit_clock_invalid", self.store.freeze_reason)
        self.assertEqual([], self.broker.submission_history)

    def test_non_clock_snapshot_timestamps_remain_strictly_causal(self) -> None:
        intent = self.persist(
            self.candidate(stable_id="candidate-future-account-snapshot")
        )
        original_get_account = self.broker.get_account

        def future_account_snapshot():  # noqa: ANN202
            return replace(
                original_get_account(),
                observed_at_utc=self.now + timedelta(microseconds=1),
            )

        self.broker.get_account = future_account_snapshot  # type: ignore[method-assign]
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(),
                arm_token=self.token,
            )

        self.assertEqual("pre_submit_snapshot_stale", self.store.freeze_reason)
        self.assertEqual([], self.broker.submission_history)

    def test_public_state_machine_cannot_fabricate_submitting(self) -> None:
        intent = self.persist(self.candidate(stable_id="candidate-public-submit"))
        with self.assertRaises(StorageError):
            self.store.transition_intent(
                intent.intent_id,
                expected_states={OrderState.PERSISTED},
                new_state=OrderState.SUBMITTING,
                source="manual_storage_fabrication",
                increment_submission_attempts=True,
                outbox_status="claimed",
            )
        with self.assertRaises(InvalidOrderTransition):
            self.executor.state_machine.transition(
                intent.intent_id,
                OrderState.SUBMITTING,
                source="manual_fabrication",
                increment_submission_attempts=True,
                outbox_status="claimed",
            )
        self.assertEqual(OrderState.PERSISTED, self.store.get_intent(intent.intent_id).state)
        self.assertTrue(self.store.is_frozen)
        with self.assertRaises(DispatchProofError):
            self.store._issue_dispatch_proof(
                intent.intent_id,
                action="submit",
                now_utc=self.now,
                **self.lease_authority(),
            )

    def test_dispatch_proof_is_state_bound_expiring_and_one_use(self) -> None:
        intent = self.persist(self.candidate(stable_id="candidate-proof"))
        self.executor.state_machine._begin_submission(
            intent.intent_id,
            source="proof_contract_test",
        )
        forged = "forged-dispatch-proof"
        self.assertFalse(
            self.store._consume_dispatch_proof(
                forged,
                intent_id=intent.intent_id,
                action="submit",
                now_utc=self.now,
                **self.lease_authority(),
            )
        )
        proof = self.store._issue_dispatch_proof(
            intent.intent_id,
            action="submit",
            now_utc=self.now,
            **self.lease_authority(),
        )
        durable_dump = "\n".join(self.store._connection.iterdump())
        self.assertNotIn(proof, durable_dump)
        self.assertTrue(
            self.store._consume_dispatch_proof(
                proof,
                intent_id=intent.intent_id,
                action="submit",
                now_utc=self.now,
                **self.lease_authority(),
            )
        )
        self.assertFalse(
            self.store._consume_dispatch_proof(
                proof,
                intent_id=intent.intent_id,
                action="submit",
                now_utc=self.now,
                **self.lease_authority(),
            )
        )
        expired = self.store._issue_dispatch_proof(
            intent.intent_id,
            action="submit",
            now_utc=self.now,
            **self.lease_authority(),
        )
        self.assertFalse(
            self.store._consume_dispatch_proof(
                expired,
                intent_id=intent.intent_id,
                action="submit",
                now_utc=self.now + timedelta(seconds=5),
                **self.lease_authority(),
            )
        )

    def test_dispatch_rechecks_settled_cash_before_network_mutation(self) -> None:
        intent = self.persist()
        self.broker._cash = Decimal("0")  # deterministic fake broker truth
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(),
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("pre_submit_cash_invalid", self.store.freeze_reason)

    def test_dispatch_rechecks_actual_cash_fraction_before_network_mutation(self) -> None:
        intent = self.persist()
        self.broker._cash = Decimal("500")  # 1% cap is $5, below this $10 intent
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(cash_available=Decimal("10000")),
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("pre_submit_cash_invalid", self.store.freeze_reason)

    def test_pre_submit_rejects_duplicate_position_symbols(self) -> None:
        intent = self.persist(self.candidate(stable_id="candidate-duplicate-position"))
        duplicate = PositionSnapshot("SPY", Decimal("0"), self.now)
        self.broker.list_positions = lambda: (duplicate, duplicate)  # type: ignore[method-assign]
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(),
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("pre_submit_position_conflict", self.store.freeze_reason)

    def test_pre_submit_rejects_known_client_with_mismatched_identity(self) -> None:
        intent = self.persist(self.candidate(stable_id="candidate-order-identity"))
        self.broker._orders[intent.client_order_id] = BrokerOrder(
            client_order_id=intent.client_order_id,
            broker_order_id="bo_mismatched_identity",
            symbol="QQQ",
            side=OrderSide.BUY,
            state=OrderState.NEW,
            updated_at_utc=self.now,
            notional=Decimal("10"),
            run_id="run-1",
        )
        with self.assertRaises(ExecutionFrozen):
            self.executor.submit_intent(
                intent.intent_id,
                dispatch_context=self.context(),
                arm_token=self.token,
            )
        self.assertEqual([], self.broker.submission_history)
        self.assertEqual("pre_submit_order_conflict", self.store.freeze_reason)

    def test_intent_is_durable_before_the_only_broker_submission(self) -> None:
        intent = self.persist()
        stored = self.store.get_intent(intent.intent_id)
        self.assertEqual(OrderState.PERSISTED, stored.state)
        self.assertFalse(stored.approval_snapshot["kill_switch_active"])
        self.assertNotIn(self.token.value, json.dumps(stored.approval_snapshot))
        result = self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.assertEqual(OrderState.NEW, result.stored.state)
        self.assertEqual([intent.client_order_id], self.broker.submission_history)
        events = self.store.order_events(intent.intent_id)
        self.assertEqual("persisted", events[0]["to_state"])
        self.assertEqual("submitting", events[1]["to_state"])

    def test_duplicate_submit_call_is_idempotent(self) -> None:
        intent = self.persist()
        self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.assertEqual(1, self.broker.submission_history.count(intent.client_order_id))

    def test_accept_then_timeout_reconciles_without_retry(self) -> None:
        intent = self.persist()
        self.broker.configure_unknown_once(
            intent.client_order_id, accepted_by_broker=True
        )
        result = self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.assertTrue(result.reconciled)
        self.assertEqual(OrderState.NEW, result.stored.state)
        self.assertEqual(1, self.broker.submission_history.count(intent.client_order_id))
        self.assertEqual([intent.client_order_id], self.broker.lookup_history)

    def test_unknown_absent_is_not_blindly_retried(self) -> None:
        intent = self.persist()
        self.broker.configure_unknown_once(
            intent.client_order_id, accepted_by_broker=False
        )
        first = self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.assertEqual(OrderState.SUBMIT_UNKNOWN, first.stored.state)
        self.assertEqual(1, self.broker.submission_history.count(intent.client_order_id))

        second = self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.assertEqual(OrderState.SUBMIT_UNKNOWN, second.stored.state)
        self.assertEqual(1, self.broker.submission_history.count(intent.client_order_id))
        self.assertGreaterEqual(self.broker.lookup_history.count(intent.client_order_id), 2)

        retried = self.executor.retry_submit_unknown(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.assertEqual(OrderState.NEW, retried.stored.state)
        self.assertEqual(2, self.broker.submission_history.count(intent.client_order_id))
        self.assertGreaterEqual(self.broker.lookup_history.count(intent.client_order_id), 3)

    def test_impossible_transition_freezes_new_execution(self) -> None:
        intent = self.persist()
        with self.assertRaises(InvalidOrderTransition):
            self.executor.state_machine.transition(
                intent.intent_id,
                OrderState.CANCELED,
                source="test_invalid",
            )
        self.assertTrue(self.store.is_frozen)
        self.assertEqual("invalid_order_transition", self.store.freeze_reason)

    def test_cancel_is_exact_order_and_owner_scoped(self) -> None:
        intent = self.persist()
        self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.broker.inject_external_order(
            client_order_id="external-order-1", symbol="QQQ"
        )
        with self.assertRaises(OwnershipViolation):
            self.executor.cancel_owned_order("external-order-1")
        canceled = self.executor.cancel_owned_order(
            intent.client_order_id, run_id="run-1"
        )
        self.assertEqual(OrderState.CANCELED, canceled.state)
        self.assertEqual([intent.client_order_id], self.broker.cancel_history)

    def test_owned_cancel_remains_available_after_submit_approval_expires(self) -> None:
        approval_context = self.context(
            run_deadline_at_utc=self.now + timedelta(seconds=1)
        )
        intent = self.persist(
            self.candidate(stable_id="candidate-cancel-after-expiry"),
            approval_context,
        )
        self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=approval_context,
            arm_token=self.token,
        )
        self.executor.clock = lambda: self.now + timedelta(seconds=2)
        canceled = self.executor.cancel_owned_order(
            intent.client_order_id,
            run_id="run-1",
        )
        self.assertEqual(OrderState.CANCELED, canceled.state)
        self.assertEqual([intent.client_order_id], self.broker.cancel_history)

    def test_exact_owned_cancel_remains_available_while_core_is_frozen(self) -> None:
        intent = self.persist(self.candidate(stable_id="candidate-frozen-cancel"))
        self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.store.freeze("integrity_freeze")
        canceled = self.executor.cancel_owned_order(
            intent.client_order_id,
            run_id="run-1",
        )
        self.assertEqual(OrderState.CANCELED, canceled.state)
        self.assertTrue(self.store.is_frozen)
        self.assertEqual([intent.client_order_id], self.broker.cancel_history)

    def test_late_fill_after_cancel_is_accepted_and_owned(self) -> None:
        intent = self.persist()
        self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.executor.cancel_owned_order(intent.client_order_id, run_id="run-1")
        self.broker.fill_order(
            intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
            final=True,
        )
        result = self.reconciler.reconcile_intent(intent.intent_id)
        self.assertIs(result.status, ReconciliationStatus.MATCHED)
        self.assertEqual(OrderState.FILLED, self.store.get_intent(intent.intent_id).state)
        self.assertEqual(Decimal("0.1"), self.store.owned_quantity("run-1", "SPY"))

    def test_startup_unowned_state_freezes(self) -> None:
        self.broker.inject_external_order(
            client_order_id="external-order-1", symbol="QQQ"
        )
        report = self.reconciler.startup_reconcile(
            run_id="run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.assertFalse(report.ok)
        self.assertIn("unowned_open_order", report.reason_codes)
        self.assertTrue(self.store.is_frozen)

    def test_startup_rejects_duplicate_position_symbols(self) -> None:
        duplicate = PositionSnapshot("SPY", Decimal("0"), self.now)
        self.broker.list_positions = lambda: (duplicate, duplicate)  # type: ignore[method-assign]
        report = self.reconciler.startup_reconcile(
            run_id="run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.assertFalse(report.ok)
        self.assertIn("duplicate_broker_position", report.reason_codes)
        self.assertTrue(self.store.is_frozen)

    def test_verified_full_match_clears_prior_startup_mismatch_freeze(self) -> None:
        self.broker.inject_external_position("SPY", Decimal("1"))
        mismatch = self.reconciler.startup_reconcile(
            run_id="run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.assertFalse(mismatch.ok)
        self.assertIn("position_ownership_mismatch", mismatch.reason_codes)
        self.assertEqual(
            "startup_reconciliation_mismatch", self.store.freeze_reason
        )

        self.broker._positions.clear()
        recovered = self.reconciler.clear_freeze_after_verified_match(
            run_id="run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )

        self.assertTrue(recovered.ok)
        self.assertFalse(self.store.is_frozen)
        unfrozen = self.store.audit_events("execution_unfrozen")
        self.assertEqual(1, len(unfrozen))
        self.assertEqual(
            "startup_reconciliation_mismatch",
            unfrozen[0].details["cleared_freeze_reason"],
        )

    def test_verified_full_match_clears_transient_startup_read_error(
        self,
    ) -> None:
        with patch.object(
            self.broker,
            "get_account",
            side_effect=BrokerError("simulated transient read failure"),
        ):
            failed = self.reconciler.startup_reconcile(
                run_id="run-1",
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
            )
        self.assertFalse(failed.ok)
        self.assertEqual(("broker_read_failed",), failed.reason_codes)
        self.assertEqual("startup_reconciliation_error", self.store.freeze_reason)

        recovered = self.reconciler.clear_freeze_after_verified_match(
            run_id="run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )

        self.assertTrue(recovered.ok)
        self.assertFalse(self.store.is_frozen)
        unfrozen = self.store.audit_events("execution_unfrozen")
        self.assertEqual(1, len(unfrozen))
        self.assertEqual(
            "startup_reconciliation_error",
            unfrozen[0].details["cleared_freeze_reason"],
        )

    def test_startup_read_error_remains_frozen_when_recheck_mismatches(
        self,
    ) -> None:
        with patch.object(
            self.broker,
            "get_account",
            side_effect=BrokerError("simulated transient read failure"),
        ):
            self.reconciler.startup_reconcile(
                run_id="run-1",
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
            )
        self.broker.inject_external_position("SPY", Decimal("1"))
        still_mismatched = self.reconciler.clear_freeze_after_verified_match(
            run_id="run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.assertFalse(still_mismatched.ok)
        self.assertIn(
            "position_ownership_mismatch", still_mismatched.reason_codes
        )
        self.assertTrue(self.store.is_frozen)
        self.assertEqual("startup_reconciliation_mismatch", self.store.freeze_reason)
        self.assertEqual((), self.store.audit_events("execution_unfrozen"))

    def test_repeated_startup_read_error_remains_frozen(self) -> None:
        with patch.object(
            self.broker,
            "get_account",
            side_effect=BrokerError("simulated transient read failure"),
        ):
            first_failure = self.reconciler.startup_reconcile(
                run_id="run-1",
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
            )
            repeated_failure = self.reconciler.clear_freeze_after_verified_match(
                run_id="run-1",
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
            )

        self.assertFalse(first_failure.ok)
        self.assertFalse(repeated_failure.ok)
        self.assertEqual(("broker_read_failed",), repeated_failure.reason_codes)
        self.assertTrue(self.store.is_frozen)
        self.assertEqual("startup_reconciliation_error", self.store.freeze_reason)
        self.assertEqual((), self.store.audit_events("execution_unfrozen"))

    def test_verified_match_cannot_clear_newer_same_reason_freeze(self) -> None:
        freeze_reason = "startup_reconciliation_error"
        self.store.freeze(freeze_reason, now_utc=self.now)
        account = self.broker.get_account()

        def refresh_freeze_before_returning_account():
            self.store.freeze(
                freeze_reason,
                now_utc=self.now + timedelta(seconds=1),
            )
            return account

        with patch.object(
            self.broker,
            "get_account",
            side_effect=refresh_freeze_before_returning_account,
        ):
            matched = self.reconciler.clear_freeze_after_verified_match(
                run_id="run-1",
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
            )

        self.assertTrue(matched.ok)
        self.assertTrue(self.store.is_frozen)
        self.assertEqual(
            (freeze_reason, self.now + timedelta(seconds=1)),
            self.store.freeze_state,
        )
        self.assertEqual((), self.store.audit_events("execution_unfrozen"))

    def test_verified_match_never_clears_or_converts_operator_freeze(self) -> None:
        self.store.freeze("operator_kill_switch", now_utc=self.now)
        self.broker.inject_external_position("SPY", Decimal("1"))
        mismatch = self.reconciler.clear_freeze_after_verified_match(
            run_id="run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.assertFalse(mismatch.ok)
        self.assertEqual("operator_kill_switch", self.store.freeze_reason)

        self.broker._positions.clear()
        matched = self.reconciler.clear_freeze_after_verified_match(
            run_id="run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )

        self.assertTrue(matched.ok)
        self.assertTrue(self.store.is_frozen)
        self.assertEqual("operator_kill_switch", self.store.freeze_reason)
        self.assertEqual((), self.store.audit_events("execution_unfrozen"))

    def test_fill_regression_cannot_report_match_or_clear_freeze(self) -> None:
        intent = self.persist(self.candidate(stable_id="candidate-fill-regression"))
        self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        first_fill = self.broker.fill_order(
            intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
            final=True,
        )
        first = self.reconciler.reconcile_intent(intent.intent_id)
        self.assertIs(first.status, ReconciliationStatus.MATCHED)
        self.broker._orders[intent.client_order_id] = replace(
            first_fill,
            filled_quantity=Decimal("0.05"),
        )
        self.store.freeze("preexisting_integrity_freeze")
        report = self.reconciler.clear_freeze_after_verified_match(
            run_id="run-1",
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )
        self.assertFalse(report.ok)
        self.assertIn("intent_reconciliation_failed", report.reason_codes)
        self.assertTrue(self.store.is_frozen)
        self.assertEqual("preexisting_integrity_freeze", self.store.freeze_reason)
        result = next(
            item for item in report.intent_results if item.intent_id == intent.intent_id
        )
        self.assertIs(result.status, ReconciliationStatus.MISMATCH)
        self.assertEqual("fill_quantity_regressed", result.reason)

    def test_exit_cannot_exceed_proven_fill_ledger_quantity(self) -> None:
        entry = self.persist()
        self.executor.submit_intent(
            entry.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.reconciler.reconcile_intent(entry.intent_id)

        exit_candidate = self.candidate(
            stable_id="candidate-exit-1",
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_notional=None,
            base_quantity=Decimal("0.1"),
        )
        exit_context = self.context(
            startup_flat=False,
            current_gross_notional=Decimal("10"),
            current_positions=1,
            cash_available=Decimal("0"),
            buying_power=Decimal("100000"),
            owned_quantity=Decimal("0.1"),
            daily_loss=Decimal("10"),
            submissions_today=4,
            round_trips_today=1,
        )
        result = self.executor.close_owned_quantity(
            exit_candidate, exit_context, self.token
        )
        self.assertEqual(OrderState.NEW, result.stored.state)

        duplicate_exit = self.candidate(
            stable_id="candidate-exit-duplicate",
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_notional=None,
            base_quantity=Decimal("0.1"),
        )
        with self.assertRaises(IntentCollision):
            self.executor.close_owned_quantity(
                duplicate_exit, exit_context, self.token
            )
        self.assertEqual(2, len(self.broker.submission_history))

        too_large = self.candidate(
            stable_id="candidate-exit-2",
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_notional=None,
            base_quantity=Decimal("0.2"),
        )
        with self.assertRaises(OwnershipViolation):
            self.executor.close_owned_quantity(too_large, exit_context, self.token)

    def test_emergency_exit_bypasses_only_freeze_kill_run_and_arm_gates(self) -> None:
        entry = self.persist(self.candidate(stable_id="candidate-emergency-entry"))
        self.executor.submit_intent(
            entry.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.reconciler.reconcile_intent(entry.intent_id)
        self.store.freeze("operator_kill_switch")
        exit_candidate = self.candidate(
            stable_id="candidate-emergency-exit",
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_notional=None,
            base_quantity=Decimal("0.1"),
        )
        expired_context = self.context(
            run_deadline_at_utc=self.now - timedelta(seconds=1),
            kill_switch_active=True,
            startup_flat=False,
            current_gross_notional=Decimal("10"),
            current_positions=1,
            owned_quantity=Decimal("0.1"),
        )
        result = self.executor.close_owned_quantity(
            exit_candidate,
            expired_context,
            "invalid-expired-arm-token",
        )
        self.assertEqual(OrderState.NEW, result.stored.state)
        self.assertTrue(result.stored.approval_snapshot["emergency_cleanup"])
        self.assertLessEqual(
            result.stored.approval_expires_at_utc - self.now,
            timedelta(seconds=15),
        )
        self.assertTrue(self.store.is_frozen)
        second_exit = self.candidate(
            stable_id="candidate-emergency-exit-duplicate",
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_notional=None,
            base_quantity=Decimal("0.1"),
        )
        with self.assertRaises(IntentCollision):
            self.executor.close_owned_quantity(
                second_exit,
                expired_context,
                "invalid-expired-arm-token",
            )
        self.assertEqual(2, len(self.broker.submission_history))

    def test_emergency_exit_tolerates_stale_market_data(self) -> None:
        """A ledger-proven cleanup exit must flatten despite a stale quote.

        Regression for the 2026-07-28 incident: the mandated hard-stop exit
        looped in BLOCKED_SAFE for the whole session because the decision
        quote was older than five seconds.  Pre-submit broker snapshot reads
        remain independently freshness-checked at dispatch.
        """

        entry = self.persist(self.candidate(stable_id="candidate-stale-cleanup-entry"))
        self.executor.submit_intent(
            entry.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.reconciler.reconcile_intent(entry.intent_id)
        self.store.freeze("operator_kill_switch")
        exit_candidate = self.candidate(
            stable_id="candidate-stale-cleanup-exit",
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_notional=None,
            base_quantity=Decimal("0.1"),
        )
        stale_context = self.context(
            kill_switch_active=True,
            startup_flat=False,
            current_gross_notional=Decimal("10"),
            current_positions=1,
            owned_quantity=Decimal("0.1"),
            quote_observed_at_utc=self.now - timedelta(seconds=6),
        )
        submission = self.executor.close_owned_quantity(
            exit_candidate,
            stale_context,
            "invalid-expired-arm-token",
        )
        self.assertEqual(2, len(self.broker.submission_history))
        self.assertIsNotNone(submission.broker_order)

    def test_emergency_exit_still_rejects_missing_quote(self) -> None:
        """Without any quote the exit cannot be priced and must stay closed."""

        entry = self.persist(
            self.candidate(stable_id="candidate-missing-quote-entry")
        )
        self.executor.submit_intent(
            entry.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )
        self.broker.fill_order(
            entry.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        self.reconciler.reconcile_intent(entry.intent_id)
        self.store.freeze("operator_kill_switch")
        exit_candidate = self.candidate(
            stable_id="candidate-missing-quote-exit",
            side=OrderSide.SELL,
            purpose=OrderPurpose.EXIT,
            base_notional=None,
            base_quantity=Decimal("0.1"),
        )
        missing_quote_context = self.context(
            kill_switch_active=True,
            startup_flat=False,
            current_gross_notional=Decimal("10"),
            current_positions=1,
            owned_quantity=Decimal("0.1"),
            quote_bid=None,
            quote_ask=None,
            quote_observed_at_utc=None,
        )
        with self.assertRaises(ExecutionFrozen):
            self.executor.close_owned_quantity(
                exit_candidate,
                missing_quote_context,
                "invalid-expired-arm-token",
            )
        self.assertEqual(1, len(self.broker.submission_history))


class _FakeResponse:
    def __init__(self, url: str, payload: object) -> None:
        self._url = url
        self._body = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def geturl(self) -> str:
        return self._url

    def read(self, _limit: int) -> bytes:
        return self._body


class _QueueOpener:
    def __init__(self, responses: list[_FakeResponse]) -> None:
        self.responses = responses
        self.requests = []

    def open(self, request, timeout):  # noqa: ANN001
        self.requests.append((request, timeout))
        return self.responses.pop(0)


class ConcreteAdapterContractTests(ExecutionFixture):
    def setUp(self) -> None:
        # These contract tests replace the opener before every read.  Keep the
        # global CI network guard enabled everywhere else while explicitly
        # admitting this deterministic, network-free fake boundary.
        offline = patch.dict("os.environ", {"AAB4_CI_OFFLINE": ""})
        offline.start()
        self.addCleanup(offline.stop)
        super().setUp()

    def test_offline_ci_blocks_every_credentialed_client_construction_boundary(self) -> None:
        secret = "must-never-appear"
        with patch.dict("os.environ", {"AAB4_CI_OFFLINE": "true"}):
            constructors = (
                lambda: AlpacaPaperPreflightClient(
                    api_key="fake-key", secret_key=secret
                ),
                lambda: broker_module.AlpacaPaperExecutionAdapter(
                    api_key="fake-key",
                    secret_key=secret,
                    safety_guard=None,  # type: ignore[arg-type]
                    lease=None,  # type: ignore[arg-type]
                    arm_token=None,  # type: ignore[arg-type]
                    timeout_seconds=1,
                    _construction_token=object(),
                ),
            )
            for construct in constructors:
                with self.subTest(boundary=construct), self.assertRaises(
                    ConfigurationError
                ) as raised:
                    construct()
                self.assertIn("offline CI", str(raised.exception))
                self.assertNotIn(secret, str(raised.exception))

            with self.assertRaises(ConfigurationError) as factory_guard:
                broker_module._require_credentialed_clients_enabled()
            self.assertNotIn(secret, str(factory_guard.exception))

        # Structural proof keeps the mutation factory out of test call sites:
        # its first executable statements must prove the Render shutdown and
        # bootstrap boundary, then the same offline runtime guard tested above,
        # before rotation, lease, account, credential, or SDK handling.
        factory_tree = ast.parse(
            textwrap.dedent(inspect.getsource(broker_module.create_armed_paper_broker))
        )
        factory = factory_tree.body[0]
        self.assertIsInstance(factory, (ast.FunctionDef, ast.AsyncFunctionDef))
        statements = factory.body  # type: ignore[union-attr]
        executable = statements[1:] if isinstance(statements[0], ast.Expr) else statements
        first_two = executable[:2]
        self.assertEqual(
            [
                "_require_render_broker_boundary",
                "_require_credentialed_clients_enabled",
            ],
            [
                statement.value.func.id  # type: ignore[union-attr]
                for statement in first_two
                if isinstance(statement, ast.Expr)
                and isinstance(statement.value, ast.Call)
                and isinstance(statement.value.func, ast.Name)
            ],
        )

        for value in ("TRUE", "1", " true", "true ", ""):
            with self.subTest(value=value), patch.dict(
                "os.environ", {"AAB4_CI_OFFLINE": value}
            ):
                broker_module._require_credentialed_clients_enabled()

    def test_read_only_preflight_truth_is_strict_and_fixed_origin(self) -> None:
        adapter = AlpacaPaperPreflightClient(
            api_key="fake-key", secret_key="fake-secret"
        )
        responses = [
            _FakeResponse(
                PAPER_TRADING_HOST + "/v2/account",
                {
                    "id": ACCOUNT_ID,
                    "status": "ACTIVE",
                    "equity": "100000",
                    "last_equity": "100000",
                    "buying_power": "100000",
                    "cash": "0",
                    "trading_blocked": False,
                    "account_blocked": False,
                },
            ),
            _FakeResponse(
                PAPER_TRADING_HOST + "/v2/clock",
                {
                    "timestamp": "2026-07-20T15:00:00Z",
                    "is_open": True,
                    "next_open": "2026-07-21T13:30:00Z",
                    "next_close": "2026-07-20T20:00:00Z",
                },
            ),
            _FakeResponse(
                PAPER_TRADING_HOST + "/v2/assets/SPY",
                {
                    "symbol": "SPY",
                    "class": "us_equity",
                    "status": "active",
                    "tradable": True,
                    "fractionable": True,
                },
            ),
        ]
        opener = _QueueOpener(responses)
        adapter._opener = opener  # type: ignore[attr-defined]
        account = adapter.get_account()
        clock = adapter.get_clock()
        asset = adapter.get_asset("SPY")
        self.assertEqual(Decimal("0"), account.cash)
        self.assertEqual(Decimal("100000"), account.equity)
        self.assertEqual(Decimal("100000"), account.last_equity)
        self.assertEqual(Decimal("100000"), account.buying_power)
        self.assertTrue(account.order_entry_eligible)
        self.assertTrue(clock.is_open)
        self.assertEqual("us_equity", asset.asset_class)
        self.assertTrue(asset.tradable)
        self.assertTrue(asset.fractionable)
        self.assertTrue(asset.is_etf)
        self.assertFalse(asset.is_leveraged)
        self.assertEqual(
            [
                PAPER_TRADING_HOST + "/v2/account",
                PAPER_TRADING_HOST + "/v2/clock",
                PAPER_TRADING_HOST + "/v2/assets/SPY",
            ],
            [request.full_url for request, _ in opener.requests],
        )

    def test_changed_response_origin_is_rejected(self) -> None:
        adapter = AlpacaPaperPreflightClient(
            api_key="fake-key", secret_key="fake-secret"
        )
        adapter._opener = _QueueOpener(  # type: ignore[attr-defined]
            [
                _FakeResponse(
                    "https://example.invalid/v2/account",
                    {
                        "id": ACCOUNT_ID,
                        "status": "ACTIVE",
                        "equity": "1",
                        "last_equity": "1",
                        "buying_power": "1",
                        "cash": "1",
                        "trading_blocked": False,
                        "account_blocked": False,
                    },
                )
            ]
        )
        with self.assertRaises(BrokerError):
            adapter.get_account()

    def test_account_risk_fields_fail_closed_when_missing_invalid_or_inconsistent(self) -> None:
        valid = {
            "id": ACCOUNT_ID,
            "status": "ACTIVE",
            "equity": "100000",
            "last_equity": "99000",
            "buying_power": "200000",
            "cash": "50000",
            "trading_blocked": False,
            "account_blocked": False,
        }
        malformed = (
            {key: value for key, value in valid.items() if key != "equity"},
            {key: value for key, value in valid.items() if key != "last_equity"},
            {key: value for key, value in valid.items() if key != "trading_blocked"},
            {**valid, "equity": "NaN"},
            {**valid, "last_equity": "Infinity"},
            {**valid, "trading_blocked": "false"},
            {**valid, "account_blocked": "false"},
            {**valid, "account_blocked": True, "trading_blocked": False},
            {**valid, "equity": "0", "cash": "1", "buying_power": "1"},
        )
        for payload in malformed:
            with self.subTest(payload_keys=sorted(payload)):
                adapter = AlpacaPaperPreflightClient(
                    api_key="fake-key", secret_key="fake-secret"
                )
                adapter._opener = _QueueOpener(  # type: ignore[attr-defined]
                    [_FakeResponse(PAPER_TRADING_HOST + "/v2/account", payload)]
                )
                with self.assertRaises(BrokerError):
                    adapter.get_account()

    def test_optional_account_blocked_field_remains_typed_and_fail_closed(self) -> None:
        payload = {
            "id": ACCOUNT_ID,
            "status": "ACTIVE",
            "equity": "100000",
            "last_equity": "99000",
            "buying_power": "200000",
            "cash": "50000",
            "trading_blocked": False,
        }
        adapter = AlpacaPaperPreflightClient(
            api_key="fake-key", secret_key="fake-secret"
        )
        adapter._opener = _QueueOpener(  # type: ignore[attr-defined]
            [_FakeResponse(PAPER_TRADING_HOST + "/v2/account", payload)]
        )
        account = adapter.get_account()
        self.assertIsNone(account.account_blocked)
        self.assertTrue(account.order_entry_eligible)

    def test_asset_response_must_bind_requested_symbol_and_equity_class(self) -> None:
        malformed = (
            {"symbol": "QQQ", "class": "us_equity"},
            {"symbol": "SPY", "class": "crypto"},
        )
        for override in malformed:
            with self.subTest(override=override):
                adapter = AlpacaPaperPreflightClient(
                    api_key="fake-key", secret_key="fake-secret"
                )
                payload = {
                    "status": "active",
                    "tradable": True,
                    "fractionable": True,
                    **override,
                }
                adapter._opener = _QueueOpener(  # type: ignore[attr-defined]
                    [_FakeResponse(PAPER_TRADING_HOST + "/v2/assets/SPY", payload)]
                )
                with self.assertRaises(BrokerError):
                    adapter.get_asset("SPY")

    def test_read_only_order_lookup_is_fixed_origin_and_strictly_parsed(self) -> None:
        client_order_id = "AAB4:lookup-contract"
        adapter = AlpacaPaperPreflightClient(
            api_key="fake-key", secret_key="fake-secret"
        )
        opener = _QueueOpener(
            [
                _FakeResponse(
                    PAPER_TRADING_HOST
                    + "/v2/orders:by_client_order_id?client_order_id=AAB4%3Alookup-contract",
                    {
                        "id": "broker-order-1",
                        "client_order_id": client_order_id,
                        "symbol": "SPY",
                        "side": "buy",
                        "status": "new",
                        "qty": None,
                        "notional": "10",
                        "filled_qty": "0",
                        "filled_avg_price": None,
                        "updated_at": "2026-07-20T15:00:00Z",
                    },
                )
            ]
        )
        adapter._opener = opener  # type: ignore[attr-defined]
        order = adapter.get_order_by_client_order_id(client_order_id)
        self.assertIsNotNone(order)
        self.assertEqual(OrderState.NEW, order.state)
        self.assertEqual("GET", opener.requests[0][0].get_method())
        self.assertEqual(
            PAPER_TRADING_HOST
            + "/v2/orders:by_client_order_id?client_order_id=AAB4%3Alookup-contract",
            opener.requests[0][0].full_url,
        )

    def test_credentialed_factory_requires_exact_rotation_confirmation(self) -> None:
        for confirmation in ("false", "True", "1", ""):
            with self.subTest(confirmation=confirmation), self.assertRaises(
                ConfigurationError
            ):
                broker_module._require_credentials_rotated(confirmation)
        broker_module._require_credentials_rotated("true")

    def test_public_preflight_transport_is_physically_get_only(self) -> None:
        adapter = AlpacaPaperPreflightClient(
            api_key="fake-key",
            secret_key="fake-secret",
        )
        self.assertFalse(hasattr(adapter, "submit_order"))
        self.assertFalse(hasattr(adapter, "cancel_order"))
        self.assertFalse(hasattr(adapter, "_request_json"))
        self.assertFalse(hasattr(broker_module, "_MUTATION_FACTORY_CAPABILITY"))
        # Recreating the removed attribute cannot add a mutation path.
        adapter._mutation_factory_capability = object()  # type: ignore[attr-defined]
        self.assertFalse(hasattr(adapter, "_request_json"))
        with self.assertRaises(TypeError):
            adapter._read_json("/v2/orders", method="POST")  # type: ignore[call-arg]

    def test_mutation_requests_are_pure_fixed_route_serializations(self) -> None:
        intent = self.persist(self.candidate(stable_id="candidate-adapter-1"))
        submit = broker_module._serialize_paper_submit_request(intent)
        self.assertEqual("POST", submit.method)
        self.assertEqual("/v2/orders", submit.path)
        self.assertFalse(submit.expect_empty)
        self.assertEqual(
            {
                "symbol": "SPY",
                "side": "buy",
                "type": "market",
                "time_in_force": "day",
                "client_order_id": intent.client_order_id,
                "extended_hours": False,
                "notional": "10",
            },
            submit.body,
        )
        cancel = broker_module._serialize_paper_cancel_request("broker/order 1")
        self.assertEqual("DELETE", cancel.method)
        self.assertEqual("/v2/orders/broker%2Forder%201", cancel.path)
        self.assertIsNone(cancel.body)
        self.assertTrue(cancel.expect_empty)

    def test_open_order_list_rejects_any_malformed_member(self) -> None:
        adapter = AlpacaPaperPreflightClient(
            api_key="fake-key", secret_key="fake-secret"
        )
        adapter._opener = _QueueOpener(  # type: ignore[attr-defined]
            [
                _FakeResponse(
                    PAPER_TRADING_HOST
                    + "/v2/orders?status=open&limit=500&direction=asc",
                    [{"id": "apparently-valid"}, "malformed"],
                )
            ]
        )
        with self.assertRaises(BrokerError):
            adapter.list_open_orders()

    def test_fake_models_cash_independently_and_exposes_preflight_truth(self) -> None:
        broker = FakeBroker(
            account_id=ACCOUNT_ID,
            buying_power=Decimal("100000"),
            cash=Decimal("0"),
            clock=lambda: NOW,
        )
        account = broker.get_account()
        self.assertEqual(Decimal("0"), account.cash)
        self.assertEqual(Decimal("100000"), account.equity)
        self.assertEqual(Decimal("100000"), account.last_equity)
        self.assertEqual(Decimal("100000"), account.buying_power)
        self.assertTrue(broker.get_clock().is_open)
        self.assertTrue(broker.get_asset("SPY").fractionable)


if __name__ == "__main__":
    unittest.main()
