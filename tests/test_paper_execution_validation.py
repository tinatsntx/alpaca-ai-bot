from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import unittest
from unittest.mock import patch

from alpaca_bot.broker import BrokerError, FakeBroker
from alpaca_bot.config import PAPER_TRADING_HOST, RuntimeConfig
from alpaca_bot.domain import (
    BrokerOrder,
    OrderState,
    OrderType,
    RiskProfileName,
    RuntimeMode,
)
from alpaca_bot.execution import ExecutionFrozen, OwnershipViolation
from alpaca_bot.paper_execution_validation import (
    MAX_VALIDATION_NOTIONAL,
    PaperExecutionValidationAuthority,
    PaperExecutionValidationSession,
    StaticValidationQuoteSource,
    VALIDATION_CONFIRMATION,
    VALIDATION_MODEL_ID,
    ValidationAuthorityError,
    ValidationBlocked,
    ValidationDataUnavailable,
    ValidationQuote,
)
from alpaca_bot.reconciliation import ReconciliationStatus
from alpaca_bot.safety import AccountEnrollmentManager, PaperSafetyGuard
from alpaca_bot.storage import CoreStore, SQLiteLease, StorageError


NOW = datetime(2026, 7, 20, 15, 0, tzinfo=timezone.utc)
ACCOUNT_ID = "paper-validation-account-1234"
SIGNING_KEY = b"paper-validation-test-key-32bytes-minimum"


class _AcceptedBroker(FakeBroker):
    """Existing network-free fake with an accepted submit response."""

    def submit_order(self, intent, *, dispatch_proof):  # noqa: ANN001
        order = super().submit_order(intent, dispatch_proof=dispatch_proof)
        accepted = replace(order, state=OrderState.ACCEPTED)
        self._orders[intent.client_order_id] = accepted
        return accepted


class _UnknownOnceBroker(FakeBroker):
    def __init__(self, *, accepted_by_broker: bool, **kwargs: object) -> None:
        super().__init__(**kwargs)
        self.accepted_by_broker = accepted_by_broker
        self._configured: set[str] = set()

    def submit_order(self, intent, *, dispatch_proof):  # noqa: ANN001
        if intent.client_order_id not in self._configured:
            self._configured.add(intent.client_order_id)
            self.configure_unknown_once(
                intent.client_order_id,
                accepted_by_broker=self.accepted_by_broker,
            )
        return super().submit_order(intent, dispatch_proof=dispatch_proof)


class _DisconnectedQuoteSource:
    def latest_quote(self, _symbol: str) -> ValidationQuote:
        raise ValidationDataUnavailable("fixture disconnect")


@dataclass
class _Bundle:
    store: CoreStore
    config: RuntimeConfig
    guard: PaperSafetyGuard
    lease: SQLiteLease
    token: object
    broker: FakeBroker
    authority: PaperExecutionValidationAuthority
    session: PaperExecutionValidationSession


class PaperExecutionValidationTests(unittest.TestCase):
    _counter = 0

    def make_bundle(
        self,
        *,
        broker: FakeBroker | None = None,
        quote_source=None,  # noqa: ANN001
        run_id: str | None = None,
        clock=None,  # noqa: ANN001
    ) -> _Bundle:
        type(self)._counter += 1
        suffix = str(type(self)._counter)
        selected_run = run_id or ("validation-run-" + suffix)
        selected_clock = clock or (lambda: NOW)
        store = CoreStore(":memory:")
        self.addCleanup(store.close)
        AccountEnrollmentManager(
            store, process_nonce="enrollment-process-" + suffix
        ).enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=NOW,
        )
        config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.SMOKE,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            allowlisted_symbols=("SPY",),
        )
        guard = PaperSafetyGuard(
            config,
            store,
            clock=selected_clock,
            process_nonce="armed-process-" + suffix,
        )
        lease = SQLiteLease(
            store,
            owner_id="validation-writer-" + suffix,
            clock=selected_clock,
        )
        self.assertTrue(lease.acquire())
        self.addCleanup(lease.release)
        token = guard.arm_tokens.issue(
            config,
            run_id=selected_run,
            observed_account_id=ACCOUNT_ID,
            lease=lease,
            startup_reconciled=True,
            startup_flat=True,
            no_unexplained_orders=True,
        )
        authority = PaperExecutionValidationAuthority.issue(
            signing_key=SIGNING_KEY,
            explicit_confirmation=VALIDATION_CONFIRMATION,
            run_id=selected_run,
            account_id=ACCOUNT_ID,
            symbol="SPY",
            max_notional=MAX_VALIDATION_NOTIONAL,
            ttl=timedelta(minutes=10),
            now_utc=NOW,
            nonce="authority-nonce-" + suffix,
        )
        selected_broker = broker or FakeBroker(
            account_id=ACCOUNT_ID,
            clock=selected_clock,
        )
        source = quote_source or StaticValidationQuoteSource(
            ValidationQuote("SPY", Decimal("99.99"), Decimal("100"), NOW)
        )
        session = PaperExecutionValidationSession(
            config=config,
            store=store,
            broker=selected_broker,
            lease=lease,
            safety_guard=guard,
            arm_token=token,
            authority=authority,
            authority_signing_key=SIGNING_KEY,
            account_id=ACCOUNT_ID,
            quote_source=source,
            clock=selected_clock,
            session_instance_id="validation-instance-" + suffix,
        )
        return _Bundle(
            store,
            config,
            guard,
            lease,
            token,
            selected_broker,
            authority,
            session,
        )

    @staticmethod
    def submit_and_cancel_probe(bundle: _Bundle):  # noqa: ANN205
        result = bundle.session.submit_nonmarketable_probe(
            quantity=Decimal("0.1"),
            limit_price=Decimal("99"),
        )
        bundle.session.cancel_probe(result.stored.intent.intent_id)
        return result.stored.intent

    def test_authority_is_signed_bounded_redacted_and_not_the_adaptive_champion(self) -> None:
        bundle = self.make_bundle()
        self.assertNotEqual("NO_TRADE", VALIDATION_MODEL_ID)
        self.assertEqual(Decimal("25"), bundle.authority.max_notional)
        self.assertNotIn(bundle.authority.signature, repr(bundle.authority))
        self.assertNotIn(SIGNING_KEY.decode("ascii"), repr(bundle.authority))
        self.assertNotIn("signature", bundle.authority.public_evidence())
        self.assertEqual("NO_TRADE", bundle.session._lifecycle_report(
            bundle.session.preflight(), previous_session_instance_id=None
        ).adaptive_champion)

        with self.assertRaises(ValidationAuthorityError):
            PaperExecutionValidationAuthority.issue(
                signing_key=SIGNING_KEY,
                explicit_confirmation="yes",
                run_id="bad-confirmation-run",
                account_id=ACCOUNT_ID,
                symbol="SPY",
                now_utc=NOW,
            )
        with self.assertRaises(ValidationAuthorityError):
            PaperExecutionValidationAuthority.issue(
                signing_key=SIGNING_KEY,
                explicit_confirmation=VALIDATION_CONFIRMATION,
                run_id="oversize-run",
                account_id=ACCOUNT_ID,
                symbol="SPY",
                max_notional=Decimal("25.01"),
                now_utc=NOW,
            )
        tampered = replace(bundle.authority, signature="0" * 64)
        with self.assertRaises(ValidationAuthorityError):
            tampered.verify(
                signing_key=SIGNING_KEY,
                account_id=ACCOUNT_ID,
                now_utc=NOW,
            )

    def test_probe_is_durable_before_submit_duplicate_safe_and_exactly_canceled(self) -> None:
        bundle = self.make_bundle()
        intent = bundle.session.persist_nonmarketable_probe(
            quantity=Decimal("0.1"), limit_price=Decimal("99")
        )
        self.assertEqual([], bundle.broker.submission_history)
        self.assertEqual(OrderType.LIMIT, intent.order_type)
        self.assertEqual(Decimal("99"), intent.limit_price)
        self.assertEqual(VALIDATION_MODEL_ID, intent.model_id)
        events = bundle.store.order_events(intent.intent_id)
        self.assertEqual("persisted", events[0]["to_state"])

        submitted = bundle.session.submit_persisted_intent(intent.intent_id)
        self.assertEqual(OrderState.NEW, submitted.stored.state)
        bundle.session.submit_persisted_intent(intent.intent_id)
        self.assertEqual(
            1, bundle.broker.submission_history.count(intent.client_order_id)
        )
        canceled = bundle.session.cancel_probe(intent.intent_id)
        self.assertEqual(OrderState.CANCELED, canceled.state)
        self.assertEqual([intent.client_order_id], bundle.broker.cancel_history)

    def test_accepted_partial_fill_fill_owned_exit_and_flat_lifecycle(self) -> None:
        broker = _AcceptedBroker(account_id=ACCOUNT_ID, clock=lambda: NOW)
        bundle = self.make_bundle(broker=broker)
        self.submit_and_cancel_probe(bundle)
        entry = bundle.session.submit_fillable_entry(notional=Decimal("10"))
        self.assertEqual(OrderState.ACCEPTED, entry.stored.state)

        partial = broker.fill_order(
            entry.stored.intent.client_order_id,
            filled_quantity=Decimal("0.04"),
            fill_price=Decimal("100"),
            final=False,
        )
        bundle.session.observe_trade_update(entry.stored.intent.intent_id, partial)
        reconciled_partial = bundle.session.reconcile_intent(entry.stored.intent.intent_id)
        self.assertIs(ReconciliationStatus.MATCHED, reconciled_partial.status)
        self.assertEqual(
            Decimal("0.04"),
            bundle.store.owned_quantity(bundle.authority.run_id, "SPY"),
        )

        filled = broker.fill_order(
            entry.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
            final=True,
        )
        bundle.session.observe_trade_update(entry.stored.intent.intent_id, filled)
        bundle.session.reconcile_intent(entry.stored.intent.intent_id)
        exit_result = bundle.session.submit_owned_exit()
        self.assertEqual(OrderState.ACCEPTED, exit_result.stored.state)
        exit_fill = broker.fill_order(
            exit_result.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100.01"),
            final=True,
        )
        bundle.session.observe_trade_update(exit_result.stored.intent.intent_id, exit_fill)
        bundle.session.reconcile_intent(exit_result.stored.intent.intent_id)
        self.assertEqual((), broker.list_positions())
        self.assertEqual(
            Decimal("0"), bundle.store.owned_quantity(bundle.authority.run_id, "SPY")
        )
        self.assertEqual(3, len(broker.submission_history))

    def test_provider_ahead_fill_is_available_to_immediate_owned_exit(self) -> None:
        """A received fill inside the bounded clock envelope remains causal."""

        broker = _AcceptedBroker(account_id=ACCOUNT_ID, clock=lambda: NOW)
        bundle = self.make_bundle(broker=broker, clock=lambda: NOW)
        self.submit_and_cancel_probe(bundle)
        entry = bundle.session.submit_fillable_entry(notional=Decimal("10"))

        provider_fill_time = NOW + timedelta(seconds=2)
        broker._clock = lambda: provider_fill_time
        filled = broker.fill_order(
            entry.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
            final=True,
        )
        # Alpaca REST snapshots record their local receive time while order
        # lifecycle timestamps remain provider-authored.
        broker._clock = lambda: NOW
        bundle.session.observe_trade_update(entry.stored.intent.intent_id, filled)
        bundle.session.reconcile_intent(entry.stored.intent.intent_id)

        strict = bundle.store.ledger_risk_metrics(
            run_id=bundle.authority.run_id,
            symbol="SPY",
            now_utc=NOW,
        )
        bounded = bundle.store.ledger_risk_metrics(
            run_id=bundle.authority.run_id,
            symbol="SPY",
            now_utc=NOW,
            observed_future_tolerance=timedelta(seconds=5),
        )
        self.assertEqual(Decimal("0"), strict["owned_quantity"])
        self.assertEqual(Decimal("0.1"), bounded["owned_quantity"])

        exit_result = bundle.session.submit_owned_exit()
        self.assertEqual(OrderState.ACCEPTED, exit_result.stored.state)
        self.assertEqual(Decimal("0.1"), exit_result.stored.intent.quantity)
        self.assertEqual(3, len(broker.submission_history))
        dispatch = next(
            event
            for event in bundle.store.audit_events("dispatch_risk_revalidated")
            if event.details["intent_id"] == exit_result.stored.intent.intent_id
        )
        self.assertEqual(1, dispatch.details["durable_current_positions"])
        self.assertEqual(
            "10.0",
            dispatch.details["durable_current_gross_notional"],
        )

    def test_provider_fill_beyond_clock_envelope_blocks_owned_exit(self) -> None:
        broker = _AcceptedBroker(account_id=ACCOUNT_ID, clock=lambda: NOW)
        bundle = self.make_bundle(broker=broker, clock=lambda: NOW)
        self.submit_and_cancel_probe(bundle)
        entry = bundle.session.submit_fillable_entry(notional=Decimal("10"))

        broker._clock = lambda: NOW + timedelta(seconds=5, microseconds=1)
        filled = broker.fill_order(
            entry.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
            final=True,
        )
        broker._clock = lambda: NOW
        bundle.session.observe_trade_update(entry.stored.intent.intent_id, filled)
        bundle.session.reconcile_intent(entry.stored.intent.intent_id)

        with self.assertRaises(OwnershipViolation):
            bundle.session.submit_owned_exit()
        self.assertEqual(2, len(broker.submission_history))
        self.assertIsNone(bundle.session._role_intent("owned_exit"))

    def test_partial_fill_restart_reconciliation_then_final_restart_is_flat(self) -> None:
        bundle = self.make_bundle()
        self.submit_and_cancel_probe(bundle)
        entry = bundle.session.submit_fillable_entry(notional=Decimal("10"))
        partial = bundle.broker.fill_order(
            entry.stored.intent.client_order_id,
            filled_quantity=Decimal("0.04"),
            fill_price=Decimal("100"),
            final=False,
        )
        bundle.session.observe_trade_update(entry.stored.intent.intent_id, partial)
        bundle.session.reconcile_intent(entry.stored.intent.intent_id)

        restarted = PaperExecutionValidationSession(
            config=bundle.config,
            store=bundle.store,
            broker=bundle.broker,
            lease=bundle.lease,
            safety_guard=bundle.guard,
            arm_token=bundle.token,
            authority=bundle.authority,
            authority_signing_key=SIGNING_KEY,
            account_id=ACCOUNT_ID,
            quote_source=StaticValidationQuoteSource(
                ValidationQuote("SPY", Decimal("99.99"), Decimal("100"), NOW)
            ),
            clock=lambda: NOW,
            session_instance_id="restart-instance-one",
        )
        partial_report = restarted.restart_reconcile(
            previous_session_instance_id=bundle.session.session_instance_id
        )
        self.assertTrue(partial_report.reconciliation_ok)
        self.assertEqual(1, partial_report.position_count)
        self.assertEqual(Decimal("0.04"), partial_report.owned_quantity)
        self.assertFalse(partial_report.offline_mechanics_complete)

        full = bundle.broker.fill_order(
            entry.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        restarted.observe_trade_update(entry.stored.intent.intent_id, full)
        restarted.reconcile_intent(entry.stored.intent.intent_id)
        exit_result = restarted.submit_owned_exit()
        exit_fill = bundle.broker.fill_order(
            exit_result.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100.01"),
        )
        restarted.observe_trade_update(exit_result.stored.intent.intent_id, exit_fill)
        restarted.reconcile_intent(exit_result.stored.intent.intent_id)

        final_instance = PaperExecutionValidationSession(
            config=bundle.config,
            store=bundle.store,
            broker=bundle.broker,
            lease=bundle.lease,
            safety_guard=bundle.guard,
            arm_token=bundle.token,
            authority=bundle.authority,
            authority_signing_key=SIGNING_KEY,
            account_id=ACCOUNT_ID,
            quote_source=StaticValidationQuoteSource(
                ValidationQuote("SPY", Decimal("99.99"), Decimal("100"), NOW)
            ),
            clock=lambda: NOW,
            session_instance_id="restart-instance-two",
        )
        final_report = final_instance.restart_reconcile(
            previous_session_instance_id=restarted.session_instance_id
        )
        self.assertTrue(final_report.flat)
        self.assertTrue(final_report.offline_mechanics_complete)
        self.assertEqual("NOT_YET_REVALIDATED", final_report.post_rebuild_paper_execution)
        self.assertEqual("NO_TRADE", final_report.adaptive_champion)
        self.assertEqual("FORBIDDEN", final_report.live_money_execution)

    def test_replace_pending_replaced_reject_and_expire_state_mapping(self) -> None:
        replace_bundle = self.make_bundle()
        result = replace_bundle.session.submit_nonmarketable_probe(
            quantity=Decimal("0.1"), limit_price=Decimal("99")
        )
        current = replace_bundle.broker._orders[result.stored.intent.client_order_id]
        pending = replace(current, state=OrderState.REPLACE_PENDING)
        replace_bundle.broker._orders[current.client_order_id] = pending
        replace_bundle.session.observe_trade_update(result.stored.intent.intent_id, pending)
        replaced_order = replace(pending, state=OrderState.REPLACED)
        replace_bundle.broker._orders[current.client_order_id] = replaced_order
        replace_bundle.session.observe_trade_update(
            result.stored.intent.intent_id, replaced_order
        )
        self.assertEqual(
            OrderState.REPLACED,
            replace_bundle.store.get_intent(result.stored.intent.intent_id).state,
        )
        replace_bundle.session.cancel_probe(result.stored.intent.intent_id)

        for terminal_state in (OrderState.REJECTED, OrderState.EXPIRED):
            with self.subTest(state=terminal_state.value):
                bundle = self.make_bundle()
                terminal_result = bundle.session.submit_nonmarketable_probe(
                    quantity=Decimal("0.1"), limit_price=Decimal("99")
                )
                broker_order = bundle.broker._orders[
                    terminal_result.stored.intent.client_order_id
                ]
                terminal = replace(broker_order, state=terminal_state)
                bundle.broker._orders[broker_order.client_order_id] = terminal
                bundle.session.observe_trade_update(
                    terminal_result.stored.intent.intent_id, terminal
                )
                reconciled = bundle.session.reconcile_intent(
                    terminal_result.stored.intent.intent_id
                )
                self.assertIs(ReconciliationStatus.MATCHED, reconciled.status)
                self.assertEqual(
                    terminal_state,
                    bundle.store.get_intent(
                        terminal_result.stored.intent.intent_id
                    ).state,
                )

    def test_unknown_before_submit_retries_only_after_absence_and_accept_timeout_dedupes(self) -> None:
        before_broker = _UnknownOnceBroker(
            accepted_by_broker=False,
            account_id=ACCOUNT_ID,
            clock=lambda: NOW,
        )
        before = self.make_bundle(broker=before_broker)
        unknown = before.session.submit_nonmarketable_probe(
            quantity=Decimal("0.1"), limit_price=Decimal("99")
        )
        self.assertEqual(OrderState.SUBMIT_UNKNOWN, unknown.stored.state)
        retried = before.session.retry_submit_unknown(unknown.stored.intent.intent_id)
        self.assertEqual(OrderState.NEW, retried.stored.state)
        self.assertEqual(
            2,
            before_broker.submission_history.count(
                unknown.stored.intent.client_order_id
            ),
        )

        after_broker = _UnknownOnceBroker(
            accepted_by_broker=True,
            account_id=ACCOUNT_ID,
            clock=lambda: NOW,
        )
        after = self.make_bundle(broker=after_broker)
        accepted_unknown = after.session.submit_nonmarketable_probe(
            quantity=Decimal("0.1"), limit_price=Decimal("99")
        )
        self.assertEqual(OrderState.NEW, accepted_unknown.stored.state)
        self.assertTrue(accepted_unknown.reconciled)
        self.assertEqual(
            1,
            after_broker.submission_history.count(
                accepted_unknown.stored.intent.client_order_id
            ),
        )

    def test_unowned_order_and_position_block_without_modification(self) -> None:
        order_bundle = self.make_bundle()
        order_bundle.broker.inject_external_order(
            client_order_id="manual-paper-order", symbol="QQQ"
        )
        with self.assertRaises(ValidationBlocked):
            order_bundle.session.preflight()
        self.assertTrue(order_bundle.store.is_frozen)
        self.assertEqual([], order_bundle.broker.cancel_history)
        self.assertEqual([], order_bundle.broker.submission_history)

        position_bundle = self.make_bundle()
        position_bundle.broker.inject_external_position("SPY", Decimal("0.2"))
        with self.assertRaises(ValidationBlocked):
            position_bundle.session.preflight()
        self.assertTrue(position_bundle.store.is_frozen)
        self.assertEqual([], position_bundle.broker.cancel_history)
        self.assertEqual([], position_bundle.broker.submission_history)

    def test_database_failure_freezes_before_any_broker_submission(self) -> None:
        bundle = self.make_bundle()
        with patch.object(
            bundle.store,
            "persist_intent",
            side_effect=StorageError("injected transaction failure"),
        ):
            with self.assertRaises(ValidationBlocked):
                bundle.session.submit_nonmarketable_probe(
                    quantity=Decimal("0.1"), limit_price=Decimal("99")
                )
        self.assertEqual([], bundle.broker.submission_history)
        self.assertTrue(bundle.store.is_frozen)
        self.assertEqual("validation_database_failure", bundle.store.freeze_reason)

    def test_frozen_core_still_allows_exact_owned_cancel_and_flatten(self) -> None:
        cancel_bundle = self.make_bundle()
        probe = cancel_bundle.session.submit_nonmarketable_probe(
            quantity=Decimal("0.1"), limit_price=Decimal("99")
        )
        cancel_bundle.store.freeze("injected_freeze_before_cancel", now_utc=NOW)
        canceled = cancel_bundle.session.cancel_probe(probe.stored.intent.intent_id)
        self.assertEqual(OrderState.CANCELED, canceled.state)
        self.assertEqual(
            [probe.stored.intent.client_order_id], cancel_bundle.broker.cancel_history
        )

        exit_bundle = self.make_bundle()
        self.submit_and_cancel_probe(exit_bundle)
        entry = exit_bundle.session.submit_fillable_entry(notional=Decimal("10"))
        entry_fill = exit_bundle.broker.fill_order(
            entry.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        exit_bundle.session.observe_trade_update(
            entry.stored.intent.intent_id, entry_fill
        )
        exit_bundle.session.reconcile_intent(entry.stored.intent.intent_id)
        exit_bundle.store.freeze("injected_freeze_before_exit", now_utc=NOW)
        # Fresh-process recovery deliberately has no normal armed capability;
        # only the frozen durable ownership ledger authorizes this exact exit.
        exit_bundle.session.arm_token = "invalid-expired-cleanup-token"
        exit_result = exit_bundle.session.submit_owned_exit()
        self.assertTrue(exit_result.stored.approval_snapshot["emergency_cleanup"])
        exit_fill = exit_bundle.broker.fill_order(
            exit_result.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100.01"),
        )
        exit_bundle.session.observe_trade_update(
            exit_result.stored.intent.intent_id, exit_fill
        )
        exit_bundle.session.reconcile_intent(exit_result.stored.intent.intent_id)
        self.assertEqual((), exit_bundle.broker.list_positions())
        self.assertEqual(
            Decimal("0"),
            exit_bundle.store.owned_quantity(exit_bundle.authority.run_id, "SPY"),
        )

    def test_confirmed_zero_submit_cleanup_can_use_one_new_durable_identity(self) -> None:
        bundle = self.make_bundle()
        self.submit_and_cancel_probe(bundle)
        entry = bundle.session.submit_fillable_entry(notional=Decimal("10"))
        entry_fill = bundle.broker.fill_order(
            entry.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        bundle.session.observe_trade_update(entry.stored.intent.intent_id, entry_fill)
        bundle.session.reconcile_intent(entry.stored.intent.intent_id)
        bundle.store.freeze("paper_validation_failed_safe", now_utc=NOW)
        bundle.session.arm_token = "invalid-expired-cleanup-token"

        with patch.object(
            bundle.session.executor,
            "submit_intent",
            side_effect=ExecutionFrozen("injected pre-submit stop"),
        ):
            with self.assertRaises(ExecutionFrozen):
                bundle.session.submit_owned_exit()

        first_exit = next(
            stored
            for stored in bundle.store.list_intents(run_id=bundle.authority.run_id)
            if "owned_exit" in stored.candidate.reason_codes
        )
        self.assertEqual(OrderState.PERSISTED, first_exit.state)
        self.assertEqual(0, first_exit.submission_attempts)
        self.assertIsNone(first_exit.broker_order_id)
        bundle.store._terminalize_zero_submit_validation_intent(
            first_exit.intent.intent_id,
            occurred_at_utc=NOW,
        )

        retry = bundle.session.submit_owned_exit()
        self.assertNotEqual(first_exit.intent.intent_id, retry.stored.intent.intent_id)
        self.assertEqual(OrderState.NEW, retry.stored.state)
        self.assertEqual(
            1,
            bundle.broker.submission_history.count(
                retry.stored.intent.client_order_id
            ),
        )
        self.assertEqual(Decimal("0.1"), retry.stored.intent.quantity)

    def test_stale_quote_disconnects_and_unknown_updates_fail_closed(self) -> None:
        stale = self.make_bundle(
            quote_source=StaticValidationQuoteSource(
                ValidationQuote(
                    "SPY",
                    Decimal("99.99"),
                    Decimal("100"),
                    NOW - timedelta(seconds=6),
                )
            )
        )
        with self.assertRaises(ValidationBlocked):
            stale.session.submit_nonmarketable_probe(
                quantity=Decimal("0.1"), limit_price=Decimal("99")
            )
        self.assertEqual([], stale.broker.submission_history)
        reasons = {
            reason
            for event in stale.store.audit_events("risk_decision")
            for reason in event.details["reason_codes"]
        }
        self.assertIn("quote_stale", reasons)

        disconnected = self.make_bundle(quote_source=_DisconnectedQuoteSource())
        with self.assertRaises(ValidationDataUnavailable):
            disconnected.session.submit_nonmarketable_probe(
                quantity=Decimal("0.1"), limit_price=Decimal("99")
            )
        self.assertEqual([], disconnected.broker.submission_history)
        self.assertEqual(
            "validation_market_data_unavailable", disconnected.store.freeze_reason
        )

        channel = self.make_bundle()
        channel.session.record_disconnect("trade_updates")
        self.assertEqual(
            "validation_trade_updates_disconnected", channel.store.freeze_reason
        )
        with self.assertRaises(ExecutionFrozen):
            channel.session.submit_nonmarketable_probe(
                quantity=Decimal("0.1"), limit_price=Decimal("99")
            )
        self.assertEqual([], channel.broker.submission_history)

        unknown = self.make_bundle()
        external = BrokerOrder(
            client_order_id="manual-client-order",
            broker_order_id="manual-broker-order",
            symbol="SPY",
            side="buy",
            state=OrderState.NEW,
            updated_at_utc=NOW,
            quantity=Decimal("0.1"),
        )
        with self.assertRaises(OwnershipViolation):
            unknown.session.observe_trade_update("missing-intent", external)
        self.assertEqual("validation_unknown_broker_order", unknown.store.freeze_reason)
        self.assertEqual([], unknown.broker.submission_history)

    def test_quote_observed_during_fetch_uses_refreshed_local_context(self) -> None:
        current = [NOW]

        class _QuoteObservedDuringFetch:
            def latest_quote(self, _symbol: str) -> ValidationQuote:
                current[0] = NOW + timedelta(seconds=2)
                return ValidationQuote(
                    "SPY",
                    Decimal("99.99"),
                    Decimal("100"),
                    current[0],
                )

        bundle = self.make_bundle(
            quote_source=_QuoteObservedDuringFetch(),
            clock=lambda: current[0],
        )
        result = bundle.session.submit_nonmarketable_probe(
            quantity=Decimal("0.1"),
            limit_price=Decimal("99"),
        )

        self.assertEqual(OrderState.NEW, result.stored.state)
        self.assertEqual(current[0], result.stored.risk_decision.decided_at_utc)
        self.assertEqual(1, len(bundle.broker.submission_history))

    def test_broker_disconnect_and_existing_freeze_make_no_submission(self) -> None:
        disconnected = self.make_bundle()

        def fail_account():
            raise BrokerError("injected paper REST disconnect")

        disconnected.broker.get_account = fail_account  # type: ignore[method-assign]
        with self.assertRaises(ValidationBlocked):
            disconnected.session.preflight()
        self.assertTrue(disconnected.store.is_frozen)
        self.assertEqual([], disconnected.broker.submission_history)

        frozen = self.make_bundle()
        frozen.store.freeze("injected_integrity_freeze", now_utc=NOW)
        with self.assertRaises(ExecutionFrozen):
            frozen.session.submit_nonmarketable_probe(
                quantity=Decimal("0.1"), limit_price=Decimal("99")
            )
        self.assertEqual([], frozen.broker.submission_history)


if __name__ == "__main__":
    unittest.main()
