from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from threading import Event, Thread
import unittest
from unittest.mock import patch

from alpaca.common.enums import BaseURL
from alpaca.trading.enums import OrderSide as AlpacaOrderSide
from alpaca.trading.enums import OrderType as AlpacaOrderType
from alpaca.trading.enums import TimeInForce as AlpacaTimeInForce
from alpaca.trading.requests import MarketOrderRequest

import alpaca_bot
import alpaca_bot.broker as broker_module
from alpaca_bot.broker import (
    AlpacaPaperExecutionAdapter,
    BrokerError,
    BrokerSubmissionUnknown,
)
from alpaca_bot.config import PAPER_TRADING_HOST, ConfigurationError, RuntimeConfig
from alpaca_bot.domain import OrderSide, OrderState, RiskProfileName, RuntimeMode, TradeCandidate
from alpaca_bot.execution import OrderExecutor
from alpaca_bot.safety import AccountEnrollmentManager, PaperSafetyGuard, RiskContext
from alpaca_bot.storage import CoreStore, SQLiteLease


NOW = datetime(2026, 7, 20, 15, 0, tzinfo=timezone.utc)
ACCOUNT_ID = "paper-account-adapter"


class _NeverNetworkSession:
    def __init__(self) -> None:
        self.trust_env = True
        self.proxies: dict[str, str] = {}
        self.calls: list[tuple[str, str, dict[str, object]]] = []

    def request(self, method: str, url: str, **kwargs: object) -> object:
        self.calls.append((method, url, kwargs))
        raise AssertionError("network access is forbidden in adapter tests")


class _FakeTradingClient:
    def __init__(self) -> None:
        self._base_url = BaseURL.TRADING_PAPER
        self._sandbox = True
        self._retry = 0
        self._retry_codes: list[int] = []
        self._session = _NeverNetworkSession()
        self.submit_calls: list[object] = []
        self.cancel_calls: list[str] = []
        self.submit_response: object | None = None
        self.submit_error: BaseException | None = None
        self.lookup_response: object | None = None
        self.lookup_error: BaseException | None = None
        self.cancel_error: BaseException | None = None

    def submit_order(self, request: object) -> object:
        self.submit_calls.append(request)
        if self.submit_error is not None:
            raise self.submit_error
        return self.submit_response

    def get_order_by_client_id(self, _client_order_id: str) -> object:
        if self.lookup_error is not None:
            raise self.lookup_error
        return self.lookup_response

    def cancel_order_by_id(self, broker_order_id: str) -> None:
        self.cancel_calls.append(str(broker_order_id))
        if self.cancel_error is not None:
            raise self.cancel_error


class _StatusError(RuntimeError):
    def __init__(self, status_code: int | None, secret: str = "never-print-me") -> None:
        super().__init__(secret)
        self.status_code = status_code


class _RecordingSession:
    def __init__(self) -> None:
        self.trust_env = True
        self.proxies: dict[str, str] = {}
        self.calls: list[tuple[str, str, dict[str, object]]] = []

    def request(self, method: str, url: str, **kwargs: object) -> str:
        self.calls.append((method, url, kwargs))
        return "ok"


class AdapterPureContractTests(unittest.TestCase):
    def _intent(self, *, quantity: Decimal | None = Decimal("0.1")):
        candidate = TradeCandidate(
            stable_id="adapter-candidate-pure",
            strategy_id="adapter-strategy",
            strategy_version="v1",
            symbol="SPY",
            side=OrderSide.BUY,
            observed_at_utc=NOW,
            available_at_utc=NOW,
            run_id="adapter-run",
            correlation_id="adapter-correlation",
            base_quantity=quantity,
            base_notional=None if quantity is not None else Decimal("10"),
            model_id="adapter-model",
        )
        from alpaca_bot.domain import RiskDecision, build_order_intent

        decision = RiskDecision(
            decision_id="adapter-risk",
            candidate_id=candidate.stable_id,
            approved=True,
            reason_codes=("approved",),
            profile=RiskProfileName.SMOKE,
            policy_hash="adapter-policy",
            decided_at_utc=NOW,
            approved_quantity=quantity,
            approved_notional=None if quantity is not None else Decimal("10"),
        )
        return build_order_intent(candidate, decision, created_at_utc=NOW)

    def test_public_adapter_is_exported_but_direct_construction_is_rejected(self) -> None:
        self.assertIs(alpaca_bot.AlpacaPaperExecutionAdapter, AlpacaPaperExecutionAdapter)
        with self.assertRaises(ConfigurationError):
            AlpacaPaperExecutionAdapter(
                api_key="fake",
                secret_key="fake",
                safety_guard=None,  # type: ignore[arg-type]
                lease=None,  # type: ignore[arg-type]
                arm_token=None,  # type: ignore[arg-type]
                timeout_seconds=1,
                _construction_token=object(),
            )

    def test_adapter_rejects_an_uncharacterized_sdk_version(self) -> None:
        with patch.object(broker_module, "package_version", return_value="0.44.0"):
            with self.assertRaises(ConfigurationError):
                broker_module._require_supported_alpaca_sdk()

    def test_sdk_request_preserves_historical_market_path_and_v4_identity(self) -> None:
        intent = self._intent()
        request = broker_module._sdk_order_request(intent)
        self.assertIsInstance(request, MarketOrderRequest)
        self.assertEqual(
            {
                "symbol": "SPY",
                "qty": 0.1,
                "side": AlpacaOrderSide.BUY,
                "type": AlpacaOrderType.MARKET,
                "time_in_force": AlpacaTimeInForce.DAY,
                "extended_hours": False,
                "client_order_id": intent.client_order_id,
            },
            request.to_request_fields(),
        )

    def test_sdk_statuses_map_to_durable_states_and_preserve_identity(self) -> None:
        expected = {
            "accepted": OrderState.ACCEPTED,
            "new": OrderState.NEW,
            "partially_filled": OrderState.PARTIALLY_FILLED,
            "filled": OrderState.FILLED,
            "pending_cancel": OrderState.CANCEL_PENDING,
            "canceled": OrderState.CANCELED,
            "pending_replace": OrderState.REPLACE_PENDING,
            "replaced": OrderState.REPLACED,
        }
        intent = self._intent()
        for status, state in expected.items():
            with self.subTest(status=status):
                order = broker_module._sdk_order_to_broker_order(
                    {
                        "id": "broker-order-pure",
                        "client_order_id": intent.client_order_id,
                        "symbol": intent.symbol,
                        "side": "buy",
                        "status": status,
                        "updated_at": NOW,
                        "qty": "0.1",
                        "filled_qty": "0.05" if "fill" in status else "0",
                        "filled_avg_price": "100" if "fill" in status else None,
                    }
                )
                self.assertEqual(state, order.state)
                self.assertEqual(intent.client_order_id, order.client_order_id)
                self.assertEqual("broker-order-pure", order.broker_order_id)

    def test_fixed_sdk_session_rejects_other_origins_and_forces_safe_options(self) -> None:
        delegate = _RecordingSession()
        session = broker_module._FixedPaperSdkSession(delegate, 3.5)
        self.assertFalse(delegate.trust_env)
        self.assertEqual(
            "ok",
            session.request("POST", PAPER_TRADING_HOST + "/v2/orders", timeout=99),
        )
        _, _, options = delegate.calls[0]
        self.assertEqual(3.5, options["timeout"])
        self.assertIs(options["allow_redirects"], False)
        self.assertEqual({}, options["proxies"])
        with self.assertRaises(BrokerError):
            session.request("POST", "https://api.alpaca.markets/v2/orders")
        self.assertEqual(1, len(delegate.calls))

    def test_fixed_sdk_contract_disables_automatic_mutation_retries(self) -> None:
        client = _FakeTradingClient()
        client._session = broker_module._FixedPaperSdkSession(client._session, 2)
        broker_module._require_fixed_paper_sdk(client)
        client._retry = 1
        with self.assertRaises(ConfigurationError):
            broker_module._require_fixed_paper_sdk(client)

    def test_duplicate_and_uncertain_errors_are_sanitized_unknown_outcomes(self) -> None:
        for status in (404, 409, 422, 429, 500, None):
            with self.subTest(status=status), self.assertRaises(
                BrokerSubmissionUnknown
            ) as caught:
                broker_module._raise_sdk_mutation_error(_StatusError(status), "submit")
            self.assertNotIn("never-print-me", str(caught.exception))
        with self.assertRaises(BrokerError) as caught:
            broker_module._raise_sdk_mutation_error(_StatusError(401), "submit")
        self.assertNotIn("never-print-me", str(caught.exception))


class AdapterGuardedMutationTests(unittest.TestCase):
    def setUp(self) -> None:
        offline = patch.dict("os.environ", {"AAB4_CI_OFFLINE": ""})
        offline.start()
        self.addCleanup(offline.stop)
        self.now = NOW
        self.store = CoreStore(":memory:")
        AccountEnrollmentManager(
            self.store, process_nonce="adapter-enrollment"
        ).enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=NOW,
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
            process_nonce="adapter-armed",
        )
        self.lease = SQLiteLease(
            self.store, owner_id="adapter-writer", clock=lambda: self.now
        )
        self.assertTrue(self.lease.acquire())
        self.token = self.guard.arm_tokens.issue(
            self.config,
            run_id="adapter-run",
            observed_account_id=ACCOUNT_ID,
            lease=self.lease,
            startup_reconciled=True,
            startup_flat=True,
            no_unexplained_orders=True,
        )
        self.sdk = _FakeTradingClient()
        with patch("alpaca.trading.client.TradingClient", return_value=self.sdk):
            self.adapter = AlpacaPaperExecutionAdapter(
                api_key="fake-key",
                secret_key="fake-secret",
                safety_guard=self.guard,
                lease=self.lease,
                arm_token=self.token,
                timeout_seconds=2,
                _construction_token=broker_module._ADAPTER_CONSTRUCTION_TOKEN,
            )
        self.executor = OrderExecutor(
            store=self.store,
            broker=self.adapter,
            lease=self.lease,
            risk_engine=self.guard.risk,
            clock=lambda: self.now,
        )

    def tearDown(self) -> None:
        self.lease.release()
        self.store.close()

    def _candidate(self, suffix: str = "one") -> TradeCandidate:
        return TradeCandidate(
            stable_id=f"adapter-candidate-{suffix}",
            strategy_id="adapter-strategy",
            strategy_version="v1",
            symbol="SPY",
            side=OrderSide.BUY,
            observed_at_utc=NOW,
            available_at_utc=NOW,
            run_id="adapter-run",
            correlation_id=f"adapter-correlation-{suffix}",
            base_quantity=Decimal("0.1"),
            model_id="adapter-model",
        )

    def _context(self) -> RiskContext:
        return RiskContext(
            run_id="adapter-run",
            account_id=ACCOUNT_ID,
            now_utc=NOW,
            run_deadline_at_utc=NOW + timedelta(minutes=5),
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.SMOKE,
            trading_host=PAPER_TRADING_HOST,
            feed="iex",
            lease_held=True,
            market_open=True,
            regular_hours=True,
            asset_tradable=True,
            asset_fractionable=True,
            asset_class="us_equity",
            asset_status="active",
            asset_is_etf=True,
            asset_is_leveraged=False,
            quote_bid=Decimal("99.99"),
            quote_ask=Decimal("100"),
            quote_observed_at_utc=NOW,
            reconciliation_ok=True,
            data_gap_free=True,
            duplicate_free=True,
            ownership_conflict_free=True,
            startup_flat=True,
            no_unexplained_orders=True,
            dedicated_account=True,
            account_status="ACTIVE",
            kill_switch_active=False,
            current_gross_notional=Decimal("0"),
            current_positions=0,
            submissions_today=0,
            round_trips_today=0,
            daily_loss=Decimal("0"),
            buying_power=Decimal("100000"),
            cash_available=Decimal("10000"),
            owned_quantity=Decimal("0"),
            model_hash_approved=True,
            configuration_hash_approved=True,
            configuration_hash=self.config.configuration_hash,
        )

    def _begin_submit(self, suffix: str = "one"):
        decision, intent = self.executor.approve_and_persist(
            self._candidate(suffix), self._context(), self.token
        )
        self.assertTrue(decision.approved)
        self.assertIsNotNone(intent)
        self.executor.state_machine._begin_submission(intent.intent_id, source="adapter_test")
        proof = self.store._issue_dispatch_proof(
            intent.intent_id,
            action="submit",
            now_utc=NOW,
            required_lease_name=self.lease.name,
            required_lease_owner_id=self.lease.owner_id,
            required_lease_acquisition_token=(
                self.lease._authority_acquisition_token()
            ),
            clock=lambda: self.now,
        )
        return intent, proof

    @staticmethod
    def _response(intent: object, *, status: str = "accepted") -> dict[str, object]:
        return {
            "id": "broker-order-adapter",
            "client_order_id": intent.client_order_id,
            "symbol": intent.symbol,
            "side": intent.side.value,
            "status": status,
            "updated_at": NOW,
            "qty": str(intent.quantity),
            "filled_qty": "0",
            "filled_avg_price": None,
        }

    def test_submit_requires_durable_proof_and_preserves_exact_client_identity(self) -> None:
        intent, proof = self._begin_submit()
        self.sdk.submit_response = self._response(intent)
        with self.assertRaises(BrokerError):
            self.adapter.submit_order(intent, dispatch_proof="forged-not-durable")
        self.assertEqual([], self.sdk.submit_calls)
        order = self.adapter.submit_order(intent, dispatch_proof=proof)
        self.assertEqual(intent.client_order_id, order.client_order_id)
        self.assertEqual(OrderState.ACCEPTED, order.state)
        self.assertEqual(1, len(self.sdk.submit_calls))
        fields = self.sdk.submit_calls[0].to_request_fields()
        self.assertEqual(intent.client_order_id, fields["client_order_id"])
        with self.assertRaises(BrokerError):
            self.adapter.submit_order(intent, dispatch_proof=proof)
        self.assertEqual(1, len(self.sdk.submit_calls))

    def test_malformed_lease_generation_proof_never_reaches_sdk(self) -> None:
        intent, proof = self._begin_submit("malformed-proof-generation")
        with self.store._transaction() as connection:
            connection.execute(
                "UPDATE dispatch_proofs SET lease_acquisition_token=? "
                "WHERE intent_id=? AND action='submit'",
                ("legacy-unbound", intent.intent_id),
            )
        self.sdk.submit_response = self._response(intent)

        with self.assertRaises(BrokerError):
            self.adapter.submit_order(intent, dispatch_proof=proof)

        self.assertEqual([], self.sdk.submit_calls)
        status = self.store._latest_dispatch_proof_status(
            intent.intent_id,
            action="submit",
        )
        self.assertIsNotNone(status)
        assert status is not None
        self.assertIsNone(status["consumed_at_utc"])

    def test_same_owner_reacquire_rejects_old_proof_and_new_proof_succeeds(self) -> None:
        intent, stale_proof = self._begin_submit("same-owner-aba")
        self.sdk.submit_response = self._response(intent)
        self.assertTrue(self.lease.release())
        successor = SQLiteLease(
            self.store,
            owner_id="adapter-writer",
            clock=lambda: self.now,
        )
        self.assertTrue(successor.acquire())
        successor_sdk = _FakeTradingClient()
        successor_sdk.submit_response = self._response(intent)
        with patch(
            "alpaca.trading.client.TradingClient", return_value=successor_sdk
        ):
            successor_adapter = AlpacaPaperExecutionAdapter(
                api_key="fake-key",
                secret_key="fake-secret",
                safety_guard=self.guard,
                lease=successor,
                arm_token=self.token,
                timeout_seconds=2,
                _construction_token=broker_module._ADAPTER_CONSTRUCTION_TOKEN,
            )

        with self.assertRaises(BrokerError):
            successor_adapter.submit_order(intent, dispatch_proof=stale_proof)
        self.assertEqual([], successor_sdk.submit_calls)
        stale_status = self.store._latest_dispatch_proof_status(
            intent.intent_id,
            action="submit",
        )
        self.assertIsNotNone(stale_status)
        assert stale_status is not None
        self.assertIsNone(stale_status["consumed_at_utc"])

        self.now += timedelta(seconds=6)
        successor.heartbeat()
        successor_executor = OrderExecutor(
            store=self.store,
            broker=successor_adapter,
            lease=successor,
            risk_engine=self.guard.risk,
            clock=lambda: self.now,
        )
        successor_executor.state_machine.transition(
            intent.intent_id,
            OrderState.REJECTED,
            source="same_owner_stale_proof_confirmed_unreached",
        )
        decision, fresh_intent = successor_executor.approve_and_persist(
            self._candidate("fresh-successor"),
            self._context(),
            self.token,
        )
        self.assertTrue(decision.approved)
        self.assertIsNotNone(fresh_intent)
        assert fresh_intent is not None
        successor_executor.state_machine._begin_submission(
            fresh_intent.intent_id,
            source="same_owner_successor_test",
        )
        fresh_proof = self.store._issue_dispatch_proof(
            fresh_intent.intent_id,
            action="submit",
            now_utc=self.now,
            required_lease_name=successor.name,
            required_lease_owner_id=successor.owner_id,
            required_lease_acquisition_token=(
                successor._authority_acquisition_token()
            ),
            clock=lambda: self.now,
        )
        successor_sdk.submit_response = self._response(fresh_intent)
        accepted = successor_adapter.submit_order(
            fresh_intent,
            dispatch_proof=fresh_proof,
        )
        self.assertEqual(fresh_intent.client_order_id, accepted.client_order_id)
        self.assertEqual(1, len(successor_sdk.submit_calls))
        self.assertTrue(successor.release())

    def test_submit_samples_proof_time_after_core_lock_wait(self) -> None:
        intent, proof = self._begin_submit("proof-expiry")
        with self.store._transaction() as connection:
            connection.execute(
                "UPDATE dispatch_proofs SET expires_at_utc=? "
                "WHERE intent_id=? AND action='submit'",
                (
                    (self.now + timedelta(seconds=2)).isoformat(
                        timespec="microseconds"
                    ),
                    intent.intent_id,
                ),
            )
        self.sdk.submit_response = self._response(intent)
        original_consume = self.adapter._consume_dispatch_authority
        core_locked = Event()
        release_core = Event()
        clock_called = Event()
        sampled_before_release: list[bool] = []
        original_clock = self.guard.arm_tokens.clock

        def observed_clock():
            clock_called.set()
            return original_clock()

        self.guard.arm_tokens.clock = observed_clock

        def briefly_hold_core() -> None:
            with self.store._lock:
                core_locked.set()
                if not release_core.wait(1):
                    raise AssertionError("proof expiry core holder timed out")

        def contend_then_consume(**kwargs):
            holder = Thread(target=briefly_hold_core, daemon=True)
            holder.start()
            self.assertTrue(core_locked.wait(1))
            clock_called.clear()

            def expire_then_release() -> None:
                Event().wait(0.05)
                sampled_before_release.append(clock_called.is_set())
                self.now += timedelta(seconds=3)
                release_core.set()

            expiry = Thread(target=expire_then_release, daemon=True)
            expiry.start()
            try:
                return original_consume(**kwargs)
            finally:
                holder.join(1)
                expiry.join(1)

        self.adapter._consume_dispatch_authority = contend_then_consume  # type: ignore[method-assign]
        with self.assertRaises(BrokerError):
            self.adapter.submit_order(intent, dispatch_proof=proof)
        self.assertEqual([False], sampled_before_release)
        self.assertEqual([], self.sdk.submit_calls)

    def test_executor_rejects_adapter_with_different_lease_or_store(self) -> None:
        other_store = CoreStore(":memory:")
        self.addCleanup(other_store.close)
        other_lease = SQLiteLease(
            other_store, owner_id="different-adapter-writer", clock=lambda: NOW
        )
        self.assertTrue(other_lease.acquire())
        self.addCleanup(other_lease.release)

        with self.assertRaises(ConfigurationError):
            OrderExecutor(
                store=other_store,
                broker=self.adapter,
                lease=other_lease,
                risk_engine=self.guard.risk,
                clock=lambda: NOW,
            )

    def test_final_sink_rechecks_fixed_paper_origin_sandbox_and_no_retry(self) -> None:
        intent, proof = self._begin_submit("fixed-sink")
        self.sdk.submit_response = self._response(intent)
        for name, unsafe in (
            ("_retry", 1),
            ("_sandbox", False),
            ("_base_url", "https://api.alpaca.markets"),
        ):
            with self.subTest(name=name):
                original = getattr(self.sdk, name)
                setattr(self.sdk, name, unsafe)
                try:
                    with self.assertRaises(ConfigurationError):
                        self.adapter.submit_order(intent, dispatch_proof=proof)
                finally:
                    setattr(self.sdk, name, original)
                self.assertIsNone(
                    self.store._latest_dispatch_proof_status(
                        intent.intent_id, action="submit"
                    )["consumed_at_utc"]
                )
        fixed_session = self.sdk._session
        self.sdk._session = _NeverNetworkSession()
        try:
            with self.assertRaises(ConfigurationError):
                self.adapter.submit_order(intent, dispatch_proof=proof)
        finally:
            self.sdk._session = fixed_session
        fixed_session._delegate.trust_env = True
        try:
            with self.assertRaises(ConfigurationError):
                self.adapter.submit_order(intent, dispatch_proof=proof)
        finally:
            fixed_session._delegate.trust_env = False
        fixed_session._delegate.proxies = {"https": "http://proxy.invalid"}
        try:
            with self.assertRaises(ConfigurationError):
                self.adapter.submit_order(intent, dispatch_proof=proof)
        finally:
            fixed_session._delegate.proxies = {}
        self.assertEqual([], self.sdk.submit_calls)
    def test_duplicate_response_becomes_unknown_for_reconciliation(self) -> None:
        intent, proof = self._begin_submit("duplicate")
        self.sdk.submit_error = _StatusError(422)
        with self.assertRaises(BrokerSubmissionUnknown) as caught:
            self.adapter.submit_order(intent, dispatch_proof=proof)
        self.assertNotIn("never-print-me", str(caught.exception))
        self.assertEqual(1, len(self.sdk.submit_calls))

    def test_cancel_is_exactly_owner_and_durable_broker_id_scoped(self) -> None:
        intent, proof = self._begin_submit("cancel")
        self.sdk.submit_response = self._response(intent)
        accepted = self.adapter.submit_order(intent, dispatch_proof=proof)
        self.executor.state_machine.apply_broker_order(
            intent.intent_id, accepted, source="adapter_test_submit"
        )
        self.executor.state_machine.transition(
            intent.intent_id, OrderState.CANCEL_PENDING, source="adapter_test_cancel"
        )
        cancel_proof = self.store._issue_dispatch_proof(
            intent.intent_id,
            action="cancel",
            now_utc=NOW,
            required_lease_name=self.lease.name,
            required_lease_owner_id=self.lease.owner_id,
            required_lease_acquisition_token=(
                self.lease._authority_acquisition_token()
            ),
            clock=lambda: self.now,
        )
        self.sdk.lookup_response = self._response(intent)
        with self.assertRaises(BrokerError):
            self.adapter.cancel_order(
                intent.client_order_id, dispatch_proof="forged-not-durable"
            )
        self.assertEqual([], self.sdk.cancel_calls)
        canceled = self.adapter.cancel_order(
            intent.client_order_id, dispatch_proof=cancel_proof
        )
        self.assertEqual(OrderState.CANCEL_PENDING, canceled.state)
        self.assertEqual(["broker-order-adapter"], self.sdk.cancel_calls)
        with self.assertRaises(BrokerError):
            self.adapter.cancel_order(
                intent.client_order_id, dispatch_proof=cancel_proof
            )
        self.assertEqual(["broker-order-adapter"], self.sdk.cancel_calls)
        with self.assertRaises(BrokerError):
            self.adapter.cancel_order("not-owned", dispatch_proof="unused")
        self.assertEqual(["broker-order-adapter"], self.sdk.cancel_calls)

    def test_cancel_lookup_lease_takeover_prevents_final_sdk_mutation(self) -> None:
        intent, proof = self._begin_submit("cancel-takeover")
        self.sdk.submit_response = self._response(intent)
        accepted = self.adapter.submit_order(intent, dispatch_proof=proof)
        self.executor.state_machine.apply_broker_order(
            intent.intent_id, accepted, source="adapter_test_submit"
        )
        self.executor.state_machine.transition(
            intent.intent_id,
            OrderState.CANCEL_PENDING,
            source="adapter_test_cancel_takeover",
        )
        cancel_proof = self.store._issue_dispatch_proof(
            intent.intent_id,
            action="cancel",
            now_utc=self.now,
            required_lease_name=self.lease.name,
            required_lease_owner_id=self.lease.owner_id,
            required_lease_acquisition_token=(
                self.lease._authority_acquisition_token()
            ),
            clock=lambda: self.now,
        )
        response = self._response(intent)

        def lookup_then_take_over(_client_order_id):
            self.assertTrue(self.lease.release())
            self.assertTrue(
                self.store.acquire_lease(
                    "order_writer",
                    "successor-adapter-writer",
                    now_utc=self.now,
                    ttl=timedelta(seconds=30),
                )
            )
            return response

        self.sdk.get_order_by_client_id = lookup_then_take_over
        with self.assertRaises(BrokerError):
            self.adapter.cancel_order(
                intent.client_order_id,
                dispatch_proof=cancel_proof,
            )
        self.assertEqual([], self.sdk.cancel_calls)

    def test_six_second_exact_cancel_lookup_keeps_bounded_proof_live(self) -> None:
        intent, proof = self._begin_submit("cancel-delayed-lookup")
        self.sdk.submit_response = self._response(intent)
        accepted = self.adapter.submit_order(intent, dispatch_proof=proof)
        self.executor.state_machine.apply_broker_order(
            intent.intent_id,
            accepted,
            source="adapter_test_submit",
        )
        self.executor.state_machine.transition(
            intent.intent_id,
            OrderState.CANCEL_PENDING,
            source="adapter_test_delayed_cancel",
        )
        cancel_proof = self.store._issue_dispatch_proof(
            intent.intent_id,
            action="cancel",
            now_utc=self.now,
            required_lease_name=self.lease.name,
            required_lease_owner_id=self.lease.owner_id,
            required_lease_acquisition_token=(
                self.lease._authority_acquisition_token()
            ),
            clock=lambda: self.now,
        )
        response = self._response(intent)

        def delayed_exact_lookup(_client_order_id):
            self.now += timedelta(seconds=6)
            return response

        self.sdk.get_order_by_client_id = delayed_exact_lookup
        canceled = self.adapter.cancel_order(
            intent.client_order_id,
            dispatch_proof=cancel_proof,
        )
        self.assertEqual(OrderState.CANCEL_PENDING, canceled.state)
        self.assertEqual(["broker-order-adapter"], self.sdk.cancel_calls)


if __name__ == "__main__":
    unittest.main()
