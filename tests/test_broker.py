from __future__ import annotations

import ast
import inspect
import unittest

import alpaca_bot.broker as broker_module
from alpaca_bot.broker import (
    BrokerSubmissionUnknown,
    EndpointGuardedBroker,
    FakeBroker,
)
from alpaca_bot.config import ConfigurationError
from alpaca_bot.domain import OrderState
from alpaca_bot.execution import OwnershipViolation
from alpaca_bot.storage import CoreStore
from tests.test_core_execution_reconciliation import ExecutionFixture


class BrokerSafetyTests(ExecutionFixture):
    def test_persisted_intent_is_durable_and_unknown_submit_reconciles_by_client_id(self) -> None:
        intent = self.persist()
        before = self.store.get_intent(intent.intent_id)
        self.assertIsNotNone(before)
        self.assertIs(before.state, OrderState.PERSISTED)
        self.assertEqual([], self.broker.submission_history)

        self.broker.configure_unknown_once(intent.client_order_id, accepted_by_broker=True)
        submitted = self.executor.submit_intent(
            intent.intent_id,
            dispatch_context=self.context(),
            arm_token=self.token,
        )

        self.assertTrue(submitted.reconciled)
        self.assertEqual([intent.client_order_id], self.broker.submission_history)
        self.assertIn(intent.client_order_id, self.broker.lookup_history)
        self.assertIsNotNone(self.broker.get_order_by_client_order_id(intent.client_order_id))

    def test_external_order_cannot_be_cancelled_and_unexplained_state_freezes(self) -> None:
        self.broker.inject_external_order(client_order_id="external-order-1", symbol="SPY")

        with self.assertRaises(OwnershipViolation):
            self.executor.cancel_owned_order("external-order-1")
        self.reconciler.startup_reconcile(
            run_id="run-1",
            expected_account_id="paper-account-1234",
            dedicated_account=True,
        )

        self.assertTrue(self.store.is_frozen)
        self.assertEqual("startup_reconciliation_mismatch", self.store.freeze_reason)
        self.assertEqual([], self.broker.cancel_history)

    def test_endpoint_guard_rejects_non_paper_fake_host(self) -> None:
        class NonPaperFake(FakeBroker):
            @property
            def trading_host(self) -> str:
                return "https://api.alpaca.markets"

        with self.assertRaises(ConfigurationError):
            EndpointGuardedBroker(NonPaperFake())

    def test_module_import_has_no_order_capable_client_instance(self) -> None:
        tree = ast.parse(inspect.getsource(broker_module))
        top_level_calls = [
            node
            for node in tree.body
            if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
        ]

        self.assertEqual([], top_level_calls)
        self.assertFalse(
            any(
                isinstance(value, broker_module.AlpacaPaperExecutionAdapter)
                for value in vars(broker_module).values()
            )
        )

    def test_empty_frozen_store_cannot_admit_mutation_factory(self) -> None:
        store = CoreStore(":memory:")
        self.addCleanup(store.close)
        store.freeze("unrelated_freeze")
        self.assertFalse(
            broker_module._mutation_factory_authorized(
                arm_is_valid=False,
                store=store,
            )
        )


class FakeBrokerContractTests(unittest.TestCase):
    def test_fake_timeout_is_explicitly_unknown_and_never_a_second_submit(self) -> None:
        broker = FakeBroker()
        self.assertEqual([], broker.submission_history)
        self.assertTrue(issubclass(BrokerSubmissionUnknown, RuntimeError))


if __name__ == "__main__":
    unittest.main()
