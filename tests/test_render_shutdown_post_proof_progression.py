from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from alpaca_bot.autonomy import AutonomyController, AutonomyState
from alpaca_bot.autonomy_runtime import ProductionPhaseRunner
from alpaca_bot.render_shutdown import resolve_render_shutdown_no_exposure_fence
from tests import test_render_shutdown_pre_stack_recovery as pre_stack


NOW = pre_stack.NOW


def _flat_observation() -> dict[str, object]:
    return {
        "schema_version": "flat_control_plane_recovery_observation_v1",
        "state_sha256": "a" * 64,
        "account_identity_fingerprint": "b" * 12,
        "observed_at_utc": NOW,
        "dedicated_account": True,
        "drawdown_lock_active": False,
        "safe_disabled_research_only": False,
        "broker_positions": 0,
        "open_orders": 0,
        "unresolved_intents": 0,
        "executor_lease_active": False,
        "reconciled_flat": True,
        "paper_host": "https://paper-api.alpaca.markets",
        "broker_write_authority": "NONE",
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        "broker_clients_created": 1,
        "order_intents_created": 0,
        "client_order_ids_created": 0,
        "orders_submitted": 0,
        "orders_canceled": 0,
        "orders_replaced": 0,
        "position_mutations": 0,
    }


class RenderShutdownPostProofProgressionTests(unittest.TestCase):
    def test_durable_pre_stack_proof_only_advances_to_read_only_preflight(self) -> None:
        """A resolved zero-exposure proof is not an execution authorization."""

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = pre_stack.RenderShutdownPreStackRecoveryTests()
            (
                _sessions,
                interrupted_receipt_sha256,
                trusted_phase_receipt_sha256,
                proof_sha256,
                _failure_sha256,
                _session_receipt_sha256,
            ) = fixture._fixture(root)
            with fixture._private_files(root):
                resolve_render_shutdown_no_exposure_fence(
                    root,
                    interrupted_receipt_sha256=interrupted_receipt_sha256,
                    trusted_phase_receipt_sha256=trusted_phase_receipt_sha256,
                    no_exposure_proof_sha256=proof_sha256,
                )

            controller = AutonomyController(
                root / "autonomy" / "autonomy.sqlite3", now=lambda: NOW
            )
            observed_states: list[AutonomyState] = []

            def observe_flat() -> dict[str, object]:
                observed_states.append(controller.status().state)
                return _flat_observation()

            # Exercise only the post-proof control-plane recovery dispatcher.
            # Keeping a failing factory proves this path cannot construct the
            # normal session/order stack before the separate preflight gate.
            runner = object.__new__(ProductionPhaseRunner)
            runner.state_root = root
            runner.controller = controller
            runner._now = lambda: NOW
            runner._control_plane_recovery_observer = observe_flat
            runner._session_engine_factory = lambda: self.fail(
                "post-proof recovery must not construct a session engine"
            )

            transitions = []
            # The production implementation enforces Linux private-file
            # ownership.  Preserve that enforcement while emulating it on the
            # Windows test host for every durable-receipt read below.
            with fixture._private_files(root):
                for expected_source, expected_target in (
                    (AutonomyState.NO_NEW_ENTRIES, AutonomyState.RECONCILE),
                    (
                        AutonomyState.RECONCILE,
                        AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                    ),
                    (
                        AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                        AutonomyState.SAFE_DISABLED_STATE,
                    ),
                    (
                        AutonomyState.SAFE_DISABLED_STATE,
                        AutonomyState.READ_ONLY_PREFLIGHT,
                    ),
                ):
                    self.assertEqual(expected_source, controller.status().state)
                    result = runner._run_windows_runtime_contract_recovery(
                        phase="watchdog",
                        state=expected_source,
                        now=NOW,
                    )
                    self.assertIsNotNone(result)
                    assert result is not None
                    self.assertEqual("TRUSTED_TRANSITION_READY", result.status)
                    self.assertEqual(expected_source, result.source_state)
                    self.assertEqual(expected_target, result.target_state)
                    self.assertTrue(result.credentials_read)
                    self.assertEqual(1, result.broker_clients_created)
                    self.assertEqual(0, result.orders_submitted)
                    self.assertFalse(result.durable_lifecycle_proven)
                    self.assertFalse(result.full_autonomy_proven)
                    self.assertFalse(result.percentage_risk_authority)
                    transitions.append(result.reason_code)
                    controller.transition(
                        expected_target,
                        facts=result.transition_facts or {},
                        reason_code=result.reason_code,
                    )

            self.assertEqual(
                [
                    AutonomyState.NO_NEW_ENTRIES,
                    AutonomyState.RECONCILE,
                    AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                    AutonomyState.SAFE_DISABLED_STATE,
                ],
                observed_states,
            )
            self.assertEqual(AutonomyState.READ_ONLY_PREFLIGHT, controller.status().state)
            self.assertEqual("DISABLED", controller.status().paper_order_authority)
            self.assertEqual(
                "RENDER_SHUTDOWN_NO_EXPOSURE_CLEARED", transitions[-1]
            )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
