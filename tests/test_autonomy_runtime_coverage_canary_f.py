"""Offline coverage for injected ProductionCanaryStack safety paths."""
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

from alpaca_bot.autonomous_canary import CanaryStatus
from alpaca_bot.autonomy_runtime import AutonomyState, ProductionCanaryStack, TrustedRuntimeError
from alpaca_bot.domain import OrderPurpose, OrderState

UTC = timezone.utc


def make_stack(**values):
    obj = object.__new__(ProductionCanaryStack)
    obj.cleanup_only = values.pop("cleanup_only", False)
    obj.verified_flat_cleanup = values.pop("verified_flat_cleanup", False)
    obj.cleanup_freeze_state = values.pop("cleanup_freeze_state", None)
    obj.arm_renewals = 0
    for name, value in values.items():
        setattr(obj, name, value)
    return obj


def make_token(now, minutes=4):
    return SimpleNamespace(run_id="run-f", expires_at_utc=now + timedelta(minutes=minutes))


class ProductionCanaryCoverage(unittest.TestCase):
    def test_renew_guards_and_nonexpiring_false(self):
        s = make_stack(cleanup_only=True)
        with self.assertRaisesRegex(TrustedRuntimeError, "cleanup-only"):
            s.renew_session_authority(official_session_open_utc=datetime.now(UTC), official_session_close_utc=datetime.now(UTC) + timedelta(hours=1))
        now = datetime(2026, 9, 2, 14, 0, tzinfo=UTC)
        guard = MagicMock()
        guard.arm_tokens.clock.return_value = now
        s = make_stack(safety_guard=guard, arm_token=make_token(now, 60), controller=MagicMock())
        with self.assertRaisesRegex(TrustedRuntimeError, "outside official"):
            s.renew_session_authority(official_session_open_utc=now + timedelta(hours=1), official_session_close_utc=now + timedelta(hours=2))
        self.assertFalse(s.controller.status.called)
        self.assertFalse(s.renew_session_authority(official_session_open_utc=now - timedelta(hours=1), official_session_close_utc=now + timedelta(hours=1)))

    def test_renew_fail_closed_on_state_and_binding(self):
        now = datetime(2026, 9, 2, 14, 0, tzinfo=UTC)
        guard = MagicMock()
        guard.arm_tokens.clock.return_value = now
        controller = MagicMock()
        controller.status.return_value = SimpleNamespace(bootstrap_complete=False, state=AutonomyState.SAFE_DISABLED_STATE)
        s = make_stack(safety_guard=guard, arm_token=make_token(now), controller=controller)
        with self.assertRaisesRegex(TrustedRuntimeError, "active autonomous"):
            s.renew_session_authority(official_session_open_utc=now - timedelta(hours=1), official_session_close_utc=now + timedelta(hours=1))
        controller.status.return_value = SimpleNamespace(bootstrap_complete=True, state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE)
        s.lease = MagicMock()
        s.store = MagicMock()
        s.store.get_account_binding.return_value = None
        with self.assertRaisesRegex(TrustedRuntimeError, "dedicated account"):
            s.renew_session_authority(official_session_open_utc=now - timedelta(hours=1), official_session_close_utc=now + timedelta(hours=1))
        s.lease.require_held.assert_called_once()

    def test_cleanup_missing_binding_and_changed_proof(self):
        now = datetime(2026, 9, 2, 14, 0, tzinfo=UTC)
        s = make_stack(cleanup_only=False, verified_flat_cleanup=True)
        self.assertIsNone(s.finalize_verified_flat_cleanup())
        s = make_stack(cleanup_only=True, verified_flat_cleanup=True, arm_token=make_token(now))
        s.store = MagicMock()
        result = s.finalize_verified_flat_cleanup()
        self.assertIs(result.status, CanaryStatus.BLOCKED_SAFE)
        self.assertEqual(result.reason_codes, ("VERIFIED_FLAT_CLEANUP_BINDING_UNAVAILABLE",))
        s.store = MagicMock()
        s.store.get_account_binding.return_value = SimpleNamespace(dedicated=True, account_id="acct")
        s.cleanup_freeze_state = (None, now)
        s.reconciler = MagicMock()
        s.reconciler.startup_reconcile.return_value = SimpleNamespace(ok=False, account_matches=False, open_order_count=0, position_count=0)
        s.store.list_intents.return_value = []
        result = s.finalize_verified_flat_cleanup()
        self.assertIs(result.status, CanaryStatus.BLOCKED_SAFE)
        self.assertEqual(result.reason_codes, ("VERIFIED_FLAT_CLEANUP_PROOF_CHANGED",))
        s.store.owned_positions.assert_not_called()

    def test_cleanup_state_gate_and_close_order_free(self):
        now = datetime(2026, 9, 2, 14, 0, tzinfo=UTC)
        s = make_stack(cleanup_only=True, verified_flat_cleanup=True, arm_token=make_token(now), cleanup_freeze_state=(None, now))
        s.store = MagicMock()
        s.store.get_account_binding.return_value = SimpleNamespace(dedicated=True, account_id="acct")
        s.store.list_intents.return_value = [SimpleNamespace(state=OrderState.CANCELED, intent=SimpleNamespace(run_id="run-f", symbol="SPY", quantity=1, purpose=OrderPurpose.ENTRY))]
        s.store.integrity_check.return_value = True
        s.store.freeze_state = (None, now)
        s.store.owned_positions.return_value = {}
        s.reconciler = MagicMock()
        s.reconciler.startup_reconcile.return_value = SimpleNamespace(ok=True, account_matches=True, open_order_count=0, position_count=0)
        s.controller = MagicMock()
        s.controller.status.return_value = SimpleNamespace(state=AutonomyState.SAFE_DISABLED_STATE, last_reason_code="other")
        s.lease = MagicMock()
        s.broker = MagicMock()
        result = s.finalize_verified_flat_cleanup()
        self.assertIs(result.status, CanaryStatus.BLOCKED_SAFE)
        self.assertEqual(result.reason_codes, ("OWNER_SCOPED_RECOVERY_STATE_REQUIRED",))
        s.safety_guard = MagicMock()
        s.close()
        s.safety_guard.arm_tokens.revoke.assert_called_once_with(s.arm_token)
        s.lease.release.assert_called_once()
        s.store.close.assert_called_once()
        s.broker.submit_order.assert_not_called()
        s.broker.cancel_order.assert_not_called()


if __name__ == "__main__":
    unittest.main()
