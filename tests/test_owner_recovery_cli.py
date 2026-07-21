from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot import cli
from alpaca_bot.broker import FakeBroker
from alpaca_bot.config import PAPER_TRADING_HOST, RuntimeConfig
from alpaca_bot.domain import RiskProfileName, RuntimeMode
from alpaca_bot.paper_execution_validation import (
    PaperExecutionValidationAuthority,
    PaperExecutionValidationSession,
    StaticValidationQuoteSource,
    VALIDATION_CONFIRMATION,
    ValidationQuote,
)
from alpaca_bot.safety import AccountEnrollmentManager, PaperSafetyGuard
from alpaca_bot.storage import CoreStore, SQLiteLease


NOW = datetime(2026, 7, 21, 14, 0, tzinfo=timezone.utc)
ACCOUNT_ID = "paper-owner-recovery-account-1234"
SIGNING_KEY = b"owner-recovery-test-signing-key-32-bytes"


class OwnerRecoveryCliTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def _env(self, *, rotated: bool) -> Path:
        path = self.root / ("rotated.env" if rotated else "unrotated.env")
        path.write_text(
            "ALPACA_API_KEY=paper-test-key\n"
            "ALPACA_SECRET_KEY=paper-test-secret\n"
            f"AAB4_CREDENTIALS_ROTATED={'true' if rotated else 'false'}\n",
            encoding="utf-8",
        )
        return path

    def _run_cli(self, *arguments: str) -> tuple[int, dict[str, object]]:
        output = io.StringIO()
        with patch("sys.stdout", output):
            code = cli.main(("--state-root", str(self.root / "runtime"), *arguments))
        return code, json.loads(output.getvalue())

    def _failed_owned_run(self):  # noqa: ANN202
        store = CoreStore(":memory:")
        self.addCleanup(store.close)
        AccountEnrollmentManager(
            store,
            process_nonce="owner-recovery-enrollment-process",
        ).enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=NOW - timedelta(minutes=2),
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
            clock=lambda: NOW,
            process_nonce="owner-recovery-armed-process",
        )
        lease = SQLiteLease(
            store,
            owner_id="owner-recovery-fixture-writer",
            clock=lambda: NOW,
        )
        self.assertTrue(lease.acquire())
        self.addCleanup(lease.release)
        run_id = "pval_owner_recovery_fixture"
        token = guard.arm_tokens.issue(
            config,
            run_id=run_id,
            observed_account_id=ACCOUNT_ID,
            lease=lease,
            startup_reconciled=True,
            startup_flat=True,
            no_unexplained_orders=True,
        )
        authority = PaperExecutionValidationAuthority.issue(
            signing_key=SIGNING_KEY,
            explicit_confirmation=VALIDATION_CONFIRMATION,
            run_id=run_id,
            account_id=ACCOUNT_ID,
            symbol="SPY",
            max_notional=Decimal("10"),
            ttl=timedelta(minutes=10),
            now_utc=NOW,
            nonce="owner-recovery-authority-nonce",
        )
        broker = FakeBroker(account_id=ACCOUNT_ID, clock=lambda: NOW)
        session = PaperExecutionValidationSession(
            config=config,
            store=store,
            broker=broker,
            lease=lease,
            safety_guard=guard,
            arm_token=token,
            authority=authority,
            authority_signing_key=SIGNING_KEY,
            account_id=ACCOUNT_ID,
            quote_source=StaticValidationQuoteSource(
                ValidationQuote("SPY", Decimal("99.99"), Decimal("100"), NOW)
            ),
            clock=lambda: NOW,
            session_instance_id="owner-recovery-fixture-session",
        )
        probe = session.submit_nonmarketable_probe(
            quantity=Decimal("0.05"),
            limit_price=Decimal("99"),
        )
        session.cancel_probe(probe.stored.intent.intent_id)
        entry = session.submit_fillable_entry(notional=Decimal("10"))
        fill = broker.fill_order(
            entry.stored.intent.client_order_id,
            filled_quantity=Decimal("0.1"),
            fill_price=Decimal("100"),
        )
        session.observe_trade_update(entry.stored.intent.intent_id, fill)
        session.reconcile_intent(entry.stored.intent.intent_id)
        store.freeze("paper_validation_failed_safe", now_utc=NOW)
        failure = store.append_audit(
            "paper_validation_failed_safe",
            run_id,
            {
                "error_type": "OwnershipViolation",
                "owner_scoped_cleanup_flat": False,
                "unowned_objects_modified": 0,
            },
            occurred_at_utc=NOW,
        )
        return store, broker, run_id, failure.event_id

    def test_rotation_gate_precedes_owner_recovery_composition(self) -> None:
        with patch.object(
            cli, "_run_paper_execution_recovery_after_rotation"
        ) as composition:
            code, payload = self._run_cli(
                "paper-validate-recover-owned",
                "--run-id",
                "pval_test_run",
                "--confirm",
                cli.OWNER_RECOVERY_CONFIRMATION,
                "--env-file",
                str(self._env(rotated=False)),
            )
        self.assertEqual(cli.EXIT_BLOCKED, code)
        self.assertEqual("CREDENTIAL_ROTATION_REQUIRED", payload["reason_code"])
        composition.assert_not_called()

    def test_recovery_command_passes_only_exact_run_and_confirmation(self) -> None:
        expected = {
            "status": "LIFECYCLE_FLAT_AWAITING_PROCESS_RESTART",
            "run_id": "pval_test_run",
            "orders_submitted": 1,
            "adaptive_champion": "NO_TRADE",
            "live_money_execution": "FORBIDDEN",
        }
        with patch.object(
            cli,
            "_run_paper_execution_recovery_after_rotation",
            return_value=expected,
        ) as composition:
            code, payload = self._run_cli(
                "paper-validate-recover-owned",
                "--run-id",
                "pval_test_run",
                "--ttl-seconds",
                "600",
                "--state-timeout-seconds",
                "10",
                "--confirm",
                cli.OWNER_RECOVERY_CONFIRMATION,
                "--env-file",
                str(self._env(rotated=True)),
            )
        self.assertEqual(0, code)
        self.assertEqual(expected, payload)
        called = composition.call_args.args[0]
        self.assertEqual("pval_test_run", called.run_id)
        self.assertEqual(cli.OWNER_RECOVERY_CONFIRMATION, called.confirm)

    def test_plan_accepts_only_the_exact_frozen_owned_position(self) -> None:
        store, broker, run_id, failure_event_id = self._failed_owned_run()
        prior_cancels = list(broker.cancel_history)

        plan = cli._owner_recovery_plan(
            store,
            broker,
            run_id=run_id,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
        )

        self.assertEqual("SPY", plan["symbol"])
        self.assertEqual(Decimal("0.1"), plan["owned_quantity"])
        self.assertEqual(Decimal("10"), plan["maximum_notional"])
        self.assertEqual(failure_event_id, plan["failed_audit_event_id"])
        self.assertEqual(prior_cancels, broker.cancel_history)
        self.assertEqual(2, len(broker.submission_history))

    def test_plan_refuses_any_open_order_without_canceling_it(self) -> None:
        store, broker, run_id, _failure_event_id = self._failed_owned_run()
        prior_cancels = list(broker.cancel_history)
        broker.inject_external_order(client_order_id="manual-paper-order", symbol="QQQ")

        with self.assertRaises(cli.CliBlocked) as caught:
            cli._owner_recovery_plan(
                store,
                broker,
                run_id=run_id,
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
            )

        self.assertEqual(
            "OWNER_RECOVERY_PRECONDITION_FAILED", caught.exception.reason_code
        )
        self.assertEqual(prior_cancels, broker.cancel_history)

    def test_plan_refuses_broker_position_not_equal_to_ledger(self) -> None:
        store, broker, run_id, _failure_event_id = self._failed_owned_run()
        prior_cancels = list(broker.cancel_history)
        broker.inject_external_position("SPY", Decimal("0.01"))

        with self.assertRaises(cli.CliBlocked):
            cli._owner_recovery_plan(
                store,
                broker,
                run_id=run_id,
                expected_account_id=ACCOUNT_ID,
                dedicated_account=True,
            )

        self.assertEqual(prior_cancels, broker.cancel_history)

    def test_restart_clears_only_the_exact_recovered_validation_freeze(self) -> None:
        exact = CoreStore(":memory:")
        self.addCleanup(exact.close)
        exact.freeze("paper_validation_failed_safe", now_utc=NOW)
        prior, cleared = cli._clear_recovered_validation_freeze(
            exact,
            completed_at_utc=NOW + timedelta(seconds=1),
        )
        self.assertEqual("paper_validation_failed_safe", prior)
        self.assertTrue(cleared)
        self.assertIsNone(exact.freeze_reason)

        unrelated = CoreStore(":memory:")
        self.addCleanup(unrelated.close)
        unrelated.freeze("operator_kill_switch", now_utc=NOW)
        prior, cleared = cli._clear_recovered_validation_freeze(
            unrelated,
            completed_at_utc=NOW + timedelta(seconds=1),
        )
        self.assertEqual("operator_kill_switch", prior)
        self.assertFalse(cleared)
        self.assertEqual("operator_kill_switch", unrelated.freeze_reason)


if __name__ == "__main__":
    unittest.main()
