from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest

from alpaca_bot.config import PAPER_TRADING_HOST, RuntimeConfig
from alpaca_bot.domain import OrderSide, RiskProfileName, RuntimeMode, TradeCandidate
from alpaca_bot.safety import (
    AccountEnrollmentManager,
    ArmError,
    EnrollmentError,
    PaperSafetyGuard,
    RestartRequired,
    RiskContext,
)
from alpaca_bot.storage import CoreStore, LeaseWatchdog, SQLiteLease


NOW = datetime(2026, 7, 20, 15, 0, tzinfo=timezone.utc)
ACCOUNT_ID = "paper-account-1234"


class CoreSafetyFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.now = NOW
        self.store = CoreStore(":memory:")
        enrollment = AccountEnrollmentManager(
            self.store, process_nonce="enrollment-process"
        )
        enrollment.enroll_read_only(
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
            self.store,
            owner_id="writer-1",
            ttl=timedelta(seconds=10),
            clock=lambda: self.now,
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

    def tearDown(self) -> None:
        self.lease.release()
        self.store.close()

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


class AccountAndLeaseTests(unittest.TestCase):
    def test_store_exposes_a_sanitized_sqlite_integrity_gate(self) -> None:
        store = CoreStore(":memory:")
        self.assertTrue(store.integrity_check())
        store.close()
        with self.assertRaisesRegex(RuntimeError, "store is closed"):
            store.integrity_check()

    def test_enrollment_is_connectivity_only_and_requires_fresh_manager(self) -> None:
        store = CoreStore(":memory:")
        self.addCleanup(store.close)
        manager = AccountEnrollmentManager(store, process_nonce="enrollment-process")
        with self.assertRaises(EnrollmentError):
            manager.enroll_read_only(
                observed_account_id=ACCOUNT_ID,
                trading_host=PAPER_TRADING_HOST,
                mode=RuntimeMode.PAPER_ARMED,
                dedicated=True,
            )
        binding = manager.enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=NOW,
        )
        self.assertEqual("1234", binding.safe_suffix)
        self.assertNotIn(ACCOUNT_ID, repr(binding))
        with self.assertRaises(RestartRequired):
            manager.require_binding(ACCOUNT_ID)
        with self.assertRaises(RestartRequired):
            AccountEnrollmentManager(
                store, process_nonce="enrollment-process"
            ).require_binding(ACCOUNT_ID)
        fresh_process = AccountEnrollmentManager(store, process_nonce="armed-process")
        self.assertEqual(binding.account_hash, fresh_process.require_binding(ACCOUNT_ID).account_hash)
        with self.assertRaises(EnrollmentError):
            fresh_process.require_binding("different-paper-account")

    def test_single_writer_lease_expiry_and_takeover(self) -> None:
        store = CoreStore(":memory:")
        self.addCleanup(store.close)
        first = SQLiteLease(
            store, owner_id="writer-1", ttl=timedelta(seconds=5), clock=lambda: NOW
        )
        second = SQLiteLease(
            store, owner_id="writer-2", ttl=timedelta(seconds=5), clock=lambda: NOW
        )
        self.assertTrue(first.acquire())
        self.assertFalse(second.acquire())
        successor_token = store.acquire_lease(
            "order_writer",
            "writer-2",
            now_utc=NOW + timedelta(seconds=6),
            ttl=timedelta(seconds=5),
        )
        self.assertIsInstance(successor_token, str)
        self.assertFalse(first.heartbeat())

    def test_same_owner_reacquisition_irrevocably_fences_stale_object(self) -> None:
        clock = [NOW]
        store = CoreStore(":memory:")
        self.addCleanup(store.close)
        stale = SQLiteLease(
            store,
            owner_id="same-owner",
            ttl=timedelta(seconds=1),
            clock=lambda: clock[0],
        )
        successor = SQLiteLease(
            store,
            owner_id="same-owner",
            ttl=timedelta(seconds=10),
            clock=lambda: clock[0],
        )
        self.assertTrue(stale.acquire())
        stale_token = stale._authority_acquisition_token()
        clock[0] += timedelta(seconds=2)
        self.assertTrue(successor.acquire())
        successor_token = successor._authority_acquisition_token()
        self.assertNotEqual(stale_token, successor_token)
        before = store.get_lease("order_writer")

        self.assertFalse(stale.heartbeat())
        self.assertFalse(
            store.release_lease("order_writer", "same-owner", stale_token)
        )
        self.assertEqual(before, store.get_lease("order_writer"))
        self.assertTrue(successor.heartbeat())
        self.assertTrue(successor.release())
        self.assertFalse(stale.acquire())
        self.assertFalse(successor.acquire())
        third = SQLiteLease(
            store,
            owner_id="same-owner",
            ttl=timedelta(seconds=10),
            clock=lambda: clock[0],
        )
        self.assertTrue(third.acquire())
        self.assertNotEqual(successor_token, third._authority_acquisition_token())
        self.assertTrue(third.release())

    def test_live_legacy_lease_blocks_until_expiry_then_reacquires_tokenized(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "legacy-lease.sqlite3"
            connection = sqlite3.connect(path)
            try:
                connection.execute(
                    """
                    CREATE TABLE leases (
                        name TEXT PRIMARY KEY,
                        owner_id TEXT NOT NULL,
                        acquired_at_utc TEXT NOT NULL,
                        heartbeat_at_utc TEXT NOT NULL,
                        expires_at_utc TEXT NOT NULL
                    )
                    """
                )
                connection.execute(
                    "INSERT INTO leases VALUES(?,?,?,?,?)",
                    (
                        "order_writer",
                        "legacy-owner",
                        NOW.isoformat(timespec="microseconds"),
                        NOW.isoformat(timespec="microseconds"),
                        (NOW + timedelta(seconds=5)).isoformat(
                            timespec="microseconds"
                        ),
                    ),
                )
                connection.commit()
            finally:
                connection.close()

            clock = [NOW]
            store = CoreStore(path)
            try:
                blocked = SQLiteLease(
                    store,
                    owner_id="new-owner",
                    ttl=timedelta(seconds=10),
                    clock=lambda: clock[0],
                )
                self.assertFalse(blocked.acquire())
                clock[0] += timedelta(seconds=6)
                lease = SQLiteLease(
                    store,
                    owner_id="new-owner",
                    ttl=timedelta(seconds=10),
                    clock=lambda: clock[0],
                )
                self.assertTrue(lease.acquire())
                token = lease._authority_acquisition_token()
                self.assertRegex(token, r"^[0-9a-f]{64}$")
                self.assertNotIn(token, repr(store.get_lease("order_writer")))
                self.assertTrue(lease.release())
            finally:
                store.close()

    def test_watchdog_freezes_after_lease_loss(self) -> None:
        store = CoreStore(":memory:")
        self.addCleanup(store.close)
        lease = SQLiteLease(store, owner_id="writer-1", ttl=timedelta(milliseconds=300))
        self.assertTrue(lease.acquire())
        watchdog = LeaseWatchdog(lease, interval=timedelta(milliseconds=40))
        watchdog.start()
        self.addCleanup(watchdog.stop)
        self.assertTrue(
            store.release_lease(
                "order_writer",
                "writer-1",
                lease._authority_acquisition_token(),
            )
        )
        deadline = time.monotonic() + 1.0
        while not watchdog.lost and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(watchdog.lost)
        self.assertTrue(store.is_frozen)
        self.assertEqual("writer_lease_lost", store.freeze_reason)


class ArmAndRiskTests(CoreSafetyFixture):
    def test_arm_token_is_bounded_scoped_expiring_and_redacted(self) -> None:
        self.assertNotIn(self.token.value, repr(self.token))
        self.assertNotIn(self.token.value, str(self.token))
        self.assertLessEqual(
            self.token.expires_at_utc - self.token.issued_at_utc, timedelta(minutes=30)
        )
        self.assertTrue(
            self.guard.arm_tokens.validate(
                self.token,
                run_id="run-1",
                account_id=ACCOUNT_ID,
                profile=RiskProfileName.SMOKE,
                now_utc=self.now,
            )
        )
        self.assertFalse(
            self.guard.arm_tokens.validate(
                self.token,
                run_id="run-1",
                account_id=ACCOUNT_ID,
                profile=RiskProfileName.SMOKE,
                now_utc=self.token.expires_at_utc,
            )
        )

    def test_autonomous_canary_rotates_only_near_expiry_inside_same_session(self) -> None:
        store = CoreStore(":memory:")
        self.addCleanup(store.close)
        AccountEnrollmentManager(store, process_nonce="renew-enrollment").enroll_read_only(
            observed_account_id=ACCOUNT_ID,
            trading_host=PAPER_TRADING_HOST,
            mode=RuntimeMode.CONNECTIVITY,
            dedicated=True,
            observed_at_utc=NOW,
        )
        clock = [NOW]
        config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.CANARY,
            expected_account_id=ACCOUNT_ID,
            dedicated_account=True,
            arm_ttl=timedelta(minutes=30),
        )
        guard = PaperSafetyGuard(
            config,
            store,
            clock=lambda: clock[0],
            process_nonce="renew-armed",
        )
        lease = SQLiteLease(
            store,
            owner_id="renew-writer",
            ttl=timedelta(hours=2),
            clock=lambda: clock[0],
        )
        self.addCleanup(lease.release)
        self.assertTrue(lease.acquire())
        original = guard.arm_tokens.issue(
            config,
            run_id="renew-run",
            observed_account_id=ACCOUNT_ID,
            lease=lease,
            startup_reconciled=True,
            startup_flat=True,
            no_unexplained_orders=True,
        )
        with self.assertRaisesRegex(ArmError, "not yet due"):
            guard.arm_tokens.renew_autonomous_session(
                original,
                config,
                run_id="renew-run",
                observed_account_id=ACCOUNT_ID,
                lease=lease,
                startup_reconciled=True,
                no_unexplained_orders=True,
                owned_exposure_verified=True,
                official_session_open=True,
                official_session_close_utc=NOW + timedelta(hours=2),
            )
        clock[0] = NOW + timedelta(minutes=26)
        renewed = guard.arm_tokens.renew_autonomous_session(
            original,
            config,
            run_id="renew-run",
            observed_account_id=ACCOUNT_ID,
            lease=lease,
            startup_reconciled=True,
            no_unexplained_orders=True,
            owned_exposure_verified=True,
            official_session_open=True,
            official_session_close_utc=NOW + timedelta(hours=2),
        )
        self.assertFalse(
            guard.arm_tokens.validate(
                original,
                run_id="renew-run",
                account_id=ACCOUNT_ID,
                profile=RiskProfileName.CANARY,
                now_utc=clock[0],
            )
        )
        self.assertTrue(
            guard.arm_tokens.validate(
                renewed,
                run_id="renew-run",
                account_id=ACCOUNT_ID,
                profile=RiskProfileName.CANARY,
                now_utc=clock[0],
            )
        )
        self.assertLessEqual(
            renewed.expires_at_utc - renewed.issued_at_utc,
            timedelta(minutes=30),
        )
        events = store.audit_events("autonomous_session_arm_rotated")
        self.assertEqual(1, len(events))
        self.assertNotIn(original.value, str(events[0].details))
        self.assertNotIn(renewed.value, str(events[0].details))
        self.assertFalse(
            self.guard.arm_tokens.validate(
                self.token,
                run_id="other-run",
                account_id=ACCOUNT_ID,
                profile=RiskProfileName.SMOKE,
                now_utc=self.now,
            )
        )

    def test_zero_cash_rejects_even_with_positive_margin_buying_power(self) -> None:
        decision = self.guard.risk.evaluate(
            self.candidate(),
            self.context(cash_available=Decimal("0"), buying_power=Decimal("100000")),
            self.token,
        )
        self.assertFalse(decision.approved)
        self.assertIn("cash_limit", decision.reason_codes)

    def test_clean_gates_approve_and_missing_gate_fails_closed(self) -> None:
        approved = self.guard.risk.evaluate(
            self.candidate(), self.context(), self.token
        )
        self.assertTrue(approved.approved)
        self.assertEqual(Decimal("10"), approved.approved_notional)
        rejected = self.guard.risk.evaluate(
            self.candidate(stable_id="candidate-2"),
            self.context(reconciliation_ok=False),
            self.token,
        )
        self.assertFalse(rejected.approved)
        self.assertIn("reconciliation_required", rejected.reason_codes)

    def test_nonfinite_quote_rejects_without_reaching_order(self) -> None:
        decision = self.guard.risk.evaluate(
            self.candidate(), self.context(quote_ask=Decimal("NaN")), self.token
        )
        self.assertFalse(decision.approved)
        self.assertIn("quote_invalid", decision.reason_codes)

    def test_future_candidate_non_equity_and_config_drift_fail_closed(self) -> None:
        future = self.guard.risk.evaluate(
            self.candidate(
                stable_id="candidate-future",
                observed_at_utc=self.now + timedelta(seconds=1),
                available_at_utc=self.now + timedelta(seconds=1),
            ),
            self.context(),
            self.token,
        )
        self.assertFalse(future.approved)
        self.assertIn("candidate_not_available", future.reason_codes)
        wrong_asset = self.guard.risk.evaluate(
            self.candidate(stable_id="candidate-crypto"),
            self.context(asset_class="crypto"),
            self.token,
        )
        self.assertFalse(wrong_asset.approved)
        self.assertIn("asset_class_not_allowed", wrong_asset.reason_codes)
        leveraged = self.guard.risk.evaluate(
            self.candidate(stable_id="candidate-leveraged"),
            self.context(asset_is_etf=False, asset_is_leveraged=True),
            self.token,
        )
        self.assertFalse(leveraged.approved)
        self.assertIn("asset_not_etf", leveraged.reason_codes)
        self.assertIn("leveraged_asset", leveraged.reason_codes)
        drifted = self.guard.risk.evaluate(
            self.candidate(stable_id="candidate-config-drift"),
            self.context(configuration_hash="config_deadbeef"),
            self.token,
        )
        self.assertFalse(drifted.approved)
        self.assertIn("model_or_config_unapproved", drifted.reason_codes)

    def test_risk_capability_flags_require_real_booleans(self) -> None:
        with self.assertRaises(TypeError):
            self.context(asset_is_etf=1)

    def test_oversize_rejects_or_only_reduces_when_explicitly_enabled(self) -> None:
        large = self.candidate(base_notional=Decimal("30"))
        rejected = self.guard.risk.evaluate(large, self.context(), self.token)
        self.assertFalse(rejected.approved)
        self.assertIn("order_notional_limit", rejected.reason_codes)
        reduced = self.guard.risk.evaluate(
            large, self.context(allow_size_reduction=True), self.token
        )
        self.assertTrue(reduced.approved)
        self.assertEqual(Decimal("25"), reduced.approved_notional)
        self.assertEqual(("risk_approved_reduced",), reduced.reason_codes)

    def test_audit_details_redact_secret_like_fields(self) -> None:
        self.store.append_audit(
            "test_redaction",
            "run-1",
            {
                "api_key": "fake-secret-value",
                "nested": {"arm_token": "fake-arm-value"},
                "lease_acquisition_token": "fake-lease-capability",
                "safe": "visible",
            },
        )
        event = self.store.audit_events("test_redaction")[0]
        self.assertEqual("[REDACTED]", event.details["api_key"])
        self.assertEqual("[REDACTED]", event.details["nested"]["arm_token"])
        self.assertEqual(
            "[REDACTED]", event.details["lease_acquisition_token"]
        )
        self.assertEqual("visible", event.details["safe"])

    def test_store_never_persists_raw_arm_token(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "core.sqlite3"
            store = CoreStore(path)
            manager = AccountEnrollmentManager(
                store, process_nonce="enrollment-file-process"
            )
            manager.enroll_read_only(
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
            )
            guard = PaperSafetyGuard(
                config,
                store,
                clock=lambda: NOW,
                process_nonce="armed-file-process",
            )
            lease = SQLiteLease(store, owner_id="writer-file", clock=lambda: NOW)
            self.assertTrue(lease.acquire())
            token = guard.arm_tokens.issue(
                config,
                run_id="run-file",
                observed_account_id=ACCOUNT_ID,
                lease=lease,
                startup_reconciled=True,
                startup_flat=True,
                no_unexplained_orders=True,
            )
            lease.release()
            store.close()
            database_bytes = path.read_bytes()
            self.assertNotIn(token.value.encode("utf-8"), database_bytes)


if __name__ == "__main__":
    unittest.main()
