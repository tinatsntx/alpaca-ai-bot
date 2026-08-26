from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from alpaca_bot.autonomy import (
    AUTONOMOUS_CANARY_LIMITS,
    PAPER_CANARY_RISK_POLICY_HASH,
    PRODUCTION_PAPER_RISK_PROFILE,
    BOOTSTRAP_ACKNOWLEDGEMENT,
    LIVE_MONEY_AUTHORITY,
    POLICY_HASH,
    STRATEGY_ID,
    AutonomyController,
    AutonomyError,
    AutonomyState,
)


UTC = timezone.utc


class AutonomyControllerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.database = Path(self.temporary.name) / "autonomy.sqlite3"
        self.now = datetime(2026, 7, 21, 14, 0, tzinfo=UTC)
        self.controller = AutonomyController(self.database, now=lambda: self.now)

    def acknowledge(self):
        return self.controller.acknowledge_bootstrap(
            exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
            credential_rotation_confirmed=True,
            private_credentials_present=True,
            platform_automation_enabled=True,
        )

    def make_pristine_stale_policy(
        self,
        database: Path,
        *,
        prior_policy_hash: str = "1" * 64,
    ) -> str:
        AutonomyController(database, now=lambda: self.now)
        with closing(sqlite3.connect(database)) as connection:
            row = connection.execute(
                "SELECT sequence,event_json FROM autonomy_events_v1"
            ).fetchone()
            document = json.loads(row[1])
            document["policy_hash"] = prior_policy_hash
            encoded = json.dumps(
                document, sort_keys=True, separators=(",", ":"), ensure_ascii=True
            )
            event_hash = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
            connection.execute(
                "UPDATE autonomy_state_v1 SET policy_hash=? WHERE singleton=1",
                (prior_policy_hash,),
            )
            connection.execute(
                "UPDATE autonomy_events_v1 SET event_hash=?,event_json=? WHERE sequence=?",
                (event_hash, encoded, row[0]),
            )
            connection.commit()
        return event_hash

    def test_initial_state_is_fail_closed_and_live_is_structurally_forbidden(self) -> None:
        status = self.controller.status()
        self.assertEqual(AutonomyState.BOOTSTRAP_REQUIRED, status.state)
        self.assertFalse(status.bootstrap_complete)
        self.assertEqual("DISABLED", status.paper_order_authority)
        self.assertEqual(LIVE_MONEY_AUTHORITY, status.live_money_authority)
        self.assertEqual(STRATEGY_ID, status.deterministic_execution_policy)
        self.assertEqual("SHADOW_ONLY", status.adaptive_model_authority)
        self.assertEqual("NONE", status.strategy_edge_claim)
        self.assertEqual(POLICY_HASH, status.policy_hash)

    def test_fixed_25_limits_are_retained_only_for_broker_validation_compatibility(self) -> None:
        self.assertEqual(Decimal("25"), AUTONOMOUS_CANARY_LIMITS["maximum_order_notional"])
        self.assertEqual(Decimal("25"), AUTONOMOUS_CANARY_LIMITS["maximum_gross_exposure"])
        self.assertEqual(1, AUTONOMOUS_CANARY_LIMITS["maximum_concurrent_positions"])
        self.assertEqual(
            1, AUTONOMOUS_CANARY_LIMITS["maximum_completed_round_trips_per_session"]
        )
        self.assertEqual(Decimal("5"), AUTONOMOUS_CANARY_LIMITS["maximum_daily_paper_loss"])
        for forbidden in ("shorting", "leverage", "extended_hours", "options", "crypto"):
            self.assertFalse(AUTONOMOUS_CANARY_LIMITS[forbidden])

    def test_v8_paper_canary_policy_is_exact_and_content_addressed(self) -> None:
        self.assertEqual("PAPER_CANARY", PRODUCTION_PAPER_RISK_PROFILE["effective_stage"])
        self.assertEqual(
            "FIXED_FRACTIONAL_STOP_RISK",
            PRODUCTION_PAPER_RISK_PROFILE["sizing_basis"],
        )
        self.assertEqual(Decimal("0.0010"), PRODUCTION_PAPER_RISK_PROFILE["risk_per_trade_pct"])
        self.assertEqual(Decimal("0.02"), PRODUCTION_PAPER_RISK_PROFILE["max_position_notional_pct"])
        self.assertEqual(Decimal("0.02"), PRODUCTION_PAPER_RISK_PROFILE["max_total_gross_exposure_pct"])
        self.assertEqual(Decimal("0.0010"), PRODUCTION_PAPER_RISK_PROFILE["max_total_open_risk_pct"])
        self.assertEqual(Decimal("0.0025"), PRODUCTION_PAPER_RISK_PROFILE["hard_daily_loss_pct"])
        self.assertEqual(64, len(PAPER_CANARY_RISK_POLICY_HASH))

    def test_bootstrap_cannot_be_inferred_and_is_idempotent(self) -> None:
        with self.assertRaisesRegex(AutonomyError, "exact"):
            self.controller.acknowledge_bootstrap(
                exact_acknowledgement="yes",
                credential_rotation_confirmed=True,
                private_credentials_present=True,
                platform_automation_enabled=True,
            )
        first = self.acknowledge()
        second = self.acknowledge()
        self.assertEqual(first.receipt_id, second.receipt_id)
        self.assertTrue(self.controller.status().bootstrap_complete)

    def test_pristine_stale_policy_is_deterministically_rebound_fail_closed(self) -> None:
        migration_evidence = []
        for name in ("stale-a.sqlite3", "stale-b.sqlite3"):
            database = Path(self.temporary.name) / name
            initialization_hash = self.make_pristine_stale_policy(database)

            migrated = AutonomyController(database, now=lambda: self.now)
            status = migrated.status()
            self.assertEqual(AutonomyState.BOOTSTRAP_REQUIRED, status.state)
            self.assertEqual(0, status.revision)
            self.assertFalse(status.bootstrap_complete)
            self.assertEqual("DISABLED", status.paper_order_authority)
            self.assertEqual(POLICY_HASH, status.policy_hash)
            self.assertEqual(2, migrated.verify_event_chain())

            with closing(sqlite3.connect(database)) as connection:
                state = connection.execute(
                    "SELECT state,revision,policy_hash,last_reason_code "
                    "FROM autonomy_state_v1 WHERE singleton=1"
                ).fetchone()
                events = connection.execute(
                    "SELECT prior_hash,event_hash,event_json "
                    "FROM autonomy_events_v1 ORDER BY sequence"
                ).fetchall()
                receipt_count = connection.execute(
                    "SELECT COUNT(*) FROM autonomy_bootstrap_v1"
                ).fetchone()[0]
            migration = json.loads(events[1][2])
            self.assertEqual(initialization_hash, events[0][1])
            self.assertEqual(initialization_hash, events[1][0])
            self.assertEqual(
                "autonomy_policy_migrated_fail_closed", migration["event_type"]
            )
            self.assertEqual("1" * 64, migration["prior_policy_hash"])
            self.assertEqual(POLICY_HASH, migration["policy_hash"])
            self.assertEqual(0, migration["revision"])
            self.assertEqual(AutonomyState.BOOTSTRAP_REQUIRED.value, state[0])
            self.assertEqual(0, state[1])
            self.assertEqual(POLICY_HASH, state[2])
            self.assertEqual("INITIALIZED_FAIL_CLOSED", state[3])
            self.assertEqual(0, receipt_count)
            self.assertEqual(
                hashlib.sha256(events[1][2].encode("utf-8")).hexdigest(),
                events[1][1],
            )
            migration_evidence.append((events[1][0], events[1][1], events[1][2]))

        self.assertEqual(migration_evidence[0], migration_evidence[1])

    def test_stale_policy_with_corrupt_initialization_event_is_rejected(self) -> None:
        database = Path(self.temporary.name) / "corrupt-stale.sqlite3"
        prior_policy_hash = "2" * 64
        self.make_pristine_stale_policy(
            database, prior_policy_hash=prior_policy_hash
        )
        with closing(sqlite3.connect(database)) as connection:
            row = connection.execute(
                "SELECT event_json FROM autonomy_events_v1 WHERE sequence=1"
            ).fetchone()
            document = json.loads(row[0])
            document["event_type"] = "tampered"
            connection.execute(
                "UPDATE autonomy_events_v1 SET event_json=? WHERE sequence=1",
                (json.dumps(document, sort_keys=True, separators=(",", ":")),),
            )
            connection.commit()

        with self.assertRaisesRegex(AutonomyError, "pristine fail-closed"):
            AutonomyController(database, now=lambda: self.now)
        with closing(sqlite3.connect(database)) as connection:
            state_hash = connection.execute(
                "SELECT policy_hash FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()[0]
            event_count = connection.execute(
                "SELECT COUNT(*) FROM autonomy_events_v1"
            ).fetchone()[0]
        self.assertEqual(prior_policy_hash, state_hash)
        self.assertEqual(1, event_count)

    def test_stale_policy_in_authority_capable_state_is_rejected(self) -> None:
        database = Path(self.temporary.name) / "authority-stale.sqlite3"
        prior_policy_hash = "3" * 64
        self.make_pristine_stale_policy(
            database, prior_policy_hash=prior_policy_hash
        )
        with closing(sqlite3.connect(database)) as connection:
            connection.execute(
                "UPDATE autonomy_state_v1 SET state=?,revision=?,last_reason_code=? "
                "WHERE singleton=1",
                (
                    AutonomyState.DETERMINISTIC_CANARY_ACTIVE.value,
                    4,
                    "DETERMINISTIC_CANARY_SESSION_ELIGIBLE",
                ),
            )
            connection.commit()

        with self.assertRaisesRegex(AutonomyError, "pristine fail-closed"):
            AutonomyController(database, now=lambda: self.now)
        with closing(sqlite3.connect(database)) as connection:
            state = connection.execute(
                "SELECT state,revision,policy_hash FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
            event_count = connection.execute(
                "SELECT COUNT(*) FROM autonomy_events_v1"
            ).fetchone()[0]
        self.assertEqual(AutonomyState.DETERMINISTIC_CANARY_ACTIVE.value, state[0])
        self.assertEqual(4, state[1])
        self.assertEqual(prior_policy_hash, state[2])
        self.assertEqual(1, event_count)

    def test_state_sequence_still_requires_current_percentage_risk_receipts(self) -> None:
        self.acknowledge()
        transitions = (
            (
                AutonomyState.READ_ONLY_PREFLIGHT,
                {
                    "bootstrap_receipt_valid": True,
                    "credential_rotation_confirmed": True,
                    "private_credentials_present": True,
                    "platform_automation_enabled": True,
                    "paper_host_exact": True,
                    "live_endpoint_absent": True,
                },
                "BOOTSTRAP_GATES_PASSED",
            ),
            (
                AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                {
                    "read_only_preflight_passed": True,
                    "account_binding_verified": True,
                    "official_session_calendar_loaded": True,
                    "data_streams_healthy": True,
                    "reconciliation_clean": True,
                    "broker_positions_flat": True,
                    "open_orders_zero": True,
                    "unresolved_intents_zero": True,
                },
                "READ_ONLY_PREFLIGHT_PASSED",
            ),
            (
                AutonomyState.DETERMINISTIC_CANARY_READY,
                {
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
                "PAPER_LIFECYCLE_VALIDATED",
            ),
            (
                AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                {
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
                "DETERMINISTIC_CANARY_SESSION_ELIGIBLE",
            ),
        )
        for target, facts, reason in transitions:
            status = self.controller.transition(target, facts=facts, reason_code=reason)
        self.assertEqual(AutonomyState.DETERMINISTIC_CANARY_ACTIVE, status.state)
        self.assertEqual(
            "DISABLED_RISK_BUDGET_SNAPSHOT_REQUIRED",
            status.paper_order_authority,
        )
        self.assertEqual("SHADOW_ONLY", status.adaptive_model_authority)
        self.assertEqual(LIVE_MONEY_AUTHORITY, status.live_money_authority)
        self.assertGreaterEqual(self.controller.verify_event_chain(), 6)

        revision = status.revision
        self.controller.set_runtime_entry_authority(
            verified=False,
            reason_code="WINDOWS_RUNTIME_ACL_UNAVAILABLE",
        )
        suspended = self.controller.status()
        self.assertEqual(AutonomyState.DETERMINISTIC_CANARY_ACTIVE, suspended.state)
        self.assertEqual("DISABLED", suspended.paper_order_authority)
        with self.assertRaisesRegex(AutonomyError, "runtime host proof"):
            with self.controller.execution_authority_fence(
                expected_revision=revision
            ):
                self.fail("unverified runtime authority entered the execution sink")

        self.controller.set_runtime_entry_authority(
            verified=True,
            reason_code="WINDOWS_RUNTIME_CONTRACT_VERIFIED",
        )
        with self.controller.execution_authority_fence(
            expected_revision=revision
        ) as fenced_revision:
            self.assertEqual(revision, fenced_revision)

        self.now += timedelta(minutes=6, seconds=1)
        stale = self.controller.status()
        self.assertEqual(AutonomyState.DETERMINISTIC_CANARY_ACTIVE, stale.state)
        self.assertEqual(revision, stale.revision)
        self.assertEqual("DISABLED", stale.paper_order_authority)
        with self.assertRaisesRegex(AutonomyError, "runtime host proof"):
            with self.controller.execution_authority_fence(
                expected_revision=revision
            ):
                self.fail("a stale host proof entered the execution sink")

        self.controller.set_runtime_entry_authority(
            verified=True,
            reason_code="WINDOWS_RUNTIME_CONTRACT_VERIFIED",
        )
        refreshed = self.controller.status()
        self.assertEqual(AutonomyState.DETERMINISTIC_CANARY_ACTIVE, refreshed.state)
        self.assertEqual(
            "DISABLED_RISK_BUDGET_SNAPSHOT_REQUIRED",
            refreshed.paper_order_authority,
        )

    def test_missing_gate_fails_without_advancing(self) -> None:
        self.acknowledge()
        with self.assertRaisesRegex(AutonomyError, "live_endpoint_absent"):
            self.controller.transition(
                AutonomyState.READ_ONLY_PREFLIGHT,
                facts={
                    "bootstrap_receipt_valid": True,
                    "credential_rotation_confirmed": True,
                    "private_credentials_present": True,
                    "platform_automation_enabled": True,
                    "paper_host_exact": True,
                },
                reason_code="BOOTSTRAP_GATES_PASSED",
            )
        self.assertEqual(AutonomyState.BOOTSTRAP_REQUIRED, self.controller.status().state)

    def test_safety_failure_revokes_authority_and_forces_owner_scoped_sequence(self) -> None:
        self.acknowledge()
        self.controller.transition(
            AutonomyState.READ_ONLY_PREFLIGHT,
            facts={
                "bootstrap_receipt_valid": True,
                "credential_rotation_confirmed": True,
                "private_credentials_present": True,
                "platform_automation_enabled": True,
                "paper_host_exact": True,
                "live_endpoint_absent": True,
            },
            reason_code="BOOTSTRAP_GATES_PASSED",
        )
        status = self.controller.trip_safety(
            reason_code="DATA_FRESHNESS_FAILED",
            facts={"safety_failure_detected": True, "data_fresh": False},
        )
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, status.state)
        self.assertTrue(status.bootstrap_complete)
        self.assertEqual("DISABLED", status.paper_order_authority)
        status = self.controller.transition(
            AutonomyState.RECONCILE,
            facts={"new_entries_disabled": True, "reconciliation_started": True},
            reason_code="AUTOMATIC_RECONCILIATION_STARTED",
        )
        status = self.controller.transition(
            AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            facts={
                "broker_state_observed": True,
                "local_state_observed": True,
                "ownership_classified": True,
                "account_wide_cleanup_forbidden": True,
            },
            reason_code="OWNERSHIP_CLASSIFIED",
        )
        status = self.controller.transition(
            AutonomyState.SAFE_DISABLED_STATE,
            facts={
                "owned_orders_terminal_or_absent": True,
                "owned_positions_flat_or_quarantined": True,
                "zero_unowned_mutations": True,
                "executor_lease_released": True,
            },
            reason_code="SAFE_DISABLE_COMPLETE",
        )
        self.assertEqual(AutonomyState.SAFE_DISABLED_STATE, status.state)
        self.assertEqual(LIVE_MONEY_AUTHORITY, status.live_money_authority)

    def test_restart_reads_state_and_tamper_is_detected(self) -> None:
        self.acknowledge()
        reopened = AutonomyController(self.database, now=lambda: self.now)
        self.assertTrue(reopened.status().bootstrap_complete)
        with closing(sqlite3.connect(self.database)) as connection:
            row = connection.execute(
                "SELECT sequence,event_json FROM autonomy_events_v1 ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            document = json.loads(row[1])
            document["event_type"] = "tampered"
            connection.execute(
                "UPDATE autonomy_events_v1 SET event_json=? WHERE sequence=?",
                (json.dumps(document, sort_keys=True, separators=(",", ":")), row[0]),
            )
            connection.commit()
        with self.assertRaisesRegex(AutonomyError, "content hash"):
            reopened.status()

    def test_secret_bearing_gate_evidence_is_rejected(self) -> None:
        with self.assertRaisesRegex(AutonomyError, "secret-bearing"):
            self.controller.transition(
                AutonomyState.READ_ONLY_PREFLIGHT,
                facts={"api_key": "must-not-enter-state"},
                reason_code="BOOTSTRAP_GATES_PASSED",
            )


if __name__ == "__main__":
    unittest.main()
