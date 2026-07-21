from __future__ import annotations

import hashlib
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path

from alpaca_bot.autonomy import (
    BOOTSTRAP_ACKNOWLEDGEMENT,
    LIVE_MONEY_AUTHORITY,
    POLICY_HASH,
    AutonomyState,
)
from alpaca_bot.autonomy_runtime import TrustedPhaseResult
from alpaca_bot.autonomy_service import (
    REQUIRED_TASK_NAMES,
    TASK_PATH,
    TASK_SET_ID,
    AutonomyService,
    AutonomyServiceError,
    main,
)
from alpaca_bot.percent_equity_risk import paper_standard_policy


UTC = timezone.utc


class FakeTrustedRunner:
    def __init__(self, now: datetime) -> None:
        self.now = now
        self.queued: list[TrustedPhaseResult] = []
        self.latest: dict[str, object] | None = None
        self.calls = 0

    def enqueue(self, result: TrustedPhaseResult) -> None:
        self.queued.append(result)

    def run_phase(
        self, phase: str, *, state: AutonomyState, scheduled_for_utc: datetime
    ) -> TrustedPhaseResult:
        del scheduled_for_utc
        self.calls += 1
        result = self.queued.pop(0) if self.queued else TrustedPhaseResult(
            phase=phase,
            status="NO_APPLICABLE_WORK",
            reason_code="STATE_PHASE_NOT_APPLICABLE",
            observed_at_utc=self.now,
            source_state=state,
        )
        self.latest = result.receipt
        return result

    def status(self) -> dict[str, object]:
        return {
            "integrity_ok": True,
            "due_job_count": 0,
            "latest_receipt": self.latest,
            "latest_receipts_by_phase": (
                {} if self.latest is None else {str(self.latest["phase"]): self.latest}
            ),
        }


class AutonomyServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "runtime"
        self.now = datetime(2026, 7, 21, 14, 0, tzinfo=UTC)
        self.runner = FakeTrustedRunner(self.now)
        self.service = AutonomyService(
            self.root,
            now=lambda: self.now,
            phase_runner=self.runner,
            task_verifier=lambda: True,
        )

    def installation_manifest(self) -> dict[str, object]:
        return {
            "schema_version": 1,
            "task_set_id": TASK_SET_ID,
            "task_path": TASK_PATH,
            "task_names": list(REQUIRED_TASK_NAMES),
            "run_level": "LIMITED",
            "logon_type": "S4U",
            "multiple_instances": "IGNORE_NEW",
            "private_state_acl_applied": True,
            "private_credential_acl_applied": True,
            "paper_only": True,
            "live_endpoint_absent": True,
            "loopback_dashboard": True,
            "installed_at_utc": self.now.isoformat(),
        }

    def install_and_acknowledge(self) -> None:
        self.service.record_tasks_installed(self.installation_manifest())
        self.service.acknowledge_bootstrap(
            exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
            credential_rotation_confirmed=True,
            private_credentials_present=True,
        )

    def test_fresh_status_is_honestly_not_installed_and_content_addressed(self) -> None:
        status = self.service.status()
        self.assertEqual("BOOTSTRAP_REQUIRED", status["state"])
        self.assertEqual("NOT_INSTALLED", status["autonomous_scheduler"])
        self.assertEqual("NOT_PROVEN", status["full_autonomy"]["status"])
        self.assertEqual("SHADOW_ONLY", status["adaptive_champion"])
        self.assertEqual("NO_EDGE_CLAIM", status["edge_claim"])
        self.assertEqual(LIVE_MONEY_AUTHORITY, status["live_money_authority"])
        self.assertEqual("DISABLED_AUTOMATION_NOT_HEALTHY", status["paper_order_authority"])
        profiles = status["execution_profiles"]
        self.assertEqual("NO_ORDER_AUTHORITY", profiles["current_authorized_profile"])
        self.assertFalse(
            profiles["initial_deterministic_canary"]["permanent_production_sizing"]
        )
        self.assertEqual(
            "HUMAN_PRE_REGISTERED_V8",
            profiles["production_paper"]["exact_values_status"],
        )
        self.assertEqual(
            "CONDITIONAL_CURRENT_RISK_SNAPSHOT_AND_DECISION",
            profiles["production_paper"]["order_authority"],
        )
        self.assertEqual("0.0010", profiles["production_paper"]["risk_per_trade_pct"])
        self.assertEqual("0.02", profiles["production_paper"]["max_position_notional_pct"])
        self.assertTrue(
            profiles["initial_deterministic_canary"][
                "risk_budget_snapshot_required"
            ]
        )
        self.assertEqual("NONE", status["github_runtime"]["authority"])
        self.assertFalse(status["github_runtime"]["automatic_git_pull"])
        self.assertFalse(status["github_runtime"]["automatic_source_mutation"])
        self.assertFalse(status["github_runtime"]["automatic_pr_merge"])
        document = json.loads(self.service.paths.latest_status.read_text(encoding="utf-8"))
        claimed = document.pop("status_sha256")
        canonical = json.dumps(document, sort_keys=True, separators=(",", ":"))
        self.assertEqual(hashlib.sha256(canonical.encode()).hexdigest(), claimed)

    def test_status_keeps_initial_canary_separate_from_current_standard(self) -> None:
        standard = paper_standard_policy()
        self.runner.latest = TrustedPhaseResult(
            phase="session",
            status="TRUSTED_SESSION_NO_TRADE",
            reason_code="PREREGISTERED_NO_TRADE",
            observed_at_utc=self.now,
            source_state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            effective_risk_stage=standard.stage.value,
            risk_policy_sha256=standard.policy_sha256,
        ).receipt

        status = self.service.status()

        profiles = status["execution_profiles"]
        initial = profiles["initial_deterministic_canary"]
        current = profiles["production_paper"]
        self.assertEqual("PAPER_CANARY", initial["limits"]["effective_stage"])
        self.assertEqual("0.0010", initial["limits"]["risk_per_trade_pct"])
        self.assertEqual("PAPER_CANARY", current["initial_stage"])
        self.assertEqual("PAPER_STANDARD", current["current_stage"])
        self.assertEqual("PAPER_STANDARD", current["active_risk_stage"])
        self.assertEqual("0.0025", current["risk_per_trade_pct"])
        self.assertEqual("0.05", current["max_position_notional_pct"])
        self.assertEqual("0.0100", current["hard_daily_loss_pct"])
        self.assertEqual(standard.policy_sha256, current["risk_policy_sha256"])

    def test_bootstrap_requires_real_task_verification_and_exact_acknowledgement(self) -> None:
        with self.assertRaisesRegex(AutonomyServiceError, "installation"):
            self.service.acknowledge_bootstrap(
                exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
                credential_rotation_confirmed=True,
                private_credentials_present=True,
            )
        unverified = AutonomyService(
            Path(self.temporary.name) / "unverified",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=lambda: False,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "independently"):
            unverified.record_tasks_installed(self.installation_manifest())
        self.service.record_tasks_installed(self.installation_manifest())
        with self.assertRaisesRegex(Exception, "exact"):
            self.service.acknowledge_bootstrap(
                exact_acknowledgement="ENABLE_PAPER_MAYBE",
                credential_rotation_confirmed=True,
                private_credentials_present=True,
            )
        receipt = self.service.acknowledge_bootstrap(
            exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
            credential_rotation_confirmed=True,
            private_credentials_present=True,
        )
        self.assertEqual("BOOTSTRAP_ACKNOWLEDGED", receipt["status"])
        self.assertNotIn("acknowledgement", receipt)

    def test_premarket_applies_bootstrap_but_does_not_invent_preflight(self) -> None:
        self.install_and_acknowledge()
        result = self.service.run_phase("premarket", scheduled_for_utc=self.now)
        self.assertEqual("NO_APPLICABLE_WORK", result["result"]["status"])
        self.assertTrue(result["result"]["bootstrap_advanced"])
        self.assertEqual(AutonomyState.READ_ONLY_PREFLIGHT, self.service.controller.status().state)
        status = self.service.status()
        self.assertEqual(
            "CONTROL_PLANE_ACTIVE_FULL_AUTONOMY_NOT_PROVEN",
            status["autonomous_scheduler"],
        )
        self.assertEqual("DISABLED", status["paper_order_authority"])

    def test_only_typed_trusted_result_can_advance_one_fixed_state(self) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        self.runner.enqueue(
            TrustedPhaseResult(
                phase="premarket",
                status="TRUSTED_TRANSITION_READY",
                reason_code="READ_ONLY_PREFLIGHT_PASSED",
                observed_at_utc=self.now,
                source_state=AutonomyState.READ_ONLY_PREFLIGHT,
                target_state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                transition_facts={
                    "read_only_preflight_passed": True,
                    "account_binding_verified": True,
                    "official_session_calendar_loaded": True,
                    "data_streams_healthy": True,
                    "reconciliation_clean": True,
                    "broker_positions_flat": True,
                    "open_orders_zero": True,
                    "unresolved_intents_zero": True,
                },
            )
        )
        first = self.service.run_phase("premarket", scheduled_for_utc=self.now)
        second = self.service.run_phase("premarket", scheduled_for_utc=self.now)
        self.assertFalse(first["reused"])
        self.assertFalse(second["reused"])
        self.assertEqual(3, self.runner.calls)
        self.assertEqual(
            AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            self.service.controller.status().state,
        )

    def test_external_transition_and_recovery_files_are_unconditionally_rejected(self) -> None:
        path = Path(self.temporary.name) / "self-attested.json"
        path.write_text('{"facts":{"all_good":true}}', encoding="utf-8")
        with self.assertRaisesRegex(AutonomyServiceError, "external transition"):
            self.service.run_phase("premarket", evidence_path=path)
        with self.assertRaisesRegex(AutonomyServiceError, "external safety"):
            self.service.trip_safety(path)
        with self.assertRaisesRegex(AutonomyServiceError, "external recovery"):
            self.service.recover(path)
        self.assertEqual(AutonomyState.BOOTSTRAP_REQUIRED, self.service.controller.status().state)

    def test_typed_failure_and_recovery_follow_fixed_controller_sequence(self) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        self.runner.enqueue(
            TrustedPhaseResult(
                phase="watchdog",
                status="BLOCKED_SAFE",
                reason_code="DATA_FRESHNESS_FAILED",
                observed_at_utc=self.now,
                source_state=AutonomyState.READ_ONLY_PREFLIGHT,
                safety_trip=True,
            )
        )
        self.service.run_phase("watchdog", scheduled_for_utc=self.now)
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, self.service.controller.status().state)
        self.runner.enqueue(
            TrustedPhaseResult(
                phase="watchdog",
                status="TRUSTED_TRANSITION_READY",
                reason_code="AUTOMATIC_RECONCILIATION_STARTED",
                observed_at_utc=self.now,
                source_state=AutonomyState.NO_NEW_ENTRIES,
                target_state=AutonomyState.RECONCILE,
                transition_facts={
                    "new_entries_disabled": True,
                    "reconciliation_started": True,
                },
            )
        )
        self.service.run_phase("watchdog", scheduled_for_utc=self.now)
        self.assertEqual(AutonomyState.RECONCILE, self.service.controller.status().state)

    def test_task_receipt_tamper_or_live_requery_failure_disables_control_plane(self) -> None:
        self.service.record_tasks_installed(self.installation_manifest())
        receipt = json.loads(self.service.paths.task_receipt.read_text(encoding="utf-8"))
        receipt["run_level"] = "HIGHEST"
        self.service.paths.task_receipt.write_text(json.dumps(receipt), encoding="utf-8")
        self.assertEqual("TAMPERED_FAIL_CLOSED", self.service.status()["autonomous_scheduler"])

    def test_active_fenced_session_worker_keeps_control_plane_observable(self) -> None:
        self.service.record_tasks_installed(self.installation_manifest())
        with self.service.scheduler._connection() as connection:
            connection.execute(
                "INSERT INTO scheduler_leases "
                "(lane,owner,invocation_token,expires_at_utc,heartbeat_at_utc) "
                "VALUES(?,?,?,?,?)",
                (
                    "executor",
                    "private-owner",
                    "private-token",
                    self.now.replace(minute=30).isoformat(),
                    self.now.isoformat(),
                ),
            )
            connection.execute(
                "INSERT INTO scheduler_jobs "
                "(job_id,job_name,lane,scheduled_for_utc,status,started_at_utc,"
                "finished_at_utc,result_json) VALUES(?,?,?,?,?,?,?,?)",
                (
                    "job-active-session",
                    "autonomy_session_r4_deterministic_canary_ready",
                    "executor",
                    self.now.isoformat(),
                    "running",
                    self.now.isoformat(),
                    None,
                    "{}",
                ),
            )
        status = self.service.status()
        self.assertEqual(
            "CONTROL_PLANE_ACTIVE_FULL_AUTONOMY_NOT_PROVEN",
            status["autonomous_scheduler"],
        )
        self.assertEqual(
            "ACTIVE_SESSION_WORKER",
            status["scheduler_executor_worker"]["status"],
        )
        self.assertNotIn("private-owner", json.dumps(status))
        self.assertNotIn("private-token", json.dumps(status))

    def test_recording_task_removal_revokes_nonbootstrap_operation(self) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        removal = self.service.record_tasks_uninstalled()
        self.assertEqual("NOT_INSTALLED", removal["status"])
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, self.service.controller.status().state)

    def test_status_cli_outputs_sanitized_json(self) -> None:
        other = Path(self.temporary.name) / "cli-runtime"
        stream = io.StringIO()
        with redirect_stdout(stream):
            exit_code = main(["--state-root", str(other), "status"])
        self.assertEqual(0, exit_code)
        payload = json.loads(stream.getvalue())
        self.assertEqual(POLICY_HASH, payload["policy_hash"])
        self.assertNotIn(BOOTSTRAP_ACKNOWLEDGEMENT, stream.getvalue())
        self.assertFalse(payload["credentials_read"])


if __name__ == "__main__":
    unittest.main()
