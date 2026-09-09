from __future__ import annotations

import tempfile
import unittest
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from alpaca_bot.autonomy import (
    BOOTSTRAP_ACKNOWLEDGEMENT,
    AutonomyController,
    AutonomyState,
)
from alpaca_bot.autonomy_runtime import PhaseWorkStore, TrustedPhaseResult
from alpaca_bot.autonomous_session import (
    ImmutableSessionEvidence,
    SessionEngineError,
    SessionStateStore,
)
from alpaca_bot.market_calendar import MarketSession
from alpaca_bot.render_shutdown import (
    RenderShutdownError,
    resolve_render_shutdown_no_exposure_fence,
    write_render_shutdown_receipt,
)


UTC = timezone.utc
NOW = datetime(2026, 9, 9, 15, 25, tzinfo=UTC)
PRE_STACK_REASON = (
    "SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_ACQUIRED_"
    "_RenderPhaseInterrupted"
)


class RenderShutdownPreStackRecoveryTests(unittest.TestCase):
    def _fixture(
        self,
        root: Path,
        *,
        failure_overrides: dict[str, object] | None = None,
        include_failure: bool = True,
        receipt_overrides: dict[str, object] | None = None,
        terminal_reason: str = PRE_STACK_REASON,
    ) -> tuple[SessionStateStore, str, str, str, str, str]:
        controller = AutonomyController(
            root / "autonomy" / "autonomy.sqlite3", now=lambda: NOW
        )
        controller.acknowledge_bootstrap(
            exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
            credential_rotation_confirmed=True,
            private_credentials_present=True,
            platform_automation_enabled=True,
        )
        controller.transition(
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
        controller.trip_safety(
            reason_code="RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
            facts={
                "safety_failure_detected": True,
                "trusted_phase_workflow_valid": False,
            },
        )
        session = MarketSession(
            session_date=NOW.date(),
            open_utc=NOW - timedelta(minutes=30),
            close_utc=NOW + timedelta(hours=6),
            calendar_name="XNYS",
            calendar_version="test-v1",
            source="TEST_FIXTURE",
        )
        sessions = SessionStateStore(root / "autonomy" / "session_engine.sqlite3")
        record = sessions.ensure(session, "a" * 64)
        record = sessions.update(
            record,
            state="BLOCKED_SAFE",
            next_run_at_utc=NOW + timedelta(minutes=1),
            terminal_reason=terminal_reason,
        )
        evidence = ImmutableSessionEvidence(root / "autonomy" / "session_evidence")
        failure_payload: dict[str, object] = {
            "run_id": record.run_id,
            "session_date": record.session_date,
            "failing_step": "BEFORE_STACK_REFERENCE_ACQUIRED",
            "failure_boundary": "BEFORE_STACK_FACTORY_INVOCATION",
            "exception_class": "_RenderPhaseInterrupted",
            "exception_message_recorded": False,
            "broker_stack_reference_acquired": False,
            "broker_stack_construction_status": "NOT_STARTED",
            "broker_mutations": 0,
            "timestamp_diagnostics_available": False,
            "timestamp_diagnostics": {},
        }
        failure_payload.update(failure_overrides or {})
        failure_sha256 = evidence.append("session_engine_failure", failure_payload)
        reference_sha256 = (
            failure_sha256
            if include_failure
            else evidence.append("bar_batch", {"fixture": "missing_failure"})
        )
        reference_kind = "session_engine_failure" if include_failure else "bar_batch"
        receipt_payload: dict[str, object] = {
                "run_id": record.run_id,
                "session_date": record.session_date,
                "official_open_utc": record.open_utc,
                "official_close_utc": record.close_utc,
                "calendar_sha256": record.calendar_sha256,
                "status": "BLOCKED_SAFE",
                "reason_codes": (PRE_STACK_REASON,),
                "selected_symbol": None,
                "selected_signal_event_id": None,
                "locked_symbols": (),
                "candidate_lock_count": 0,
                "last_candidate_lock_sha256": None,
                "last_candidate_release_sha256": None,
                "broker_mutations": 0,
                "evidence_references": (
                    {"kind": reference_kind, "sha256": reference_sha256},
                ),
                "evidence_sha256s": (reference_sha256,),
                "percentage_risk_authority": False,
                "risk_budget_snapshot_sha256": None,
                "percentage_risk_request_sha256": None,
                "percentage_risk_decision_sha256": None,
                "source_candidate_sha256": None,
                "candidate_proof_sha256": None,
                "approved_quantity": None,
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        }
        receipt_payload.update(receipt_overrides or {})
        receipt_sha256 = evidence.append_receipt(receipt_payload)
        record = sessions.update(
            record,
            state=record.state,
            next_run_at_utc=record.next_run_at_utc,
            terminal_reason=record.terminal_reason,
            receipt_sha256=receipt_sha256,
        )
        shutdown = write_render_shutdown_receipt(
            root,
            phase="watchdog",
            source="isolated_launcher",
            orders_submitted=None,
        )
        proof_sha256 = evidence.append(
            "render_shutdown_no_exposure",
            {
                "interrupted_receipt_sha256": shutdown["receipt_sha256"],
                "controller_state": "NO_NEW_ENTRIES",
                "controller_revision": controller.status().revision,
                "controller_reason_code": "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                "run_id": record.run_id,
                "session_date": record.session_date,
                "session_revision": record.revision,
                "session_receipt_sha256": record.receipt_sha256,
                "session_state": "BLOCKED_SAFE",
                "session_terminal_reason": terminal_reason,
                "all_candidate_and_risk_fields_absent": True,
                "exact_run_intents": 0,
                "exact_run_owned_positions": 0,
                "core_freeze_reason": None,
                "writer_lease_present": False,
                "account_identity_fingerprint": "b" * 64,
                "flat_observation_state_sha256": "c" * 64,
                "flat_observed_at_utc": NOW,
                "broker_positions": 0,
                "open_orders": 0,
                "unresolved_intents": 0,
                "order_intents_created": 0,
                "client_order_ids_created": 0,
                "orders_submitted": 0,
                "orders_canceled": 0,
                "orders_replaced": 0,
                "position_mutations": 0,
                "paper_host": "https://paper-api.alpaca.markets",
                "broker_write_authority": "NONE",
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            },
        )
        trusted = TrustedPhaseResult(
            phase="watchdog",
            status="NO_EXECUTION_RECONCILIATION_PROVEN",
            reason_code="RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN",
            observed_at_utc=NOW,
            source_state=AutonomyState.NO_NEW_ENTRIES,
            workflow="get-only-render-shutdown-no-exposure-recovery",
            credentials_read=True,
            broker_clients_created=1,
            orders_submitted=0,
            shutdown_no_exposure_proven=True,
            shutdown_no_exposure_proof_sha256=proof_sha256,
            interrupted_shutdown_receipt_sha256=str(shutdown["receipt_sha256"]),
        ).receipt
        PhaseWorkStore(root / "autonomy" / "phase_work.sqlite3").append_receipt(trusted)
        return (
            sessions,
            str(shutdown["receipt_sha256"]),
            str(trusted["receipt_sha256"]),
            proof_sha256,
            failure_sha256,
            receipt_sha256,
        )

    @staticmethod
    def _private_files(root: Path) -> ExitStack:
        receipt = next((root / "render-shutdown").glob("*.json"))
        stack = ExitStack()
        stack.enter_context(
            patch(
                "alpaca_bot.render_shutdown.os.geteuid",
                return_value=receipt.stat().st_uid,
                create=True,
            )
        )
        stack.enter_context(
            patch(
                "alpaca_bot.render_shutdown.os.getegid",
                return_value=receipt.stat().st_gid,
                create=True,
            )
        )
        stack.enter_context(
            patch("alpaca_bot.render_shutdown.stat.S_IMODE", return_value=0o600)
        )
        return stack

    def _assert_fence_remains(
        self,
        root: Path,
        *,
        interrupted: str,
        phase_receipt: str,
        proof: str,
        message: str,
    ) -> None:
        with self._private_files(root):
            with self.assertRaisesRegex(RenderShutdownError, message):
                resolve_render_shutdown_no_exposure_fence(
                    root,
                    interrupted_receipt_sha256=interrupted,
                    trusted_phase_receipt_sha256=phase_receipt,
                    no_exposure_proof_sha256=proof,
                )
        self.assertTrue((root / "render-shutdown" / "latest.json").exists())

    def test_selector_accepts_only_exact_render_pre_stack_terminal(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            sessions, _interrupted, _phase, _proof, _failure, _receipt = self._fixture(root)
            record = sessions.require_render_shutdown_no_exposure_record(NOW)
            self.assertEqual(PRE_STACK_REASON, record.terminal_reason)
            changed = sessions.update(
                record,
                state=record.state,
                next_run_at_utc=record.next_run_at_utc,
                terminal_reason="SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_ACQUIRED",
                receipt_sha256=record.receipt_sha256,
            )
            self.assertEqual("BLOCKED_SAFE", changed.state)
            with self.assertRaisesRegex(SessionEngineError, "not a no-exposure lifecycle"):
                sessions.require_render_shutdown_no_exposure_record(NOW)

    def test_pre_stack_proof_is_revalidated_before_fence_resolution(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _sessions, interrupted, phase_receipt, proof, _failure, _receipt = self._fixture(root)
            with self._private_files(root):
                resolved = resolve_render_shutdown_no_exposure_fence(
                    root,
                    interrupted_receipt_sha256=interrupted,
                    trusted_phase_receipt_sha256=phase_receipt,
                    no_exposure_proof_sha256=proof,
                )
            self.assertEqual("NO_EXECUTION_RECONCILIATION_PROVEN", resolved["status"])
            self.assertFalse((root / "render-shutdown" / "latest.json").exists())

    def test_pre_stack_failure_variants_never_resolve_fence(self) -> None:
        failures = {
            "boundary": {"failure_boundary": "AFTER_STACK_FACTORY_INVOCATION"},
            "construction": {"broker_stack_construction_status": "STARTED"},
            "reference": {"broker_stack_reference_acquired": True},
            "run_id": {"run_id": "different_run"},
            "mutations": {"broker_mutations": 1},
        }
        for name, overrides in failures.items():
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                _sessions, interrupted, phase_receipt, proof, _failure, _receipt = self._fixture(
                    root, failure_overrides=overrides
                )
                self._assert_fence_remains(
                    root,
                    interrupted=interrupted,
                    phase_receipt=phase_receipt,
                    proof=proof,
                    message="pre-stack failure proof differs",
                )

    def test_missing_or_tampered_pre_stack_failure_never_resolves_fence(self) -> None:
        with self.subTest(name="missing"), tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _sessions, interrupted, phase_receipt, proof, _failure, _receipt = self._fixture(
                root, include_failure=False
            )
            self._assert_fence_remains(
                root,
                interrupted=interrupted,
                phase_receipt=phase_receipt,
                proof=proof,
                message="pre-stack failure evidence differs",
            )
        with self.subTest(name="tampered"), tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _sessions, interrupted, phase_receipt, proof, failure, _receipt = self._fixture(root)
            failure_path = (
                root
                / "autonomy"
                / "session_evidence"
                / "session_engine_failure"
                / failure[:2]
                / f"{failure}.json"
            )
            failure_path.write_bytes(b"{}")
            self._assert_fence_remains(
                root,
                interrupted=interrupted,
                phase_receipt=phase_receipt,
                proof=proof,
                message="pre-stack failure evidence is unavailable",
            )

    def test_candidate_or_risk_receipt_fields_never_resolve_fence(self) -> None:
        receipts = {
            "candidate": {"candidate_lock_count": 1},
            "risk": {"percentage_risk_authority": True},
        }
        for name, overrides in receipts.items():
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                _sessions, interrupted, phase_receipt, proof, _failure, _receipt = self._fixture(
                    root, receipt_overrides=overrides
                )
                self._assert_fence_remains(
                    root,
                    interrupted=interrupted,
                    phase_receipt=phase_receipt,
                    proof=proof,
                    message="pre-stack receipt differs",
                )


if __name__ == "__main__":
    unittest.main()
