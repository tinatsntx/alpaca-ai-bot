from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from alpaca_bot import autonomy_runtime as runtime
from alpaca_bot.autonomy import AutonomyState


NOW = datetime(2026, 9, 2, 15, 0, tzinfo=UTC)


def _flat_observation(*, observed_at: datetime = NOW) -> dict[str, object]:
    return {
        "schema_version": "flat_control_plane_recovery_observation_v1",
        "state_sha256": "a" * 64,
        "account_identity_fingerprint": "b" * 16,
        "observed_at_utc": observed_at,
        "dedicated_account": True,
        "drawdown_lock_active": False,
        "safe_disabled_research_only": False,
        "executor_lease_active": False,
        "reconciled_flat": True,
        "paper_host": runtime.PAPER_HOST,
        "broker_write_authority": "NONE",
        "live_money_authority": runtime.LIVE_MONEY_AUTHORITY,
        "broker_clients_created": 1,
        "broker_positions": 0,
        "open_orders": 0,
        "unresolved_intents": 0,
        "order_intents_created": 0,
        "client_order_ids_created": 0,
        "orders_submitted": 0,
        "orders_canceled": 0,
        "orders_replaced": 0,
        "position_mutations": 0,
    }


def _runner(status: object) -> runtime.ProductionPhaseRunner:
    runner = object.__new__(runtime.ProductionPhaseRunner)
    runner.state_root = Path("offline-runtime-state")
    runner.repository_root = Path("offline-runtime-repository")
    runner._now = lambda: NOW
    runner.controller = SimpleNamespace(status=lambda: status)
    runner._control_plane_recovery_observer = None
    return runner


class RuntimeHostProofCoverageTests(unittest.TestCase):
    """Exercise offline host/recovery proof gates without constructing a broker."""

    def test_flat_control_plane_observation_requires_fresh_exact_paper_facts(self) -> None:
        observation = _flat_observation()
        self.assertTrue(
            runtime.ProductionPhaseRunner._flat_control_plane_recovery_observation_valid(
                observation, checked_at=NOW
            )
        )
        for key, value in (
            ("paper_host", "https://api.alpaca.markets"),
            ("broker_write_authority", "PAPER"),
            ("orders_submitted", True),
            ("dedicated_account", False),
        ):
            with self.subTest(key=key):
                altered = dict(observation)
                altered[key] = value
                self.assertFalse(
                    runtime.ProductionPhaseRunner._flat_control_plane_recovery_observation_valid(
                        altered, checked_at=NOW
                    )
                )
        self.assertFalse(
            runtime.ProductionPhaseRunner._flat_control_plane_recovery_observation_valid(
                _flat_observation(
                    observed_at=NOW - runtime._CONTROL_PLANE_RECOVERY_FRESHNESS - timedelta(seconds=1)
                ),
                checked_at=NOW,
            )
        )

    def test_windows_recovery_step_maps_only_exact_controller_provenance(self) -> None:
        status = SimpleNamespace(
            state=AutonomyState.NO_NEW_ENTRIES,
            last_reason_code="WINDOWS_RUNTIME_CONTRACT_FAILED",
        )
        runner = _runner(status)
        step = runner._windows_runtime_contract_recovery_step(
            AutonomyState.NO_NEW_ENTRIES
        )
        self.assertIsNotNone(step)
        assert step is not None
        self.assertEqual(AutonomyState.RECONCILE, step[0])
        self.assertEqual("WINDOWS_RUNTIME_FAULT_RECONCILIATION_STARTED", step[1])
        self.assertTrue(step[2]["new_entries_disabled"])

        status.state = AutonomyState.SAFE_DISABLED_STATE
        status.last_reason_code = runtime._RENDER_SHUTDOWN_NO_EXPOSURE_SAFE_DISABLED
        cleared = runner._windows_runtime_contract_recovery_step(
            AutonomyState.SAFE_DISABLED_STATE
        )
        self.assertIsNotNone(cleared)
        assert cleared is not None
        self.assertEqual(AutonomyState.READ_ONLY_PREFLIGHT, cleared[0])
        self.assertTrue(cleared[2]["paper_host_exact"])

        status.state = AutonomyState.RECONCILE
        with self.assertRaisesRegex(runtime.TrustedRuntimeError, "state is stale"):
            runner._windows_runtime_contract_recovery_step(
                AutonomyState.NO_NEW_ENTRIES
            )
        runner.controller = None
        self.assertIsNone(
            runner._windows_runtime_contract_recovery_step(AutonomyState.RECONCILE)
        )

    def test_windows_recovery_returns_transition_only_after_flat_get_only_observation(self) -> None:
        status = SimpleNamespace(
            state=AutonomyState.NO_NEW_ENTRIES,
            last_reason_code="WINDOWS_RUNTIME_CONTRACT_FAILED",
        )
        runner = _runner(status)
        runner._control_plane_recovery_observer = _flat_observation

        result = runner._run_windows_runtime_contract_recovery(
            phase="watchdog",
            state=AutonomyState.NO_NEW_ENTRIES,
            now=NOW,
        )
        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual("TRUSTED_TRANSITION_READY", result.status)
        self.assertEqual(AutonomyState.RECONCILE, result.target_state)
        self.assertEqual(0, result.orders_submitted)
        self.assertEqual(1, result.broker_clients_created)

        runner._control_plane_recovery_observer = lambda: {
            **_flat_observation(),
            "open_orders": 1,
        }
        blocked = runner._run_windows_runtime_contract_recovery(
            phase="watchdog",
            state=AutonomyState.NO_NEW_ENTRIES,
            now=NOW,
        )
        self.assertIsNotNone(blocked)
        assert blocked is not None
        self.assertEqual("BLOCKED_SAFE", blocked.status)
        self.assertEqual("WINDOWS_RUNTIME_FAULT_RECOVERY_NOT_FLAT", blocked.reason_code)

        def unavailable() -> dict[str, object]:
            raise OSError("offline proof unavailable")

        runner._control_plane_recovery_observer = unavailable
        unavailable_result = runner._run_windows_runtime_contract_recovery(
            phase="watchdog",
            state=AutonomyState.NO_NEW_ENTRIES,
            now=NOW,
        )
        self.assertIsNotNone(unavailable_result)
        assert unavailable_result is not None
        self.assertEqual(
            "WINDOWS_RUNTIME_FAULT_RECOVERY_OBSERVATION_UNAVAILABLE",
            unavailable_result.reason_code,
        )

    def test_render_shutdown_receipt_requires_one_of_two_no_exposure_evidence_shapes(self) -> None:
        record = SimpleNamespace(
            receipt_sha256="a" * 64,
            run_id="render-run-1",
            session_date="2026-09-02",
            open_utc=NOW,
            close_utc=NOW + timedelta(hours=6),
            calendar_sha256="b" * 64,
            terminal_reason="SESSION_CONTROLLER_AUTHORITY_REVOKED",
        )
        common: dict[str, object] = {
            "run_id": record.run_id,
            "session_date": record.session_date,
            "official_open_utc": {"$datetime_utc": record.open_utc.isoformat()},
            "official_close_utc": {"$datetime_utc": record.close_utc.isoformat()},
            "calendar_sha256": record.calendar_sha256,
            "status": "BLOCKED_SAFE",
            "selected_symbol": None,
            "selected_signal_event_id": None,
            "locked_symbols": [],
            "candidate_lock_count": 0,
            "last_candidate_lock_sha256": None,
            "last_candidate_release_sha256": None,
            "broker_mutations": 0,
            "percentage_risk_authority": False,
            "risk_budget_snapshot_sha256": None,
            "percentage_risk_request_sha256": None,
            "percentage_risk_decision_sha256": None,
            "source_candidate_sha256": None,
            "candidate_proof_sha256": None,
            "approved_quantity": None,
            "live_money_authority": runtime.LIVE_MONEY_AUTHORITY,
        }
        revocation_sha = "c" * 64
        revoked = {
            **common,
            "reason_codes": ["SESSION_CONTROLLER_AUTHORITY_REVOKED"],
            "evidence_references": [
                {"kind": "session_controller_authority_revoked", "sha256": revocation_sha}
            ],
        }
        revocation = {
            "payload": {
                "run_id": record.run_id,
                "session_date": record.session_date,
                "selected_symbol": None,
                "reason_code": "SESSION_CONTROLLER_AUTHORITY_REVOKED",
                "owner_scoped_recovery_required": False,
                "owner_scoped_recovery_preserved": False,
                "new_entry_authority": "NONE",
                "broker_mutations_before_detection": 0,
                "exception_message_recorded": False,
            }
        }

        def read_revocation(kind: str, _sha: str) -> dict[str, object]:
            return {"payload": revoked} if kind == "session_receipt" else revocation

        runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
            record, SimpleNamespace(read_document=read_revocation)
        )

        pre_stack_reason = (
            "SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_ACQUIRED__"
            "RenderPhaseInterrupted"
        )
        failure_sha = "d" * 64
        pre_stack = {
            **common,
            "reason_codes": [pre_stack_reason],
            "evidence_references": [{"kind": "session_engine_failure", "sha256": failure_sha}],
            "evidence_sha256s": [failure_sha],
        }
        failure = {
            "payload": {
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
        }

        def read_pre_stack(kind: str, _sha: str) -> dict[str, object]:
            return {"payload": pre_stack} if kind == "session_receipt" else failure

        record.terminal_reason = pre_stack_reason
        runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
            record, SimpleNamespace(read_document=read_pre_stack)
        )

        # The persisted terminal must bind exactly to the immutable receipt; a
        # receipt from the other allowed no-exposure path cannot be substituted.
        record.terminal_reason = "SESSION_CONTROLLER_AUTHORITY_REVOKED"
        with self.assertRaisesRegex(Exception, "terminal reason differs"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                record, SimpleNamespace(read_document=read_pre_stack)
            )

        malformed = dict(revoked)
        malformed["selected_symbol"] = "SPY"
        with self.assertRaisesRegex(Exception, "receipt differs"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                record,
                SimpleNamespace(
                    read_document=lambda _kind, _sha: {"payload": malformed}
                ),
            )
        with self.assertRaisesRegex(Exception, "receipt is unavailable"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                SimpleNamespace(receipt_sha256=None), SimpleNamespace(read_document=None)
            )
        missing_references = dict(revoked)
        missing_references.pop("evidence_references")
        with self.assertRaisesRegex(Exception, "evidence is absent"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                record,
                SimpleNamespace(
                    read_document=lambda _kind, _sha: {"payload": missing_references}
                ),
            )

        record.terminal_reason = pre_stack_reason
        bad_pre_stack = dict(pre_stack)
        bad_pre_stack["evidence_sha256s"] = [failure_sha, failure_sha]
        with self.assertRaisesRegex(Exception, "evidence references differ"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                record,
                SimpleNamespace(
                    read_document=lambda _kind, _sha: {"payload": bad_pre_stack}
                ),
            )
        no_failure_reference = dict(pre_stack)
        no_failure_reference["evidence_references"] = [
            {"kind": "bar_batch", "sha256": failure_sha}
        ]
        with self.assertRaisesRegex(Exception, "failure evidence differs"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                record,
                SimpleNamespace(
                    read_document=lambda _kind, _sha: {"payload": no_failure_reference}
                ),
            )
        with self.assertRaisesRegex(Exception, "failure proof differs"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                record,
                SimpleNamespace(
                    read_document=lambda kind, _sha: (
                        {"payload": pre_stack}
                        if kind == "session_receipt"
                        else {"payload": {}}
                    )
                ),
            )
        record.terminal_reason = "SESSION_CONTROLLER_AUTHORITY_REVOKED"
        wrong_reason = dict(revoked)
        wrong_reason["reason_codes"] = ["UNTRUSTED_REASON"]
        with self.assertRaisesRegex(Exception, "reason differs"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                record,
                SimpleNamespace(
                    read_document=lambda _kind, _sha: {"payload": wrong_reason}
                ),
            )
        no_revocation_reference = dict(revoked)
        no_revocation_reference["evidence_references"] = [
            {"kind": "bar_batch", "sha256": revocation_sha}
        ]
        with self.assertRaisesRegex(Exception, "revocation evidence differs"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                record,
                SimpleNamespace(
                    read_document=lambda _kind, _sha: {
                        "payload": no_revocation_reference
                    }
                ),
            )
        with self.assertRaisesRegex(Exception, "revocation proof differs"):
            runtime.ProductionPhaseRunner._validate_render_shutdown_session_receipt(
                record,
                SimpleNamespace(
                    read_document=lambda kind, _sha: (
                        {"payload": revoked}
                        if kind == "session_receipt"
                        else {"payload": {}}
                    )
                ),
            )

    def test_render_shutdown_proof_rechecks_local_state_before_and_after_flat_observation(self) -> None:
        status = SimpleNamespace(
            state=AutonomyState.NO_NEW_ENTRIES,
            revision=7,
            last_reason_code=runtime._RENDER_SHUTDOWN_RECONCILIATION_REQUIRED,
        )
        runner = _runner(status)
        runner.work = SimpleNamespace(status=lambda: {"integrity_ok": True})
        runner._control_plane_recovery_observer = _flat_observation
        record = SimpleNamespace(
            run_id="render-run-2",
            session_date="2026-09-02",
            revision=4,
            receipt_sha256="e" * 64,
            state="BLOCKED_SAFE",
            terminal_reason="SESSION_CONTROLLER_AUTHORITY_REVOKED",
        )
        fence = {
            "receipt_sha256": "f" * 64,
            "observed_at_utc": NOW.isoformat(),
            "orders_submitted": 0,
            "phase": "session",
            "source": "isolated_launcher",
            "live_money_authority": runtime.LIVE_MONEY_AUTHORITY,
        }
        sessions = Mock()
        sessions.require_render_shutdown_no_exposure_record.return_value = record
        evidence = Mock()
        evidence.append.return_value = "a" * 64
        core = Mock(
            freeze_reason=None,
            integrity_check=Mock(return_value=True),
            get_lease=Mock(return_value=None),
            list_intents=Mock(return_value=[]),
            owned_positions=Mock(return_value=[]),
        )

        with (
            patch("alpaca_bot.autonomous_session.SessionStateStore", return_value=sessions),
            patch("alpaca_bot.autonomous_session.ImmutableSessionEvidence", return_value=evidence),
            patch("alpaca_bot.storage.CoreStore", return_value=core),
            patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_fence",
                return_value=fence,
            ),
            patch.object(
                runtime.ProductionPhaseRunner,
                "_validate_render_shutdown_session_receipt",
            ),
        ):
            result = runner._run_render_shutdown_no_exposure_proof(
                phase="watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                now=NOW,
                initial_status=status,
                initial_fence=fence,
            )
        self.assertEqual("NO_EXECUTION_RECONCILIATION_PROVEN", result.status)
        self.assertTrue(result.shutdown_no_exposure_proven)
        self.assertEqual("a" * 64, result.shutdown_no_exposure_proof_sha256)
        self.assertEqual(0, result.orders_submitted)
        self.assertGreaterEqual(core.close.call_count, 2)

    def test_restart_cleanup_requires_both_local_durable_boundaries_to_be_readable(self) -> None:
        status = SimpleNamespace(
            state=AutonomyState.SAFE_DISABLED_STATE,
            last_reason_code=runtime._AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED,
        )
        runner = _runner(status)
        core = Mock(freeze_reason=None)
        sessions = Mock()
        sessions.pending_owner_recovery.return_value = None

        with (
            patch("alpaca_bot.storage.CoreStore", return_value=core),
            patch(
                "alpaca_bot.autonomous_session.SessionStateStore",
                return_value=sessions,
            ),
        ):
            self.assertFalse(
                runner._restart_cleanup_session_finalization_required(
                    AutonomyState.SAFE_DISABLED_STATE
                )
            )

        core.freeze_reason = "MUTATION_FENCE"
        with patch("alpaca_bot.storage.CoreStore", return_value=core):
            self.assertTrue(
                runner._restart_cleanup_session_finalization_required(
                    AutonomyState.SAFE_DISABLED_STATE
                )
            )

        core.freeze_reason = None
        sessions.pending_owner_recovery.return_value = SimpleNamespace(run_id="pending")
        with (
            patch("alpaca_bot.storage.CoreStore", return_value=core),
            patch(
                "alpaca_bot.autonomous_session.SessionStateStore",
                return_value=sessions,
            ),
        ):
            self.assertTrue(
                runner._restart_cleanup_session_finalization_required(
                    AutonomyState.SAFE_DISABLED_STATE
                )
            )

        with patch("alpaca_bot.storage.CoreStore", side_effect=OSError("offline")):
            self.assertTrue(
                runner._restart_cleanup_session_finalization_required(
                    AutonomyState.SAFE_DISABLED_STATE
                )
            )
        self.assertGreaterEqual(core.close.call_count, 3)

    def test_flat_observer_normalizes_the_read_only_host_proof(self) -> None:
        runner = _runner(SimpleNamespace())
        source = Mock()
        source.capture_flat_drawdown_recovery_observation.return_value = {
            "state_sha256": "a" * 64,
            "account_identity_fingerprint": "b" * 16,
            "observed_at_utc": NOW,
            "paper_host": runtime.PAPER_HOST,
            "broker_write_authority": "NONE",
        }
        risk_store = Mock()
        read_client = Mock()
        with (
            patch.object(runtime, "load_production_runtime_v9_binding"),
            patch.object(
                runtime,
                "_require_private_paper_credentials",
                return_value=("offline-key", "offline-secret", 125_000),
            ),
            patch("alpaca_bot.broker.AlpacaPaperPreflightClient", return_value=read_client),
            patch(
                "alpaca_bot.production_risk.ProductionPaperRiskSnapshotSource",
                return_value=source,
            ) as source_factory,
            patch("alpaca_bot.storage.CoreStore", return_value=risk_store),
        ):
            observation = runner._observe_windows_runtime_contract_recovery()
        self.assertEqual("flat_control_plane_recovery_observation_v1", observation["schema_version"])
        self.assertEqual(runtime.PAPER_HOST, observation["paper_host"])
        self.assertEqual("NONE", observation["broker_write_authority"])
        self.assertEqual(0, observation["orders_submitted"])
        source_factory.assert_called_once()
        risk_store.close.assert_called_once()

    def test_stale_recovery_appointment_is_retired_only_after_controller_leaves_safe_state(self) -> None:
        runner = _runner(SimpleNamespace())
        runner.work = Mock()
        pending = {"work_kind": "GET_ONLY_FIXED_RISK_RECOVERY", "state": "DUE", "job_id": "job-1"}
        runner.work.next_due.side_effect = [None]
        self.assertIsNone(
            runner._retire_stale_safe_disabled_recovery_work(
                pending,
                due_phases=("watchdog",),
                state=AutonomyState.READ_ONLY_PREFLIGHT,
                now=NOW,
            )
        )
        runner.work.complete_due.assert_called_once_with("job-1", now_utc=NOW)
        self.assertIs(
            pending,
            runner._retire_stale_safe_disabled_recovery_work(
                pending,
                due_phases=("watchdog",),
                state=AutonomyState.SAFE_DISABLED_STATE,
                now=NOW,
            ),
        )

    def test_zero_mutation_recovery_requires_durable_and_read_only_account_facts(self) -> None:
        event_time = NOW - timedelta(minutes=2)
        blocked = SimpleNamespace(
            occurred_at_utc=event_time,
            details={"reason": "dispatch_risk_rejected"},
        )
        retired = SimpleNamespace(
            occurred_at_utc=event_time,
            details={
                "broker_order_confirmed_absent": True,
                "submission_attempts": 0,
                "broker_mutations": 0,
            },
        )
        unfrozen = SimpleNamespace(
            occurred_at_utc=event_time,
            details={
                "cleared_freeze_reason": "dispatch_risk_rejected",
                "reason": "verified_flat_owner_scoped_recovery_complete",
            },
        )
        store = Mock(is_frozen=False)
        store.audit_events.side_effect = {
            "dispatch_blocked": (blocked,),
            "controller_revoked_entry_retired": (retired,),
            "execution_unfrozen": (unfrozen,),
        }.get
        store.list_intents.return_value = []
        read_client = Mock()
        read_client.get_account.return_value = SimpleNamespace(
            status="ACTIVE", trading_blocked=False
        )
        read_client.list_open_orders.return_value = []
        read_client.list_positions.return_value = []
        runner = _runner(SimpleNamespace())
        self.assertTrue(
            runner._zero_mutation_fail_closed_recovery_verified(
                store,
                read_client,
                disabled_at=NOW,
            )
        )
        store.is_frozen = True
        self.assertFalse(
            runner._zero_mutation_fail_closed_recovery_verified(
                store,
                read_client,
                disabled_at=NOW,
            )
        )

    def test_safe_disabled_observer_returns_only_host_proven_recovery_outcomes(self) -> None:
        status = SimpleNamespace(last_transition_at_utc=NOW - timedelta(minutes=1))
        runner = _runner(status)
        source = Mock()
        risk_store = Mock()
        read_client = Mock()

        def observe_with(governance: dict[str, object]) -> dict[str, object]:
            source.governance_status.return_value = governance
            with (
                patch.object(runtime, "load_production_runtime_v9_binding"),
                patch.object(
                    runtime,
                    "_require_private_paper_credentials",
                    return_value=("offline-key", "offline-secret", 125_000),
                ),
                patch(
                    "alpaca_bot.broker.AlpacaPaperPreflightClient",
                    return_value=read_client,
                ),
                patch(
                    "alpaca_bot.production_risk.ProductionPaperRiskSnapshotSource",
                    return_value=source,
                ),
                patch("alpaca_bot.storage.CoreStore", return_value=risk_store),
                patch.object(
                    runtime.ProductionPhaseRunner,
                    "_zero_mutation_fail_closed_recovery_verified",
                    return_value=True,
                ),
            ):
                return dict(runner._observe_safe_disabled_risk_recovery())

        research_only = observe_with({"safe_disabled_research_only": True})
        self.assertEqual("SAFE_DISABLED_RESEARCH_ONLY", research_only["status"])
        self.assertEqual("NONE", research_only["broker_write_authority"])
        completed = observe_with(
            {"safe_disabled_research_only": False, "drawdown_lock_active": False}
        )
        self.assertEqual("RECOVERY_COMPLETE", completed["status"])
        self.assertEqual("ZERO_MUTATION_FAIL_CLOSED_VERIFIED_FLAT", completed["reason_code"])
        self.assertGreaterEqual(risk_store.close.call_count, 2)

    def test_render_recovery_requires_durable_receipts_then_flat_unlocked_truth(self) -> None:
        status = SimpleNamespace(
            state=AutonomyState.NO_NEW_ENTRIES,
            last_reason_code=runtime._RENDER_SHUTDOWN_RECONCILIATION_REQUIRED,
        )
        runner = _runner(status)
        fence = {"receipt_sha256": "b" * 64}
        proof = SimpleNamespace(status="NO_EXECUTION_RECONCILIATION_PROVEN")
        with (
            patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_fence",
                return_value=fence,
            ),
            patch.object(
                runtime.ProductionPhaseRunner,
                "_run_render_shutdown_no_exposure_proof",
                return_value=proof,
            ) as run_proof,
        ):
            self.assertIs(
                proof,
                runner._run_windows_runtime_contract_recovery(
                    phase="watchdog",
                    state=AutonomyState.NO_NEW_ENTRIES,
                    now=NOW,
                ),
            )
        run_proof.assert_called_once_with(
            phase="watchdog",
            state=AutonomyState.NO_NEW_ENTRIES,
            now=NOW,
            initial_status=status,
            initial_fence=fence,
        )

        status.state = AutonomyState.SAFE_DISABLED_STATE
        status.last_reason_code = runtime._RENDER_SHUTDOWN_NO_EXPOSURE_SAFE_DISABLED
        runner._control_plane_recovery_observer = _flat_observation
        with (
            patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_fence",
                return_value=None,
            ),
            patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_no_exposure_recovery",
                return_value={"recovery": "durable"},
            ),
        ):
            ready = runner._run_windows_runtime_contract_recovery(
                phase="watchdog",
                state=AutonomyState.SAFE_DISABLED_STATE,
                now=NOW,
            )
            self.assertIsNotNone(ready)
            assert ready is not None
            self.assertEqual("TRUSTED_TRANSITION_READY", ready.status)
            self.assertEqual(AutonomyState.READ_ONLY_PREFLIGHT, ready.target_state)

            runner._control_plane_recovery_observer = lambda: {
                **_flat_observation(),
                "drawdown_lock_active": True,
            }
            locked = runner._run_windows_runtime_contract_recovery(
                phase="watchdog",
                state=AutonomyState.SAFE_DISABLED_STATE,
                now=NOW,
            )
        self.assertIsNotNone(locked)
        assert locked is not None
        self.assertEqual("BLOCKED_SAFE", locked.status)
        self.assertEqual("RENDER_SHUTDOWN_RECOVERY_RISK_LOCKED", locked.reason_code)

    def test_host_proof_failures_remain_parked_without_an_execution_path(self) -> None:
        status = SimpleNamespace(
            state=AutonomyState.NO_NEW_ENTRIES,
            revision=3,
            last_reason_code=runtime._RENDER_SHUTDOWN_RECONCILIATION_REQUIRED,
        )
        runner = _runner(status)
        blocked = runner._run_render_shutdown_no_exposure_proof(
            phase="watchdog",
            state=AutonomyState.NO_NEW_ENTRIES,
            now=NOW,
            initial_status=status,
            initial_fence={},
        )
        self.assertEqual("BLOCKED_SAFE", blocked.status)
        self.assertEqual("RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN", blocked.reason_code)

        self.assertFalse(
            runner._restart_cleanup_session_finalization_required(
                AutonomyState.NO_NEW_ENTRIES
            )
        )
        status.last_reason_code = "UNRELATED_SAFE_PROVENANCE"
        self.assertIsNone(
            runner._windows_runtime_contract_recovery_step(AutonomyState.NO_NEW_ENTRIES)
        )

        status.state = AutonomyState.SAFE_DISABLED_STATE
        status.last_reason_code = runtime._RENDER_SHUTDOWN_NO_EXPOSURE_SAFE_DISABLED
        with (
            patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_fence",
                return_value=None,
            ),
            patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_no_exposure_recovery",
                return_value=None,
            ),
        ):
            not_proven = runner._run_windows_runtime_contract_recovery(
                phase="watchdog",
                state=AutonomyState.SAFE_DISABLED_STATE,
                now=NOW,
            )
        self.assertIsNotNone(not_proven)
        assert not_proven is not None
        self.assertEqual("RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN", not_proven.reason_code)

        status.last_reason_code = "WINDOWS_RUNTIME_FAULT_SAFE_DISABLED"
        runner._control_plane_recovery_observer = lambda: {
            **_flat_observation(),
            "drawdown_lock_active": True,
        }
        self.assertIsNone(
            runner._run_windows_runtime_contract_recovery(
                phase="watchdog",
                state=AutonomyState.SAFE_DISABLED_STATE,
                now=NOW,
            )
        )


if __name__ == "__main__":
    unittest.main()
