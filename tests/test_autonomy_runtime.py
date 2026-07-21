from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from alpaca_bot.autonomy import INITIAL_CANARY_PROFILE_ID, PAPER_HOST, AutonomyState
from alpaca_bot.autonomy_runtime import (
    PAPER_VALIDATION_PROFILE,
    ProductionPhaseRunner,
    TrustedPhaseResult,
    TrustedRuntimeError,
    WorkflowInvocation,
    _derive_canary_stage_evidence,
    _derive_live_endpoint_reachability_from_local_config,
    load_frozen_strategy_manifest_binding,
)
from alpaca_bot.autonomous_session import (
    ImmutableSessionEvidence,
    ScheduledSessionResult,
    SessionStatus,
)
from alpaca_bot.percent_equity_risk import (
    can_promote_canary_to_standard,
    paper_canary_policy,
    paper_standard_policy,
)


UTC = timezone.utc
NOW = datetime(2026, 7, 21, 14, 1, tzinfo=UTC)


class FakeInvoker:
    def __init__(self, *results: WorkflowInvocation) -> None:
        self.results = list(results)
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def invoke(self, workflow: str, arguments: tuple[str, ...]) -> WorkflowInvocation:
        self.calls.append((workflow, tuple(arguments)))
        if not self.results:
            raise AssertionError("unexpected workflow invocation")
        return self.results.pop(0)


class FakeAdaptiveGovernance:
    class Snapshot:
        artifact_id = "model_001"
        artifact_sha256 = "a" * 64
        stage = "RESEARCH"
        adaptive_model_authority = "SHADOW_ONLY"
        paper_overlay_enabled = False
        reason_code = "ARTIFACT_REGISTERED_SHADOW_ONLY"

    def __init__(self) -> None:
        self.recovered: list[str] = []

    def ledger_events(self) -> tuple[dict[str, object], ...]:
        return (
            {
                "payload": {
                    "artifact_state": {"artifact_id": "model_001"},
                }
            },
        )

    def authority_snapshot(self, artifact_id: str) -> object:
        self.assert_artifact(artifact_id)
        return self.Snapshot()

    def recover_on_startup(self, artifact_id: str) -> object:
        self.assert_artifact(artifact_id)
        self.recovered.append(artifact_id)
        return self.Snapshot()

    @staticmethod
    def assert_artifact(artifact_id: str) -> None:
        if artifact_id != "model_001":
            raise AssertionError("unexpected governed artifact")


class FakeSessionEngine:
    def __init__(self, result: ScheduledSessionResult) -> None:
        self.result = result
        self.calls: list[int | None] = []

    def run(self, *, max_iterations: int | None = None) -> ScheduledSessionResult:
        self.calls.append(max_iterations)
        return self.result


def passing_preflight() -> dict[str, object]:
    names = {
        "account_enrolled",
        "exact_paper_host",
        "account_match",
        "account_active",
        "account_flat",
        "no_open_orders",
        "market_open",
        "all_assets_active",
        "all_assets_tradable",
        "all_assets_fractionable",
        "all_assets_are_unleveraged_etfs",
        "writer_lease_available",
        "store_not_frozen",
        "database_integrity",
        "local_reconciliation_clear",
        "official_calendar_open",
        "official_calendar_agreement",
        "iex_rest_quote_fresh",
        "iex_stream_health",
        "trade_update_stream_health",
        "stream_reconnect_bounds",
        "rest_reconciliation",
    }
    return {
        "status": "PASSED",
        "paper_host": PAPER_HOST,
        "orders_submitted": 0,
        "secret_values_included": False,
        "gates": [{"gate": name, "passed": True} for name in sorted(names)],
    }


class ProductionPhaseRunnerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(__file__).resolve().parents[1]
        self.state = Path(self.temporary.name) / "runtime"

    def runner(
        self,
        invoker: FakeInvoker,
        *,
        adaptive_governance: object | None = None,
        session_engine_factory=None,
        risk_recovery_observer=None,
    ) -> ProductionPhaseRunner:
        return ProductionPhaseRunner(
            state_root=self.state,
            repository_root=self.repo,
            now=lambda: NOW,
            invoker=invoker,
            adaptive_governance=adaptive_governance,
            session_engine_factory=session_engine_factory,
            risk_recovery_observer=risk_recovery_observer,
        )

    def test_safe_disabled_recovery_observation_is_get_only_and_fixed_gate(
        self,
    ) -> None:
        pending = self.runner(
            FakeInvoker(),
            risk_recovery_observer=lambda: {
                "status": "RECOVERY_PENDING",
                "reason_code": "FIVE_CLEAN_SESSIONS_NOT_YET_COMPLETE",
                "paper_host": PAPER_HOST,
                "broker_write_authority": "NONE",
                "next_run_at_utc": NOW,
            },
        ).run_phase(
            "session-end",
            state=AutonomyState.SAFE_DISABLED_STATE,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("DUE_WORK_PERSISTED", pending.status)
        self.assertEqual(0, pending.orders_submitted)
        self.assertIsNone(pending.target_state)

        complete = self.runner(
            FakeInvoker(),
            risk_recovery_observer=lambda: {
                "status": "RECOVERY_COMPLETE",
                "reason_code": "FIXED_RISK_RECOVERY_GATES_COMPLETE",
                "paper_host": PAPER_HOST,
                "broker_write_authority": "NONE",
                "next_run_at_utc": None,
            },
        ).run_phase(
            "watchdog",
            state=AutonomyState.SAFE_DISABLED_STATE,
            scheduled_for_utc=NOW,
        )
        self.assertEqual(AutonomyState.READ_ONLY_PREFLIGHT, complete.target_state)
        self.assertTrue(all(complete.transition_facts.values()))  # type: ignore[union-attr]
        self.assertEqual(0, complete.orders_submitted)

    def test_five_percent_drawdown_cannot_auto_reenter(self) -> None:
        result = self.runner(
            FakeInvoker(),
            risk_recovery_observer=lambda: {
                "status": "SAFE_DISABLED_RESEARCH_ONLY",
                "reason_code": "FIVE_PERCENT_DRAWDOWN_RESEARCH_ONLY",
                "paper_host": PAPER_HOST,
                "broker_write_authority": "NONE",
                "next_run_at_utc": None,
            },
        ).run_phase(
            "session-end",
            state=AutonomyState.SAFE_DISABLED_STATE,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("SAFE_DISABLED", result.status)
        self.assertIsNone(result.target_state)
        self.assertEqual(0, result.orders_submitted)

    def test_passing_fixed_preflight_produces_only_exact_next_transition(self) -> None:
        invoker = FakeInvoker(WorkflowInvocation(0, passing_preflight()))
        result = self.runner(invoker).run_phase(
            "premarket",
            state=AutonomyState.READ_ONLY_PREFLIGHT,
            scheduled_for_utc=NOW,
        )
        self.assertEqual(AutonomyState.PAPER_LIFECYCLE_VALIDATION, result.target_state)
        self.assertEqual("READ_ONLY_PREFLIGHT_PASSED", result.reason_code)
        self.assertFalse(result.full_autonomy_proven)
        self.assertEqual(0, result.orders_submitted)
        self.assertEqual("paper-preflight", invoker.calls[0][0])

    def test_frozen_strategy_manifest_binding_is_reverified_from_bytes(self) -> None:
        binding = load_frozen_strategy_manifest_binding(repository_root=self.repo)
        self.assertEqual(64, len(binding.specification_sha256))
        self.assertEqual(64, len(binding.manifest_byte_sha256))
        self.assertEqual(
            "strategy_specification_v1_manifest.json",
            binding.path.name,
        )

    def test_canary_evidence_uses_exact_post_reentry_epoch_only(self) -> None:
        specification_sha256 = "1" * 64
        cutoff = NOW
        governance_sha256 = "2" * 64
        evidence_store = ImmutableSessionEvidence(
            self.state / "autonomy" / "session_evidence"
        )
        canary = paper_canary_policy()
        standard = paper_standard_policy()

        def append_receipt(
            *,
            session_number: int,
            recorded_at: datetime,
            stage: str,
            policy_sha256: str,
            status: str,
        ) -> None:
            session_date = (
                datetime(2026, 1, 1, tzinfo=UTC)
                + timedelta(days=session_number)
            ).date().isoformat()
            evidence_store.append_receipt(
                {
                    "session_date": session_date,
                    "official_context_session_date": session_date,
                    "status": status,
                    "reason_codes": ["PREREGISTERED_TERMINAL"],
                    "specification_sha256": specification_sha256,
                    "active_risk_stage": stage,
                    "risk_policy_sha256": policy_sha256,
                    "recorded_at_utc": recorded_at.isoformat(),
                }
            )

        # These immutable receipts remain retained but are outside the new
        # Canary evidence era: 30 pre-cutoff Canary and 30 Standard receipts.
        for index in range(30):
            append_receipt(
                session_number=index,
                recorded_at=cutoff - timedelta(days=31 - index),
                stage=canary.stage.value,
                policy_sha256=canary.policy_sha256,
                status="COMPLETE" if index < 10 else "NO_TRADE",
            )
            append_receipt(
                session_number=100 + index,
                recorded_at=cutoff + timedelta(minutes=index + 1),
                stage=standard.stage.value,
                policy_sha256=standard.policy_sha256,
                status="COMPLETE" if index < 10 else "NO_TRADE",
            )
        append_receipt(
            session_number=200,
            recorded_at=cutoff,
            stage=canary.stage.value,
            policy_sha256=canary.policy_sha256,
            status="COMPLETE",
        )

        research_path = self.state / "research" / "latest_report.json"
        research_path.parent.mkdir(parents=True, exist_ok=True)
        research_path.write_text("{}\n", encoding="utf-8")
        controller = SimpleNamespace(
            status=lambda: SimpleNamespace(
                state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE
            )
        )
        report = {
            "scenarios": [
                {"scenario": "base"},
                {"scenario": "stressed"},
                {"scenario": "severe"},
            ],
            "paper_fills_used_as_alpha_labels": False,
        }

        def derive():  # noqa: ANN202
            return _derive_canary_stage_evidence(
                state_root=self.state,
                specification_sha256=specification_sha256,
                controller=controller,  # type: ignore[arg-type]
                promotion_evidence_generation=1,
                promotion_evidence_eligible_after_utc=cutoff,
                promotion_governance_state_sha256=governance_sha256,
            )

        with patch(
            "alpaca_bot.research.load_research_report",
            return_value=report,
        ):
            old_only = derive()
            self.assertEqual(0, old_only.clean_regular_sessions)
            self.assertEqual(0, old_only.closed_owner_scoped_trades)
            self.assertEqual(0, old_only.retained_no_trade_sessions)
            self.assertFalse(can_promote_canary_to_standard(old_only))

            for index in range(29):
                append_receipt(
                    session_number=300 + index,
                    recorded_at=cutoff + timedelta(days=index + 1),
                    stage=canary.stage.value,
                    policy_sha256=canary.policy_sha256,
                    status="COMPLETE" if index < 10 else "NO_TRADE",
                )
            one_short = derive()
            self.assertEqual(29, one_short.clean_regular_sessions)
            self.assertEqual(10, one_short.closed_owner_scoped_trades)
            self.assertEqual(19, one_short.retained_no_trade_sessions)
            self.assertFalse(can_promote_canary_to_standard(one_short))

            append_receipt(
                session_number=329,
                recorded_at=cutoff + timedelta(days=30),
                stage=canary.stage.value,
                policy_sha256=canary.policy_sha256,
                status="NO_TRADE",
            )
            complete = derive()

        self.assertEqual(30, complete.clean_regular_sessions)
        self.assertEqual(10, complete.closed_owner_scoped_trades)
        self.assertEqual(20, complete.retained_no_trade_sessions)
        self.assertEqual(1, complete.promotion_evidence_generation)
        self.assertEqual(cutoff, complete.promotion_evidence_eligible_after_utc)
        self.assertEqual(
            governance_sha256, complete.promotion_governance_state_sha256
        )
        self.assertTrue(can_promote_canary_to_standard(complete))
        self.assertEqual(
            91,
            len(
                tuple(
                    (self.state / "autonomy" / "session_evidence" / "nightly_inbox").glob(
                        "*.json"
                    )
                )
            ),
        )

    def test_promotion_endpoint_fact_comes_from_offline_config_invariant(
        self,
    ) -> None:
        self.assertFalse(
            _derive_live_endpoint_reachability_from_local_config()
        )
        with patch(
            "alpaca_bot.config.validate_paper_host",
            side_effect=lambda value: value,
        ):
            with self.assertRaisesRegex(
                TrustedRuntimeError, "live trading endpoint"
            ):
                _derive_live_endpoint_reachability_from_local_config()

    def test_closed_official_session_persists_due_job_without_advancing(self) -> None:
        payload = passing_preflight()
        payload["status"] = "BLOCKED_SAFELY"
        for gate in payload["gates"]:  # type: ignore[union-attr]
            if gate["gate"] in {"market_open", "official_calendar_open"}:
                gate["passed"] = False
        invoker = FakeInvoker(WorkflowInvocation(3, payload))
        runner = self.runner(invoker)
        result = runner.run_phase(
            "premarket",
            state=AutonomyState.READ_ONLY_PREFLIGHT,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("DUE_WORK_PERSISTED", result.status)
        self.assertIsNone(result.target_state)
        self.assertTrue(result.due_job_id.startswith("autowork_"))
        self.assertEqual(1, runner.status()["due_job_count"])

    def test_validation_refreshes_preflight_then_requires_lifecycle_and_restart(
        self,
    ) -> None:
        lifecycle = {
            "status": "LIFECYCLE_FLAT_AWAITING_PROCESS_RESTART",
            "paper_host": PAPER_HOST,
            "flat": True,
            "unowned_objects_modified": 0,
            "orders_submitted": 3,
            "secret_values_included": False,
            "run_id": "pval_20260721T140100Z_abcdef123456",
        }
        restart = {
            "status": "VALIDATED",
            "run_id": lifecycle["run_id"],
            "paper_host": PAPER_HOST,
            "flat": True,
            "owned_open_orders": 0,
            "owned_position_quantity": "0",
            "unowned_objects_modified": 0,
            "secret_values_included": False,
            "intent_states": {
                "nonmarketable_probe": "canceled",
                "fillable_entry": "filled",
                "owned_exit": "filled",
            },
        }
        invoker = FakeInvoker(
            WorkflowInvocation(0, passing_preflight()),
            WorkflowInvocation(0, lifecycle),
            WorkflowInvocation(0, restart),
        )
        result = self.runner(invoker).run_phase(
            "session",
            state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            scheduled_for_utc=NOW,
        )
        self.assertEqual(
            ["paper-preflight", "paper-validate-execution", "paper-validate-restart"],
            [name for name, _ in invoker.calls],
        )
        self.assertEqual(AutonomyState.DETERMINISTIC_CANARY_READY, result.target_state)
        self.assertEqual(3, result.orders_submitted)
        self.assertEqual(PAPER_VALIDATION_PROFILE, result.execution_profile)
        self.assertTrue(all(result.transition_facts.values()))  # type: ignore[union-attr]

    def test_full_autonomy_receipt_cannot_claim_unknown_or_production_profile(
        self,
    ) -> None:
        with self.assertRaisesRegex(TrustedRuntimeError, "initial bounded canary"):
            TrustedPhaseResult(
                phase="session",
                status="ACTIVE",
                reason_code="INVALID_PROFILE",
                observed_at_utc=NOW,
                source_state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                execution_lease_active=True,
                full_autonomy_proven=True,
            )
        result = TrustedPhaseResult(
            phase="session",
            status="ACTIVE",
            reason_code="INITIAL_CANARY_ONLY",
            observed_at_utc=NOW,
            source_state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            execution_lease_active=True,
            full_autonomy_proven=True,
            execution_profile=INITIAL_CANARY_PROFILE_ID,
            risk_budget_snapshot_sha256="b" * 64,
            percentage_risk_decision_sha256="c" * 64,
            percentage_risk_authority=True,
        )
        self.assertEqual("NONE", result.receipt["github_runtime_authority"])
        self.assertFalse(result.receipt["automatic_source_mutation"])

    def test_ready_session_cannot_activate_without_real_session_engine(self) -> None:
        runner = self.runner(FakeInvoker())
        result = runner.run_phase(
            "session",
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("SESSION_RUNNER_NOT_CONFIGURED", result.reason_code)
        self.assertIsNone(result.target_state)
        self.assertFalse(result.execution_lease_active)
        self.assertFalse(result.full_autonomy_proven)

    def test_configured_session_engine_maps_exact_v8_terminal_evidence(self) -> None:
        engine = FakeSessionEngine(
            ScheduledSessionResult(
                status=SessionStatus.COMPLETE,
                reason_codes=("OWNED_ENTRY_EXIT_COMPLETE",),
                observed_at_utc=NOW,
                run_id="autocanary_20260721_example",
                session_date="2026-07-21",
                receipt_sha256="a" * 64,
                risk_budget_snapshot_sha256="b" * 64,
                percentage_risk_request_sha256="c" * 64,
                percentage_risk_decision_sha256="d" * 64,
                source_candidate_sha256="e" * 64,
                candidate_proof_sha256="f" * 64,
                approved_quantity=Decimal("1.25"),
                percentage_risk_authority=True,
            )
        )
        result = self.runner(
            FakeInvoker(), session_engine_factory=lambda: engine
        ).run_phase(
            "session",
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("TRUSTED_SESSION_COMPLETE", result.status)
        self.assertEqual([None], engine.calls)
        self.assertEqual(INITIAL_CANARY_PROFILE_ID, result.execution_profile)
        self.assertEqual("b" * 64, result.risk_budget_snapshot_sha256)
        self.assertEqual("d" * 64, result.percentage_risk_decision_sha256)
        self.assertTrue(result.percentage_risk_authority)
        self.assertFalse(result.execution_lease_active)
        self.assertFalse(result.full_autonomy_proven)

    def test_exact_registered_standard_stage_survives_trusted_receipt_mapping(
        self,
    ) -> None:
        standard = paper_standard_policy()
        engine = FakeSessionEngine(
            ScheduledSessionResult(
                status=SessionStatus.NO_TRADE,
                reason_codes=("PREREGISTERED_NO_TRADE",),
                observed_at_utc=NOW,
                active_risk_stage=standard.stage.value,
                risk_policy_sha256=standard.policy_sha256,
            )
        )
        result = self.runner(
            FakeInvoker(), session_engine_factory=lambda: engine
        ).run_phase(
            "session",
            state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            scheduled_for_utc=NOW,
        )

        self.assertEqual("TRUSTED_SESSION_NO_TRADE", result.status)
        self.assertEqual("PAPER_STANDARD", result.effective_risk_stage)
        self.assertEqual(standard.policy_sha256, result.risk_policy_sha256)
        self.assertEqual("PAPER_STANDARD", result.receipt["effective_risk_stage"])
        self.assertEqual(standard.policy_sha256, result.receipt["risk_policy_sha256"])
        profile = result.receipt["production_paper_risk_profile"]
        self.assertEqual("PAPER_CANARY", profile["initial_stage"])
        self.assertEqual("PAPER_STANDARD", profile["current_stage"])
        self.assertEqual("0.0025", profile["risk_per_trade_pct"])
        self.assertEqual("0.05", profile["max_position_notional_pct"])
        self.assertEqual("0.0100", profile["hard_daily_loss_pct"])

    def test_standard_stage_with_nested_canary_percentages_fails_closed(
        self,
    ) -> None:
        standard = paper_standard_policy()
        base = ScheduledSessionResult(
            status=SessionStatus.NO_TRADE,
            reason_codes=("PREREGISTERED_NO_TRADE",),
            observed_at_utc=NOW,
            active_risk_stage=standard.stage.value,
            risk_policy_sha256=standard.policy_sha256,
        )
        contradictory = base.to_mapping()
        contradictory["production_paper_risk_profile"] = (
            ScheduledSessionResult(
                status=SessionStatus.NO_TRADE,
                reason_codes=("PREREGISTERED_NO_TRADE",),
                observed_at_utc=NOW,
            ).to_mapping()["production_paper_risk_profile"]
        )
        session_result = SimpleNamespace(
            observed_at_utc=NOW,
            to_mapping=lambda: contradictory,
        )

        result = self.runner(
            FakeInvoker(),
            session_engine_factory=lambda: FakeSessionEngine(session_result),
        ).run_phase(
            "session",
            state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            scheduled_for_utc=NOW,
        )

        self.assertEqual("BLOCKED_SAFE", result.status)
        self.assertEqual(
            "AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED", result.reason_code
        )

    def test_watchdog_uses_one_bounded_session_tick_and_persists_due_work(self) -> None:
        next_run = NOW.replace(second=1)
        engine = FakeSessionEngine(
            ScheduledSessionResult(
                status=SessionStatus.SCANNING,
                reason_codes=("WATCHDOG_TICK_COMPLETE",),
                observed_at_utc=NOW,
                next_run_at_utc=next_run,
            )
        )
        runner = self.runner(FakeInvoker(), session_engine_factory=lambda: engine)
        result = runner.run_phase(
            "watchdog",
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            scheduled_for_utc=NOW,
        )
        self.assertEqual([1], engine.calls)
        self.assertEqual("DUE_WORK_PERSISTED", result.status)
        self.assertIsNotNone(result.due_job_id)
        self.assertEqual(1, runner.status()["due_job_count"])

    def test_nightly_invokes_existing_workflow_but_retains_missing_input_as_due(
        self,
    ) -> None:
        invoker = FakeInvoker(
            WorkflowInvocation(
                0,
                {
                    "status": "completed",
                    "result": {"labels_finalized": 0, "trial_count": 0},
                },
            )
        )
        result = self.runner(invoker).run_phase(
            "nightly",
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("NIGHTLY_INPUT_DATA_NOT_CONFIGURED", result.reason_code)
        self.assertIsNotNone(result.due_job_id)
        self.assertEqual("nightly", invoker.calls[0][0])

    def test_weekly_invokes_governance_but_cannot_self_attest_training_output(
        self,
    ) -> None:
        governance = FakeAdaptiveGovernance()
        invoker = FakeInvoker(
            WorkflowInvocation(
                0,
                {
                    "status": "completed",
                    "result": {
                        "trial_count": 1,
                        "meta_artifact_id": "model_001",
                        "candidate_artifact_created": True,
                    },
                },
            )
        )
        runner = self.runner(invoker, adaptive_governance=governance)
        result = runner.run_phase(
            "weekly",
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            scheduled_for_utc=NOW,
        )
        self.assertEqual(["model_001"], governance.recovered)
        self.assertEqual(
            "MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED", result.reason_code
        )
        self.assertIsNotNone(result.due_job_id)
        self.assertEqual(
            "NOT_CONFIGURED_FAIL_CLOSED",
            runner.status()["adaptive_governance"]["machine_evidence_authority"],
        )

    def test_receipt_registry_detects_local_tampering(self) -> None:
        runner = self.runner(FakeInvoker())
        runner.run_phase(
            "watchdog",
            state=AutonomyState.BOOTSTRAP_REQUIRED,
            scheduled_for_utc=NOW,
        )
        with runner.work._connection() as connection:
            connection.execute(
                "UPDATE autonomy_phase_receipts_v1 SET receipt_json='{}'"
            )
        with self.assertRaisesRegex(TrustedRuntimeError, "altered"):
            runner.status()


if __name__ == "__main__":
    unittest.main()
