from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from collections.abc import Mapping, Sequence
from contextlib import ExitStack, closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from alpaca_bot.autonomy import (
    BOOTSTRAP_ACKNOWLEDGEMENT,
    INITIAL_CANARY_PROFILE_ID,
    PAPER_HOST,
    STRATEGY_ID,
    AutonomyController,
    AutonomyState,
)
from alpaca_bot.automated_research import (
    AutomatedResearchError,
    PreparedResearchWorkflow,
    ResearchInputsUnavailable,
    ResearchWorkflowOutcome,
)
from alpaca_bot.autonomous_canary import CanaryStatus
from alpaca_bot.autonomy_runtime import (
    AutonomyOwnedResearchWorkflowInvoker,
    FixedCliWorkflowInvoker,
    PAPER_VALIDATION_PROFILE,
    PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R5_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R5_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R7_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R7_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R9_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R9_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R10_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R10_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R11_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R11_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R12_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R12_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R13_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R13_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R14_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R14_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R15_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R15_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R16_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R16_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R19_COMPANION_BINDINGS,
    PINNED_R19_REPLACEMENT_BINDING,
    PINNED_R19_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PINNED_R20_EXTERNAL_REPLACEMENT_EFFECTIVE_BINDINGS,
    PINNED_R20_REPLACEMENT_PRIORS,
    DYNAMIC_CAPTURE_R7_PINS_MODULE,
    DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST,
    ADAPTIVE_MACHINE_GATE_POLICY_MANIFEST,
    PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST,
    PRODUCTION_RUNTIME_V9_MANIFEST,
    PINNED_R3_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    PINNED_R3_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST,
    PRESERVED_PAPER_VALIDATION_RUN_ID,
    R3_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R4_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R5_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R6_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R7_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R8_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R9_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R10_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R11_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R12_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R13_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R14_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R15_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R16_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R17_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R18_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R19_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R20_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R21_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R22_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R23_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R24_SOURCE_BINDING_AMENDMENT_MANIFEST,
    CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST,
    ROOT_SOURCE_BINDING_AMENDMENT_MANIFEST,
    SOURCE_BINDING_AMENDMENT_MANIFEST,
    ProductionCanaryStack,
    PhaseWorkStore,
    ProductionPhaseRunner,
    TrustedPhaseResult,
    TrustedRuntimeError,
    WorkflowInvocation,
    WorkflowSubprocessDiagnostic,
    _OwnedSessionEngine,
    compose_production_canary_stack,
    _derive_canary_stage_evidence,
    _derive_live_endpoint_reachability_from_local_config,
    load_frozen_strategy_manifest_binding,
    load_latest_current_bound_file,
    load_production_runtime_v9_binding,
)
from alpaca_bot.broker import EndpointGuardedBroker
from alpaca_bot.autonomous_session import (
    FROZEN_UNIVERSE,
    MODEL_ID,
    ImmutableSessionEvidence,
    ScheduledSessionResult,
    SessionStateStore,
    SessionStatus,
)
from alpaca_bot.data import Feed
from alpaca_bot.domain import OrderPurpose, OrderSide, OrderState
from alpaca_bot.market_calendar import MarketSession
from alpaca_bot.percent_equity_risk import (
    can_promote_canary_to_standard,
    paper_canary_policy,
    paper_standard_policy,
)
from alpaca_bot.storage import CoreStore, SQLiteLease, StorageError


UTC = timezone.utc
NOW = datetime(2026, 7, 21, 14, 1, tzinfo=UTC)


class FakeInvoker:
    def __init__(self, *results: WorkflowInvocation) -> None:
        self.results = list(results)
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def invoke(self, workflow: str, arguments: Sequence[str]) -> WorkflowInvocation:
        self.calls.append((workflow, tuple(arguments)))
        if not self.results:
            raise AssertionError("unexpected workflow invocation")
        return self.results.pop(0)


class FakeAutomatedResearch:
    def __init__(
        self,
        *,
        fixture_count: int = 1,
        unavailable_reason: str | None = None,
        unavailable_evidence_sha256: str | None = None,
        unavailable_missing_symbols: tuple[str, ...] = (),
    ) -> None:
        self.fixture_count = fixture_count
        self.unavailable_reason = unavailable_reason
        self.unavailable_evidence_sha256 = unavailable_evidence_sha256
        self.unavailable_missing_symbols = unavailable_missing_symbols
        self.prepared: list[tuple[str, datetime]] = []
        self.verified: list[tuple[str, int]] = []

    def prepare(
        self, workflow: str, *, scheduled_for_utc: datetime
    ) -> PreparedResearchWorkflow:
        self.prepared.append((workflow, scheduled_for_utc))
        if self.unavailable_reason is not None:
            raise ResearchInputsUnavailable(
                self.unavailable_reason,
                evidence_sha256=self.unavailable_evidence_sha256,
                missing_symbols=self.unavailable_missing_symbols,
            )
        paths = tuple(
            Path(f"C:/verified/{index}.replay.json")
            for index in range(self.fixture_count)
        )
        hashes = tuple(f"{index + 1:064x}" for index in range(self.fixture_count))
        arguments: list[str] = ["--as-of", scheduled_for_utc.isoformat()]
        for path in paths:
            arguments.extend(("--fixture", str(path)))
        if workflow == "nightly":
            arguments.extend(("--dataset-id", "dataset_" + "a" * 32))
        return PreparedResearchWorkflow(
            workflow=workflow,
            arguments=tuple(arguments),
            input_sha256="b" * 64,
            fixture_paths=paths,
            fixture_sha256s=hashes,
            dataset_id="dataset_" + "a" * 32,
            dataset_sha256="c" * 64 if workflow == "weekly" else None,
            cycle_id="cycle_" + "d" * 32 if workflow == "weekly" else None,
            trial_id="trial_" + "e" * 32 if workflow == "weekly" else None,
            capture_evidence_sha256="f" * 64 if workflow == "nightly" else None,
        )

    def verify_outcome(
        self,
        plan: PreparedResearchWorkflow,
        *,
        return_code: int,
        payload: object,
        scheduled_for_utc: datetime,
    ) -> ResearchWorkflowOutcome:
        del payload, scheduled_for_utc
        self.verified.append((plan.workflow, return_code))
        return ResearchWorkflowOutcome(
            did_work=True,
            reason_code=f"{plan.workflow.upper()}_VERIFIED",
            evidence_sha256="9" * 64,
            dataset_sha256=plan.dataset_sha256 or "8" * 64,
        )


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
    binding = load_frozen_strategy_manifest_binding(
        repository_root=Path(__file__).resolve().parents[1]
    )
    policy = paper_canary_policy()
    names = {
        "account_enrolled",
        "exact_paper_host",
        "account_match",
        "account_active",
        "dedicated_account",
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
        "strategy_v1_manifest",
        "paper_canary_risk_policy",
        "risk_budget_snapshot",
        "paper_risk_capital_ceiling",
        "live_endpoint_unreachable",
    }
    return {
        "status": "PASSED",
        "profile": "canary",
        "paper_host": PAPER_HOST,
        "strategy_id": "ORB_30M_EXPIRY_5M_V1",
        "strategy_specification": "FROZEN_V1",
        "strategy_specification_sha256": binding.specification_sha256,
        "strategy_manifest_byte_sha256": binding.manifest_byte_sha256,
        "active_risk_stage": "PAPER_CANARY",
        "risk_policy_sha256": policy.policy_sha256,
        "risk_budget_snapshot_sha256": "b" * 64,
        "risk_capital_ceiling_status": "FULL_ACCOUNT_EQUITY",
        "live_endpoint_reachable": False,
        "fresh_broker_reconciliation": True,
        "broker_clients_created": 1,
        "orders_submitted": 0,
        "secret_values_included": False,
        "gates": [{"gate": name, "passed": True} for name in sorted(names)],
    }


def flat_control_plane_recovery_observation() -> dict[str, object]:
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
        "paper_host": PAPER_HOST,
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


def preserved_validation() -> dict[str, object]:
    return {
        "status": "PRESERVED_PAPER_EXECUTION_PATH_VERIFIED",
        "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
        "paper_host": PAPER_HOST,
        "artifact_bundle_sha256": "c" * 64,
        "local_truth_sha256": "d" * 64,
        "verification_scope": "LEGACY_PRIVATE_VALIDATION_LEDGER",
        "intent_states": {
            "nonmarketable_probe": "canceled",
            "fillable_entry": "filled",
            "owned_exit": "filled",
        },
        "flat": True,
        "owned_open_orders": 0,
        "owned_position_quantity": "0",
        "unresolved_intents": 0,
        "unowned_objects_modified": 0,
        "fresh_broker_reconciliation_required": True,
        "broker_clients_created": 0,
        "broker_mutations": 0,
        "orders_submitted": 0,
        "secret_values_included": False,
    }


class FixedCliWorkflowInvokerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        root = Path(self.temporary.name)
        self.repository = Path(__file__).resolve().parents[1]
        self.state = root / "runtime"
        self.state.mkdir()
        self.invoker = FixedCliWorkflowInvoker(
            repository_root=self.repository,
            state_root=self.state,
        )

    def test_pretty_printed_single_json_document_is_accepted(self) -> None:
        payload = {"status": "BLOCKED_SAFELY", "orders_submitted": 0}
        completed = SimpleNamespace(
            returncode=3,
            stdout=(json.dumps(payload, indent=2) + "\n").encode("utf-8"),
        )
        with patch(
            "alpaca_bot.autonomy_runtime.subprocess.run",
            return_value=completed,
        ):
            result = self.invoker.invoke("paper-preflight", ())
        self.assertEqual(3, result.return_code)
        self.assertEqual(payload, result.payload)

    def test_extra_text_or_multiple_documents_are_rejected(self) -> None:
        for stdout in (
            b'diagnostic\n{"status":"PASSED"}\n',
            b'{"status":"PASSED"}\n{"extra":true}\n',
        ):
            with self.subTest(stdout=stdout):
                completed = SimpleNamespace(returncode=0, stdout=stdout)
                with (
                    patch(
                        "alpaca_bot.autonomy_runtime.subprocess.run",
                        return_value=completed,
                    ),
                    self.assertRaisesRegex(
                        TrustedRuntimeError,
                        "one sanitized JSON object",
                    ),
                ):
                    self.invoker.invoke("paper-preflight", ())

    def test_capture_history_is_fixed_get_only_and_has_a_bounded_timeout(self) -> None:
        completed = SimpleNamespace(returncode=0, stdout=b'{"status":"CAPTURED"}\n')
        arguments = (
            "--date",
            "2026-07-20",
            "--symbol",
            "SPY",
            "--feed",
            "iex",
            "--scenario",
            "base",
            "--seed",
            "17",
            "--deadline-seconds",
            "900",
        )
        with patch(
            "alpaca_bot.autonomy_runtime.subprocess.run",
            return_value=completed,
        ) as run:
            self.invoker.invoke("capture-history", arguments)
        command = run.call_args.args[0]
        self.assertEqual("alpaca_bot.scalable_historical_capture", command[2])
        self.assertEqual("--date", command[5])
        self.assertEqual(960, run.call_args.kwargs["timeout"])
        self.assertNotIn("--env-file", command)

    def test_capture_process_timeout_returns_sanitized_symbol_reason(self) -> None:
        arguments = (
            "--date",
            "2026-07-20",
            "--symbol",
            "DIA",
            "--feed",
            "iex",
            "--scenario",
            "base",
            "--seed",
            "17",
            "--deadline-seconds",
            "900",
        )
        with patch(
            "alpaca_bot.autonomy_runtime.subprocess.run",
            side_effect=subprocess.TimeoutExpired("capture", 960),
        ):
            result = self.invoker.invoke("capture-history", arguments)

        self.assertEqual(1, result.return_code)
        self.assertEqual("DIA", result.payload["symbol"])
        self.assertEqual(
            "CAPTURE_DEADLINE_EXHAUSTED",
            result.payload["reason_code"],
        )
        self.assertNotIn("message", result.payload)

    def test_capture_history_catchup_deadline_is_exact_and_bounded(self) -> None:
        completed = SimpleNamespace(returncode=0, stdout=b'{"status":"CAPTURED"}\n')
        arguments = (
            "--date",
            "2026-07-20",
            "--symbol",
            "QQQ",
            "--feed",
            "iex",
            "--scenario",
            "base",
            "--seed",
            "17",
            "--deadline-seconds",
            "300",
        )
        with patch(
            "alpaca_bot.autonomy_runtime.subprocess.run",
            return_value=completed,
        ) as run:
            self.invoker.invoke("capture-history", arguments)
        self.assertEqual(360, run.call_args.kwargs["timeout"])

    def test_capture_history_rejects_unregistered_deadline(self) -> None:
        arguments = (
            "--date",
            "2026-07-20",
            "--symbol",
            "QQQ",
            "--feed",
            "iex",
            "--scenario",
            "base",
            "--seed",
            "17",
            "--deadline-seconds",
            "301",
        )
        with self.assertRaisesRegex(TrustedRuntimeError, "fixed GET-only"):
            self.invoker.invoke("capture-history", arguments)

    def test_autonomy_research_uses_unscheduled_worker_under_outer_lease(self) -> None:
        arguments = ("--as-of", NOW.isoformat())
        autonomy_invoker = AutonomyOwnedResearchWorkflowInvoker(
            repository_root=self.repository,
            state_root=self.state,
        )
        for workflow in ("nightly", "weekly"):
            with self.subTest(workflow=workflow):
                completed = SimpleNamespace(
                    returncode=0,
                    stdout=b'{"status":"completed","result":{}}\n',
                )
                with patch(
                    "alpaca_bot.autonomy_runtime.subprocess.run",
                    return_value=completed,
                ) as run:
                    result = autonomy_invoker.invoke(workflow, arguments)

                command = run.call_args.args[0]
                self.assertEqual("alpaca_bot.research_worker", command[2])
                self.assertEqual(workflow, command[5])
                self.assertNotIn("alpaca_bot.cli", command)
                self.assertEqual(0, result.return_code)

                with patch(
                    "alpaca_bot.autonomy_runtime.subprocess.run",
                    return_value=completed,
                ) as direct_run:
                    self.invoker.invoke(workflow, arguments)
                direct_command = direct_run.call_args.args[0]
                self.assertEqual("alpaca_bot.cli", direct_command[2])
                self.assertNotIn("alpaca_bot.research_worker", direct_command)

    def test_owned_research_failure_retains_only_sanitized_bounded_diagnostics(
        self,
    ) -> None:
        payload = {
            "schema_version": 1,
            "status": "FAILED_SAFE",
            "error_type": "MetaDatasetCausalityError",
            "message": "offline research worker failed closed",
            "model_or_policy_mutated": False,
            "active_model_or_policy_mutated": False,
            "provider_calls": 0,
            "provider_writes": 0,
            "broker_clients_created": 0,
            "orders_submitted": 0,
            "provider_payload": "HOSTILE_PROVIDER_TEXT",
            "credential": "SUPER_SECRET_VALUE",
        }
        completed = SimpleNamespace(
            returncode=37,
            stdout=(json.dumps(payload) + "\n").encode("utf-8"),
            stderr=b"SUPER_SECRET_VALUE raw provider response\n",
        )
        invoker = AutonomyOwnedResearchWorkflowInvoker(
            repository_root=self.repository,
            state_root=self.state,
        )
        with (
            patch("alpaca_bot.autonomy_runtime.load_production_runtime_v9_binding"),
            patch(
                "alpaca_bot.autonomy_runtime.subprocess.run",
                return_value=completed,
            ),
        ):
            result = invoker.invoke("nightly", ("--as-of", NOW.isoformat()))

        self.assertEqual(37, result.return_code)
        self.assertIsNotNone(result.subprocess_diagnostic)
        diagnostic = result.subprocess_diagnostic
        assert diagnostic is not None
        evidence = diagnostic.to_mapping()
        self.assertEqual(37, evidence["process_exit_code"])
        self.assertIn("MetaDatasetCausalityError", evidence["stdout_excerpt"])
        self.assertEqual(
            "[SANITIZED_NON_MACHINE_OUTPUT_REDACTED]",
            evidence["stderr_excerpt"],
        )
        serialized = json.dumps(evidence, sort_keys=True)
        self.assertNotIn("SUPER_SECRET_VALUE", serialized)
        self.assertNotIn("HOSTILE_PROVIDER_TEXT", serialized)
        self.assertNotIn("--as-of", serialized)
        self.assertFalse(evidence["secret_values_included"])
        self.assertFalse(evidence["provider_response_payloads_included"])
        self.assertFalse(evidence["credential_bearing_arguments_included"])

    def test_owned_research_invalid_output_becomes_diagnosable_failure(self) -> None:
        invoker = AutonomyOwnedResearchWorkflowInvoker(
            repository_root=self.repository,
            state_root=self.state,
        )
        completed = SimpleNamespace(
            returncode=0,
            stdout=b"not json SUPER_SECRET_VALUE",
            stderr=b"provider payload",
        )
        with (
            patch("alpaca_bot.autonomy_runtime.load_production_runtime_v9_binding"),
            patch(
                "alpaca_bot.autonomy_runtime.subprocess.run",
                return_value=completed,
            ),
        ):
            result = invoker.invoke("nightly", ("--as-of", NOW.isoformat()))

        self.assertEqual(1, result.return_code)
        self.assertEqual("WorkflowOutputFormatError", result.payload["error_type"])
        diagnostic = result.subprocess_diagnostic
        assert diagnostic is not None
        self.assertEqual(0, diagnostic.process_exit_code)
        self.assertEqual(
            "[MACHINE_OUTPUT_INVALID_OR_OUT_OF_BOUNDS]",
            diagnostic.stdout_excerpt,
        )
        self.assertNotIn("SUPER_SECRET_VALUE", json.dumps(diagnostic.to_mapping()))

    def test_owned_research_diagnostic_redacts_values_inside_safe_keys(self) -> None:
        payload = {
            "schema_version": 1,
            "status": "FAILED_SAFE",
            "error_type": "SUPER_SECRET_VALUE",
            "reason_code": "HOSTILE_PROVIDER_PAYLOAD",
            "message": "C:\\private\\account-PA123456 raw exception message",
            "model_or_policy_mutated": False,
            "active_model_or_policy_mutated": True,
            "provider_calls": 987654321,
            "provider_writes": 0,
            "broker_clients_created": 0,
            "orders_submitted": 0,
        }
        completed = SimpleNamespace(
            returncode=73,
            stdout=(json.dumps(payload) + "\n").encode("utf-8"),
            stderr=b"SUPER_SECRET_VALUE HOSTILE_PROVIDER_PAYLOAD PA123456",
        )
        invoker = AutonomyOwnedResearchWorkflowInvoker(
            repository_root=self.repository,
            state_root=self.state,
        )
        with (
            patch("alpaca_bot.autonomy_runtime.load_production_runtime_v9_binding"),
            patch(
                "alpaca_bot.autonomy_runtime.subprocess.run",
                return_value=completed,
            ),
        ):
            result = invoker.invoke("nightly", ("--as-of", NOW.isoformat()))

        diagnostic = result.subprocess_diagnostic
        assert diagnostic is not None
        evidence = diagnostic.to_mapping()
        excerpt = json.loads(str(evidence["stdout_excerpt"]))
        self.assertEqual(73, evidence["process_exit_code"])
        self.assertEqual("FAILED_SAFE", excerpt["status"])
        self.assertEqual(
            "UNCLASSIFIED_WORKER_FAILURE",
            excerpt["error_type"],
        )
        self.assertEqual(
            "UNCLASSIFIED_WORKER_REASON",
            excerpt["reason_code"],
        )
        self.assertEqual(
            "offline research worker failed closed",
            excerpt["message"],
        )
        self.assertNotIn("provider_calls", excerpt)
        self.assertNotIn("active_model_or_policy_mutated", excerpt)
        self.assertFalse(excerpt["model_or_policy_mutated"])
        serialized = json.dumps(evidence, sort_keys=True)
        for forbidden in (
            "SUPER_SECRET_VALUE",
            "HOSTILE_PROVIDER_PAYLOAD",
            "PA123456",
            "C:\\private",
            "raw exception message",
        ):
            self.assertNotIn(forbidden, serialized)

    def test_workflow_command_length_is_bounded_before_process_creation(self) -> None:
        with patch("alpaca_bot.autonomy_runtime.subprocess.run") as run:
            with self.assertRaisesRegex(TrustedRuntimeError, "Windows command bound"):
                self.invoker.invoke("weekly", tuple("x" * 300 for _ in range(100)))
        run.assert_not_called()


class ProductionCanaryStackFlatCleanupTests(unittest.TestCase):
    def _stack(
        self,
        *,
        store_freeze_state: tuple[str | None, datetime] | None = None,
        cleanup_freeze_state: tuple[str | None, datetime] | None = None,
        intent_states: tuple[OrderState, ...] = (
            OrderState.FILLED,
            OrderState.FILLED,
        ),
        owned_positions: dict[str, Decimal] | None = None,
        controller_state: AutonomyState = (
            AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED
        ),
        controller_reason: str = "AUTONOMOUS_CANARY_OWNER_SCOPED_RECOVERY",
        intents: tuple[object, ...] | None = None,
    ) -> tuple[ProductionCanaryStack, SimpleNamespace]:
        run_id = "autocanary_verified_flat_restart"
        frozen_at = NOW - timedelta(minutes=1)
        captured_freeze = cleanup_freeze_state or (
            "autonomous_restart_owner_cleanup",
            frozen_at,
        )
        current_freeze = (
            captured_freeze if store_freeze_state is None else store_freeze_state
        )
        store = MagicMock()
        store.get_account_binding.return_value = SimpleNamespace(
            account_id="dedicated-paper-account",
            dedicated=True,
        )
        store.integrity_check.return_value = True
        store.freeze_state = current_freeze
        store.list_intents.return_value = (
            tuple(SimpleNamespace(state=state) for state in intent_states)
            if intents is None
            else intents
        )
        store.owned_positions.return_value = owned_positions or {}
        store.unfreeze_if_state.return_value = True
        report = SimpleNamespace(
            ok=True,
            account_matches=True,
            open_order_count=0,
            position_count=0,
        )
        reconciler = MagicMock()
        reconciler.startup_reconcile.return_value = report
        controller = MagicMock()
        controller.status.return_value = SimpleNamespace(
            state=controller_state,
            last_reason_code=controller_reason,
        )
        lease = MagicMock()
        broker = MagicMock()
        stack = ProductionCanaryStack(
            controller=controller,
            store=store,
            lease=lease,
            safety_guard=MagicMock(),
            arm_token=SimpleNamespace(run_id=run_id),
            broker=broker,
            executor=MagicMock(),
            reconciler=reconciler,
            canary=MagicMock(),
            cleanup_only=True,
            verified_flat_cleanup=True,
            cleanup_freeze_state=captured_freeze,
        )
        return stack, SimpleNamespace(
            run_id=run_id,
            account_id="dedicated-paper-account",
            freeze_state=captured_freeze,
            store=store,
            reconciler=reconciler,
            controller=controller,
            lease=lease,
            broker=broker,
        )

    def test_verified_flat_restart_reconciles_fresh_then_safe_disables(self) -> None:
        stack, proof = self._stack()

        result = stack.finalize_verified_flat_cleanup()

        self.assertIsNotNone(result)
        assert result is not None
        self.assertIs(CanaryStatus.SAFE_DISABLED, result.status)
        self.assertEqual(("VERIFIED_FLAT_SAFE_DISABLED",), result.reason_codes)
        proof.reconciler.startup_reconcile.assert_called_once_with(
            run_id=proof.run_id,
            expected_account_id=proof.account_id,
            dedicated_account=True,
        )
        proof.lease.release.assert_called_once_with()
        proof.controller.transition.assert_called_once_with(
            AutonomyState.SAFE_DISABLED_STATE,
            facts={
                "owned_orders_terminal_or_absent": True,
                "owned_positions_flat_or_quarantined": True,
                "zero_unowned_mutations": True,
                "executor_lease_released": True,
            },
            reason_code="AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
        )
        proof.store.unfreeze_if_state.assert_called_once_with(
            "autonomous_restart_owner_cleanup",
            proof.freeze_state[1],
            "verified_flat_restart_cleanup_complete",
        )
        proof.broker.submit_order.assert_not_called()
        proof.broker.cancel_order.assert_not_called()
        proof.broker.replace_order.assert_not_called()

    def test_safe_disabled_crash_retry_skips_transition_and_cas_clears(self) -> None:
        stack, proof = self._stack(
            controller_state=AutonomyState.SAFE_DISABLED_STATE,
            controller_reason="AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
        )

        result = stack.finalize_verified_flat_cleanup()

        self.assertIsNotNone(result)
        assert result is not None
        self.assertIs(CanaryStatus.SAFE_DISABLED, result.status)
        proof.reconciler.startup_reconcile.assert_called_once_with(
            run_id=proof.run_id,
            expected_account_id=proof.account_id,
            dedicated_account=True,
        )
        proof.lease.release.assert_called_once_with()
        proof.controller.transition.assert_not_called()
        proof.store.unfreeze_if_state.assert_called_once_with(
            "autonomous_restart_owner_cleanup",
            proof.freeze_state[1],
            "verified_flat_restart_cleanup_complete",
        )
        proof.broker.submit_order.assert_not_called()
        proof.broker.cancel_order.assert_not_called()
        proof.broker.replace_order.assert_not_called()

    def test_dispatch_frozen_flat_lifecycle_cas_clears_get_only(self) -> None:
        run_id = "autocanary_verified_flat_restart"
        quantity = Decimal("0.811493")
        captured = ("dispatch_risk_rejected", NOW - timedelta(minutes=1))

        def stored(
            purpose: OrderPurpose,
            state: OrderState,
            *,
            attempts: int,
            has_broker_id: bool,
            error: str | None = None,
            side: OrderSide | None = None,
        ) -> object:
            return SimpleNamespace(
                state=state,
                submission_attempts=attempts,
                broker_order_id="broker-id" if has_broker_id else None,
                last_error_code=error,
                intent=SimpleNamespace(
                    run_id=run_id,
                    symbol="SPY",
                    quantity=quantity,
                    purpose=purpose,
                    side=side
                    or (
                        OrderSide.BUY
                        if purpose is OrderPurpose.ENTRY
                        else OrderSide.SELL
                    ),
                ),
            )

        intents = (
            stored(
                OrderPurpose.ENTRY,
                OrderState.FILLED,
                attempts=1,
                has_broker_id=True,
            ),
            stored(
                OrderPurpose.EXIT,
                OrderState.REJECTED,
                attempts=0,
                has_broker_id=False,
                error="approval_expired_before_submission",
            ),
            stored(
                OrderPurpose.EXIT,
                OrderState.FILLED,
                attempts=1,
                has_broker_id=True,
            ),
        )
        stack, proof = self._stack(
            store_freeze_state=captured,
            cleanup_freeze_state=captured,
            intents=intents,
        )

        result = stack.finalize_verified_flat_cleanup()

        self.assertIsNotNone(result)
        assert result is not None
        self.assertIs(CanaryStatus.SAFE_DISABLED, result.status)
        self.assertEqual(("VERIFIED_FLAT_SAFE_DISABLED",), result.reason_codes)
        proof.store.unfreeze_if_state.assert_called_once_with(
            "dispatch_risk_rejected",
            captured[1],
            "verified_flat_dispatch_recovery_complete",
        )
        proof.broker.submit_order.assert_not_called()
        proof.broker.cancel_order.assert_not_called()
        proof.broker.replace_order.assert_not_called()

    def test_dispatch_flat_cleanup_rejects_inexact_retirement_lineage(self) -> None:
        run_id = "autocanary_verified_flat_restart"
        quantity = Decimal("0.811493")
        captured = ("dispatch_risk_rejected", NOW - timedelta(minutes=1))

        def stored(
            purpose: OrderPurpose,
            state: OrderState,
            *,
            quantity_value: Decimal = quantity,
            attempts: int = 1,
            broker_id: str | None = "broker-id",
            error: str | None = None,
            side: OrderSide | None = None,
        ) -> object:
            return SimpleNamespace(
                state=state,
                submission_attempts=attempts,
                broker_order_id=broker_id,
                last_error_code=error,
                intent=SimpleNamespace(
                    run_id=run_id,
                    symbol="SPY",
                    quantity=quantity_value,
                    purpose=purpose,
                    side=side
                    or (
                        OrderSide.BUY
                        if purpose is OrderPurpose.ENTRY
                        else OrderSide.SELL
                    ),
                ),
            )

        entry = stored(OrderPurpose.ENTRY, OrderState.FILLED)
        filled_exit = stored(OrderPurpose.EXIT, OrderState.FILLED)
        valid_retired = stored(
            OrderPurpose.EXIT,
            OrderState.REJECTED,
            attempts=0,
            broker_id=None,
            error="approval_expired_before_submission",
        )
        cases = {
            "retirement_missing": (entry, filled_exit),
            "extra_retirement": (
                entry,
                valid_retired,
                stored(
                    OrderPurpose.EXIT,
                    OrderState.REJECTED,
                    attempts=0,
                    broker_id=None,
                    error="approval_expired_before_submission",
                ),
                filled_exit,
            ),
            "entry_was_not_submitted": (
                stored(
                    OrderPurpose.ENTRY,
                    OrderState.FILLED,
                    attempts=0,
                    broker_id="entry-broker-id",
                ),
                valid_retired,
                filled_exit,
            ),
            "entry_has_no_broker_identity": (
                stored(
                    OrderPurpose.ENTRY,
                    OrderState.FILLED,
                    broker_id=None,
                ),
                valid_retired,
                filled_exit,
            ),
            "entry_has_wrong_side": (
                stored(
                    OrderPurpose.ENTRY,
                    OrderState.FILLED,
                    side=OrderSide.SELL,
                ),
                valid_retired,
                filled_exit,
            ),
            "filled_exit_was_not_submitted": (
                entry,
                valid_retired,
                stored(
                    OrderPurpose.EXIT,
                    OrderState.FILLED,
                    attempts=0,
                ),
            ),
            "filled_exit_has_no_broker_identity": (
                entry,
                valid_retired,
                stored(
                    OrderPurpose.EXIT,
                    OrderState.FILLED,
                    broker_id=None,
                ),
            ),
            "filled_exit_has_wrong_side": (
                entry,
                valid_retired,
                stored(
                    OrderPurpose.EXIT,
                    OrderState.FILLED,
                    side=OrderSide.BUY,
                ),
            ),
            "retirement_was_submitted": (
                entry,
                stored(
                    OrderPurpose.EXIT,
                    OrderState.REJECTED,
                    attempts=1,
                    broker_id=None,
                    error="approval_expired_before_submission",
                ),
                filled_exit,
            ),
            "retirement_has_broker_identity": (
                entry,
                stored(
                    OrderPurpose.EXIT,
                    OrderState.REJECTED,
                    attempts=0,
                    broker_id="unexpected-broker-id",
                    error="approval_expired_before_submission",
                ),
                filled_exit,
            ),
            "quantity_mismatch": (
                entry,
                valid_retired,
                stored(
                    OrderPurpose.EXIT,
                    OrderState.FILLED,
                    quantity_value=Decimal("0.700000"),
                ),
            ),
        }
        for name, intents in cases.items():
            with self.subTest(case=name):
                stack, proof = self._stack(
                    store_freeze_state=captured,
                    cleanup_freeze_state=captured,
                    intents=intents,
                )

                result = stack.finalize_verified_flat_cleanup()

                self.assertIsNotNone(result)
                assert result is not None
                self.assertIs(CanaryStatus.BLOCKED_SAFE, result.status)
                self.assertEqual(
                    ("VERIFIED_FLAT_CLEANUP_PROOF_CHANGED",),
                    result.reason_codes,
                )
                proof.store.unfreeze_if_state.assert_not_called()
                proof.broker.submit_order.assert_not_called()
                proof.broker.cancel_order.assert_not_called()
                proof.broker.replace_order.assert_not_called()

    def test_dispatch_flat_cleanup_rejects_broker_or_integrity_conflict(
        self,
    ) -> None:
        run_id = "autocanary_verified_flat_restart"
        quantity = Decimal("0.811493")
        captured = ("dispatch_risk_rejected", NOW - timedelta(minutes=1))

        def stored(
            purpose: OrderPurpose,
            state: OrderState,
            *,
            attempts: int,
            broker_id: str | None,
            error: str | None = None,
        ) -> object:
            return SimpleNamespace(
                state=state,
                submission_attempts=attempts,
                broker_order_id=broker_id,
                last_error_code=error,
                intent=SimpleNamespace(
                    run_id=run_id,
                    symbol="SPY",
                    quantity=quantity,
                    purpose=purpose,
                    side=(
                        OrderSide.BUY
                        if purpose is OrderPurpose.ENTRY
                        else OrderSide.SELL
                    ),
                ),
            )

        intents = (
            stored(
                OrderPurpose.ENTRY,
                OrderState.FILLED,
                attempts=1,
                broker_id="entry-broker-id",
            ),
            stored(
                OrderPurpose.EXIT,
                OrderState.REJECTED,
                attempts=0,
                broker_id=None,
                error="approval_expired_before_submission",
            ),
            stored(
                OrderPurpose.EXIT,
                OrderState.FILLED,
                attempts=1,
                broker_id="exit-broker-id",
            ),
        )
        cases = {
            "broker_open_order": {
                "open_order_count": 1,
            },
            "broker_position": {
                "position_count": 1,
            },
            "store_integrity_failure": {
                "integrity_ok": False,
            },
        }
        for name, changes in cases.items():
            with self.subTest(case=name):
                stack, proof = self._stack(
                    store_freeze_state=captured,
                    cleanup_freeze_state=captured,
                    intents=intents,
                )
                proof.reconciler.startup_reconcile.return_value = SimpleNamespace(
                    ok=True,
                    account_matches=True,
                    open_order_count=changes.get("open_order_count", 0),
                    position_count=changes.get("position_count", 0),
                )
                proof.store.integrity_check.return_value = changes.get(
                    "integrity_ok",
                    True,
                )

                result = stack.finalize_verified_flat_cleanup()

                self.assertIsNotNone(result)
                assert result is not None
                self.assertIs(CanaryStatus.BLOCKED_SAFE, result.status)
                self.assertEqual(
                    ("VERIFIED_FLAT_CLEANUP_PROOF_CHANGED",),
                    result.reason_codes,
                )
                proof.lease.release.assert_not_called()
                proof.store.unfreeze_if_state.assert_not_called()
                proof.broker.submit_order.assert_not_called()
                proof.broker.cancel_order.assert_not_called()
                proof.broker.replace_order.assert_not_called()

    def test_safe_disabled_crash_retry_requires_exact_transition_reason(self) -> None:
        stack, proof = self._stack(
            controller_state=AutonomyState.SAFE_DISABLED_STATE,
            controller_reason="UNRELATED_SAFE_DISABLED_REASON",
        )

        result = stack.finalize_verified_flat_cleanup()

        self.assertIsNotNone(result)
        assert result is not None
        self.assertIs(CanaryStatus.BLOCKED_SAFE, result.status)
        self.assertEqual(
            ("OWNER_SCOPED_RECOVERY_STATE_REQUIRED",),
            result.reason_codes,
        )
        proof.lease.release.assert_not_called()
        proof.controller.transition.assert_not_called()
        proof.store.unfreeze_if_state.assert_not_called()
        proof.broker.submit_order.assert_not_called()
        proof.broker.cancel_order.assert_not_called()
        proof.broker.replace_order.assert_not_called()

    def test_changed_or_nonflat_restart_proof_cannot_finalize_or_clear(self) -> None:
        captured = (
            "autonomous_restart_owner_cleanup",
            NOW - timedelta(minutes=1),
        )
        cases = {
            "wrong_freeze": {
                "store_freeze_state": ("manual_operator_freeze", captured[1]),
            },
            "newer_freeze": {
                "store_freeze_state": (
                    "autonomous_restart_owner_cleanup",
                    captured[1] + timedelta(seconds=1),
                ),
            },
            "nonterminal_intent": {
                "intent_states": (OrderState.FILLED, OrderState.ACCEPTED),
            },
            "owned_position": {
                "owned_positions": {"SPY": Decimal("0.810798")},
            },
        }
        for name, changes in cases.items():
            with self.subTest(case=name):
                stack, proof = self._stack(
                    cleanup_freeze_state=captured,
                    **changes,
                )

                result = stack.finalize_verified_flat_cleanup()

                self.assertIsNotNone(result)
                assert result is not None
                self.assertIs(CanaryStatus.BLOCKED_SAFE, result.status)
                self.assertEqual(
                    ("VERIFIED_FLAT_CLEANUP_PROOF_CHANGED",),
                    result.reason_codes,
                )
                proof.reconciler.startup_reconcile.assert_called_once()
                proof.lease.release.assert_not_called()
                proof.controller.transition.assert_not_called()
                proof.store.unfreeze_if_state.assert_not_called()
                proof.broker.submit_order.assert_not_called()
                proof.broker.cancel_order.assert_not_called()
                proof.broker.replace_order.assert_not_called()

    def test_flat_cleanup_composes_get_only_guarded_broker(self) -> None:
        run_id = "autocanary_verified_flat_restart"
        frozen_at = NOW - timedelta(minutes=1)
        binding = SimpleNamespace(
            account_id="dedicated-paper-account",
            account_hash="a" * 64,
            dedicated=True,
        )
        store = MagicMock()
        store.get_account_binding.return_value = binding
        store.integrity_check.return_value = True
        store.freeze_state = ("autonomous_restart_owner_cleanup", frozen_at)
        store.is_frozen = True
        store.owned_positions.return_value = {}
        store.owned_quantity.return_value = Decimal("0")
        store.list_intents.return_value = (
            SimpleNamespace(
                state=OrderState.FILLED,
                intent=SimpleNamespace(run_id=run_id, symbol="SPY"),
            ),
            SimpleNamespace(
                state=OrderState.FILLED,
                intent=SimpleNamespace(run_id=run_id, symbol="SPY"),
            ),
        )

        class ReadOnlyPaperClient:
            trading_host = PAPER_HOST

            def __init__(self) -> None:
                self.submit_order = MagicMock()
                self.cancel_order = MagicMock()

            @staticmethod
            def get_account() -> object:
                return SimpleNamespace(
                    account_id=binding.account_id,
                    status="ACTIVE",
                )

        read_client = ReadOnlyPaperClient()
        startup_report = SimpleNamespace(
            ok=True,
            account_matches=True,
            open_order_count=0,
            position_count=0,
        )
        startup_reconciler = MagicMock()
        startup_reconciler.startup_reconcile.return_value = startup_report
        runtime_reconciler = MagicMock()
        retry_startup_reconciler = MagicMock()
        retry_startup_reconciler.startup_reconcile.return_value = startup_report
        reconciler_factory = MagicMock(
            side_effect=(
                startup_reconciler,
                runtime_reconciler,
                retry_startup_reconciler,
            )
        )
        guard = MagicMock()
        guard.risk = MagicMock()
        lease = MagicMock()
        lease.acquire.return_value = True
        executor = MagicMock()
        executor.state_machine = MagicMock()
        controller = MagicMock()
        controller.status.return_value = SimpleNamespace(
            bootstrap_complete=True,
            state=AutonomyState.SAFE_DISABLED_STATE,
            last_reason_code="AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )

        with (
            tempfile.TemporaryDirectory() as temporary,
            patch("alpaca_bot.storage.CoreStore", return_value=store),
            patch(
                "alpaca_bot.broker.AlpacaPaperPreflightClient",
                return_value=read_client,
            ),
            patch("alpaca_bot.reconciliation.Reconciler", reconciler_factory),
            patch("alpaca_bot.safety.PaperSafetyGuard", return_value=guard),
            patch("alpaca_bot.storage.SQLiteLease", return_value=lease),
            patch("alpaca_bot.execution.OrderExecutor", return_value=executor),
            patch(
                "alpaca_bot.autonomous_canary.compose_autonomous_canary",
                return_value=MagicMock(),
            ),
            patch("alpaca_bot.broker.create_armed_paper_broker") as create_armed,
        ):
            stack = compose_production_canary_stack(
                repository_root=Path(__file__).resolve().parents[1],
                state_root=Path(temporary),
                controller=controller,
                api_key="test-paper-key",
                secret_key="test-paper-secret",
                run_id=run_id,
                symbol="SPY",
                candidate_authority=MagicMock(),
                cleanup_only=True,
                clock=lambda: NOW,
            )
            controller.status.return_value = SimpleNamespace(
                bootstrap_complete=True,
                state=AutonomyState.SAFE_DISABLED_STATE,
                last_reason_code="UNRELATED_SAFE_DISABLED_REASON",
                live_money_authority="STRUCTURALLY_FORBIDDEN",
            )
            with self.assertRaisesRegex(
                TrustedRuntimeError,
                "safe-disabled restart cleanup finalization is not authorized",
            ):
                compose_production_canary_stack(
                    repository_root=Path(__file__).resolve().parents[1],
                    state_root=Path(temporary),
                    controller=controller,
                    api_key="test-paper-key",
                    secret_key="test-paper-secret",
                    run_id=run_id,
                    symbol="SPY",
                    candidate_authority=MagicMock(),
                    cleanup_only=True,
                    clock=lambda: NOW,
                )

        self.assertTrue(stack.cleanup_only)
        self.assertTrue(stack.verified_flat_cleanup)
        self.assertIsInstance(stack.broker, EndpointGuardedBroker)
        self.assertIs(read_client, stack.broker._delegate)
        create_armed.assert_not_called()
        read_client.submit_order.assert_not_called()
        read_client.cancel_order.assert_not_called()
        startup_reconciler.startup_reconcile.assert_called_once_with(
            run_id=run_id,
            expected_account_id=binding.account_id,
            dedicated_account=True,
        )
        retry_startup_reconciler.startup_reconcile.assert_called_once_with(
            run_id=run_id,
            expected_account_id=binding.account_id,
            dedicated_account=True,
        )

    def test_dispatch_frozen_flat_lifecycle_composes_and_finalizes_get_only(
        self,
    ) -> None:
        run_id = "autocanary_dispatch_flat"
        quantity = Decimal("0.811493")
        captured = ("dispatch_risk_rejected", NOW - timedelta(minutes=1))
        binding = SimpleNamespace(
            account_id="dedicated-paper-account",
            account_hash="a" * 64,
            dedicated=True,
        )

        def stored(
            purpose: OrderPurpose,
            state: OrderState,
            *,
            attempts: int,
            broker_id: str | None,
            error: str | None = None,
        ) -> object:
            return SimpleNamespace(
                state=state,
                submission_attempts=attempts,
                broker_order_id=broker_id,
                last_error_code=error,
                intent=SimpleNamespace(
                    run_id=run_id,
                    symbol="SPY",
                    quantity=quantity,
                    purpose=purpose,
                    side=(
                        OrderSide.BUY
                        if purpose is OrderPurpose.ENTRY
                        else OrderSide.SELL
                    ),
                ),
            )

        intents = (
            stored(
                OrderPurpose.ENTRY,
                OrderState.FILLED,
                attempts=1,
                broker_id="entry-broker-id",
            ),
            stored(
                OrderPurpose.EXIT,
                OrderState.REJECTED,
                attempts=0,
                broker_id=None,
                error="approval_expired_before_submission",
            ),
            stored(
                OrderPurpose.EXIT,
                OrderState.FILLED,
                attempts=1,
                broker_id="replacement-exit-broker-id",
            ),
        )
        store = MagicMock()
        store.get_account_binding.return_value = binding
        store.integrity_check.return_value = True
        store.freeze_state = captured
        store.is_frozen = True
        store.owned_positions.return_value = {}
        store.owned_quantity.return_value = Decimal("0")
        store.list_intents.return_value = intents
        store.unfreeze_if_state.return_value = True

        class ReadOnlyPaperClient:
            trading_host = PAPER_HOST

            def __init__(self) -> None:
                self.submit_order = MagicMock()
                self.cancel_order = MagicMock()
                self.replace_order = MagicMock()

            @staticmethod
            def get_account() -> object:
                return SimpleNamespace(
                    account_id=binding.account_id,
                    status="ACTIVE",
                )

        read_client = ReadOnlyPaperClient()
        flat_report = SimpleNamespace(
            ok=True,
            account_matches=True,
            open_order_count=0,
            position_count=0,
        )
        startup_reconciler = MagicMock()
        startup_reconciler.startup_reconcile.return_value = flat_report
        runtime_reconciler = MagicMock()
        runtime_reconciler.startup_reconcile.return_value = flat_report
        reconciler_factory = MagicMock(
            side_effect=(startup_reconciler, runtime_reconciler)
        )
        guard = MagicMock()
        guard.risk = MagicMock()
        lease = MagicMock()
        lease.acquire.return_value = True
        executor = MagicMock()
        executor.state_machine = MagicMock()
        controller = MagicMock()
        controller.status.return_value = SimpleNamespace(
            bootstrap_complete=True,
            state=AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            last_reason_code="AUTONOMOUS_CANARY_OWNER_SCOPED_RECOVERY",
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )

        with (
            tempfile.TemporaryDirectory() as temporary,
            patch("alpaca_bot.storage.CoreStore", return_value=store),
            patch(
                "alpaca_bot.broker.AlpacaPaperPreflightClient",
                return_value=read_client,
            ),
            patch("alpaca_bot.reconciliation.Reconciler", reconciler_factory),
            patch("alpaca_bot.safety.PaperSafetyGuard", return_value=guard),
            patch("alpaca_bot.storage.SQLiteLease", return_value=lease),
            patch("alpaca_bot.execution.OrderExecutor", return_value=executor),
            patch(
                "alpaca_bot.autonomous_canary.compose_autonomous_canary",
                return_value=MagicMock(),
            ),
            patch("alpaca_bot.broker.create_armed_paper_broker") as create_armed,
        ):
            stack = compose_production_canary_stack(
                repository_root=Path(__file__).resolve().parents[1],
                state_root=Path(temporary),
                controller=controller,
                api_key="test-paper-key",
                secret_key="test-paper-secret",
                run_id=run_id,
                symbol="SPY",
                candidate_authority=MagicMock(),
                cleanup_only=True,
                clock=lambda: NOW,
            )
            result = stack.finalize_verified_flat_cleanup()

        self.assertTrue(stack.verified_flat_cleanup is False)
        self.assertIsInstance(stack.broker, EndpointGuardedBroker)
        self.assertIsNotNone(result)
        assert result is not None
        self.assertIs(CanaryStatus.SAFE_DISABLED, result.status)
        create_armed.assert_not_called()
        read_client.submit_order.assert_not_called()
        read_client.cancel_order.assert_not_called()
        read_client.replace_order.assert_not_called()
        store.unfreeze_if_state.assert_called_once_with(
            "dispatch_risk_rejected",
            captured[1],
            "verified_flat_dispatch_recovery_complete",
        )

    def test_unfrozen_terminal_flat_lifecycle_finalizes_get_only(self) -> None:
        run_id = "autocanary_unfrozen_terminal_flat"
        captured = (None, NOW - timedelta(minutes=1))
        binding = SimpleNamespace(
            account_id="dedicated-paper-account",
            account_hash="a" * 64,
            dedicated=True,
        )
        intents = (
            SimpleNamespace(
                state=OrderState.FILLED,
                intent=SimpleNamespace(run_id=run_id, symbol="SPY"),
            ),
            SimpleNamespace(
                state=OrderState.REJECTED,
                intent=SimpleNamespace(run_id=run_id, symbol="SPY"),
            ),
            SimpleNamespace(
                state=OrderState.FILLED,
                intent=SimpleNamespace(run_id=run_id, symbol="SPY"),
            ),
        )
        store = MagicMock()
        store.get_account_binding.return_value = binding
        store.integrity_check.return_value = True
        store.freeze_state = captured
        store.is_frozen = False
        store.owned_positions.return_value = {}
        store.owned_quantity.return_value = Decimal("0")
        store.list_intents.return_value = intents

        class ReadOnlyPaperClient:
            trading_host = PAPER_HOST

            def __init__(self) -> None:
                self.submit_order = MagicMock()
                self.cancel_order = MagicMock()
                self.replace_order = MagicMock()

            @staticmethod
            def get_account() -> object:
                return SimpleNamespace(
                    account_id=binding.account_id,
                    status="ACTIVE",
                )

        read_client = ReadOnlyPaperClient()
        flat_report = SimpleNamespace(
            ok=True,
            account_matches=True,
            open_order_count=0,
            position_count=0,
        )
        startup_reconciler = MagicMock()
        startup_reconciler.startup_reconcile.return_value = flat_report
        runtime_reconciler = MagicMock()
        runtime_reconciler.startup_reconcile.return_value = flat_report
        reconciler_factory = MagicMock(
            side_effect=(startup_reconciler, runtime_reconciler)
        )
        guard = MagicMock()
        guard.risk = MagicMock()
        lease = MagicMock()
        lease.acquire.return_value = True
        executor = MagicMock()
        executor.state_machine = MagicMock()
        controller = MagicMock()
        controller.status.return_value = SimpleNamespace(
            bootstrap_complete=True,
            state=AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            last_reason_code="AUTONOMOUS_CANARY_OWNER_SCOPED_RECOVERY",
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )

        with (
            tempfile.TemporaryDirectory() as temporary,
            patch("alpaca_bot.storage.CoreStore", return_value=store),
            patch(
                "alpaca_bot.broker.AlpacaPaperPreflightClient",
                return_value=read_client,
            ),
            patch("alpaca_bot.reconciliation.Reconciler", reconciler_factory),
            patch("alpaca_bot.safety.PaperSafetyGuard", return_value=guard),
            patch("alpaca_bot.storage.SQLiteLease", return_value=lease),
            patch("alpaca_bot.execution.OrderExecutor", return_value=executor),
            patch(
                "alpaca_bot.autonomous_canary.compose_autonomous_canary",
                return_value=MagicMock(),
            ),
            patch("alpaca_bot.broker.create_armed_paper_broker") as create_armed,
        ):
            stack = compose_production_canary_stack(
                repository_root=Path(__file__).resolve().parents[1],
                state_root=Path(temporary),
                controller=controller,
                api_key="test-paper-key",
                secret_key="test-paper-secret",
                run_id=run_id,
                symbol="SPY",
                candidate_authority=MagicMock(),
                cleanup_only=True,
                clock=lambda: NOW,
            )
            result = stack.finalize_verified_flat_cleanup()

        self.assertIsNotNone(result)
        assert result is not None
        self.assertIs(CanaryStatus.SAFE_DISABLED, result.status)
        self.assertEqual(("VERIFIED_FLAT_SAFE_DISABLED",), result.reason_codes)
        self.assertTrue(stack.verified_flat_cleanup is False)
        self.assertIsInstance(stack.broker, EndpointGuardedBroker)
        self.assertIs(read_client, stack.broker._delegate)
        store.freeze.assert_not_called()
        store.unfreeze_if_state.assert_not_called()
        create_armed.assert_not_called()
        controller.transition.assert_called_once_with(
            AutonomyState.SAFE_DISABLED_STATE,
            facts={
                "owned_orders_terminal_or_absent": True,
                "owned_positions_flat_or_quarantined": True,
                "zero_unowned_mutations": True,
                "executor_lease_released": True,
            },
            reason_code="AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
        )
        read_client.submit_order.assert_not_called()
        read_client.cancel_order.assert_not_called()
        read_client.replace_order.assert_not_called()

    def test_flat_cleanup_rejects_an_empty_exact_run(self) -> None:
        store = MagicMock()
        store.get_account_binding.return_value = SimpleNamespace(
            account_id="dedicated-paper-account",
            account_hash="a" * 64,
            dedicated=True,
        )
        store.integrity_check.return_value = True
        store.freeze_state = (
            "autonomous_restart_owner_cleanup",
            NOW - timedelta(minutes=1),
        )
        store.is_frozen = True
        store.list_intents.return_value = ()
        store.owned_positions.return_value = {}
        read_client = SimpleNamespace(
            trading_host=PAPER_HOST,
            get_account=lambda: SimpleNamespace(
                account_id="dedicated-paper-account",
                status="ACTIVE",
            ),
        )
        reconciler = MagicMock()
        reconciler.startup_reconcile.return_value = SimpleNamespace(
            ok=True,
            account_matches=True,
            open_order_count=0,
            position_count=0,
        )
        controller = MagicMock()
        controller.status.return_value = SimpleNamespace(
            bootstrap_complete=True,
            state=AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )

        with (
            tempfile.TemporaryDirectory() as temporary,
            patch("alpaca_bot.storage.CoreStore", return_value=store),
            patch(
                "alpaca_bot.broker.AlpacaPaperPreflightClient",
                return_value=read_client,
            ),
            patch("alpaca_bot.reconciliation.Reconciler", return_value=reconciler),
            patch("alpaca_bot.broker.create_armed_paper_broker") as create_armed,
            self.assertRaisesRegex(
                TrustedRuntimeError,
                "requires durable owned exposure",
            ),
        ):
            compose_production_canary_stack(
                repository_root=Path(__file__).resolve().parents[1],
                state_root=Path(temporary),
                controller=controller,
                api_key="test-paper-key",
                secret_key="test-paper-secret",
                run_id="autocanary_empty_restart",
                symbol="SPY",
                candidate_authority=MagicMock(),
                cleanup_only=True,
                clock=lambda: NOW,
            )

        create_armed.assert_not_called()
        store.close.assert_called_once_with()


class ProductionPhaseRunnerTests(unittest.TestCase):
    current_source_revision = Path(
        CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST
    ).stem.rsplit("_", 1)[-1]

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(__file__).resolve().parents[1]
        self.state = Path(self.temporary.name) / "runtime"

    def copy_source_binding_repository(self, name: str) -> Path:
        copied_root = Path(self.temporary.name) / name
        manifest_relative = Path(
            "artifacts/research/strategy_specification_v1_manifest.json"
        )
        manifest_document = json.loads(
            (self.repo / manifest_relative).read_text(encoding="utf-8")
        )
        bound_paths = [
            Path(str(row["path"]))
            for group in (
                "document_bindings",
                "source_bindings",
                "test_and_fixture_bindings",
            )
            for row in manifest_document[group]
        ]
        amendment_paths = (
            Path(ROOT_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R3_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R4_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R5_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R6_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R7_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R8_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R9_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R10_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R11_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R12_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R13_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R14_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R15_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R16_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R18_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R19_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R20_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R21_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R22_SOURCE_BINDING_AMENDMENT_MANIFEST),
            Path(R23_SOURCE_BINDING_AMENDMENT_MANIFEST),
        )
        effective_amendment_paths = [
            Path(str(row["path"]))
            for amendment_path in amendment_paths
            for row in json.loads(
                (self.repo / amendment_path).read_text(encoding="utf-8")
            )["replacements"]
        ]
        phase8_framework_paths = [
            Path(str(row["path"]))
            for amendment_path in amendment_paths
            for key in (
                "phase8_framework_bindings",
                "phase8_stage2_framework_bindings",
                "phase8_framework_successor_bindings",
                "phase8_stage2_framework_successor_bindings",
            )
            for row in json.loads(
                (self.repo / amendment_path).read_text(encoding="utf-8")
            ).get(key, [])
        ]
        companion_paths = [
            Path(str(row["path"]))
            for amendment_path in amendment_paths
            for key in ("companion_bindings", "companion_successor_bindings")
            for row in json.loads(
                (self.repo / amendment_path).read_text(encoding="utf-8")
            ).get(key, [])
        ]
        new_source_paths = [
            Path(str(row["path"]))
            for amendment_path in amendment_paths
            for row in json.loads(
                (self.repo / amendment_path).read_text(encoding="utf-8")
            ).get("new_source_bindings", [])
        ]
        new_source_successor_paths = [
            Path(str(row["path"]))
            for amendment_path in amendment_paths
            for row in json.loads(
                (self.repo / amendment_path).read_text(encoding="utf-8")
            ).get("new_source_successor_bindings", [])
        ]
        direct_source_paths = [
            Path(str(row["path"]))
            for amendment_path in amendment_paths
            for row in json.loads(
                (self.repo / amendment_path).read_text(encoding="utf-8")
            ).get("direct_source_bindings", [])
        ]
        documentation_binding_paths = [
            Path(str(row["path"]))
            for amendment_path in amendment_paths
            for row in json.loads(
                (self.repo / amendment_path).read_text(encoding="utf-8")
            ).get("documentation_bindings", [])
        ]
        dynamic_successor_paths = [
            Path(str(row["path"]))
            for amendment_path in amendment_paths
            for row in json.loads(
                (self.repo / amendment_path).read_text(encoding="utf-8")
            ).get("dynamic_capture_r7_successor_bindings", [])
        ]
        verification_companion_paths = [
            Path(str(row["path"]))
            for amendment_path in amendment_paths
            for row in json.loads(
                (self.repo / amendment_path).read_text(encoding="utf-8")
            ).get("verification_companion_bindings", [])
        ]
        paper_manifest_relative = Path(
            PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST
        )
        paper_document = json.loads(
            (self.repo / paper_manifest_relative).read_text(encoding="utf-8")
        )
        paper_dependency_paths = [
            Path(str(paper_document["historical_validation_reference"]["path"])),
            *(Path(str(row["path"])) for row in paper_document["source_bindings"]),
            *(
                Path(str(row["path"]))
                for row in paper_document["verification_companion_bindings"]
            ),
        ]
        dynamic_manifest_relative = Path(DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST)
        dynamic_document = json.loads(
            (self.repo / dynamic_manifest_relative).read_text(encoding="utf-8")
        )
        dynamic_dependency_paths = [
            Path(DYNAMIC_CAPTURE_R7_PINS_MODULE),
            *(Path(str(row["path"])) for row in dynamic_document["replacements"]),
        ]
        latest_manifest_relative = Path(CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST)
        latest_document = json.loads(
            (self.repo / latest_manifest_relative).read_text(encoding="utf-8")
        )
        latest_bound_paths = [
            Path(str(row["path"])) for row in latest_document["bound_files"]
        ]
        hypothesis_paths = [
            Path(str(hypothesis["path"]))
            for amendment_path in amendment_paths
            for hypothesis in (
                json.loads(
                    (self.repo / amendment_path).read_text(encoding="utf-8")
                ).get("frozen_hypothesis"),
            )
            if isinstance(hypothesis, dict)
        ]
        copy_paths = tuple(
            dict.fromkeys(
                (
                    manifest_relative,
                    Path(PRODUCTION_RUNTIME_V9_MANIFEST),
                    Path(ADAPTIVE_MACHINE_GATE_POLICY_MANIFEST),
                    *amendment_paths,
                    *effective_amendment_paths,
                    *phase8_framework_paths,
                    *companion_paths,
                    *new_source_paths,
                    *new_source_successor_paths,
                    *direct_source_paths,
                    *documentation_binding_paths,
                    *dynamic_successor_paths,
                    *verification_companion_paths,
                    *hypothesis_paths,
                    paper_manifest_relative,
                    dynamic_manifest_relative,
                    latest_manifest_relative,
                    *latest_bound_paths,
                    *paper_dependency_paths,
                    *dynamic_dependency_paths,
                    *bound_paths,
                )
            )
        )
        for relative in copy_paths:
            target = copied_root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(self.repo / relative, target)
        return copied_root

    @staticmethod
    def reseal_json(path: Path, document: dict[str, object]) -> None:
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        integrity = document["integrity"]
        if not isinstance(integrity, dict):
            raise AssertionError("test manifest integrity must be a mapping")
        integrity["content_sha256"] = digest
        integrity["content_address"] = f"sha256:{digest}"
        path.write_text(
            json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n",
            encoding="utf-8",
            newline="\n",
        )

    def assert_latest_bound_file_matches(
        self, relative: str, *, legacy: dict[str, object] | None = None
    ) -> None:
        latest = json.loads(
            (self.repo / CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        matches = [row for row in latest["bound_files"] if row["path"] == relative]
        body = (self.repo / relative).read_bytes()
        if not matches:
            if legacy is None:
                self.fail(f"latest source seal must bind {relative} exactly once")
            length_key = (
                "effective_length_bytes"
                if "effective_length_bytes" in legacy
                else "length_bytes"
            )
            hash_key = "effective_sha256" if "effective_sha256" in legacy else "sha256"
            self.assertEqual(len(body), legacy[length_key])
            self.assertEqual(hashlib.sha256(body).hexdigest(), legacy[hash_key])
            return
        self.assertEqual(
            1, len(matches), f"latest source seal must bind {relative} exactly once"
        )
        self.assertEqual(len(body), matches[0]["length_bytes"])
        self.assertEqual(hashlib.sha256(body).hexdigest(), matches[0]["sha256"])

    def runner(
        self,
        invoker: FakeInvoker,
        *,
        adaptive_governance: object | None = None,
        session_engine_factory=None,
        runtime_entry_authority_refresher=None,
        risk_recovery_observer=None,
        control_plane_recovery_observer=None,
        controller=None,
        automated_research=None,
    ) -> ProductionPhaseRunner:
        return ProductionPhaseRunner(
            state_root=self.state,
            repository_root=self.repo,
            now=lambda: NOW,
            invoker=invoker,
            adaptive_governance=adaptive_governance,
            session_engine_factory=session_engine_factory,
            runtime_entry_authority_refresher=(
                runtime_entry_authority_refresher
            ),
            risk_recovery_observer=risk_recovery_observer,
            control_plane_recovery_observer=control_plane_recovery_observer,
            controller=controller,
            automated_research=automated_research,
        )

    def render_shutdown_no_exposure_fixture(
        self,
        *,
        receipt_variant: str = "controller_revocation",
        pre_stack_mutations: int = 0,
    ) -> tuple[ProductionPhaseRunner, AutonomyController, dict[str, object]]:
        controller = AutonomyController(
            self.state / "autonomy.sqlite3", now=lambda: NOW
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
        sessions = SessionStateStore(self.state / "autonomy" / "session_engine.sqlite3")
        record = sessions.ensure(session, "a" * 64)
        record = sessions.update(
            record,
            state="BLOCKED_SAFE",
            next_run_at_utc=NOW + timedelta(minutes=1),
            terminal_reason="SESSION_CONTROLLER_AUTHORITY_REVOKED",
        )
        evidence = ImmutableSessionEvidence(
            self.state / "autonomy" / "session_evidence"
        )
        if receipt_variant == "controller_revocation":
            receipt_reason = "SESSION_CONTROLLER_AUTHORITY_REVOKED"
            evidence_kind = "session_controller_authority_revoked"
            receipt_evidence_sha = evidence.append(
                evidence_kind,
                {
                    "run_id": record.run_id,
                    "session_date": record.session_date,
                    "selected_symbol": None,
                    "observed_at_utc": NOW,
                    "reason_code": "SESSION_CONTROLLER_AUTHORITY_REVOKED",
                    "controller_state": AutonomyState.NO_NEW_ENTRIES.value,
                    "controller_revision": controller.status().revision,
                    "controller_reason_code": (
                        "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED"
                    ),
                    "controller_exception_class": None,
                    "executor_lease_held": True,
                    "executor_lease_name": None,
                    "executor_lease_owner_sha256": None,
                    "lease_exception_class": None,
                    "owner_scoped_recovery_required": False,
                    "owner_scoped_recovery_preserved": False,
                    "new_entry_authority": "NONE",
                    "broker_mutations_before_detection": 0,
                    "exception_message_recorded": False,
                },
            )
        elif receipt_variant == "render_pre_stack_interruption":
            receipt_reason = (
                "SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_ACQUIRED_"
                "_RenderPhaseInterrupted"
            )
            evidence_kind = "session_engine_failure"
            receipt_evidence_sha = evidence.append(
                evidence_kind,
                {
                    "run_id": record.run_id,
                    "session_date": record.session_date,
                    "failing_step": "BEFORE_STACK_REFERENCE_ACQUIRED",
                    "failure_boundary": "BEFORE_STACK_FACTORY_INVOCATION",
                    "exception_class": "_RenderPhaseInterrupted",
                    "exception_message_recorded": False,
                    "broker_stack_reference_acquired": False,
                    "broker_stack_construction_status": "NOT_STARTED",
                    "broker_mutations": pre_stack_mutations,
                    "timestamp_diagnostics_available": False,
                    "timestamp_diagnostics": {},
                },
            )
        else:
            raise AssertionError("unsupported Render receipt fixture variant")
        receipt_sha = evidence.append_receipt(
            {
                "run_id": record.run_id,
                "session_date": record.session_date,
                "official_open_utc": record.open_utc,
                "official_close_utc": record.close_utc,
                "calendar_sha256": record.calendar_sha256,
                "status": "BLOCKED_SAFE",
                "reason_codes": (receipt_reason,),
                "selected_symbol": None,
                "selected_signal_event_id": None,
                "locked_symbols": (),
                "candidate_lock_count": 0,
                "last_candidate_lock_sha256": None,
                "last_candidate_release_sha256": None,
                "broker_mutations": 0,
                "evidence_references": (
                    {
                        "kind": evidence_kind,
                        "sha256": receipt_evidence_sha,
                    },
                ),
                "evidence_sha256s": (receipt_evidence_sha,),
                "percentage_risk_authority": False,
                "risk_budget_snapshot_sha256": None,
                "percentage_risk_request_sha256": None,
                "percentage_risk_decision_sha256": None,
                "source_candidate_sha256": None,
                "candidate_proof_sha256": None,
                "approved_quantity": None,
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            }
        )
        sessions.update(
            record,
            state=record.state,
            next_run_at_utc=record.next_run_at_utc,
            terminal_reason=receipt_reason,
            receipt_sha256=receipt_sha,
        )
        core = CoreStore(self.state / "core.sqlite3")
        core.close()
        fence = {
            "schema_version": 1,
            "receipt_type": "AAB4_RENDER_INTERRUPTED_SESSION_V1",
            "status": "RECONCILIATION_REQUIRED",
            "observed_at_utc": NOW.isoformat(),
            "phase": "watchdog",
            "source": "isolated_launcher",
            "owner_scoped_reconciliation_required": True,
            "flatness_inferred": False,
            "orders_submitted": None,
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            "receipt_sha256": "9" * 64,
        }
        runner = self.runner(
            FakeInvoker(),
            controller=controller,
            control_plane_recovery_observer=flat_control_plane_recovery_observation,
        )
        return runner, controller, fence

    def test_render_shutdown_exact_pre_stack_receipt_is_accepted(self) -> None:
        runner, controller, fence = self.render_shutdown_no_exposure_fixture(
            receipt_variant="render_pre_stack_interruption"
        )

        with patch(
            "alpaca_bot.render_shutdown.require_render_shutdown_fence",
            return_value=fence,
        ):
            result = runner.run_phase(
                "watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                scheduled_for_utc=NOW,
            )

        self.assertEqual("NO_EXECUTION_RECONCILIATION_PROVEN", result.status)
        self.assertTrue(result.shutdown_no_exposure_proven)
        self.assertIsNone(result.target_state)
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, controller.status().state)
        self.assertEqual("DISABLED", controller.status().paper_order_authority)
        self.assertEqual(0, result.orders_submitted)

    def test_render_shutdown_receipt_must_match_persisted_terminal_reason(self) -> None:
        runner, _controller, fence = self.render_shutdown_no_exposure_fixture(
            receipt_variant="render_pre_stack_interruption"
        )
        sessions = SessionStateStore(self.state / "autonomy" / "session_engine.sqlite3")
        record = sessions.get(NOW.date())
        assert record is not None
        sessions.update(
            record,
            state=record.state,
            next_run_at_utc=record.next_run_at_utc,
            terminal_reason="SESSION_CONTROLLER_AUTHORITY_REVOKED",
            receipt_sha256=record.receipt_sha256,
        )
        with (
            patch("alpaca_bot.render_shutdown.require_render_shutdown_fence", return_value=fence),
            patch.object(runner, "_control_plane_recovery_observer") as observer,
        ):
            result = runner.run_phase(
                "watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                scheduled_for_utc=NOW,
            )
        self.assertEqual("BLOCKED_SAFE", result.status)
        self.assertFalse(result.credentials_read)
        self.assertEqual(0, result.orders_submitted)
        observer.assert_not_called()

    def test_render_shutdown_pre_stack_receipt_rejects_mutation(self) -> None:
        runner, _controller, fence = self.render_shutdown_no_exposure_fixture(
            receipt_variant="render_pre_stack_interruption",
            pre_stack_mutations=1,
        )

        with patch(
            "alpaca_bot.render_shutdown.require_render_shutdown_fence",
            return_value=fence,
        ):
            result = runner.run_phase(
                "watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                scheduled_for_utc=NOW,
            )

        self.assertEqual("BLOCKED_SAFE", result.status)
        self.assertEqual("RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN", result.reason_code)
        self.assertEqual(0, result.orders_submitted)

    def test_render_shutdown_preentry_proof_is_exact_and_preserves_due_work(
        self,
    ) -> None:
        runner, controller, fence = self.render_shutdown_no_exposure_fixture()
        due_id = runner.work.persist_due(
            phase="session-end",
            work_kind="AUTONOMOUS_CANARY_SESSION",
            scheduled_for_utc=NOW + timedelta(days=3),
            reason_code="OFFICIAL_SESSION_NOT_OPEN",
            now_utc=NOW,
        )
        due_before = runner.work.next_due(
            phases=("premarket", "session", "session-end", "watchdog")
        )

        with patch(
            "alpaca_bot.render_shutdown.require_render_shutdown_fence",
            return_value=fence,
        ):
            result = runner.run_phase(
                "watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                scheduled_for_utc=NOW,
            )

        self.assertEqual("NO_EXECUTION_RECONCILIATION_PROVEN", result.status)
        self.assertEqual("RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN", result.reason_code)
        self.assertTrue(result.shutdown_no_exposure_proven)
        self.assertIsNone(result.target_state)
        self.assertFalse(result.durable_lifecycle_proven)
        self.assertFalse(result.full_autonomy_proven)
        self.assertFalse(result.percentage_risk_authority)
        self.assertEqual(1, result.broker_clients_created)
        self.assertEqual(0, result.orders_submitted)
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, controller.status().state)
        self.assertEqual("DISABLED", controller.status().paper_order_authority)
        proof = ImmutableSessionEvidence(
            self.state / "autonomy" / "session_evidence"
        ).read_document(
            "render_shutdown_no_exposure",
            str(result.shutdown_no_exposure_proof_sha256),
        )
        proof_payload = proof.get("payload")
        assert isinstance(proof_payload, Mapping)
        self.assertEqual(
            fence["receipt_sha256"], proof_payload["interrupted_receipt_sha256"]
        )
        self.assertEqual(
            due_before,
            runner.work.next_due(
                phases=("premarket", "session", "session-end", "watchdog")
            ),
        )
        assert due_before is not None
        self.assertEqual(due_id, due_before["job_id"])

    def test_render_shutdown_preentry_proof_rejects_session_drift(
        self,
    ) -> None:
        runner, _controller, fence = self.render_shutdown_no_exposure_fixture()
        database = self.state / "autonomy" / "session_engine.sqlite3"
        with closing(sqlite3.connect(database)) as connection:
            connection.execute(
                "UPDATE autonomous_sessions_v1 SET selected_signal_event_id=?",
                ("event-1",),
            )
            connection.commit()
        with patch(
            "alpaca_bot.render_shutdown.require_render_shutdown_fence",
            return_value=fence,
        ):
            result = runner.run_phase(
                "watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                scheduled_for_utc=NOW,
            )
        self.assertEqual("BLOCKED_SAFE", result.status)
        self.assertEqual("RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN", result.reason_code)
        self.assertIsNone(result.target_state)

    def test_render_shutdown_preentry_proof_rejects_nonflat_observation(
        self,
    ) -> None:
        runner, _controller, fence = self.render_shutdown_no_exposure_fixture()
        observation = flat_control_plane_recovery_observation()
        observation["open_orders"] = 1
        runner._control_plane_recovery_observer = lambda: observation
        with patch(
            "alpaca_bot.render_shutdown.require_render_shutdown_fence",
            return_value=fence,
        ):
            result = runner.run_phase(
                "watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                scheduled_for_utc=NOW,
            )
        self.assertEqual("BLOCKED_SAFE", result.status)
        self.assertEqual("RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN", result.reason_code)

    def test_render_shutdown_resolution_requires_durable_receipt_before_recovery(
        self,
    ) -> None:
        runner, controller, _fence = self.render_shutdown_no_exposure_fixture()
        with (
            patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_fence",
                return_value=None,
            ),
            patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_no_exposure_recovery",
                return_value={"status": "NO_EXECUTION_RECONCILIATION_PROVEN"},
            ),
        ):
            result = runner.run_phase(
                "watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                scheduled_for_utc=NOW,
            )
        self.assertEqual(AutonomyState.RECONCILE, result.target_state)
        self.assertEqual(
            "RENDER_SHUTDOWN_NO_EXPOSURE_RECONCILIATION_STARTED",
            result.reason_code,
        )
        self.assertEqual(0, result.orders_submitted)
        self.assertEqual("DISABLED", controller.status().paper_order_authority)

    def test_render_shutdown_proof_never_bypasses_claimed_due_work(self) -> None:
        runner, _controller, fence = self.render_shutdown_no_exposure_fixture()
        runner.work.persist_due(
            phase="session-end",
            work_kind="GET_ONLY_FIXED_RISK_RECOVERY",
            scheduled_for_utc=NOW - timedelta(seconds=1),
            reason_code="SIMULATED_ACTIVE_CLAIM",
            now_utc=NOW - timedelta(seconds=1),
        )
        claim = runner.work.claim_due(
            phases=("premarket", "session", "session-end", "watchdog"),
            now_utc=NOW,
        )
        self.assertIsNotNone(claim)
        runner._control_plane_recovery_observer = lambda: self.fail(
            "claimed work must block the no-exposure observer"
        )
        with patch(
            "alpaca_bot.render_shutdown.require_render_shutdown_fence",
            return_value=fence,
        ):
            result = runner.run_phase(
                "watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                scheduled_for_utc=NOW,
            )
        self.assertEqual("DUE_WORK_PENDING", result.status)
        self.assertEqual("DUE_WORK_NOT_READY", result.reason_code)
        pending = runner.work.next_due(
            phases=("premarket", "session", "session-end", "watchdog")
        )
        assert pending is not None
        self.assertEqual("CLAIMED", pending["state"])

    def test_trusted_no_exposure_result_cannot_grant_authority(self) -> None:
        with self.assertRaisesRegex(
            TrustedRuntimeError, "cannot grant execution authority"
        ):
            TrustedPhaseResult(
                phase="watchdog",
                status="NO_EXECUTION_RECONCILIATION_PROVEN",
                reason_code="RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN",
                observed_at_utc=NOW,
                source_state=AutonomyState.NO_NEW_ENTRIES,
                target_state=AutonomyState.RECONCILE,
                transition_facts={
                    "new_entries_disabled": True,
                    "reconciliation_started": True,
                },
                workflow="get-only-render-shutdown-no-exposure-recovery",
                broker_clients_created=1,
                orders_submitted=0,
                shutdown_no_exposure_proven=True,
                shutdown_no_exposure_proof_sha256="a" * 64,
                interrupted_shutdown_receipt_sha256="b" * 64,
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

    def test_windows_runtime_fault_recovery_is_provenance_bound_and_get_only(
        self,
    ) -> None:
        cases = (
            (
                AutonomyState.NO_NEW_ENTRIES,
                "WINDOWS_RUNTIME_CONTRACT_FAILED",
                AutonomyState.RECONCILE,
                "WINDOWS_RUNTIME_FAULT_RECONCILIATION_STARTED",
            ),
            (
                AutonomyState.NO_NEW_ENTRIES,
                "WINDOWS_RUNTIME_PRIVATE_ACL_UNVERIFIED",
                AutonomyState.RECONCILE,
                "WINDOWS_RUNTIME_FAULT_RECONCILIATION_STARTED",
            ),
            (
                AutonomyState.NO_NEW_ENTRIES,
                "WINDOWS_RUNTIME_PRIVATE_ACL_MISMATCH",
                AutonomyState.RECONCILE,
                "WINDOWS_RUNTIME_FAULT_RECONCILIATION_STARTED",
            ),
            (
                AutonomyState.RECONCILE,
                "WINDOWS_RUNTIME_FAULT_RECONCILIATION_STARTED",
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                "WINDOWS_RUNTIME_FAULT_OWNERSHIP_VERIFIED",
            ),
            (
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                "WINDOWS_RUNTIME_FAULT_OWNERSHIP_VERIFIED",
                AutonomyState.SAFE_DISABLED_STATE,
                "WINDOWS_RUNTIME_FAULT_SAFE_DISABLED",
            ),
            (
                AutonomyState.SAFE_DISABLED_STATE,
                "WINDOWS_RUNTIME_FAULT_SAFE_DISABLED",
                AutonomyState.READ_ONLY_PREFLIGHT,
                "WINDOWS_RUNTIME_FAULT_CLEARED",
            ),
            (
                AutonomyState.SAFE_DISABLED_STATE,
                "AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
                AutonomyState.READ_ONLY_PREFLIGHT,
                "AUTONOMOUS_RESTART_CLEANUP_CLEARED",
            ),
        )
        for state, prior_reason, target, reason in cases:
            with self.subTest(state=state.value):
                calls: list[str] = []

                def observe() -> dict[str, object]:
                    calls.append("GET_ONLY")
                    return flat_control_plane_recovery_observation()

                controller = SimpleNamespace(
                    status=lambda: SimpleNamespace(
                        state=state,
                        last_reason_code=prior_reason,
                    )
                )
                result = self.runner(
                    FakeInvoker(),
                    controller=controller,
                    control_plane_recovery_observer=observe,
                ).run_phase(
                    "watchdog",
                    state=state,
                    scheduled_for_utc=NOW,
                )

                self.assertEqual(["GET_ONLY"], calls)
                self.assertEqual("TRUSTED_TRANSITION_READY", result.status)
                self.assertEqual(target, result.target_state)
                self.assertEqual(reason, result.reason_code)
                self.assertEqual(0, result.orders_submitted)
                self.assertFalse(result.percentage_risk_authority)
                self.assertEqual(
                    "get-only-windows-runtime-contract-recovery",
                    result.workflow,
                )

    def test_watchdog_finishes_crash_left_cleanup_freeze_before_fast_recovery(
        self,
    ) -> None:
        self.state.mkdir(parents=True, exist_ok=True)
        core = CoreStore(self.state / "core.sqlite3")
        try:
            core.freeze(
                "autonomous_restart_owner_cleanup",
                now_utc=NOW - timedelta(minutes=1),
            )
        finally:
            core.close()
        engine = FakeSessionEngine(
            ScheduledSessionResult(
                status=SessionStatus.SAFE_DISABLED,
                reason_codes=("VERIFIED_FLAT_SAFE_DISABLED",),
                observed_at_utc=NOW,
                run_id="autocanary_verified_flat_restart",
                session_date=NOW.date().isoformat(),
                broker_mutations=0,
            )
        )
        controller = SimpleNamespace(
            status=lambda: SimpleNamespace(
                state=AutonomyState.SAFE_DISABLED_STATE,
                last_reason_code="AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
            )
        )

        result = self.runner(
            FakeInvoker(),
            controller=controller,
            session_engine_factory=lambda: engine,
            control_plane_recovery_observer=lambda: self.fail(
                "fast recovery ran before the transient cleanup freeze was cleared"
            ),
        ).run_phase(
            "watchdog",
            state=AutonomyState.SAFE_DISABLED_STATE,
            scheduled_for_utc=NOW,
        )

        self.assertEqual([None], engine.calls)
        self.assertEqual("SAFE_DISABLED", result.status)
        self.assertEqual("VERIFIED_FLAT_SAFE_DISABLED", result.reason_code)
        self.assertEqual(0, result.orders_submitted or 0)

    def test_session_engine_failure_recovery_is_exact_get_only_sequence(
        self,
    ) -> None:
        cases = (
            (
                AutonomyState.NO_NEW_ENTRIES,
                "AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED",
                AutonomyState.RECONCILE,
                "AUTONOMOUS_SESSION_ENGINE_FAILURE_RECONCILIATION_STARTED",
            ),
            (
                AutonomyState.RECONCILE,
                "AUTONOMOUS_SESSION_ENGINE_FAILURE_RECONCILIATION_STARTED",
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                "AUTONOMOUS_SESSION_ENGINE_FAILURE_OWNERSHIP_VERIFIED",
            ),
            (
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                "AUTONOMOUS_SESSION_ENGINE_FAILURE_OWNERSHIP_VERIFIED",
                AutonomyState.SAFE_DISABLED_STATE,
                "AUTONOMOUS_SESSION_ENGINE_FAILURE_SAFE_DISABLED",
            ),
            (
                AutonomyState.SAFE_DISABLED_STATE,
                "AUTONOMOUS_SESSION_ENGINE_FAILURE_SAFE_DISABLED",
                AutonomyState.READ_ONLY_PREFLIGHT,
                "AUTONOMOUS_SESSION_ENGINE_FAILURE_CLEARED",
            ),
        )
        for state, prior_reason, target, reason in cases:
            with self.subTest(state=state.value):
                calls: list[str] = []

                def observe() -> dict[str, object]:
                    calls.append("GET_ONLY")
                    return flat_control_plane_recovery_observation()

                controller = SimpleNamespace(
                    status=lambda: SimpleNamespace(
                        state=state,
                        last_reason_code=prior_reason,
                    )
                )
                result = self.runner(
                    FakeInvoker(),
                    controller=controller,
                    control_plane_recovery_observer=observe,
                ).run_phase(
                    "watchdog",
                    state=state,
                    scheduled_for_utc=NOW,
                )

                self.assertEqual(["GET_ONLY"], calls)
                self.assertEqual("TRUSTED_TRANSITION_READY", result.status)
                self.assertEqual(target, result.target_state)
                self.assertEqual(reason, result.reason_code)
                self.assertEqual(0, result.orders_submitted)
                self.assertFalse(result.percentage_risk_authority)
                self.assertEqual(
                    "get-only-autonomous-session-engine-failure-recovery",
                    result.workflow,
                )

    def test_session_engine_failure_recovery_survives_restart_at_every_step(
        self,
    ) -> None:
        database = self.state / "autonomy.sqlite3"
        controller = AutonomyController(database, now=lambda: NOW)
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
            reason_code="AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED",
            facts={
                "safety_failure_detected": True,
                "owned_objects_only": True,
            },
        )
        expected_states = (
            AutonomyState.RECONCILE,
            AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            AutonomyState.SAFE_DISABLED_STATE,
            AutonomyState.READ_ONLY_PREFLIGHT,
        )

        for expected in expected_states:
            controller = AutonomyController(database, now=lambda: NOW)
            current = controller.status()
            result = self.runner(
                FakeInvoker(),
                controller=controller,
                control_plane_recovery_observer=(
                    flat_control_plane_recovery_observation
                ),
            ).run_phase(
                "watchdog",
                state=current.state,
                scheduled_for_utc=NOW,
            )
            self.assertEqual(0, result.orders_submitted)
            self.assertEqual(expected, result.target_state)
            assert result.transition_facts is not None
            status = controller.transition(
                expected,
                facts=result.transition_facts,
                reason_code=result.reason_code,
            )
            self.assertEqual(expected, status.state)

        final = AutonomyController(database, now=lambda: NOW).status()
        self.assertEqual(AutonomyState.READ_ONLY_PREFLIGHT, final.state)
        self.assertEqual("DISABLED", final.paper_order_authority)

    def test_session_engine_failure_recovery_rejects_ambiguous_truth(self) -> None:
        for field, value in (
            ("broker_positions", 1),
            ("open_orders", 1),
            ("unresolved_intents", 1),
            ("executor_lease_active", True),
            ("reconciled_flat", False),
            ("orders_submitted", 1),
            ("orders_canceled", 1),
            ("position_mutations", 1),
            ("paper_host", "https://api.alpaca.markets"),
            ("observed_at_utc", NOW - timedelta(seconds=31)),
            ("observed_at_utc", NOW + timedelta(microseconds=1)),
        ):
            with self.subTest(field=field, value=value):
                observation = flat_control_plane_recovery_observation()
                observation[field] = value
                controller = SimpleNamespace(
                    status=lambda: SimpleNamespace(
                        state=AutonomyState.NO_NEW_ENTRIES,
                        last_reason_code="AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED",
                    )
                )
                result = self.runner(
                    FakeInvoker(),
                    controller=controller,
                    control_plane_recovery_observer=lambda: observation,
                ).run_phase(
                    "watchdog",
                    state=AutonomyState.NO_NEW_ENTRIES,
                    scheduled_for_utc=NOW,
                )
                self.assertEqual("BLOCKED_SAFE", result.status)
                self.assertEqual(
                    "AUTONOMOUS_SESSION_ENGINE_FAILURE_RECOVERY_NOT_FLAT",
                    result.reason_code,
                )
                self.assertIsNone(result.target_state)
                self.assertEqual(0, result.orders_submitted)

    def test_watchdog_converges_pending_session_receipt_before_fast_recovery(
        self,
    ) -> None:
        sessions = SessionStateStore(self.state / "autonomy" / "session_engine.sqlite3")
        session = MarketSession(
            session_date=NOW.date(),
            open_utc=NOW - timedelta(minutes=31),
            close_utc=NOW + timedelta(hours=6),
            calendar_name="XNYS",
            calendar_version="test-v1",
            source="TEST_FIXTURE",
        )
        record = sessions.ensure(session, "a" * 64)
        sessions.update(
            record,
            state="RECOVERY_DUE",
            next_run_at_utc=NOW,
            terminal_reason="SIMULATED_CORE_FINALIZED_BEFORE_SESSION_RECEIPT",
        )
        engine = FakeSessionEngine(
            ScheduledSessionResult(
                status=SessionStatus.SAFE_DISABLED,
                reason_codes=("VERIFIED_FLAT_CORE_FINALIZATION_CONVERGED",),
                observed_at_utc=NOW,
                run_id=record.run_id,
                session_date=record.session_date,
                broker_mutations=0,
            )
        )
        controller = SimpleNamespace(
            status=lambda: SimpleNamespace(
                state=AutonomyState.SAFE_DISABLED_STATE,
                last_reason_code="AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
            )
        )

        result = self.runner(
            FakeInvoker(),
            controller=controller,
            session_engine_factory=lambda: engine,
            control_plane_recovery_observer=lambda: self.fail(
                "fast recovery ran before the pending session receipt converged"
            ),
        ).run_phase(
            "watchdog",
            state=AutonomyState.SAFE_DISABLED_STATE,
            scheduled_for_utc=NOW,
        )

        self.assertEqual([None], engine.calls)
        self.assertEqual("SAFE_DISABLED", result.status)
        self.assertEqual(
            "VERIFIED_FLAT_CORE_FINALIZATION_CONVERGED",
            result.reason_code,
        )
        self.assertEqual(0, result.orders_submitted or 0)

    def test_windows_runtime_fault_recovery_survives_restart_at_every_step(
        self,
    ) -> None:
        database = self.state / "autonomy.sqlite3"
        controller = AutonomyController(database, now=lambda: NOW)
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
            reason_code="WINDOWS_RUNTIME_CONTRACT_FAILED",
            facts={
                "safety_failure_detected": True,
                "windows_runtime_contract_valid": False,
            },
        )
        expected_states = (
            AutonomyState.RECONCILE,
            AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            AutonomyState.SAFE_DISABLED_STATE,
            AutonomyState.READ_ONLY_PREFLIGHT,
        )

        for expected in expected_states:
            controller = AutonomyController(database, now=lambda: NOW)
            current = controller.status()
            result = self.runner(
                FakeInvoker(),
                controller=controller,
                control_plane_recovery_observer=(
                    flat_control_plane_recovery_observation
                ),
            ).run_phase(
                "watchdog",
                state=current.state,
                scheduled_for_utc=NOW,
            )
            self.assertEqual(0, result.orders_submitted)
            self.assertEqual(expected, result.target_state)
            assert result.transition_facts is not None
            status = controller.transition(
                expected,
                facts=result.transition_facts,
                reason_code=result.reason_code,
            )
            self.assertEqual(expected, status.state)

        reopened = AutonomyController(database, now=lambda: NOW)
        final = reopened.status()
        self.assertEqual(AutonomyState.READ_ONLY_PREFLIGHT, final.state)
        self.assertTrue(final.bootstrap_complete)
        self.assertEqual("DISABLED", final.paper_order_authority)
        self.assertGreaterEqual(reopened.verify_event_chain(), 8)

    def test_windows_runtime_fault_recovery_rejects_nonflat_or_mutating_truth(
        self,
    ) -> None:
        for field, value in (
            ("broker_positions", 1),
            ("open_orders", 1),
            ("unresolved_intents", 1),
            ("executor_lease_active", True),
            ("reconciled_flat", False),
            ("drawdown_lock_active", "UNKNOWN"),
            ("safe_disabled_research_only", None),
            ("broker_write_authority", "ORDER_ENTRY"),
            ("orders_submitted", 1),
            ("paper_host", "https://api.alpaca.markets"),
        ):
            with self.subTest(field=field):
                observation = flat_control_plane_recovery_observation()
                observation[field] = value
                controller = SimpleNamespace(
                    status=lambda: SimpleNamespace(
                        state=AutonomyState.NO_NEW_ENTRIES,
                        last_reason_code="WINDOWS_RUNTIME_CONTRACT_FAILED",
                    )
                )
                result = self.runner(
                    FakeInvoker(),
                    controller=controller,
                    control_plane_recovery_observer=lambda: observation,
                ).run_phase(
                    "watchdog",
                    state=AutonomyState.NO_NEW_ENTRIES,
                    scheduled_for_utc=NOW,
                )
                self.assertEqual("BLOCKED_SAFE", result.status)
                self.assertIsNone(result.target_state)
                self.assertEqual(0, result.orders_submitted)

    def test_acl_fault_recovery_requires_inactive_executor_lease(self) -> None:
        for prior_reason in (
            "WINDOWS_RUNTIME_PRIVATE_ACL_UNVERIFIED",
            "WINDOWS_RUNTIME_PRIVATE_ACL_MISMATCH",
        ):
            with self.subTest(prior_reason=prior_reason):
                observation = flat_control_plane_recovery_observation()
                observation["executor_lease_active"] = True
                controller = SimpleNamespace(
                    status=lambda: SimpleNamespace(
                        state=AutonomyState.NO_NEW_ENTRIES,
                        last_reason_code=prior_reason,
                    )
                )
                result = self.runner(
                    FakeInvoker(),
                    controller=controller,
                    control_plane_recovery_observer=lambda: observation,
                ).run_phase(
                    "watchdog",
                    state=AutonomyState.NO_NEW_ENTRIES,
                    scheduled_for_utc=NOW,
                )

                self.assertEqual("BLOCKED_SAFE", result.status)
                self.assertEqual(
                    "WINDOWS_RUNTIME_FAULT_RECOVERY_NOT_FLAT",
                    result.reason_code,
                )
                self.assertIsNone(result.target_state)
                self.assertEqual(0, result.orders_submitted)

    def test_unrelated_acl_reason_does_not_enter_runtime_fault_recovery(self) -> None:
        engine = FakeSessionEngine(
            ScheduledSessionResult(
                status=SessionStatus.NO_TRADE,
                reason_codes=("NO_CANDIDATE",),
                observed_at_utc=NOW,
            )
        )
        controller = SimpleNamespace(
            status=lambda: SimpleNamespace(
                state=AutonomyState.NO_NEW_ENTRIES,
                last_reason_code="PRIVATE_ACL_QUERY_TIMEOUT",
            )
        )
        result = self.runner(
            FakeInvoker(),
            controller=controller,
            session_engine_factory=lambda: engine,
            control_plane_recovery_observer=lambda: self.fail(
                "an unbound verifier reason entered runtime fault recovery"
            ),
        ).run_phase(
            "watchdog",
            state=AutonomyState.NO_NEW_ENTRIES,
            scheduled_for_utc=NOW,
        )

        self.assertEqual("TRUSTED_SESSION_NO_TRADE", result.status)
        self.assertIsNone(result.target_state)
        self.assertIsNone(result.orders_submitted)

    def test_windows_runtime_fault_hands_coincident_drawdown_to_risk_recovery(
        self,
    ) -> None:
        for prior_reason in (
            "WINDOWS_RUNTIME_FAULT_SAFE_DISABLED",
            "AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
        ):
            with self.subTest(prior_reason=prior_reason):
                observation = flat_control_plane_recovery_observation()
                observation["drawdown_lock_active"] = True
                controller = SimpleNamespace(
                    status=lambda: SimpleNamespace(
                        state=AutonomyState.SAFE_DISABLED_STATE,
                        last_reason_code=prior_reason,
                    )
                )
                result = self.runner(
                    FakeInvoker(),
                    controller=controller,
                    control_plane_recovery_observer=lambda: observation,
                    risk_recovery_observer=lambda: {
                        "status": "RECOVERY_PENDING",
                        "reason_code": "FIVE_CLEAN_SESSIONS_NOT_YET_COMPLETE",
                        "paper_host": PAPER_HOST,
                        "broker_write_authority": "NONE",
                        "next_run_at_utc": NOW,
                    },
                ).run_phase(
                    "watchdog",
                    state=AutonomyState.SAFE_DISABLED_STATE,
                    scheduled_for_utc=NOW,
                )

                self.assertEqual("DUE_WORK_PERSISTED", result.status)
                self.assertEqual(
                    "FIVE_CLEAN_SESSIONS_NOT_YET_COMPLETE",
                    result.reason_code,
                )
                self.assertIsNone(result.target_state)
                self.assertEqual(0, result.orders_submitted)

    def test_non_windows_fault_does_not_use_runtime_contract_recovery(self) -> None:
        engine = FakeSessionEngine(
            ScheduledSessionResult(
                status=SessionStatus.NO_TRADE,
                reason_codes=("NO_CANDIDATE",),
                observed_at_utc=NOW,
            )
        )
        controller = SimpleNamespace(
            status=lambda: SimpleNamespace(
                state=AutonomyState.NO_NEW_ENTRIES,
                last_reason_code="DATA_FRESHNESS_FAILED",
            )
        )
        result = self.runner(
            FakeInvoker(),
            controller=controller,
            session_engine_factory=lambda: engine,
            control_plane_recovery_observer=lambda: self.fail(
                "non-Windows fault used task-contract recovery"
            ),
        ).run_phase(
            "watchdog",
            state=AutonomyState.NO_NEW_ENTRIES,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("TRUSTED_SESSION_NO_TRADE", result.status)
        self.assertIsNone(result.target_state)
        self.assertIsNone(result.orders_submitted)

    def test_windows_runtime_recovery_preserves_pending_due_session_work(self) -> None:
        controller = SimpleNamespace(
            status=lambda: SimpleNamespace(
                state=AutonomyState.NO_NEW_ENTRIES,
                last_reason_code="WINDOWS_RUNTIME_CONTRACT_FAILED",
            )
        )
        for due_at in (NOW, NOW + timedelta(hours=1)):
            with self.subTest(due_at=due_at):
                runner = self.runner(
                    FakeInvoker(),
                    controller=controller,
                    control_plane_recovery_observer=(
                        flat_control_plane_recovery_observation
                    ),
                )
                runner.work.persist_due(
                    phase="session",
                    work_kind="AUTONOMOUS_CANARY_SESSION",
                    scheduled_for_utc=due_at,
                    reason_code="SESSION_DUE",
                    now_utc=NOW,
                )

                result = runner.run_phase(
                    "watchdog",
                    state=AutonomyState.NO_NEW_ENTRIES,
                    scheduled_for_utc=NOW,
                )

                self.assertEqual("TRUSTED_TRANSITION_READY", result.status)
                self.assertEqual(AutonomyState.RECONCILE, result.target_state)
                self.assertEqual(0, result.orders_submitted)
                self.assertEqual(1, runner.status()["due_job_count"])

    def test_windows_runtime_fault_recovery_rejects_stale_or_future_truth(self) -> None:
        controller = SimpleNamespace(
            status=lambda: SimpleNamespace(
                state=AutonomyState.NO_NEW_ENTRIES,
                last_reason_code="WINDOWS_RUNTIME_CONTRACT_FAILED",
            )
        )
        for observed_at in (
            NOW - timedelta(seconds=31),
            NOW + timedelta(microseconds=1),
        ):
            with self.subTest(observed_at=observed_at):
                observation = flat_control_plane_recovery_observation()
                observation["observed_at_utc"] = observed_at
                result = self.runner(
                    FakeInvoker(),
                    controller=controller,
                    control_plane_recovery_observer=lambda: observation,
                ).run_phase(
                    "watchdog",
                    state=AutonomyState.NO_NEW_ENTRIES,
                    scheduled_for_utc=NOW,
                )
                self.assertEqual("BLOCKED_SAFE", result.status)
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

    def test_safe_disabled_recovery_reenters_preflight_and_session_lane(
        self,
    ) -> None:
        invoker = FakeInvoker(WorkflowInvocation(0, passing_preflight()))
        engine = FakeSessionEngine(
            ScheduledSessionResult(
                status=SessionStatus.NO_TRADE,
                reason_codes=("PREREGISTERED_NO_TRADE",),
                observed_at_utc=NOW,
                broker_mutations=0,
            )
        )
        controller_status = [
            SimpleNamespace(
                state=AutonomyState.SAFE_DISABLED_STATE,
                last_reason_code="AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED",
            )
        ]
        controller = SimpleNamespace(status=lambda: controller_status[0])
        runner = self.runner(
            invoker,
            controller=controller,
            session_engine_factory=lambda: engine,
            control_plane_recovery_observer=(flat_control_plane_recovery_observation),
        )

        recovered = runner.run_phase(
            "watchdog",
            state=AutonomyState.SAFE_DISABLED_STATE,
            scheduled_for_utc=NOW,
        )
        controller_status[0] = SimpleNamespace(
            state=AutonomyState.READ_ONLY_PREFLIGHT,
            last_reason_code="AUTONOMOUS_RESTART_CLEANUP_CLEARED",
        )
        preflight = runner.run_phase(
            "premarket",
            state=AutonomyState.READ_ONLY_PREFLIGHT,
            scheduled_for_utc=NOW,
        )
        controller_status[0] = SimpleNamespace(
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            last_reason_code="PRESERVED_PAPER_LIFECYCLE_AND_FRESH_STATE_VERIFIED",
        )
        session = runner.run_phase(
            "session",
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            scheduled_for_utc=NOW,
        )

        self.assertEqual(
            AutonomyState.READ_ONLY_PREFLIGHT,
            recovered.target_state,
        )
        self.assertEqual(
            "AUTONOMOUS_RESTART_CLEANUP_CLEARED",
            recovered.reason_code,
        )
        self.assertEqual(
            AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            preflight.target_state,
        )
        self.assertEqual("READ_ONLY_PREFLIGHT_PASSED", preflight.reason_code)
        self.assertEqual("TRUSTED_SESSION_NO_TRADE", session.status)
        self.assertEqual([None], engine.calls)
        self.assertEqual(0, session.orders_submitted or 0)

    def test_frozen_strategy_manifest_binding_is_reverified_from_bytes(self) -> None:
        binding = load_frozen_strategy_manifest_binding(repository_root=self.repo)
        self.assertEqual(64, len(binding.specification_sha256))
        self.assertEqual(64, len(binding.manifest_byte_sha256))
        self.assertEqual(
            "strategy_specification_v1_manifest.json",
            binding.path.name,
        )

    def test_r4_source_binding_amendment_is_content_addressed_and_chained(
        self,
    ) -> None:
        path = self.repo / R4_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        document = json.loads(raw)
        self.assertEqual(
            PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(
            PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            content_sha256,
        )
        self.assertEqual(content_sha256, document["integrity"]["content_sha256"])
        predecessor = document["immutable_predecessor"]
        self.assertEqual(
            R3_SOURCE_BINDING_AMENDMENT_MANIFEST,
            predecessor["path"],
        )
        self.assertEqual(
            PINNED_R3_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R3_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        self.assertEqual(
            PINNED_R3_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(
                (self.repo / R3_SOURCE_BINDING_AMENDMENT_MANIFEST).read_bytes()
            ).hexdigest(),
        )
        replacements = {row["path"]: row for row in document["replacements"]}
        r5_document = json.loads(
            (self.repo / R5_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r5_replacements = {row["path"]: row for row in r5_document["replacements"]}
        self.assertEqual(
            {
                "alpaca_bot/cli.py",
                "alpaca_bot/autonomy_runtime.py",
            },
            set(replacements),
        )
        for relative_path, row in replacements.items():
            with self.subTest(path=relative_path):
                successor = r5_replacements.get(relative_path)
                self.assertIsNotNone(successor)
                assert successor is not None
                self.assertEqual(
                    row["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    row["effective_sha256"],
                    successor["prior_sha256"],
                )
        r2_document = json.loads(
            (self.repo / PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r3_document = json.loads(
            (self.repo / R3_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        predecessor_heads = {
            row["path"]: row
            for predecessor_document in (r2_document, r3_document)
            for row in predecessor_document["replacements"]
        }
        for relative_path, row in replacements.items():
            with self.subTest(predecessor=relative_path):
                predecessor_head = predecessor_heads[relative_path]
                self.assertEqual(
                    predecessor_head["effective_length_bytes"],
                    row["prior_length_bytes"],
                )
                self.assertEqual(
                    predecessor_head["effective_sha256"],
                    row["prior_sha256"],
                )
        authority = document["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual("NO_TRADE", authority["adaptive_champion"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money_execution"])
        verification_scope = document["verification_scope"]
        self.assertEqual(
            "SOURCE_BINDING_INTEGRITY_ONLY",
            verification_scope["scope"],
        )
        self.assertFalse(verification_scope["strategy_runtime_behavior_revalidated"])
        self.assertFalse(verification_scope["paper_execution_revalidated"])

    def test_r5_source_binding_is_content_addressed_and_chained(self) -> None:
        path = self.repo / R5_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(
            content_sha256,
            document["integrity"]["content_sha256"],
        )
        self.assertEqual(
            f"sha256:{content_sha256}",
            document["integrity"]["content_address"],
        )
        predecessor = document["immutable_predecessor"]
        self.assertEqual(
            R4_SOURCE_BINDING_AMENDMENT_MANIFEST,
            predecessor["path"],
        )
        self.assertEqual(
            PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        r6_document = json.loads(
            (self.repo / R6_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r6_replacements = {row["path"]: row for row in r6_document["replacements"]}
        r7_document = json.loads(
            (self.repo / R7_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r7_replacements = {row["path"]: row for row in r7_document["replacements"]}
        r8_document = json.loads(
            (self.repo / R8_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r8_replacements = {row["path"]: row for row in r8_document["replacements"]}
        r9_document = json.loads(
            (self.repo / R9_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r9_replacements = {row["path"]: row for row in r9_document["replacements"]}
        r10_document = json.loads(
            (self.repo / R10_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r10_replacements = {row["path"]: row for row in r10_document["replacements"]}
        for row in document["replacements"]:
            with self.subTest(path=row["path"]):
                successor = (
                    r6_replacements.get(row["path"])
                    or r7_replacements.get(row["path"])
                    or r8_replacements.get(row["path"])
                    or r9_replacements.get(row["path"])
                    or r10_replacements.get(row["path"])
                )
                if successor is not None:
                    self.assertEqual(
                        row["effective_length_bytes"],
                        successor["prior_length_bytes"],
                    )
                    self.assertEqual(
                        row["effective_sha256"],
                        successor["prior_sha256"],
                    )
                else:
                    body = (self.repo / row["path"]).read_bytes()
                    self.assertEqual(len(body), row["effective_length_bytes"])
                    self.assertEqual(
                        hashlib.sha256(body).hexdigest(),
                        row["effective_sha256"],
                    )
        authority = document["authority"]
        self.assertTrue(authority["strategy_parameters_changed"])
        self.assertTrue(authority["sizing_implementation_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual(
            "DISABLED_RESEARCH_ONLY",
            authority["swing_execution_authority"],
        )
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN",
            authority["live_money_execution"],
        )
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r6_source_binding_is_content_addressed_and_chained(self) -> None:
        path = self.repo / R6_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(
            content_sha256,
            document["integrity"]["content_sha256"],
        )
        self.assertEqual(
            f"sha256:{content_sha256}",
            document["integrity"]["content_address"],
        )
        predecessor = document["immutable_predecessor"]
        self.assertEqual(
            R5_SOURCE_BINDING_AMENDMENT_MANIFEST,
            predecessor["path"],
        )
        self.assertEqual(
            PINNED_R5_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R5_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        self.assertEqual(
            PINNED_R5_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(
                (self.repo / R5_SOURCE_BINDING_AMENDMENT_MANIFEST).read_bytes()
            ).hexdigest(),
        )
        r7_document = json.loads(
            (self.repo / R7_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r7_replacements = {row["path"]: row for row in r7_document["replacements"]}
        r8_document = json.loads(
            (self.repo / R8_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r8_replacements = {row["path"]: row for row in r8_document["replacements"]}
        r9_document = json.loads(
            (self.repo / R9_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r9_replacements = {row["path"]: row for row in r9_document["replacements"]}
        r10_document = json.loads(
            (self.repo / R10_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r10_replacements = {row["path"]: row for row in r10_document["replacements"]}
        for row in document["replacements"]:
            with self.subTest(path=row["path"]):
                successor = (
                    r7_replacements.get(row["path"])
                    or r8_replacements.get(row["path"])
                    or r9_replacements.get(row["path"])
                    or r10_replacements.get(row["path"])
                )
                if successor is not None:
                    self.assertEqual(
                        row["effective_length_bytes"],
                        successor["prior_length_bytes"],
                    )
                    self.assertEqual(
                        row["effective_sha256"],
                        successor["prior_sha256"],
                    )
                else:
                    body = (self.repo / row["path"]).read_bytes()
                    self.assertEqual(len(body), row["effective_length_bytes"])
                    self.assertEqual(
                        hashlib.sha256(body).hexdigest(),
                        row["effective_sha256"],
                    )
        authority = document["authority"]
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["sizing_implementation_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertTrue(authority["market_data_normalization_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN",
            authority["live_money_execution"],
        )
        normalization = document["normalization_contract"]
        self.assertEqual(
            "alpaca_omitted_bar_causal_normalization_v2",
            normalization["contract"],
        )
        self.assertFalse(normalization["sip_imputation_allowed"])
        self.assertFalse(normalization["imputed_candidate_anchor_allowed"])
        self.assertFalse(normalization["imputed_outcome_mark_allowed"])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r8_source_binding_is_content_addressed_and_chained(self) -> None:
        path = self.repo / R8_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(
            content_sha256,
            document["integrity"]["content_sha256"],
        )
        self.assertEqual(
            f"sha256:{content_sha256}",
            document["integrity"]["content_address"],
        )
        predecessor = document["immutable_predecessor"]
        self.assertEqual(
            R7_SOURCE_BINDING_AMENDMENT_MANIFEST,
            predecessor["path"],
        )
        self.assertEqual(
            PINNED_R7_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R7_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        self.assertEqual(
            PINNED_R7_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(
                (self.repo / R7_SOURCE_BINDING_AMENDMENT_MANIFEST).read_bytes()
            ).hexdigest(),
        )
        r9_document = json.loads(
            (self.repo / R9_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r9_replacements = {row["path"]: row for row in r9_document["replacements"]}
        r13_document = json.loads(
            (
                self.repo
                / "artifacts/baselines"
                / "strategy_v1_runtime_v9_source_amendment_20260804_r13.json"
            ).read_text(encoding="utf-8")
        )
        r13_replacements = {row["path"]: row for row in r13_document["replacements"]}
        self.assertEqual(
            {
                "alpaca_bot/cli.py",
                "alpaca_bot/autonomous_session.py",
                "alpaca_bot/percent_equity_risk.py",
                "alpaca_bot/production_risk.py",
                "alpaca_bot/autonomy_runtime.py",
                "tests/test_percent_equity_risk.py",
            },
            {row["path"] for row in document["replacements"]},
        )
        for row in document["replacements"]:
            with self.subTest(path=row["path"]):
                successor = r9_replacements.get(row["path"]) or (
                    r13_replacements.get(row["path"])
                )
                if successor is not None:
                    self.assertEqual(
                        row["effective_length_bytes"],
                        successor["prior_length_bytes"],
                    )
                    self.assertEqual(
                        row["effective_sha256"],
                        successor["prior_sha256"],
                    )
                else:
                    body = (self.repo / row["path"]).read_bytes()
                    self.assertEqual(len(body), row["effective_length_bytes"])
                    self.assertEqual(
                        hashlib.sha256(body).hexdigest(),
                        row["effective_sha256"],
                    )
        authority = document["authority"]
        self.assertFalse(authority["recovery_composition_changed"])
        self.assertTrue(authority["execution_authority_expanded"])
        self.assertEqual(
            "REGISTERED_PAPER_ONLY",
            authority["swing_execution_authority"],
        )
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN",
            authority["live_money_execution"],
        )
        swing = document["swing_execution_contract"]
        self.assertEqual("swing_", swing["run_id_prefix"])
        self.assertEqual("day", swing["time_in_force"])
        self.assertTrue(swing["day_exposure_excludes_swing"])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r10_source_binding_is_content_addressed_and_chained(self) -> None:
        path = self.repo / R10_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(content_sha256, document["integrity"]["content_sha256"])
        self.assertEqual(
            f"sha256:{content_sha256}",
            document["integrity"]["content_address"],
        )
        predecessor = document["immutable_predecessor"]
        self.assertEqual(R9_SOURCE_BINDING_AMENDMENT_MANIFEST, predecessor["path"])
        self.assertEqual(
            PINNED_R9_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R9_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        self.assertEqual(
            {
                "alpaca_bot/autonomous_session.py",
                "alpaca_bot/autonomy_runtime.py",
                "alpaca_bot/production_session_engine.py",
            },
            {row["path"] for row in document["replacements"]},
        )
        successor_replacements = {}
        for successor_path in (
            R11_SOURCE_BINDING_AMENDMENT_MANIFEST,
            R12_SOURCE_BINDING_AMENDMENT_MANIFEST,
            R13_SOURCE_BINDING_AMENDMENT_MANIFEST,
            R14_SOURCE_BINDING_AMENDMENT_MANIFEST,
            R15_SOURCE_BINDING_AMENDMENT_MANIFEST,
            R16_SOURCE_BINDING_AMENDMENT_MANIFEST,
            SOURCE_BINDING_AMENDMENT_MANIFEST,
            R18_SOURCE_BINDING_AMENDMENT_MANIFEST,
        ):
            successor_document = json.loads(
                (self.repo / successor_path).read_text(encoding="utf-8")
            )
            for successor_row in successor_document["replacements"]:
                successor_replacements.setdefault(successor_row["path"], successor_row)
        for row in document["replacements"]:
            with self.subTest(path=row["path"]):
                successor = successor_replacements.get(row["path"])
                if successor is not None:
                    self.assertEqual(
                        row["effective_length_bytes"],
                        successor["prior_length_bytes"],
                    )
                    self.assertEqual(
                        row["effective_sha256"],
                        successor["prior_sha256"],
                    )
                else:
                    body = (self.repo / row["path"]).read_bytes()
                    self.assertEqual(len(body), row["effective_length_bytes"])
                    self.assertEqual(
                        hashlib.sha256(body).hexdigest(),
                        row["effective_sha256"],
                    )
        authority = document["authority"]
        self.assertFalse(authority["market_data_normalization_changed"])
        self.assertFalse(authority["causal_timestamp_semantics_changed"])
        self.assertTrue(authority["quote_completability_selection_changed"])
        self.assertTrue(authority["bounded_data_expiry_relock_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN",
            authority["live_money_execution"],
        )
        contract = document["quote_completability_contract"]
        self.assertTrue(contract["fresh_quote_required_at_lock"])
        self.assertTrue(contract["admitting_quote_event_id_recorded"])
        self.assertTrue(contract["missing_or_stale_expiry_releases_at_most_once"])
        self.assertTrue(contract["second_expiry_terminal"])
        self.assertEqual("NONE", contract["price_or_gate_expiry_retry_authority"])
        self.assertEqual(0, contract["broker_construction_during_scan"])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r11_source_binding_is_content_addressed_and_chained(self) -> None:
        path = self.repo / R11_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(content_sha256, document["integrity"]["content_sha256"])
        self.assertEqual(
            f"sha256:{content_sha256}",
            document["integrity"]["content_address"],
        )
        predecessor = document["immutable_predecessor"]
        self.assertEqual(R10_SOURCE_BINDING_AMENDMENT_MANIFEST, predecessor["path"])
        self.assertEqual(
            PINNED_R10_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R10_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        self.assertEqual(
            {"alpaca_bot/autonomy_runtime.py"},
            {row["path"] for row in document["replacements"]},
        )
        row = document["replacements"][0]
        successor = json.loads(
            (self.repo / R12_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )["replacements"][0]
        self.assertEqual(row["effective_length_bytes"], successor["prior_length_bytes"])
        self.assertEqual(row["effective_sha256"], successor["prior_sha256"])
        authority = document["authority"]
        self.assertTrue(authority["nightly_capture_orchestration_changed"])
        self.assertTrue(authority["scheduled_evolution_fallback_changed"])
        self.assertFalse(authority["market_data_normalization_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual("NO_EDGE_CLAIM", authority["strategy_edge"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money_execution"])
        contract = document["nightly_research_recovery_contract"]
        self.assertTrue(contract["same_day_requires_official_close"])
        self.assertTrue(contract["verification_uses_post_capture_cutoff"])
        self.assertTrue(contract["failure_reasons_are_sanitized_literals"])
        self.assertTrue(contract["incomplete_night_uses_library_only"])
        self.assertEqual("FORBIDDEN", contract["nightly_holdout_access"])
        self.assertFalse(contract["evolution_failure_blocks_trading"])
        self.assertEqual(0, contract["broker_construction"])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r12_source_binding_seals_machine_policy_and_effective_runtime(
        self,
    ) -> None:
        path = self.repo / R12_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(content_sha256, document["integrity"]["content_sha256"])
        predecessor = document["immutable_predecessor"]
        self.assertEqual(R11_SOURCE_BINDING_AMENDMENT_MANIFEST, predecessor["path"])
        self.assertEqual(
            PINNED_R11_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R11_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        row = document["replacements"][0]
        successor = json.loads(
            (self.repo / R13_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        successor_runtime = next(
            item
            for item in successor["replacements"]
            if item["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            row["effective_length_bytes"],
            successor_runtime["prior_length_bytes"],
        )
        self.assertEqual(row["effective_sha256"], successor_runtime["prior_sha256"])
        authority = document["authority"]
        self.assertTrue(authority["machine_evidence_authority_configured"])
        self.assertTrue(authority["automatic_paper_canary_registration"])
        self.assertEqual(1, authority["maximum_active_paper_challengers"])
        self.assertEqual(
            "NONE_STAGE_1", authority["strategy_data_interpreter_authority"]
        )
        self.assertFalse(authority["execution_authority_expanded"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money_execution"])
        self.assertTrue(document["brain_contract"]["governance_transition_hook"])
        self.assertEqual(4, len(document["phase8_framework_bindings"]))
        successor_bindings = {
            item["path"]: item
            for item in successor["phase8_stage2_framework_bindings"]
            if item["prior_length_bytes"] is not None
        }
        r14_successor = json.loads(
            (self.repo / R14_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        for item in r14_successor["phase8_framework_successor_bindings"]:
            if item["prior_length_bytes"] is not None:
                successor_bindings.setdefault(item["path"], item)
        for binding in document["phase8_framework_bindings"]:
            if binding["path"] in successor_bindings:
                successor_binding = successor_bindings[binding["path"]]
                self.assertEqual(
                    binding["length_bytes"],
                    successor_binding["prior_length_bytes"],
                )
                self.assertEqual(binding["sha256"], successor_binding["prior_sha256"])
            else:
                body = (self.repo / binding["path"]).read_bytes()
                self.assertEqual(
                    body,
                    load_latest_current_bound_file(
                        repository_root=self.repo,
                        relative_path=binding["path"],
                    ),
                )
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r13_source_binding_seals_grammar_operator_and_lf_predecessor(self) -> None:
        path = self.repo / R13_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        self.assertNotIn(b"\r\n", raw)
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        self.assertEqual(
            hashlib.sha256(
                json.dumps(
                    material,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest(),
            document["integrity"]["content_sha256"],
        )
        predecessor = document["immutable_predecessor"]
        self.assertEqual(R12_SOURCE_BINDING_AMENDMENT_MANIFEST, predecessor["path"])
        self.assertEqual(
            PINNED_R12_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R12_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        r12_raw = (self.repo / R12_SOURCE_BINDING_AMENDMENT_MANIFEST).read_bytes()
        self.assertEqual(
            PINNED_R12_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(r12_raw.replace(b"\r\n", b"\n")).hexdigest(),
        )
        self.assertEqual(
            "SEALED_ARENA_ONLY_GRAMMAR_INTERPRETER_V1",
            document["authority"]["strategy_data_interpreter_authority"],
        )
        self.assertEqual(
            "EXPLICIT_HUMAN_ACTION_ONLY",
            document["external_operator_contract"]["draft_activation"],
        )
        self.assertFalse(document["external_operator_contract"]["source_auto_apply"])
        self.assertGreaterEqual(len(document["phase8_stage2_framework_bindings"]), 10)
        r16_document = json.loads(
            (self.repo / R16_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r16_successors = {
            row["path"]: row
            for row in r16_document["phase8_stage2_framework_successor_bindings"]
        }
        r18_document = json.loads(
            (self.repo / R18_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r18_successors = {
            row["path"]: row
            for row in r18_document["phase8_stage2_framework_successor_bindings"]
        }
        r20_document = json.loads(
            (self.repo / R20_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r20_replacements = {row["path"]: row for row in r20_document["replacements"]}
        r23_document = json.loads(
            (self.repo / R23_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r23_replacements = {row["path"]: row for row in r23_document["replacements"]}
        r23_framework = {
            row["path"]: row
            for row in r23_document["phase8_stage2_framework_successor_bindings"]
        }
        current_document = json.loads(
            (self.repo / CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        current_bound = {
            row["path"]: row for row in current_document["bound_files"]
        }
        for binding in document["phase8_stage2_framework_bindings"]:
            effective = r16_successors.get(binding["path"], binding)
            if effective is not binding:
                self.assertEqual(
                    binding["length_bytes"], effective["prior_length_bytes"]
                )
                self.assertEqual(binding["sha256"], effective["prior_sha256"])
            downstream = r18_successors.get(binding["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["length_bytes"], downstream["prior_length_bytes"]
                )
                self.assertEqual(effective["sha256"], downstream["prior_sha256"])
                effective = downstream
            body = (self.repo / binding["path"]).read_bytes()
            final = current_bound.get(binding["path"])
            head = r20_replacements.get(binding["path"])
            if head is not None:
                self.assertEqual(effective["length_bytes"], head["prior_length_bytes"])
                self.assertEqual(effective["sha256"], head["prior_sha256"])
                successor = r23_replacements.get(binding["path"])
                if successor is not None:
                    self.assertEqual(
                        head["effective_length_bytes"],
                        successor["prior_length_bytes"],
                    )
                    self.assertEqual(
                        head["effective_sha256"], successor["prior_sha256"]
                    )
                    head = successor
                if final is not None:
                    self.assertEqual(len(body), final["length_bytes"])
                    self.assertEqual(hashlib.sha256(body).hexdigest(), final["sha256"])
                else:
                    self.assertEqual(len(body), head["effective_length_bytes"])
                    self.assertEqual(
                        hashlib.sha256(body).hexdigest(), head["effective_sha256"]
                    )
            else:
                successor = r23_framework.get(binding["path"])
                if successor is not None:
                    self.assertEqual(
                        effective["length_bytes"], successor["prior_length_bytes"]
                    )
                    self.assertEqual(effective["sha256"], successor["prior_sha256"])
                    if final is not None:
                        self.assertEqual(len(body), final["length_bytes"])
                        self.assertEqual(
                            hashlib.sha256(body).hexdigest(), final["sha256"]
                        )
                    else:
                        self.assertEqual(len(body), successor["effective_length_bytes"])
                        self.assertEqual(
                            hashlib.sha256(body).hexdigest(),
                            successor["effective_sha256"],
                        )
                else:
                    current = final if final is not None else effective
                    length_key = "length_bytes"
                    sha_key = "sha256"
                    self.assertEqual(len(body), current[length_key])
                    self.assertEqual(hashlib.sha256(body).hexdigest(), current[sha_key])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r14_source_binding_seals_session_resilience_and_lf_predecessor(
        self,
    ) -> None:
        path = self.repo / R14_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        self.assertNotIn(b"\r\n", raw)
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        self.assertEqual(
            hashlib.sha256(
                json.dumps(
                    material,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest(),
            document["integrity"]["content_sha256"],
        )
        predecessor = document["immutable_predecessor"]
        self.assertEqual(R13_SOURCE_BINDING_AMENDMENT_MANIFEST, predecessor["path"])
        self.assertEqual(
            PINNED_R13_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R13_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        contract = document["phase9_session_resilience_contract"]
        self.assertEqual(4, contract["maximum_symbol_locks"])
        self.assertTrue(contract["one_lock_per_symbol"])
        self.assertFalse(contract["expired_symbol_can_relock"])
        self.assertEqual(3, contract["maximum_infrastructure_attempts"])
        self.assertEqual([0.25, 0.5], contract["retry_backoff_seconds"])
        self.assertEqual(
            ["STACK_FACTORY", "DECISION_FENCE", "RISK_SNAPSHOT", "SIZING"],
            contract["retry_steps"],
        )
        self.assertFalse(contract["candidate_or_quote_refresh_on_retry"])
        self.assertFalse(contract["exception_messages_recorded"])
        self.assertFalse(contract["controller_trip_on_classified_transient"])
        replacements = {row["path"]: row for row in document["replacements"]}
        r15_document = json.loads(
            (self.repo / R15_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r15_replacements = {row["path"]: row for row in r15_document["replacements"]}
        r16_document = json.loads(
            (self.repo / R16_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r16_replacements = {row["path"]: row for row in r16_document["replacements"]}
        r17_document = json.loads(
            (self.repo / SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(encoding="utf-8")
        )
        r17_replacements = {row["path"]: row for row in r17_document["replacements"]}
        r18_document = json.loads(
            (self.repo / R18_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r18_replacements = {row["path"]: row for row in r18_document["replacements"]}
        r19_document = json.loads(
            (self.repo / R19_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r19_replacements = {row["path"]: row for row in r19_document["replacements"]}
        r20_document = json.loads(
            (self.repo / R20_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r20_replacements = {row["path"]: row for row in r20_document["replacements"]}
        r21_document = json.loads(
            (self.repo / R21_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r21_replacements = {row["path"]: row for row in r21_document["replacements"]}
        r22_document = json.loads(
            (self.repo / R22_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r22_replacements = {row["path"]: row for row in r22_document["replacements"]}
        r23_document = json.loads(
            (self.repo / R23_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r23_replacements = {row["path"]: row for row in r23_document["replacements"]}
        for relative in (
            "alpaca_bot/autonomous_session.py",
            "tests/test_autonomous_session.py",
            "alpaca_bot/autonomy_runtime.py",
        ):
            effective = replacements[relative]
            successor = r15_replacements.get(relative)
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r16_replacements.get(relative)
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r17_replacements.get(relative)
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r18_replacements.get(relative)
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r19_replacements.get(relative)
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r20_replacements.get(relative)
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r21_replacements.get(relative)
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r22_replacements.get(relative)
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r23_replacements.get(relative)
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            self.assert_latest_bound_file_matches(relative)
        framework = document["phase8_framework_successor_bindings"][0]
        brain_successor = next(
            row
            for row in r23_document["phase8_stage2_framework_successor_bindings"]
            if row["path"] == framework["path"]
        )
        self.assertEqual(
            framework["length_bytes"], brain_successor["prior_length_bytes"]
        )
        self.assertEqual(framework["sha256"], brain_successor["prior_sha256"])
        self.assert_latest_bound_file_matches(framework["path"])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r14_source_binding_rejects_resealed_tamper_and_broken_lineage(
        self,
    ) -> None:
        def reseal(document: dict[str, object]) -> None:
            material = {
                key: value for key, value in document.items() if key != "integrity"
            }
            content_sha256 = hashlib.sha256(
                json.dumps(
                    material,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest()
            integrity = document["integrity"]
            assert isinstance(integrity, dict)
            integrity["content_sha256"] = content_sha256
            integrity["content_address"] = f"sha256:{content_sha256}"

        mutators = {
            "authority_expansion": lambda document: document["authority"].__setitem__(
                "execution_authority_expanded", True
            ),
            "predecessor_hash": lambda document: document[
                "immutable_predecessor"
            ].__setitem__("content_sha256", "0" * 64),
            "source_prior_hash": lambda document: document["replacements"][
                0
            ].__setitem__("prior_sha256", "0" * 64),
            "retry_attempt_expansion": lambda document: document[
                "phase9_session_resilience_contract"
            ].__setitem__("maximum_infrastructure_attempts", 4),
            "framework_hash": lambda document: document[
                "phase8_framework_successor_bindings"
            ][0].__setitem__("sha256", "0" * 64),
        }
        for name, mutate in mutators.items():
            with self.subTest(name=name):
                copied_root = self.copy_source_binding_repository(f"tampered-{name}")
                amendment = copied_root / R14_SOURCE_BINDING_AMENDMENT_MANIFEST
                document = json.loads(amendment.read_text(encoding="utf-8"))
                mutate(document)
                reseal(document)
                amendment.write_text(
                    json.dumps(document, indent=2) + "\n",
                    encoding="utf-8",
                    newline="\n",
                )
                with self.assertRaisesRegex(
                    TrustedRuntimeError,
                    "integrity|lineage|invalid|differs|predecessor|changed",
                ):
                    load_frozen_strategy_manifest_binding(repository_root=copied_root)
        copied_root = self.copy_source_binding_repository("tampered-r3-predecessor")
        predecessor_path = copied_root / R3_SOURCE_BINDING_AMENDMENT_MANIFEST
        predecessor_document = json.loads(predecessor_path.read_text(encoding="utf-8"))
        predecessor_document["authority"]["risk_policy_changed"] = True
        reseal(predecessor_document)
        predecessor_path.write_text(
            json.dumps(predecessor_document, indent=2) + "\n",
            encoding="utf-8",
            newline="\n",
        )
        with self.assertRaisesRegex(
            TrustedRuntimeError, "integrity|predecessor|changed"
        ):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r15_source_binding_seals_market_data_incident_repair(self) -> None:
        path = self.repo / R15_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        self.assertNotIn(b"\r\n", raw)
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(content_sha256, document["integrity"]["content_sha256"])
        predecessor = document["immutable_predecessor"]
        self.assertEqual(R14_SOURCE_BINDING_AMENDMENT_MANIFEST, predecessor["path"])
        self.assertEqual(
            PINNED_R14_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R14_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        self.assertEqual(
            "HUMAN_AUTHORIZED_MARKET_DATA_INCIDENT_REPAIR",
            document["approval_origin"],
        )
        self.assertTrue(document["authority"]["paper_only"])
        self.assertFalse(document["authority"]["strategy_parameters_changed"])
        self.assertFalse(document["authority"]["risk_policy_changed"])
        self.assertFalse(document["authority"]["execution_authority_expanded"])
        self.assertFalse(document["authority"]["production_symbol_universe_changed"])
        contract = document["market_data_incident_repair_contract"]
        self.assertEqual("INCLUSIVE", contract["provider_end_parameter_semantics"])
        self.assertEqual(
            "LATEST_DEFINITELY_CLOSED_INTERVAL",
            contract["adapter_request_end_semantics"],
        )
        self.assertEqual(1, contract["inclusive_end_adjustment_microseconds"])
        self.assertEqual(
            "alpaca_bot/session_market_stream.py",
            contract["unbound_companion_repair_path"],
        )
        self.assertTrue(contract["post_fetch_buffer_read_uses_batch_completion"])
        self.assertTrue(contract["closed_bar_validation_preserved"])
        self.assertTrue(contract["timestamp_integrity_validation_preserved"])
        companion = document["companion_bindings"][0]
        self.assertEqual("alpaca_bot/session_market_stream.py", companion["path"])
        self.assertEqual(63688, companion["prior_length_bytes"])
        self.assertEqual(
            "e7d671d968c58e92aaa0ce8b8cca29fae73cf514212ee3dd2ec0dab287e88de3",
            companion["prior_sha256"],
        )
        self.assert_latest_bound_file_matches(companion["path"])
        self.assertEqual(
            [
                "alpaca_bot/market_data_adapter.py",
                "alpaca_bot/autonomy_runtime.py",
            ],
            [row["path"] for row in document["replacements"]],
        )
        r16_document = json.loads(
            (self.repo / R16_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r16_replacements = {row["path"]: row for row in r16_document["replacements"]}
        r17_document = json.loads(
            (self.repo / SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(encoding="utf-8")
        )
        r17_replacements = {row["path"]: row for row in r17_document["replacements"]}
        r18_document = json.loads(
            (self.repo / R18_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r18_replacements = {row["path"]: row for row in r18_document["replacements"]}
        r19_document = json.loads(
            (self.repo / R19_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r19_replacements = {row["path"]: row for row in r19_document["replacements"]}
        r20_document = json.loads(
            (self.repo / R20_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r20_replacements = {row["path"]: row for row in r20_document["replacements"]}
        r21_document = json.loads(
            (self.repo / R21_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r21_replacements = {row["path"]: row for row in r21_document["replacements"]}
        r22_document = json.loads(
            (self.repo / R22_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r22_replacements = {row["path"]: row for row in r22_document["replacements"]}
        r23_document = json.loads(
            (self.repo / R23_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r23_replacements = {row["path"]: row for row in r23_document["replacements"]}
        for row in document["replacements"]:
            effective = r16_replacements.get(row["path"], row)
            if effective is not row:
                self.assertEqual(
                    row["effective_length_bytes"], effective["prior_length_bytes"]
                )
                self.assertEqual(row["effective_sha256"], effective["prior_sha256"])
            downstream = r17_replacements.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r18_replacements.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r19_replacements.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r20_replacements.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r21_replacements.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r22_replacements.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r23_replacements.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            self.assert_latest_bound_file_matches(row["path"], legacy=effective)
        self.assertEqual(
            [".env", "x application.txt", "runtime/"],
            document["private_material"]["excluded_paths"],
        )
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r17_source_binding_rejects_missing_head(self) -> None:
        copied_root = self.copy_source_binding_repository("missing-r17")
        (copied_root / SOURCE_BINDING_AMENDMENT_MANIFEST).unlink()
        with self.assertRaisesRegex(TrustedRuntimeError, "unavailable"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r15_source_binding_rejects_resealed_tamper(self) -> None:
        def reseal(document: dict[str, object]) -> None:
            material = {
                key: value for key, value in document.items() if key != "integrity"
            }
            content_sha256 = hashlib.sha256(
                json.dumps(
                    material,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest()
            integrity = document["integrity"]
            assert isinstance(integrity, dict)
            integrity["content_sha256"] = content_sha256
            integrity["content_address"] = f"sha256:{content_sha256}"

        mutators = {
            "approval": lambda document: document.__setitem__(
                "approval_origin", "AUTONOMOUS"
            ),
            "paper_only": lambda document: document["authority"].__setitem__(
                "paper_only", False
            ),
            "strategy_change": lambda document: document["authority"].__setitem__(
                "strategy_parameters_changed", True
            ),
            "inclusive_adjustment": lambda document: document[
                "market_data_incident_repair_contract"
            ].__setitem__("inclusive_end_adjustment_microseconds", 2),
            "private_exclusion": lambda document: document[
                "private_material"
            ].__setitem__("excluded_paths", [".env"]),
            "companion_hash": lambda document: document["companion_bindings"][
                0
            ].__setitem__("effective_sha256", "0" * 64),
            "row_prior": lambda document: document["replacements"][0].__setitem__(
                "prior_sha256", "0" * 64
            ),
            "row_order": lambda document: document["replacements"].reverse(),
        }
        for name, mutate in mutators.items():
            with self.subTest(name=name):
                copied_root = self.copy_source_binding_repository(f"r15-{name}")
                amendment = copied_root / R15_SOURCE_BINDING_AMENDMENT_MANIFEST
                document = json.loads(amendment.read_text(encoding="utf-8"))
                mutate(document)
                reseal(document)
                amendment.write_text(
                    json.dumps(document, indent=2) + "\n",
                    encoding="utf-8",
                    newline="\n",
                )
                with self.assertRaisesRegex(
                    TrustedRuntimeError,
                    "integrity|invalid|order|lineage|differs|predecessor|changed",
                ):
                    load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r15_source_binding_rejects_broken_predecessor(self) -> None:
        copied_root = self.copy_source_binding_repository("r15-broken-predecessor")
        predecessor = copied_root / R14_SOURCE_BINDING_AMENDMENT_MANIFEST
        predecessor.write_bytes(predecessor.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            TrustedRuntimeError, "integrity|predecessor|changed"
        ):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r15_source_binding_rejects_effective_source_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("r15-source-drift")
        adapter = copied_root / "alpaca_bot" / "market_data_adapter.py"
        adapter.write_bytes(adapter.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r15_source_binding_rejects_companion_source_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("r15-companion-drift")
        companion = copied_root / "alpaca_bot" / "session_market_stream.py"
        companion.write_bytes(companion.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r16_source_binding_seals_overnight_learning_repair(self) -> None:
        path = self.repo / R16_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        self.assertNotIn(b"\r\n", raw)
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(content_sha256, document["integrity"]["content_sha256"])
        self.assertNotIn("approval_timestamp_utc", document)
        predecessor = document["immutable_predecessor"]
        self.assertEqual(R15_SOURCE_BINDING_AMENDMENT_MANIFEST, predecessor["path"])
        self.assertEqual(
            PINNED_R15_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R15_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        self.assertEqual(
            "HUMAN_AUTHORIZED_OVERNIGHT_LEARNING_PIPELINE_REPAIR",
            document["approval_origin"],
        )
        authority = document["authority"]
        self.assertTrue(authority["paper_only"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money_execution"])
        self.assertEqual("NO_TRADE", authority["no_trade_fallback"])
        self.assertEqual("NONE", authority["runtime_git_authority"])
        self.assertEqual("NONE", authority["runtime_source_authority"])
        self.assertFalse(authority["source_auto_apply"])
        self.assertEqual(
            "EXPLICIT_HUMAN_ACTION_ONLY", authority["framework_activation"]
        )
        contract = document["overnight_learning_pipeline_repair_contract"]
        self.assertEqual([900, 300], contract["capture_history_deadlines_seconds"])
        self.assertEqual(60, contract["capture_process_timeout_grace_seconds"])
        self.assertEqual(1, contract["historical_catchup"]["maximum_gap_symbols"])
        self.assertEqual(
            1, contract["historical_catchup"]["maximum_provider_calls_per_run"]
        )
        self.assertEqual(10, contract["minimum_complete_session_gate"])
        self.assertFalse(contract["minimum_complete_session_gate_changed"])
        normalization = contract["cross_date_calendar_normalization"]
        self.assertTrue(normalization["same_date_exact_calendar_identity_required"])
        self.assertEqual(
            "DATE_RANGE_CALENDAR_IDENTITY_ONLY",
            normalization["cross_date_excluded_identity"],
        )
        for exact_key in (
            "capture_contract_exact",
            "availability_contract_exact",
            "feature_contract_exact",
            "implementation_contract_exact",
        ):
            self.assertTrue(normalization[exact_key])
        framework = document["phase8_stage2_framework_successor_bindings"]
        self.assertEqual(
            ["alpaca_bot/brain_operator.py"], [row["path"] for row in framework]
        )
        companion_paths = [row["path"] for row in document["companion_bindings"]]
        self.assertEqual(
            [
                "alpaca_bot/automated_research.py",
                "alpaca_bot/draft_approvals.py",
                "alpaca_bot/evolution/real_data.py",
                "alpaca_bot/status_monitor.py",
                "ops/autonomy/run_brain_operator.ps1",
                "docs/BRAIN_OPERATOR_RUNBOOK.md",
            ],
            companion_paths,
        )
        self.assertNotIn("alpaca_bot/evolution/scheduled.py", companion_paths)
        r17_document = json.loads(
            (self.repo / SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(encoding="utf-8")
        )
        r17_companions = {
            row["path"]: row for row in r17_document["companion_bindings"]
        }
        r19_document = json.loads(
            (self.repo / R19_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r19_companions = {
            row["path"]: row for row in r19_document["companion_bindings"]
        }
        r20_document = json.loads(
            (self.repo / R20_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r20_companions = {
            row["path"]: row for row in r20_document["companion_bindings"]
        }
        r21_document = json.loads(
            (self.repo / R21_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r21_companions = {
            row["path"]: row for row in r21_document["companion_bindings"]
        }
        r22_document = json.loads(
            (self.repo / R22_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r22_companions = {
            row["path"]: row for row in r22_document["companion_bindings"]
        }
        r23_document = json.loads(
            (self.repo / R23_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r23_successors = {
            row["path"]: row
            for group in (
                "companion_successor_bindings",
                "phase8_stage2_framework_successor_bindings",
            )
            for row in r23_document[group]
        }
        for row in [*framework, *document["companion_bindings"]]:
            effective = r17_companions.get(row["path"], row)
            downstream = r19_companions.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r20_companions.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r21_companions.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r22_companions.get(row["path"])
            if downstream is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    downstream["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], downstream["prior_sha256"]
                )
                effective = downstream
            downstream = r23_successors.get(row["path"])
            if downstream is not None:
                current_length = (
                    effective["effective_length_bytes"]
                    if "effective_length_bytes" in effective
                    else effective["length_bytes"]
                )
                current_sha256 = (
                    effective["effective_sha256"]
                    if "effective_sha256" in effective
                    else effective["sha256"]
                )
                self.assertEqual(current_length, downstream["prior_length_bytes"])
                self.assertEqual(current_sha256, downstream["prior_sha256"])
                effective = downstream
            self.assert_latest_bound_file_matches(row["path"], legacy=effective)
        self.assertEqual(
            ["alpaca_bot/autonomy_runtime.py"],
            [row["path"] for row in document["replacements"]],
        )
        runtime_row = document["replacements"][0]
        runtime_row = r17_document["replacements"][0]
        r18_document = json.loads(
            (self.repo / R18_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        runtime_row = next(
            row
            for row in r18_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        r19_runtime_row = r19_document["replacements"][0]
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r19_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r19_runtime_row["prior_sha256"]
        )
        runtime_row = r19_runtime_row
        r20_runtime_row = next(
            row
            for row in r20_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r20_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r20_runtime_row["prior_sha256"]
        )
        runtime_row = r20_runtime_row
        r21_runtime_row = next(
            row
            for row in r21_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r21_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r21_runtime_row["prior_sha256"]
        )
        runtime_row = r21_runtime_row
        r22_runtime_row = next(
            row
            for row in r22_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r22_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r22_runtime_row["prior_sha256"]
        )
        runtime_row = r22_runtime_row
        r23_runtime_row = next(
            row
            for row in r23_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r23_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r23_runtime_row["prior_sha256"]
        )
        runtime_row = r23_runtime_row
        self.assert_latest_bound_file_matches(runtime_row["path"])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r16_source_binding_rejects_resealed_tamper(self) -> None:
        def reseal(document: dict[str, object]) -> None:
            material = {
                key: value for key, value in document.items() if key != "integrity"
            }
            content_sha256 = hashlib.sha256(
                json.dumps(
                    material,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest()
            integrity = document["integrity"]
            assert isinstance(integrity, dict)
            integrity["content_sha256"] = content_sha256
            integrity["content_address"] = f"sha256:{content_sha256}"

        mutators = {
            "approval": lambda document: document.__setitem__(
                "approval_origin", "AUTONOMOUS"
            ),
            "source_authority": lambda document: document["authority"].__setitem__(
                "runtime_source_authority", "WRITE"
            ),
            "gate_weakening": lambda document: document[
                "overnight_learning_pipeline_repair_contract"
            ].__setitem__("minimum_complete_session_gate", 9),
            "calendar_weakening": lambda document: document[
                "overnight_learning_pipeline_repair_contract"
            ]["cross_date_calendar_normalization"].__setitem__(
                "implementation_contract_exact", False
            ),
            "framework_hash": lambda document: document[
                "phase8_stage2_framework_successor_bindings"
            ][0].__setitem__("sha256", "0" * 64),
            "companion_hash": lambda document: document["companion_bindings"][
                0
            ].__setitem__("effective_sha256", "0" * 64),
            "scheduled_successor": lambda document: document["companion_bindings"][
                0
            ].__setitem__("path", "alpaca_bot/evolution/scheduled.py"),
            "replacement_prior": lambda document: document["replacements"][
                0
            ].__setitem__("prior_sha256", "0" * 64),
        }
        for name, mutate in mutators.items():
            with self.subTest(name=name):
                copied_root = self.copy_source_binding_repository(f"r16-{name}")
                amendment = copied_root / R16_SOURCE_BINDING_AMENDMENT_MANIFEST
                document = json.loads(amendment.read_text(encoding="utf-8"))
                mutate(document)
                reseal(document)
                amendment.write_text(
                    json.dumps(document, indent=2) + "\n",
                    encoding="utf-8",
                    newline="\n",
                )
                with self.assertRaisesRegex(
                    TrustedRuntimeError,
                    "integrity|invalid|differs|count|unavailable|predecessor|changed",
                ):
                    load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r16_source_binding_rejects_broken_predecessor(self) -> None:
        copied_root = self.copy_source_binding_repository("r16-broken-predecessor")
        predecessor = copied_root / R15_SOURCE_BINDING_AMENDMENT_MANIFEST
        predecessor.write_bytes(predecessor.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            TrustedRuntimeError, "integrity|predecessor|changed"
        ):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r16_source_binding_rejects_effective_source_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("r16-source-drift")
        runtime_source = copied_root / "alpaca_bot" / "autonomy_runtime.py"
        runtime_source.write_bytes(runtime_source.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r16_source_binding_rejects_framework_source_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("r16-framework-drift")
        framework = copied_root / "alpaca_bot" / "brain_operator.py"
        framework.write_bytes(framework.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r16_source_binding_rejects_companion_source_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("r16-companion-drift")
        companion = copied_root / "alpaca_bot" / "automated_research.py"
        companion.write_bytes(companion.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r17_source_binding_seals_authorized_fix(self) -> None:
        path = self.repo / SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        self.assertNotIn(b"\r\n", raw)
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(content_sha256, document["integrity"]["content_sha256"])
        predecessor = document["immutable_predecessor"]
        self.assertEqual(R16_SOURCE_BINDING_AMENDMENT_MANIFEST, predecessor["path"])
        self.assertEqual(
            PINNED_R16_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_R16_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            predecessor["content_sha256"],
        )
        self.assertEqual("HUMAN_AUTHORIZED_FIX", document["approval_origin"])
        self.assertEqual("2026-08-12T14:16:31Z", document["approval_timestamp_utc"])
        authority = document["authority"]
        self.assertTrue(authority["paper_only"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money_execution"])
        self.assertFalse(authority["strategy_parameters_changed"])
        self.assertFalse(authority["risk_policy_changed"])
        self.assertFalse(authority["execution_authority_expanded"])
        contract = document["historical_catchup_and_market_transport_repair_contract"]
        self.assertEqual(1, contract["maximum_provider_calls_per_run"])
        self.assertTrue(
            contract["deterministic_normalization_or_data_quality_failure_terminal"]
        )
        self.assertTrue(contract["transient_provider_timeout_or_failed_safe_retryable"])
        self.assertTrue(contract["decimal_scale_only_duplicate_is_semantically_equal"])
        self.assertTrue(contract["first_observed_provider_record_preserved"])
        self.assertTrue(
            contract["timestamp_symbol_feed_or_ohlcv_difference_remains_conflict"]
        )
        self.assertTrue(
            contract["status_monitor_inherits_canonical_fail_closed_brain_projection"]
        )
        self.assertFalse(
            contract["data_quality_homogeneity_holdout_promotion_gates_changed"]
        )
        self.assertEqual(
            [
                "alpaca_bot/automated_research.py",
                "alpaca_bot/evolution/real_data.py",
                "alpaca_bot/session_market_stream.py",
                "alpaca_bot/status_monitor.py",
            ],
            [row["path"] for row in document["companion_bindings"]],
        )
        r19_document = json.loads(
            (self.repo / R19_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r19_companions = {
            row["path"]: row for row in r19_document["companion_bindings"]
        }
        r20_document = json.loads(
            (self.repo / R20_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r20_companions = {
            row["path"]: row for row in r20_document["companion_bindings"]
        }
        r21_document = json.loads(
            (self.repo / R21_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r21_companions = {
            row["path"]: row for row in r21_document["companion_bindings"]
        }
        r22_document = json.loads(
            (self.repo / R22_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r22_companions = {
            row["path"]: row for row in r22_document["companion_bindings"]
        }
        r23_document = json.loads(
            (self.repo / R23_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r23_companions = {
            row["path"]: row for row in r23_document["companion_successor_bindings"]
        }
        for row in document["companion_bindings"]:
            effective = r19_companions.get(row["path"], row)
            if effective is not row:
                self.assertEqual(
                    row["effective_length_bytes"],
                    effective["prior_length_bytes"],
                )
                self.assertEqual(row["effective_sha256"], effective["prior_sha256"])
            successor = r20_companions.get(row["path"])
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r21_companions.get(row["path"])
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r22_companions.get(row["path"])
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r23_companions.get(row["path"])
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            self.assert_latest_bound_file_matches(row["path"])
        self.assertEqual(
            ["alpaca_bot/autonomy_runtime.py"],
            [row["path"] for row in document["replacements"]],
        )
        runtime_row = document["replacements"][0]
        r18_document = json.loads(
            (self.repo / R18_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r18_runtime_row = next(
            row
            for row in r18_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r18_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r18_runtime_row["prior_sha256"]
        )
        runtime_row = r18_runtime_row
        r19_runtime_row = r19_document["replacements"][0]
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r19_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r19_runtime_row["prior_sha256"]
        )
        runtime_row = r19_runtime_row
        r20_runtime_row = next(
            row
            for row in r20_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r20_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r20_runtime_row["prior_sha256"]
        )
        runtime_row = r20_runtime_row
        r21_runtime_row = next(
            row
            for row in r21_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r21_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r21_runtime_row["prior_sha256"]
        )
        runtime_row = r21_runtime_row
        r22_runtime_row = next(
            row
            for row in r22_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r22_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r22_runtime_row["prior_sha256"]
        )
        runtime_row = r22_runtime_row
        r23_runtime_row = next(
            row
            for row in r23_document["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        self.assertEqual(
            runtime_row["effective_length_bytes"],
            r23_runtime_row["prior_length_bytes"],
        )
        self.assertEqual(
            runtime_row["effective_sha256"], r23_runtime_row["prior_sha256"]
        )
        runtime_row = r23_runtime_row
        self.assert_latest_bound_file_matches(runtime_row["path"])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r17_source_binding_rejects_resealed_tamper(self) -> None:
        def reseal(document: dict[str, object]) -> None:
            material = {
                key: value for key, value in document.items() if key != "integrity"
            }
            content_sha256 = hashlib.sha256(
                json.dumps(
                    material,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest()
            integrity = document["integrity"]
            assert isinstance(integrity, dict)
            integrity["content_sha256"] = content_sha256
            integrity["content_address"] = f"sha256:{content_sha256}"

        mutators = {
            "approval": lambda document: document.__setitem__(
                "approval_origin", "AUTONOMOUS"
            ),
            "paper_only": lambda document: document["authority"].__setitem__(
                "paper_only", False
            ),
            "provider_cap": lambda document: document[
                "historical_catchup_and_market_transport_repair_contract"
            ].__setitem__("maximum_provider_calls_per_run", 2),
            "retry_semantics": lambda document: document[
                "historical_catchup_and_market_transport_repair_contract"
            ].__setitem__("transient_provider_timeout_or_failed_safe_retryable", False),
            "transport_conflict": lambda document: document[
                "historical_catchup_and_market_transport_repair_contract"
            ].__setitem__(
                "timestamp_symbol_feed_or_ohlcv_difference_remains_conflict", False
            ),
            "companion_prior": lambda document: document["companion_bindings"][
                0
            ].__setitem__("prior_sha256", "0" * 64),
            "companion_order": lambda document: document[
                "companion_bindings"
            ].reverse(),
            "companion_removal": lambda document: document["companion_bindings"].pop(1),
            "replacement_prior": lambda document: document["replacements"][
                0
            ].__setitem__("prior_sha256", "0" * 64),
        }
        for name, mutate in mutators.items():
            with self.subTest(name=name):
                copied_root = self.copy_source_binding_repository(f"r17-{name}")
                amendment = copied_root / SOURCE_BINDING_AMENDMENT_MANIFEST
                document = json.loads(amendment.read_text(encoding="utf-8"))
                mutate(document)
                reseal(document)
                amendment.write_text(
                    json.dumps(document, indent=2) + "\n",
                    encoding="utf-8",
                    newline="\n",
                )
                with self.assertRaisesRegex(
                    TrustedRuntimeError,
                    "integrity|invalid|differs|order|count|predecessor|changed",
                ):
                    load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r17_source_binding_rejects_broken_predecessor(self) -> None:
        copied_root = self.copy_source_binding_repository("r17-broken-predecessor")
        predecessor = copied_root / R16_SOURCE_BINDING_AMENDMENT_MANIFEST
        predecessor.write_bytes(predecessor.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "predecessor|integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r17_source_binding_rejects_effective_source_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("r17-source-drift")
        runtime_source = copied_root / "alpaca_bot" / "autonomy_runtime.py"
        runtime_source.write_bytes(runtime_source.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r17_source_binding_rejects_each_companion_source_drift(self) -> None:
        for relative in (
            "alpaca_bot/automated_research.py",
            "alpaca_bot/evolution/real_data.py",
            "alpaca_bot/session_market_stream.py",
            "alpaca_bot/status_monitor.py",
        ):
            with self.subTest(path=relative):
                copied_root = self.copy_source_binding_repository(
                    "r17-companion-" + Path(relative).stem
                )
                companion = copied_root / relative
                companion.write_bytes(companion.read_bytes() + b"\n")
                with self.assertRaisesRegex(TrustedRuntimeError, "integrity"):
                    load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r18_source_binding_seals_evidence_first_shadow_lane(self) -> None:
        path = self.repo / R18_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        self.assertNotIn(b"\r\n", raw)
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}
        self.assertEqual(
            hashlib.sha256(
                json.dumps(
                    material,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest(),
            document["integrity"]["content_sha256"],
        )
        self.assertEqual(
            R17_SOURCE_BINDING_AMENDMENT_MANIFEST,
            document["immutable_predecessor"]["path"],
        )
        self.assertEqual(
            "HUMAN_AUTHORIZED_EVIDENCE_FIRST_10X_ROADMAP",
            document["approval_origin"],
        )
        self.assertEqual(
            "AFTER_FIVE_SESSION_ETF_PROOF_ONLY",
            document["authority"]["shadow_task_activation"],
        )
        self.assertEqual(
            [
                "alpaca_bot/autonomous_session.py",
                "tests/test_autonomous_session.py",
                "alpaca_bot/autonomy_runtime.py",
                "alpaca_bot/production_session_engine.py",
            ],
            [row["path"] for row in document["replacements"]],
        )
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r18_source_binding_rejects_tamper_and_bound_source_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("r18-tamper")
        amendment = copied_root / R18_SOURCE_BINDING_AMENDMENT_MANIFEST
        document = json.loads(amendment.read_text(encoding="utf-8"))
        document["authority"]["paper_only"] = False
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        document["integrity"]["content_sha256"] = digest
        document["integrity"]["content_address"] = f"sha256:{digest}"
        amendment.write_text(
            json.dumps(document, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        with self.assertRaisesRegex(
            TrustedRuntimeError, "integrity|r18 ancestor|bytes changed"
        ):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

        for relative in (
            "alpaca_bot/autonomous_session.py",
            "alpaca_bot/evolution/scheduled.py",
            "alpaca_bot/evaluation_bundle.py",
            "alpaca_bot/evidence_ledgers.py",
        ):
            with self.subTest(path=relative):
                copied_root = self.copy_source_binding_repository(
                    "r18-drift-" + Path(relative).stem
                )
                source = copied_root / relative
                source.write_bytes(source.read_bytes() + b"\n")
                with self.assertRaisesRegex(
                    TrustedRuntimeError, "integrity|replacement|bytes changed"
                ):
                    load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r19_source_binding_seals_bounded_nightly_repair(self) -> None:
        path = self.repo / R19_SOURCE_BINDING_AMENDMENT_MANIFEST
        raw = path.read_bytes()
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}

        self.assertNotIn(b"\r\n", raw)
        self.assertEqual(
            hashlib.sha256(
                json.dumps(
                    material,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest(),
            document["integrity"]["content_sha256"],
        )
        self.assertEqual(
            R18_SOURCE_BINDING_AMENDMENT_MANIFEST,
            document["immutable_predecessor"]["path"],
        )
        self.assertEqual(
            ["alpaca_bot/ladder_evidence.py", "alpaca_bot/status_monitor.py"],
            [row["path"] for row in document["companion_bindings"]],
        )
        self.assertFalse(
            document["overnight_runtime_repair_contract"][
                "status_reader_migrates_or_writes_scheduler_database"
            ]
        )
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r19_rejects_resealed_tamper_and_companion_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("r19-tamper")
        amendment = copied_root / R19_SOURCE_BINDING_AMENDMENT_MANIFEST
        document = json.loads(amendment.read_text(encoding="utf-8"))
        document["authority"]["paper_only"] = False
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        document["integrity"]["content_sha256"] = digest
        document["integrity"]["content_address"] = f"sha256:{digest}"
        amendment.write_text(
            json.dumps(document, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        with self.assertRaisesRegex(
            TrustedRuntimeError, "integrity|bytes changed|content changed"
        ):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

        copied_root = self.copy_source_binding_repository("r19-companion-drift")
        companion = copied_root / "alpaca_bot/status_monitor.py"
        companion.write_bytes(companion.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r20_pins_final_r19_manifest_and_effective_rows(self) -> None:
        r19_path = self.repo / R19_SOURCE_BINDING_AMENDMENT_MANIFEST
        r19_raw = r19_path.read_bytes()
        r19 = json.loads(r19_raw)
        r19_material = {key: value for key, value in r19.items() if key != "integrity"}
        self.assertEqual(
            PINNED_R19_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(r19_raw).hexdigest(),
        )
        self.assertEqual(
            PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            hashlib.sha256(
                json.dumps(
                    r19_material,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest(),
        )
        self.assertEqual(
            PINNED_R19_COMPANION_BINDINGS,
            tuple(
                (
                    row["path"],
                    row["prior_length_bytes"],
                    row["prior_sha256"],
                    row["effective_length_bytes"],
                    row["effective_sha256"],
                    row["scope"],
                )
                for row in r19["companion_bindings"]
            ),
        )
        row = r19["replacements"][0]
        self.assertEqual(
            PINNED_R19_REPLACEMENT_BINDING,
            (
                row["parent_manifest"],
                row["binding_group"],
                row["path"],
                row["prior_length_bytes"],
                row["prior_sha256"],
                row["effective_length_bytes"],
                row["effective_sha256"],
                row["scope"],
            ),
        )
        r20 = json.loads(
            (self.repo / R20_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(
            {
                "path": R19_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "manifest_byte_sha256": (
                    PINNED_R19_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                "content_sha256": PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            },
            r20["immutable_predecessor"],
        )
        self.assertEqual(
            PINNED_R20_REPLACEMENT_PRIORS,
            tuple(
                (
                    row["parent_manifest"],
                    row["binding_group"],
                    row["path"],
                    row["prior_length_bytes"],
                    row["prior_sha256"],
                    row["scope"],
                )
                for row in r20["replacements"]
            ),
        )
        self.assertEqual(
            PINNED_R20_EXTERNAL_REPLACEMENT_EFFECTIVE_BINDINGS,
            tuple(
                (
                    row["parent_manifest"],
                    row["binding_group"],
                    row["path"],
                    row["effective_length_bytes"],
                    row["effective_sha256"],
                )
                for row in r20["replacements"]
                if row["path"] == "alpaca_bot/cli.py"
            ),
        )
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r20_composes_autonomy_across_r19_and_cli_to_r13(self) -> None:
        r20 = json.loads(
            (self.repo / R20_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(
            ["alpaca_bot/cli.py", "alpaca_bot/autonomy_runtime.py"],
            [row["path"] for row in r20["replacements"]],
        )
        r21 = json.loads(
            (self.repo / R21_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r21_replacements = {row["path"]: row for row in r21["replacements"]}
        r22 = json.loads(
            (self.repo / R22_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r22_replacements = {row["path"]: row for row in r22["replacements"]}
        r23 = json.loads(
            (self.repo / R23_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r23_replacements = {row["path"]: row for row in r23["replacements"]}
        for row in r20["replacements"]:
            effective = r21_replacements.get(row["path"], row)
            if effective is not row:
                self.assertEqual(
                    row["effective_length_bytes"], effective["prior_length_bytes"]
                )
                self.assertEqual(row["effective_sha256"], effective["prior_sha256"])
            successor = r22_replacements.get(row["path"])
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            successor = r23_replacements.get(row["path"])
            if successor is not None:
                self.assertEqual(
                    effective["effective_length_bytes"],
                    successor["prior_length_bytes"],
                )
                self.assertEqual(
                    effective["effective_sha256"], successor["prior_sha256"]
                )
                effective = successor
            self.assert_latest_bound_file_matches(effective["path"])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r20_rejects_each_broken_replacement_prior(self) -> None:
        for relative in ("alpaca_bot/cli.py", "alpaca_bot/autonomy_runtime.py"):
            with self.subTest(path=relative):
                copied_root = self.copy_source_binding_repository(
                    "r20-broken-prior-" + Path(relative).stem
                )
                r20_path = copied_root / R20_SOURCE_BINDING_AMENDMENT_MANIFEST
                r20 = json.loads(r20_path.read_text(encoding="utf-8"))
                row = next(
                    replacement
                    for replacement in r20["replacements"]
                    if replacement["path"] == relative
                )
                row["prior_sha256"] = "0" * 64
                material = {
                    key: value for key, value in r20.items() if key != "integrity"
                }
                digest = hashlib.sha256(
                    json.dumps(
                        material,
                        sort_keys=True,
                        separators=(",", ":"),
                        ensure_ascii=False,
                        allow_nan=False,
                    ).encode("utf-8")
                ).hexdigest()
                r20["integrity"]["content_sha256"] = digest
                r20["integrity"]["content_address"] = f"sha256:{digest}"
                r20_path.write_text(
                    json.dumps(r20, indent=2) + "\n",
                    encoding="utf-8",
                    newline="\n",
                )
                with self.assertRaisesRegex(
                    TrustedRuntimeError, "replacement|descend|integrity|predecessor"
                ):
                    load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r20_rejects_r19_format_only_byte_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("r20-r19-byte-drift")
        r19_path = copied_root / R19_SOURCE_BINDING_AMENDMENT_MANIFEST
        r19_path.write_bytes(r19_path.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "r19|predecessor|integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r20_rejects_coordinated_r19_companion_reseal(self) -> None:
        copied_root = self.copy_source_binding_repository("r20-r19-companion-reseal")
        companion_path = copied_root / "alpaca_bot" / "status_monitor.py"
        companion_path.write_bytes(companion_path.read_bytes() + b"\n")
        companion_raw = companion_path.read_bytes()
        r19_path = copied_root / R19_SOURCE_BINDING_AMENDMENT_MANIFEST
        r19 = json.loads(r19_path.read_text(encoding="utf-8"))
        status_row = next(
            row
            for row in r19["companion_bindings"]
            if row["path"] == "alpaca_bot/status_monitor.py"
        )
        status_row["effective_length_bytes"] = len(companion_raw)
        status_row["effective_sha256"] = hashlib.sha256(companion_raw).hexdigest()
        r19_material = {key: value for key, value in r19.items() if key != "integrity"}
        r19_digest = hashlib.sha256(
            json.dumps(
                r19_material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        r19["integrity"]["content_sha256"] = r19_digest
        r19["integrity"]["content_address"] = f"sha256:{r19_digest}"
        r19_path.write_text(
            json.dumps(r19, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        r20_path = copied_root / R20_SOURCE_BINDING_AMENDMENT_MANIFEST
        r20 = json.loads(r20_path.read_text(encoding="utf-8"))
        r20["immutable_predecessor"]["manifest_byte_sha256"] = hashlib.sha256(
            r19_path.read_bytes()
        ).hexdigest()
        r20["immutable_predecessor"]["content_sha256"] = r19_digest
        r20_status = next(
            row
            for row in r20["companion_bindings"]
            if row["path"] == "alpaca_bot/status_monitor.py"
        )
        r20_status["prior_length_bytes"] = len(companion_raw)
        r20_status["prior_sha256"] = hashlib.sha256(companion_raw).hexdigest()
        r20_status["effective_length_bytes"] = len(companion_raw)
        r20_status["effective_sha256"] = hashlib.sha256(companion_raw).hexdigest()
        r20_material = {key: value for key, value in r20.items() if key != "integrity"}
        r20_digest = hashlib.sha256(
            json.dumps(
                r20_material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        r20["integrity"]["content_sha256"] = r20_digest
        r20["integrity"]["content_address"] = f"sha256:{r20_digest}"
        r20_path.write_text(
            json.dumps(r20, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        with self.assertRaisesRegex(TrustedRuntimeError, "r19|predecessor|integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r20_rejects_coordinated_r19_replacement_reseal(self) -> None:
        copied_root = self.copy_source_binding_repository("r20-r19-replacement-reseal")
        source_path = copied_root / "alpaca_bot" / "autonomy_runtime.py"
        source_path.write_bytes(source_path.read_bytes() + b"\n")
        source_raw = source_path.read_bytes()
        source_digest = hashlib.sha256(source_raw).hexdigest()
        r19_path = copied_root / R19_SOURCE_BINDING_AMENDMENT_MANIFEST
        r19 = json.loads(r19_path.read_text(encoding="utf-8"))
        r19["replacements"][0]["effective_length_bytes"] = len(source_raw)
        r19["replacements"][0]["effective_sha256"] = source_digest
        r19_material = {key: value for key, value in r19.items() if key != "integrity"}
        r19_digest = hashlib.sha256(
            json.dumps(
                r19_material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        r19["integrity"]["content_sha256"] = r19_digest
        r19["integrity"]["content_address"] = f"sha256:{r19_digest}"
        r19_path.write_text(
            json.dumps(r19, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        r20_path = copied_root / R20_SOURCE_BINDING_AMENDMENT_MANIFEST
        r20 = json.loads(r20_path.read_text(encoding="utf-8"))
        r20["immutable_predecessor"]["manifest_byte_sha256"] = hashlib.sha256(
            r19_path.read_bytes()
        ).hexdigest()
        r20["immutable_predecessor"]["content_sha256"] = r19_digest
        r20_runtime = next(
            row
            for row in r20["replacements"]
            if row["path"] == "alpaca_bot/autonomy_runtime.py"
        )
        r20_runtime["prior_length_bytes"] = len(source_raw)
        r20_runtime["prior_sha256"] = source_digest
        r20_runtime["effective_length_bytes"] = len(source_raw)
        r20_runtime["effective_sha256"] = source_digest
        r20_material = {key: value for key, value in r20.items() if key != "integrity"}
        r20_digest = hashlib.sha256(
            json.dumps(
                r20_material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        r20["integrity"]["content_sha256"] = r20_digest
        r20["integrity"]["content_address"] = f"sha256:{r20_digest}"
        r20_path.write_text(
            json.dumps(r20, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        with self.assertRaisesRegex(TrustedRuntimeError, "r19|predecessor|integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r20_rejects_coordinated_cli_and_head_manifest_reseal(self) -> None:
        copied_root = self.copy_source_binding_repository("r20-cli-head-reseal")
        cli_path = copied_root / "alpaca_bot" / "cli.py"
        cli_path.write_bytes(cli_path.read_bytes() + b"\n")
        cli_raw = cli_path.read_bytes()
        r20_path = copied_root / R20_SOURCE_BINDING_AMENDMENT_MANIFEST
        r20 = json.loads(r20_path.read_text(encoding="utf-8"))
        cli_row = next(
            row for row in r20["replacements"] if row["path"] == "alpaca_bot/cli.py"
        )
        cli_row["effective_length_bytes"] = len(cli_raw)
        cli_row["effective_sha256"] = hashlib.sha256(cli_raw).hexdigest()
        material = {key: value for key, value in r20.items() if key != "integrity"}
        digest = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        r20["integrity"]["content_sha256"] = digest
        r20["integrity"]["content_address"] = f"sha256:{digest}"
        r20_path.write_text(
            json.dumps(r20, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        with self.assertRaisesRegex(
            TrustedRuntimeError, "replacement|integrity|predecessor"
        ):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r20_rejects_coordinated_companion_and_head_manifest_reseal(
        self,
    ) -> None:
        for relative in (
            "alpaca_bot/ladder_evidence.py",
            "alpaca_bot/status_monitor.py",
        ):
            with self.subTest(path=relative):
                copied_root = self.copy_source_binding_repository(
                    "r20-companion-head-" + Path(relative).stem
                )
                source_path = copied_root / relative
                source_path.write_bytes(source_path.read_bytes() + b"\n")
                source_raw = source_path.read_bytes()
                r20_path = copied_root / R20_SOURCE_BINDING_AMENDMENT_MANIFEST
                r20 = json.loads(r20_path.read_text(encoding="utf-8"))
                companion_row = next(
                    row for row in r20["companion_bindings"] if row["path"] == relative
                )
                companion_row["effective_length_bytes"] = len(source_raw)
                companion_row["effective_sha256"] = hashlib.sha256(
                    source_raw
                ).hexdigest()
                material = {
                    key: value for key, value in r20.items() if key != "integrity"
                }
                digest = hashlib.sha256(
                    json.dumps(
                        material,
                        sort_keys=True,
                        separators=(",", ":"),
                        ensure_ascii=False,
                        allow_nan=False,
                    ).encode("utf-8")
                ).hexdigest()
                r20["integrity"]["content_sha256"] = digest
                r20["integrity"]["content_address"] = f"sha256:{digest}"
                r20_path.write_text(
                    json.dumps(r20, indent=2) + "\n",
                    encoding="utf-8",
                    newline="\n",
                )
                with self.assertRaisesRegex(
                    TrustedRuntimeError, "companion|integrity|predecessor"
                ):
                    load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r21_loads_exact_paper_r7_and_runtime_dag(self) -> None:
        runtime = load_production_runtime_v9_binding(repository_root=self.repo)
        self.assertEqual(
            "385f7ce2ef582da3496b69014cd0e2c193170921cf64bf3ba8befac3ab9eebac",
            runtime.strategy_specification_sha256,
        )
        r21 = json.loads(
            (self.repo / R21_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(
            R20_SOURCE_BINDING_AMENDMENT_MANIFEST,
            r21["immutable_predecessor"]["path"],
        )
        self.assertEqual(
            PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST,
            r21["paper_execution_authority_dependency"]["path"],
        )
        self.assertEqual(
            DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST,
            r21["dynamic_capture_r7_dependency"]["artifact_path"],
        )
        self.assertFalse(r21["runtime_repair_contract"]["risk_policy_changed"])
        self.assertFalse(r21["runtime_repair_contract"]["execution_authority_expanded"])

    def test_r22_supersedes_r17_research_companion_and_leaves_r17_bytes(
        self,
    ) -> None:
        from alpaca_bot.autonomy_runtime import (
            PINNED_R17_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            PINNED_R22_RESEARCH_COMPANION_BINDING,
        )

        r17_path = self.repo / SOURCE_BINDING_AMENDMENT_MANIFEST
        r17_raw = r17_path.read_bytes()
        self.assertEqual(
            PINNED_R17_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(r17_raw).hexdigest(),
        )
        r17 = json.loads(r17_raw.decode("utf-8"))
        r17_research = next(
            row
            for row in r17["companion_bindings"]
            if row["path"] == "alpaca_bot/automated_research.py"
        )
        r22 = json.loads(
            (self.repo / R22_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r22_research = r22["companion_bindings"][0]
        self.assertEqual(
            r17_research["effective_length_bytes"],
            r22_research["prior_length_bytes"],
        )
        self.assertEqual(r17_research["effective_sha256"], r22_research["prior_sha256"])
        self.assertEqual(
            PINNED_R22_RESEARCH_COMPANION_BINDING,
            tuple(
                r22_research[key]
                for key in (
                    "path",
                    "prior_length_bytes",
                    "prior_sha256",
                    "effective_length_bytes",
                    "effective_sha256",
                    "scope",
                )
            ),
        )
        r23 = json.loads(
            (self.repo / R23_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r23_research = next(
            row
            for row in r23["companion_successor_bindings"]
            if row["path"] == "alpaca_bot/automated_research.py"
        )
        self.assertEqual(
            r22_research["effective_length_bytes"],
            r23_research["prior_length_bytes"],
        )
        self.assertEqual(r22_research["effective_sha256"], r23_research["prior_sha256"])
        r30 = json.loads(
            (self.repo / CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        r30_research = next(
            row
            for row in r30["bound_files"]
            if row["path"] == "alpaca_bot/automated_research.py"
        )
        body = (self.repo / "alpaca_bot/automated_research.py").read_bytes()
        self.assertEqual(len(body), r30_research["length_bytes"])
        self.assertEqual(hashlib.sha256(body).hexdigest(), r30_research["sha256"])
        self.assertEqual(
            3, r22["learning_cohort_contract"]["minimum_research_cohort_symbols"]
        )
        self.assertTrue(
            r22["learning_cohort_contract"]["fixed_research_universe_unchanged"]
        )
        self.assertTrue(
            r22["learning_cohort_contract"]["max_total_imputed_bars_unchanged"]
        )
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r22_rejects_research_source_and_r21_predecessor_tamper(self) -> None:
        copied_root = self.copy_source_binding_repository("r22-source-tamper")
        source = copied_root / "alpaca_bot/automated_research.py"
        source.write_bytes(source.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "r22|integrity"):
            load_production_runtime_v9_binding(repository_root=copied_root)

        copied_root = self.copy_source_binding_repository("r22-r21-tamper")
        r21_path = copied_root / R21_SOURCE_BINDING_AMENDMENT_MANIFEST
        r21 = json.loads(r21_path.read_text(encoding="utf-8"))
        r21["status"] = "TAMPERED"
        self.reseal_json(r21_path, r21)
        with self.assertRaisesRegex(TrustedRuntimeError, "r21 predecessor"):
            load_production_runtime_v9_binding(repository_root=copied_root)

    def test_r23_seals_exact_nightly_learning_contract_and_r22_predecessor(
        self,
    ) -> None:
        from alpaca_bot.autonomy_runtime import (
            PINNED_R22_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            PINNED_R23_COMPATIBLE_IMPLEMENTATION_HASHES,
        )

        r22_raw = (self.repo / R22_SOURCE_BINDING_AMENDMENT_MANIFEST).read_bytes()
        self.assertEqual(
            PINNED_R22_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(r22_raw).hexdigest(),
        )
        r23 = json.loads(
            (self.repo / R23_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(
            R22_SOURCE_BINDING_AMENDMENT_MANIFEST,
            r23["immutable_predecessor"]["path"],
        )
        contract = r23["nightly_learning_repair_contract"]
        self.assertEqual(3, contract["minimum_research_cohort_symbols"])
        self.assertTrue(contract["two_symbol_cohort_rejected"])
        self.assertEqual(
            [28, 29, 6, 63],
            [
                contract["fixture_accounting"]["labeled_fixture_count"],
                contract["fixture_accounting"]["no_candidate_fixture_count"],
                contract["fixture_accounting"]["explicit_rejection_count"],
                contract["fixture_accounting"]["partition_sum_required"],
            ],
        )
        self.assertTrue(contract["genuinely_imputed_outcome_never_labeled"])
        self.assertTrue(contract["temporal_immaturity_rejected"])
        self.assertTrue(contract["all_invalid_input_rejected"])
        self.assertEqual(
            list(PINNED_R23_COMPATIBLE_IMPLEMENTATION_HASHES),
            contract["compatibility_family"]["allowed_implementation_sha256s"],
        )
        self.assertEqual(
            "EXACT_ENUMERATED_ALLOWLIST_ONLY",
            contract["compatibility_family"]["membership"],
        )
        self.assertEqual(
            "verified_observed_and_imputed",
            contract["historical_bar_origin_admission"]["accepted_origin"],
        )
        self.assertTrue(
            contract["historical_bar_origin_admission"][
                "reconstructed_bars_never_relabelled_observed"
            ]
        )
        self.assertFalse(contract["diagnostics"]["secret_values_included"])
        self.assertFalse(contract["diagnostics"]["provider_payloads_included"])
        load_frozen_strategy_manifest_binding(repository_root=self.repo)

    def test_r23_rejects_direct_source_and_resealed_compatibility_tamper(
        self,
    ) -> None:
        copied_root = self.copy_source_binding_repository("r23-source-tamper")
        source = copied_root / "alpaca_bot/meta_dataset.py"
        source.write_bytes(source.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "r23|integrity"):
            load_production_runtime_v9_binding(repository_root=copied_root)

        copied_root = self.copy_source_binding_repository("r23-family-tamper")
        r23_path = copied_root / R23_SOURCE_BINDING_AMENDMENT_MANIFEST
        r23 = json.loads(r23_path.read_text(encoding="utf-8"))
        r23["nightly_learning_repair_contract"]["compatibility_family"][
            "allowed_implementation_sha256s"
        ].append("f" * 64)
        self.reseal_json(r23_path, r23)
        with self.assertRaisesRegex(TrustedRuntimeError, "r23|predecessor"):
            load_production_runtime_v9_binding(repository_root=copied_root)

    def test_r24_seals_complete_phase12_closure_over_immutable_r23(self) -> None:
        from alpaca_bot.autonomy_runtime import (
            PINNED_R23_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        )

        r23_raw = (self.repo / R23_SOURCE_BINDING_AMENDMENT_MANIFEST).read_bytes()
        self.assertEqual(
            PINNED_R23_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            hashlib.sha256(r23_raw).hexdigest(),
        )
        r24 = json.loads(
            (self.repo / R24_SOURCE_BINDING_AMENDMENT_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(
            R23_SOURCE_BINDING_AMENDMENT_MANIFEST,
            r24["immutable_predecessor"]["path"],
        )
        paths = [row["path"] for row in r24["bound_files"]]
        self.assertEqual(len(paths), len(set(paths)))
        self.assertIn("ops/autonomy/windows-cp312-offline-runtime-manifest.json", paths)
        self.assertIn(".github/workflows/ci.yml", paths)
        self.assertIn("docs/codex/reports/PHASE_12_REPORT.md", paths)
        self.assertEqual(
            "RELEASE_CONFIGURATION",
            next(
                row["role"]
                for row in r24["bound_files"]
                if row["path"] == "pyproject.toml"
            ),
        )
        self.assertNotIn("ops/autonomy/windows-release-source-manifest.json", paths)
        self.assertNotIn(R24_SOURCE_BINDING_AMENDMENT_MANIFEST, paths)
        contract = r24["phase12_contract"]
        self.assertTrue(contract["paper_only"])
        self.assertFalse(contract["live_money_authority_added"])
        self.assertFalse(contract["risk_policy_changed"])
        self.assertFalse(contract["strategy_parameters_changed"])
        binding = load_production_runtime_v9_binding(repository_root=self.repo)
        self.assertEqual(64, len(binding.content_sha256))

    def test_r24_rejects_bound_file_tamper_and_missing_file(self) -> None:
        copied_root = self.copy_source_binding_repository("r24-source-tamper")
        source = copied_root / "alpaca_bot/session_evidence_integrity.py"
        source.write_bytes(source.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            TrustedRuntimeError,
            f"^{self.current_source_revision} bound file integrity differs$",
        ):
            load_production_runtime_v9_binding(repository_root=copied_root)

        copied_root = self.copy_source_binding_repository("r24-source-missing")
        (copied_root / "ops/linux_systemd/runtime_seal.py").unlink()
        with self.assertRaisesRegex(TrustedRuntimeError, "r(?:2[45789]|3[0-5])|bound[- ]file"):
            load_production_runtime_v9_binding(repository_root=copied_root)

    def test_r24_rejects_bound_dependency_artifact_tamper(self) -> None:
        copied_root = self.copy_source_binding_repository("r24-artifact-tamper")
        artifact = (
            copied_root
            / "artifacts/baselines/paper_execution_authority_source_binding_20260814_r1.json"
        )
        artifact.write_bytes(artifact.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            TrustedRuntimeError,
            f"^{self.current_source_revision} bound file integrity differs$",
        ):
            load_production_runtime_v9_binding(repository_root=copied_root)

    def test_r24_rejects_resealed_ambiguity_and_r23_predecessor_tamper(
        self,
    ) -> None:
        copied_root = self.copy_source_binding_repository("r24-ambiguity")
        r24_path = copied_root / R24_SOURCE_BINDING_AMENDMENT_MANIFEST
        r24 = json.loads(r24_path.read_text(encoding="utf-8"))
        r24["bound_files"].append(dict(r24["bound_files"][0]))
        self.reseal_json(r24_path, r24)
        with self.assertRaisesRegex(
            TrustedRuntimeError, "r24 predecessor bytes changed"
        ):
            load_production_runtime_v9_binding(repository_root=copied_root)

        copied_root = self.copy_source_binding_repository("r24-r23-tamper")
        r23_path = copied_root / R23_SOURCE_BINDING_AMENDMENT_MANIFEST
        r23_path.write_bytes(r23_path.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "r23 predecessor"):
            load_production_runtime_v9_binding(repository_root=copied_root)

    def test_r21_rejects_current_source_and_resealed_row_tamper(self) -> None:
        copied_root = self.copy_source_binding_repository("r21-source-tamper")
        source = copied_root / "alpaca_bot/production_session_engine.py"
        source.write_bytes(source.read_bytes() + b"\n")
        with self.assertRaisesRegex(TrustedRuntimeError, "r21|integrity"):
            load_production_runtime_v9_binding(repository_root=copied_root)

        copied_root = self.copy_source_binding_repository("r21-row-tamper")
        r21_path = copied_root / R21_SOURCE_BINDING_AMENDMENT_MANIFEST
        r21 = json.loads(r21_path.read_text(encoding="utf-8"))
        engine_row = next(
            row
            for row in r21["replacements"]
            if row["path"] == "alpaca_bot/production_session_engine.py"
        )
        engine_row["prior_sha256"] = "0" * 64
        self.reseal_json(r21_path, r21)
        with self.assertRaisesRegex(
            TrustedRuntimeError, "r21 predecessor bytes changed|r21 replacement"
        ):
            load_production_runtime_v9_binding(repository_root=copied_root)

    def test_r21_rejects_status_prior_and_timestamp_r18_successor_tamper(
        self,
    ) -> None:
        for label, group, field in (
            ("status", "companion_bindings", "prior_sha256"),
            (
                "timestamp",
                "new_source_successor_bindings",
                "ancestor_manifest",
            ),
        ):
            with self.subTest(label=label):
                copied_root = self.copy_source_binding_repository(
                    f"r21-{label}-lineage-tamper"
                )
                r21_path = copied_root / R21_SOURCE_BINDING_AMENDMENT_MANIFEST
                r21 = json.loads(r21_path.read_text(encoding="utf-8"))
                r21[group][0][field] = "0" * 64 if label == "status" else "r19"
                self.reseal_json(r21_path, r21)
                with self.assertRaisesRegex(
                    TrustedRuntimeError,
                    "r21 predecessor bytes changed|status companion|timestamp successor",
                ):
                    load_production_runtime_v9_binding(repository_root=copied_root)

    def test_r21_rejects_coordinated_service_r7_and_pins_reseal(self) -> None:
        copied_root = self.copy_source_binding_repository("r21-r7-reseal")
        service_path = copied_root / "alpaca_bot/autonomy_service.py"
        service_path.write_bytes(service_path.read_bytes() + b"\n")
        service_raw = service_path.read_bytes()
        r7_path = copied_root / DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST
        r7 = json.loads(r7_path.read_text(encoding="utf-8"))
        service_row = next(
            row
            for row in r7["replacements"]
            if row["path"] == "alpaca_bot/autonomy_service.py"
        )
        service_row["effective_length_bytes"] = len(service_raw)
        service_row["effective_sha256"] = hashlib.sha256(service_raw).hexdigest()
        self.reseal_json(r7_path, r7)
        pins_path = copied_root / DYNAMIC_CAPTURE_R7_PINS_MODULE
        pins_path.write_bytes(pins_path.read_bytes() + b"\n# coordinated reseal\n")

        with self.assertRaisesRegex(
            TrustedRuntimeError, "dynamic capture r7|r(?:24|35) bound file|integrity"
        ):
            load_production_runtime_v9_binding(repository_root=copied_root)

    def test_r21_rejects_coordinated_paper_source_and_r1_reseal(self) -> None:
        copied_root = self.copy_source_binding_repository("r21-paper-r1-reseal")
        source_path = copied_root / "alpaca_bot/autonomy.py"
        source_path.write_bytes(source_path.read_bytes() + b"\n")
        source_raw = source_path.read_bytes()
        paper_path = copied_root / PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST
        paper = json.loads(paper_path.read_text(encoding="utf-8"))
        source_row = next(
            row
            for row in paper["source_bindings"]
            if row["path"] == "alpaca_bot/autonomy.py"
        )
        source_row["effective_length_bytes"] = len(source_raw)
        source_row["effective_sha256"] = hashlib.sha256(source_raw).hexdigest()
        self.reseal_json(paper_path, paper)

        with self.assertRaisesRegex(
            TrustedRuntimeError,
            "paper execution authority r1 bytes changed|r(?:24|35) bound file|integrity",
        ):
            load_production_runtime_v9_binding(repository_root=copied_root)

    def test_canary_r21_failure_precedes_controller_store_and_broker(self) -> None:
        copied_root = self.copy_source_binding_repository("r21-canary-side-effects")
        paper_path = copied_root / PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST
        paper_path.write_bytes(paper_path.read_bytes() + b"\n")
        controller = MagicMock()
        with (
            patch("alpaca_bot.storage.CoreStore") as store,
            patch("alpaca_bot.broker.AlpacaPaperPreflightClient") as read_client,
            patch("alpaca_bot.broker.create_armed_paper_broker") as armed_broker,
            self.assertRaisesRegex(
                TrustedRuntimeError,
                "paper execution authority|r(?:24|35) bound file|integrity",
            ),
        ):
            compose_production_canary_stack(
                repository_root=copied_root,
                state_root=self.state,
                controller=controller,
                api_key="TEST_PAPER_KEY",
                secret_key="TEST_PAPER_SECRET",
                run_id="autocanary_no_side_effects",
                symbol="SPY",
                candidate_authority=MagicMock(),
            )
        controller.status.assert_not_called()
        store.assert_not_called()
        read_client.assert_not_called()
        armed_broker.assert_not_called()

    def test_runner_constructor_r21_failure_precedes_store_and_governance(
        self,
    ) -> None:
        copied_root = self.copy_source_binding_repository(
            "r21-runner-constructor-side-effects"
        )
        r21_path = copied_root / R21_SOURCE_BINDING_AMENDMENT_MANIFEST
        r21 = json.loads(r21_path.read_text(encoding="utf-8"))
        r21["status"] = "TAMPERED"
        r21_path.write_text(json.dumps(r21) + "\n", encoding="utf-8", newline="\n")
        controller = MagicMock()
        with (
            patch("alpaca_bot.autonomy_runtime.PhaseWorkStore") as work_store,
            patch("alpaca_bot.autonomy_runtime.FixedCliWorkflowInvoker") as invoker,
            patch(
                "alpaca_bot.adaptive_promotion.build_sealed_governance"
            ) as governance,
            self.assertRaisesRegex(
                TrustedRuntimeError, "r21 source-binding|r21 predecessor"
            ),
        ):
            ProductionPhaseRunner(
                state_root=self.state,
                repository_root=copied_root,
                now=lambda: NOW,
                controller=controller,
            )
        controller.status.assert_not_called()
        work_store.assert_not_called()
        invoker.assert_not_called()
        governance.assert_not_called()

    def test_fixed_cli_preflight_and_swing_require_r21_before_subprocess(
        self,
    ) -> None:
        copied_root = self.copy_source_binding_repository("r21-fixed-cli-side-effects")
        paper_path = copied_root / PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST
        paper_path.write_bytes(paper_path.read_bytes() + b"\n")
        invoker = FixedCliWorkflowInvoker(
            repository_root=copied_root,
            state_root=self.state,
        )
        for workflow in ("paper-preflight", "swing-run"):
            with (
                self.subTest(workflow=workflow),
                patch("alpaca_bot.autonomy_runtime.subprocess.run") as run,
                self.assertRaisesRegex(
                    TrustedRuntimeError,
                    f"^{self.current_source_revision} bound file integrity differs$",
                ),
            ):
                invoker.invoke(workflow, ())
            run.assert_not_called()

    def test_session_r21_failure_precedes_env_store_controller_and_broker(
        self,
    ) -> None:
        copied_root = self.copy_source_binding_repository("r21-session-side-effects")
        controller = MagicMock()
        runner = ProductionPhaseRunner(
            state_root=self.state,
            repository_root=copied_root,
            now=lambda: NOW,
            invoker=FakeInvoker(),
            controller=controller,
        )
        r7_path = copied_root / DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST
        r7_path.write_bytes(r7_path.read_bytes() + b"\n")
        with (
            patch(
                "alpaca_bot.autonomy_runtime._require_private_paper_credentials"
            ) as credentials,
            patch("alpaca_bot.storage.CoreStore") as store,
            patch("alpaca_bot.broker.AlpacaPaperPreflightClient") as read_client,
            self.assertRaisesRegex(
                TrustedRuntimeError,
                "dynamic capture r7|r(?:24|35) bound file|integrity",
            ),
        ):
            runner._build_production_session_engine()
        credentials.assert_not_called()
        controller.status.assert_not_called()
        store.assert_not_called()
        read_client.assert_not_called()

    def test_windows_recovery_r21_failure_precedes_all_private_side_effects(
        self,
    ) -> None:
        copied_root = self.copy_source_binding_repository(
            "r21-windows-recovery-side-effects"
        )
        controller = MagicMock()
        runner = ProductionPhaseRunner(
            state_root=self.state,
            repository_root=copied_root,
            now=lambda: NOW,
            invoker=FakeInvoker(),
            controller=controller,
        )
        r21_path = copied_root / R21_SOURCE_BINDING_AMENDMENT_MANIFEST
        r21 = json.loads(r21_path.read_text(encoding="utf-8"))
        r21["status"] = "TAMPERED"
        r21_path.write_text(json.dumps(r21) + "\n", encoding="utf-8", newline="\n")
        with (
            patch(
                "alpaca_bot.autonomy_runtime._require_private_paper_credentials"
            ) as credentials,
            patch("alpaca_bot.storage.CoreStore") as store,
            patch("alpaca_bot.broker.AlpacaPaperPreflightClient") as read_client,
            self.assertRaisesRegex(
                TrustedRuntimeError, "r21 source-binding|r21 predecessor"
            ),
        ):
            runner.run_phase(
                "watchdog",
                state=AutonomyState.NO_NEW_ENTRIES,
                scheduled_for_utc=NOW,
            )
        credentials.assert_not_called()
        controller.status.assert_not_called()
        store.assert_not_called()
        read_client.assert_not_called()

    def test_risk_recovery_r21_failure_precedes_all_private_side_effects(
        self,
    ) -> None:
        copied_root = self.copy_source_binding_repository(
            "r21-risk-recovery-side-effects"
        )
        controller = MagicMock()
        runner = ProductionPhaseRunner(
            state_root=self.state,
            repository_root=copied_root,
            now=lambda: NOW,
            invoker=FakeInvoker(),
            controller=controller,
        )
        paper_path = copied_root / PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST
        paper_path.write_bytes(paper_path.read_bytes() + b"\n")
        with (
            patch(
                "alpaca_bot.autonomy_runtime._require_private_paper_credentials"
            ) as credentials,
            patch("alpaca_bot.storage.CoreStore") as store,
            patch("alpaca_bot.broker.AlpacaPaperPreflightClient") as read_client,
            self.assertRaisesRegex(
                TrustedRuntimeError,
                "paper execution authority|r(?:24|35) bound file|integrity",
            ),
        ):
            runner.run_phase(
                "watchdog",
                state=AutonomyState.SAFE_DISABLED_STATE,
                scheduled_for_utc=NOW,
            )
        credentials.assert_not_called()
        controller.status.assert_not_called()
        store.assert_not_called()
        read_client.assert_not_called()

    def test_frozen_strategy_manifest_rejects_bound_source_drift_at_runtime(
        self,
    ) -> None:
        copied_root = self.copy_source_binding_repository("copied-repository")

        load_frozen_strategy_manifest_binding(repository_root=copied_root)
        strategy = copied_root / "alpaca_bot/strategy.py"
        strategy.write_bytes(strategy.read_bytes() + b"\n")

        with self.assertRaisesRegex(TrustedRuntimeError, "integrity"):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_r13_rejects_sealed_grammar_interpreter_drift(self) -> None:
        copied_root = self.copy_source_binding_repository("copied-r13-grammar")
        load_frozen_strategy_manifest_binding(repository_root=copied_root)
        interpreter = copied_root / "alpaca_bot/evolution/grammar_interpreter.py"
        interpreter.write_bytes(interpreter.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            TrustedRuntimeError,
            "framework file integrity|r(?:24|35) bound file|integrity",
        ):
            load_frozen_strategy_manifest_binding(repository_root=copied_root)

    def test_canary_evidence_uses_exact_post_reentry_epoch_only(self) -> None:
        specification_sha256 = "1" * 64
        cutoff = NOW
        governance_sha256 = "2" * 64
        evidence_store = ImmutableSessionEvidence(
            self.state / "autonomy" / "session_evidence"
        )
        support_sha256 = evidence_store.append(
            "canary_result", {"mechanics_only": True}
        )
        session_database = self.state / "autonomy" / "session_engine.sqlite3"
        session_connection = sqlite3.connect(session_database)
        self.addCleanup(session_connection.close)
        session_connection.execute(
            """
            CREATE TABLE autonomous_sessions_v1(
                session_date TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                state TEXT NOT NULL,
                calendar_sha256 TEXT NOT NULL,
                receipt_sha256 TEXT NOT NULL,
                open_utc TEXT NOT NULL,
                close_utc TEXT NOT NULL
            )
            """
        )
        calendar_sha256 = "3" * 64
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
                (datetime(2026, 1, 1, tzinfo=UTC) + timedelta(days=session_number))
                .date()
                .isoformat()
            )
            run_id = f"run_{session_number}"
            receipt_sha256 = evidence_store.append_receipt(
                {
                    "run_id": run_id,
                    "session_date": session_date,
                    "official_context_session_date": session_date,
                    "calendar_sha256": calendar_sha256,
                    "status": status,
                    "reason_codes": ["PREREGISTERED_TERMINAL"],
                    "evidence_sha256s": [support_sha256],
                    "evidence_references": [
                        {"kind": "canary_result", "sha256": support_sha256}
                    ],
                    "specification_sha256": specification_sha256,
                    "active_risk_stage": stage,
                    "risk_policy_sha256": policy_sha256,
                    "recorded_at_utc": recorded_at.isoformat(),
                }
            )
            session_connection.execute(
                "INSERT INTO autonomous_sessions_v1 VALUES(?,?,?,?,?,?,?)",
                (
                    session_date,
                    run_id,
                    status,
                    calendar_sha256,
                    receipt_sha256,
                    recorded_at.isoformat(),
                    recorded_at.isoformat(),
                ),
            )
            session_connection.commit()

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
        self.assertEqual(governance_sha256, complete.promotion_governance_state_sha256)
        self.assertTrue(can_promote_canary_to_standard(complete))
        self.assertEqual(
            91,
            len(
                tuple(
                    (
                        self.state / "autonomy" / "session_evidence" / "nightly_inbox"
                    ).glob("*.json")
                )
            ),
        )

    def test_promotion_endpoint_fact_comes_from_offline_config_invariant(
        self,
    ) -> None:
        self.assertFalse(_derive_live_endpoint_reachability_from_local_config())
        with patch(
            "alpaca_bot.config.validate_paper_host",
            side_effect=lambda value: value,
        ):
            with self.assertRaisesRegex(TrustedRuntimeError, "live trading endpoint"):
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
        self.assertTrue(result.credentials_read)
        self.assertEqual(1, result.broker_clients_created)
        self.assertEqual(0, result.orders_submitted)
        self.assertEqual(1, runner.status()["due_job_count"])

    def test_due_work_is_coalesced_claimed_and_completed(self) -> None:
        runner = self.runner(FakeInvoker())
        first = runner.work.persist_due(
            phase="session",
            work_kind="AUTONOMOUS_CANARY_SESSION",
            scheduled_for_utc=NOW,
            reason_code="SESSION_DUE",
            now_utc=NOW,
        )
        second = runner.work.persist_due(
            phase="watchdog",
            work_kind="AUTONOMOUS_CANARY_SESSION",
            scheduled_for_utc=NOW + timedelta(seconds=1),
            reason_code="SESSION_RECOVERY_DUE",
            now_utc=NOW,
        )
        self.assertEqual(first, second)
        self.assertEqual(1, runner.status()["due_job_count"])

        claim = runner.work.claim_due(
            phases=("session", "watchdog"),
            now_utc=NOW + timedelta(seconds=1),
        )
        self.assertIsNotNone(claim)
        assert claim is not None
        runner.work.complete_due(
            claim.job_id,
            now_utc=NOW + timedelta(seconds=2),
            claim_token=claim.claim_token,
        )
        self.assertEqual(0, runner.status()["due_job_count"])

    def test_expired_due_claim_has_bounded_takeover(self) -> None:
        runner = self.runner(FakeInvoker())
        runner.work.persist_due(
            phase="session",
            work_kind="AUTONOMOUS_CANARY_SESSION",
            scheduled_for_utc=NOW,
            reason_code="SESSION_DUE",
            now_utc=NOW,
        )
        first = runner.work.claim_due(phases=("session",), now_utc=NOW)
        self.assertIsNotNone(first)
        self.assertIsNone(
            runner.work.claim_due(
                phases=("session",),
                now_utc=NOW + timedelta(seconds=59),
            )
        )
        takeover = runner.work.claim_due(
            phases=("session",),
            now_utc=NOW + timedelta(seconds=60),
        )
        self.assertIsNotNone(takeover)
        assert first is not None and takeover is not None
        self.assertNotEqual(first.claim_token, takeover.claim_token)

    def test_legacy_timestamp_keyed_due_rows_are_coalesced_on_startup(self) -> None:
        runner = self.runner(FakeInvoker())
        with runner.work._connection() as connection:
            for offset in (0, 300):
                stamp = NOW + timedelta(seconds=offset)
                connection.execute(
                    "INSERT INTO autonomy_due_work_v1 "
                    "(job_id,phase,work_kind,scheduled_for_utc,state,reason_code,"
                    "created_at_utc,updated_at_utc,claim_token,claim_expires_at_utc) "
                    "VALUES(?,?,?,?,?,?,?,?,NULL,NULL)",
                    (
                        f"legacy-{offset}",
                        "watchdog",
                        "AUTONOMOUS_CANARY_SESSION",
                        stamp.isoformat(),
                        "DUE",
                        "LEGACY_DUE",
                        NOW.isoformat(),
                        NOW.isoformat(),
                    ),
                )

        migrated = self.runner(FakeInvoker())
        self.assertEqual(1, migrated.status()["due_job_count"])
        with migrated.work._connection() as connection:
            rows = connection.execute(
                "SELECT job_id FROM autonomy_due_work_v1 WHERE state='DUE'"
            ).fetchall()
        self.assertEqual(1, len(rows))
        self.assertTrue(str(rows[0]["job_id"]).startswith("autowork_"))

    def test_validation_uses_fresh_preflight_and_preserved_local_evidence_only(
        self,
    ) -> None:
        invoker = FakeInvoker(
            WorkflowInvocation(0, passing_preflight()),
            WorkflowInvocation(0, preserved_validation()),
        )
        result = self.runner(invoker).run_phase(
            "session",
            state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            scheduled_for_utc=NOW,
        )
        self.assertEqual(
            ["paper-preflight", "paper-verify-preserved-validation"],
            [name for name, _ in invoker.calls],
        )
        self.assertEqual(AutonomyState.DETERMINISTIC_CANARY_READY, result.target_state)
        self.assertEqual(0, result.orders_submitted)
        self.assertEqual(PAPER_VALIDATION_PROFILE, result.execution_profile)
        self.assertTrue(all(result.transition_facts.values()))  # type: ignore[union-attr]

    def test_invalid_preserved_evidence_blocks_without_lifecycle_command(self) -> None:
        invalid = preserved_validation()
        invalid["artifact_bundle_sha256"] = "tampered"
        invoker = FakeInvoker(
            WorkflowInvocation(0, passing_preflight()),
            WorkflowInvocation(0, invalid),
        )
        result = self.runner(invoker).run_phase(
            "session",
            state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("BLOCKED_SAFE", result.status)
        self.assertIsNone(result.target_state)
        self.assertEqual(0, result.orders_submitted)
        self.assertEqual(
            ["paper-preflight", "paper-verify-preserved-validation"],
            [name for name, _ in invoker.calls],
        )

    def test_render_preserved_scope_requires_and_follows_fresh_preflight(self) -> None:
        render_preserved = preserved_validation()
        render_preserved["verification_scope"] = (
            "RENDER_ISOLATED_STATE_WITH_FRESH_GET_ONLY_PREFLIGHT"
        )
        invoker = FakeInvoker(
            WorkflowInvocation(0, passing_preflight()),
            WorkflowInvocation(0, render_preserved),
        )
        result = self.runner(invoker).run_phase(
            "session",
            state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            scheduled_for_utc=NOW,
        )
        self.assertEqual(AutonomyState.DETERMINISTIC_CANARY_READY, result.target_state)
        self.assertEqual(
            ["paper-preflight", "paper-verify-preserved-validation"],
            [name for name, _ in invoker.calls],
        )

        unsupported = preserved_validation()
        unsupported["verification_scope"] = "UNSUPPORTED"
        blocked = self.runner(
            FakeInvoker(
                WorkflowInvocation(0, passing_preflight()),
                WorkflowInvocation(0, unsupported),
            )
        ).run_phase(
            "session",
            state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("PRESERVED_PAPER_LIFECYCLE_NOT_VERIFIED", blocked.reason_code)

        preflight_blocked = FakeInvoker(WorkflowInvocation(3, {"status": "BLOCKED"}))
        not_reached = self.runner(preflight_blocked).run_phase(
            "session",
            state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("FRESH_PREFLIGHT_NOT_VERIFIED", not_reached.reason_code)
        self.assertEqual(
            ["paper-preflight"], [name for name, _ in preflight_blocked.calls]
        )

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

    def test_owned_engine_retains_lease_store_until_dependent_cleanup_succeeds(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary_root:
            database = Path(temporary_root) / "core.sqlite3"
            store = CoreStore(database)
            competing_store = CoreStore(database)
            lease = SQLiteLease(
                store,
                owner_id="owned_session_stream",
                name="session_market_data_stream",
                ttl=timedelta(seconds=15),
                clock=lambda: NOW,
            )
            contender = SQLiteLease(
                competing_store,
                owner_id="competing_session_stream",
                name="session_market_data_stream",
                ttl=timedelta(seconds=15),
                clock=lambda: NOW,
            )
            self.assertTrue(lease.acquire())
            cleanup_allowed = False

            def close_dependent() -> None:
                if not cleanup_allowed:
                    raise RuntimeError("stream cleanup unresolved")
                lease.release()

            engine = _OwnedSessionEngine(
                delegate=object(),
                close_resources=(store.close, close_dependent),
            )
            with self.assertRaisesRegex(
                TrustedRuntimeError,
                "session resources did not close cleanly",
            ):
                engine.close()

            self.assertTrue(store.integrity_check())
            self.assertTrue(lease.heartbeat())
            self.assertFalse(contender.acquire())

            cleanup_allowed = True
            engine.close()
            with self.assertRaisesRegex(StorageError, "store is closed"):
                store.integrity_check()
            self.assertTrue(contender.acquire())
            contender.release()
            competing_store.close()

    def test_production_session_engine_composes_one_lazy_hybrid_source_and_closes_all(
        self,
    ) -> None:
        specification_sha256 = "1" * 64
        manifest_byte_sha256 = "2" * 64
        manifest = SimpleNamespace(
            specification_sha256=specification_sha256,
            manifest_byte_sha256=manifest_byte_sha256,
        )
        runtime_manifest = SimpleNamespace(
            strategy_specification_sha256=specification_sha256,
        )
        controller = object()
        read_client = object()
        risk_store = MagicMock(name="risk_store")
        risk_source = MagicMock(name="risk_source")
        risk_source.governance_status.side_effect = FileNotFoundError
        risk_policy = object()
        risk_source.active_policy.return_value = risk_policy
        market_data_rest = object()
        calendar_rest = object()
        rest_data_source = object()
        data_coordinator = MagicMock(name="data_coordinator")
        trade_observer = object()
        trade_updates = object()
        scheduled_delegate = object()
        stock_stream = MagicMock(name="bar_only_iex_stock_stream")
        composition_order: list[str] = []

        def reprove_runtime_entry_authority():
            composition_order.append("runtime_reproof")
            return {
                "status": "INSTALLED",
                "receipt_valid": True,
                "task_contract_valid": True,
                "private_acl_contract_valid": True,
            }

        runtime_reproof = MagicMock(
            name="runtime_entry_authority_reproof",
            side_effect=reprove_runtime_entry_authority,
        )

        runner = ProductionPhaseRunner(
            state_root=self.state,
            repository_root=self.repo,
            now=lambda: NOW,
            invoker=FakeInvoker(),
            adaptive_governance=FakeAdaptiveGovernance(),
            controller=controller,  # type: ignore[arg-type]
            runtime_entry_authority_refresher=runtime_reproof,
            automated_research=FakeAutomatedResearch(),
        )

        with ExitStack() as patches:
            credential_loader = patches.enter_context(
                patch(
                    "alpaca_bot.autonomy_runtime._require_private_paper_credentials",
                    return_value=(
                        "TEST_PAPER_KEY",
                        "TEST_PAPER_SECRET",
                        Decimal("1000"),
                    ),
                )
            )
            manifest_loader = patches.enter_context(
                patch(
                    "alpaca_bot.autonomy_runtime.load_frozen_strategy_manifest_binding",
                    return_value=manifest,
                )
            )
            registered_manifest_loader = patches.enter_context(
                patch(
                    "alpaca_bot.autonomy_runtime.load_registered_v1r2_manifest_binding",
                    return_value=manifest,
                )
            )
            runtime_manifest_loader = patches.enter_context(
                patch(
                    "alpaca_bot.autonomy_runtime.load_production_runtime_v9_binding",
                    return_value=runtime_manifest,
                )
            )
            read_client_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.broker.AlpacaPaperPreflightClient",
                    return_value=read_client,
                )
            )
            risk_store_constructor = patches.enter_context(
                patch("alpaca_bot.storage.CoreStore", return_value=risk_store)
            )
            risk_source_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.production_risk.ProductionPaperRiskSnapshotSource",
                    return_value=risk_source,
                )
            )
            market_data_rest_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.market_data_adapter.AlpacaMarketDataRest",
                    return_value=market_data_rest,
                )
            )
            calendar_rest_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.market_data_adapter.AlpacaOfficialCalendarRest",
                    return_value=calendar_rest,
                )
            )
            rest_source_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.autonomous_session.AlpacaRestSessionDataSource",
                    return_value=rest_data_source,
                )
            )
            stock_stream_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.market_data_adapter.AlpacaStockStream",
                    return_value=stock_stream,
                )
            )
            coordinator_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.production_session_market_data.ProductionSessionMarketDataCoordinator",
                    return_value=data_coordinator,
                )
            )
            trade_observer_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.paper_streams.AlpacaPaperTradeUpdatesObserver",
                    return_value=trade_observer,
                )
            )
            trade_poller_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.autonomous_session.BoundedPaperTradeUpdatePoller",
                    return_value=trade_updates,
                )
            )
            scheduled_engine_constructor = patches.enter_context(
                patch(
                    "alpaca_bot.production_session_engine.ProductionCausalSessionEngine",
                    return_value=scheduled_delegate,
                )
            )
            canary_stack_constructor = patches.enter_context(
                patch("alpaca_bot.autonomy_runtime.compose_production_canary_stack")
            )
            canary_stack_constructor.side_effect = (
                lambda **_kwargs: composition_order.append("stack_composition")
                or MagicMock(name="production_canary_stack")
            )

            engine = runner._build_production_session_engine()

            self.assertIsInstance(engine, _OwnedSessionEngine)
            self.assertIs(scheduled_delegate, engine.delegate)
            credential_loader.assert_called_once_with(self.repo / ".env")
            manifest_loader.assert_called_once_with(repository_root=self.repo)
            registered_manifest_loader.assert_called_once_with(
                repository_root=self.repo
            )
            runtime_manifest_loader.assert_called_once_with(repository_root=self.repo)
            read_client_constructor.assert_called_once_with(
                api_key="TEST_PAPER_KEY",
                secret_key="TEST_PAPER_SECRET",
            )
            risk_store_constructor.assert_called_once_with(
                self.state.resolve() / "core.sqlite3"
            )
            risk_source_constructor.assert_called_once()
            trade_observer_constructor.assert_called_once()
            trade_poller_constructor.assert_called_once_with(
                trade_observer,
                ttl_seconds=1,
            )
            canary_stack_constructor.assert_not_called()

            market_data_rest_constructor.assert_called_once_with(
                api_key="TEST_PAPER_KEY",
                secret_key="TEST_PAPER_SECRET",
                clock=runner._now,
            )
            calendar_rest_constructor.assert_called_once_with(
                api_key="TEST_PAPER_KEY",
                secret_key="TEST_PAPER_SECRET",
                clock=runner._now,
            )
            rest_kwargs = rest_source_constructor.call_args.kwargs
            self.assertIs(calendar_rest, rest_kwargs["calendar_rest"])
            self.assertIs(market_data_rest, rest_kwargs["market_data_rest"])
            self.assertEqual(
                specification_sha256,
                rest_kwargs["specification_sha256"],
            )

            coordinator_constructor.assert_called_once()
            coordinator_kwargs = coordinator_constructor.call_args.kwargs
            self.assertIs(rest_data_source, coordinator_kwargs["rest_source"])
            self.assertIs(risk_source, coordinator_kwargs["risk_source"])
            self.assertIs(
                market_data_rest,
                coordinator_kwargs["market_data_rest"],
            )
            self.assertEqual(
                specification_sha256,
                coordinator_kwargs["specification_sha256"],
            )
            self.assertEqual(
                manifest_byte_sha256,
                coordinator_kwargs["manifest_byte_sha256"],
            )
            self.assertEqual(STRATEGY_ID, coordinator_kwargs["strategy_id"])
            self.assertEqual(MODEL_ID, coordinator_kwargs["model_id"])
            self.assertEqual(FROZEN_UNIVERSE, coordinator_kwargs["symbols"])
            stream_lease = coordinator_kwargs["stream_lease_factory"](
                "production_session_run"
            )
            self.assertIs(risk_store, stream_lease.store)
            self.assertEqual("production_session_run", stream_lease.owner_id)
            self.assertEqual("session_market_data_stream", stream_lease.name)
            self.assertEqual(timedelta(seconds=15), stream_lease.ttl)
            self.assertIs(runner._now, stream_lease.clock)

            scheduled_engine_constructor.assert_called_once()
            scheduled_kwargs = scheduled_engine_constructor.call_args.kwargs
            self.assertIs(data_coordinator, scheduled_kwargs["data_source"])
            self.assertIs(
                data_coordinator,
                scheduled_kwargs["risk_snapshot_source"],
            )
            self.assertEqual(
                specification_sha256,
                scheduled_kwargs["specification_sha256"],
            )
            self.assertEqual(
                manifest_byte_sha256,
                scheduled_kwargs["manifest_byte_sha256"],
            )
            self.assertEqual(
                specification_sha256,
                scheduled_kwargs["recovery_specification_sha256"],
            )
            self.assertEqual(
                manifest_byte_sha256,
                scheduled_kwargs["recovery_manifest_byte_sha256"],
            )
            self.assertIs(risk_policy, scheduled_kwargs["risk_policy"])

            stack_factory = scheduled_kwargs["stack_factory"]
            normal_stack = stack_factory(
                run_id="autocanary_20260901_test",
                symbol="SPY",
                candidate_authority=object(),
                recovery_required=False,
            )
            self.assertIsNotNone(normal_stack)
            runtime_reproof.assert_called_once_with()
            self.assertEqual(
                ["runtime_reproof", "stack_composition"],
                composition_order,
            )
            self.assertFalse(
                canary_stack_constructor.call_args.kwargs["cleanup_only"]
            )

            runtime_reproof.reset_mock()
            composition_order.clear()
            recovery_stack = stack_factory(
                run_id="autocanary_20260901_test",
                symbol="SPY",
                candidate_authority=object(),
                recovery_required=True,
            )
            self.assertIsNotNone(recovery_stack)
            runtime_reproof.assert_not_called()
            self.assertEqual(["stack_composition"], composition_order)
            self.assertTrue(
                canary_stack_constructor.call_args.kwargs["cleanup_only"]
            )

            stock_stream_constructor.assert_not_called()
            stock_stream.start.assert_not_called()
            stock_stream.run.assert_not_called()
            stock_stream.run_forever.assert_not_called()

            on_bar = MagicMock(name="on_bar")
            bar_stream_factory = coordinator_kwargs["bar_stream_factory"]
            self.assertIs(stock_stream, bar_stream_factory(on_bar))
            stream_kwargs = stock_stream_constructor.call_args.kwargs
            self.assertEqual(Feed.IEX, stream_kwargs["feed"])
            self.assertEqual(FROZEN_UNIVERSE, stream_kwargs["symbols"])
            self.assertIs(on_bar, stream_kwargs["on_bar"])
            self.assertIsNone(stream_kwargs["on_quote"])
            self.assertTrue(stream_kwargs["subscribe_bars"])
            self.assertFalse(stream_kwargs["subscribe_quotes"])
            self.assertIs(runner._now, stream_kwargs["clock"])
            stock_stream.start.assert_not_called()
            stock_stream.run.assert_not_called()
            stock_stream.run_forever.assert_not_called()

            close_order: list[str] = []
            coordinator_close_attempts = 0

            def close_coordinator() -> None:
                nonlocal coordinator_close_attempts
                coordinator_close_attempts += 1
                close_order.append("coordinator")
                if coordinator_close_attempts == 1:
                    raise RuntimeError("coordinator close failed")

            def close_risk_store() -> None:
                close_order.append("risk_store")

            data_coordinator.close.side_effect = close_coordinator
            risk_store.close.side_effect = close_risk_store
            with self.assertRaisesRegex(
                TrustedRuntimeError,
                "session resources did not close cleanly",
            ):
                engine.close()

            self.assertEqual(["coordinator"], close_order)
            data_coordinator.close.assert_called_once_with()
            risk_store.close.assert_not_called()

            engine.close()
            self.assertEqual(["coordinator", "coordinator", "risk_store"], close_order)
            self.assertEqual(2, data_coordinator.close.call_count)
            risk_store.close.assert_called_once_with()

    def test_runtime_entry_authority_reproof_fails_closed(self) -> None:
        runner = self.runner(FakeInvoker())
        with self.assertRaisesRegex(
            TrustedRuntimeError,
            "runtime entry-authority reproof is unavailable",
        ):
            runner._require_fresh_runtime_entry_authority()

        invalid_proofs = (
            {},
            {
                "status": "INSTALLED",
                "receipt_valid": False,
                "task_contract_valid": True,
                "private_acl_contract_valid": True,
            },
            {
                "status": "INSTALLED",
                "receipt_valid": True,
                "task_contract_valid": True,
                "private_acl_contract_valid": True,
                "shutdown_reconciliation_required": True,
            },
        )
        for proof in invalid_proofs:
            with (
                self.subTest(proof=proof),
                self.assertRaisesRegex(
                    TrustedRuntimeError,
                    "runtime entry-authority reproof did not authorize entry",
                ),
            ):
                self.runner(
                    FakeInvoker(),
                    runtime_entry_authority_refresher=lambda proof=proof: proof,
                )._require_fresh_runtime_entry_authority()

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
        self.assertTrue(result.durable_lifecycle_proven)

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
        contradictory["production_paper_risk_profile"] = ScheduledSessionResult(
            status=SessionStatus.NO_TRADE,
            reason_codes=("PREREGISTERED_NO_TRADE",),
            observed_at_utc=NOW,
        ).to_mapping()["production_paper_risk_profile"]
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
        self.assertEqual("AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED", result.reason_code)

    def test_watchdog_recovery_relaunches_continuous_session_worker(self) -> None:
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
        self.assertEqual([None], engine.calls)
        self.assertEqual("DUE_WORK_PERSISTED", result.status)
        self.assertIsNotNone(result.due_job_id)
        self.assertEqual(1, runner.status()["due_job_count"])

    def test_nightly_invokes_existing_workflow_but_retains_missing_input_as_due(
        self,
    ) -> None:
        invoker = FakeInvoker()
        automated = FakeAutomatedResearch(
            unavailable_reason="NIGHTLY_VERIFIED_FIXTURES_MISSING"
        )
        result = self.runner(invoker, automated_research=automated).run_phase(
            "nightly",
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            scheduled_for_utc=NOW,
        )
        self.assertEqual("NIGHTLY_VERIFIED_FIXTURES_MISSING", result.reason_code)
        self.assertIsNotNone(result.due_job_id)
        self.assertEqual([], invoker.calls)

    def test_incomplete_capture_runs_nonblocking_library_only_evolution(
        self,
    ) -> None:
        invoker = FakeInvoker()
        automated = FakeAutomatedResearch(
            unavailable_reason="FOUR_SYMBOL_CAPTURE_INCOMPLETE",
            unavailable_evidence_sha256="f" * 64,
            unavailable_missing_symbols=("SPY", "DIA"),
        )
        with patch(
            "alpaca_bot.research_worker.run_nightly_library_evolution_fallback",
            return_value={"status": "CAMPAIGN_COMPLETED"},
        ) as fallback:
            result = self.runner(
                invoker,
                automated_research=automated,
            ).run_phase(
                "nightly",
                state=AutonomyState.DETERMINISTIC_CANARY_READY,
                scheduled_for_utc=NOW,
            )

        self.assertEqual("FOUR_SYMBOL_CAPTURE_INCOMPLETE", result.reason_code)
        self.assertIsNotNone(result.due_job_id)
        self.assertEqual([], invoker.calls)
        fallback.assert_called_once()
        fallback_arguments = dict(fallback.call_args.kwargs)
        observed_state_root = fallback_arguments.pop("state_root")
        self.assertTrue(self.state.samefile(observed_state_root))
        self.assertEqual(
            {
                "as_of": NOW,
                "missing_symbols": ("SPY", "DIA"),
                "capture_evidence_sha256": "f" * 64,
            },
            fallback_arguments,
        )

    def test_nightly_passes_the_verified_four_symbol_fixture_set(self) -> None:
        invoker = FakeInvoker(
            WorkflowInvocation(
                0,
                {
                    "model_or_policy_mutated": False,
                    "active_model_or_policy_mutated": False,
                    "result": {},
                },
            )
        )
        automated = FakeAutomatedResearch(fixture_count=4)
        result = self.runner(invoker, automated_research=automated).run_phase(
            "nightly",
            state=AutonomyState.DETERMINISTIC_CANARY_READY,
            scheduled_for_utc=NOW,
        )

        self.assertEqual("NIGHTLY_WORK_COMPLETED", result.reason_code)
        self.assertEqual(4, result.research_fixture_count)
        self.assertEqual("nightly", invoker.calls[0][0])
        self.assertEqual(4, invoker.calls[0][1].count("--fixture"))
        self.assertEqual("NO_EDGE_CLAIM", result.receipt["strategy_edge_claim"])
        self.assertFalse(result.receipt["automatic_strategy_promotion"])
        self.assertNotIn("workflow_subprocess_diagnostic", result.receipt)

    def test_nightly_failure_diagnostic_is_persisted_in_hashed_receipt(self) -> None:
        diagnostic = WorkflowSubprocessDiagnostic(
            outcome="EXITED",
            process_exit_code=37,
            stdout_bytes=126,
            stderr_bytes=29,
            stdout_excerpt=(
                '{"error_type":"MetaDatasetCausalityError",'
                '"message":"offline research worker failed closed",'
                '"status":"FAILED_SAFE"}'
            ),
            stderr_excerpt="[SANITIZED_NON_MACHINE_OUTPUT_REDACTED]",
            stdout_truncated_or_redacted=True,
            stderr_truncated_or_redacted=True,
        )
        invoker = FakeInvoker(
            WorkflowInvocation(
                37,
                {
                    "status": "FAILED_SAFE",
                    "error_type": "MetaDatasetCausalityError",
                    "message": "offline research worker failed closed",
                },
                diagnostic,
            )
        )
        automated = FakeAutomatedResearch(fixture_count=63)
        automated.verify_outcome = MagicMock(
            side_effect=AutomatedResearchError("nightly CLI workflow failed")
        )
        with patch("alpaca_bot.autonomy_runtime.load_production_runtime_v9_binding"):
            runner = self.runner(invoker, automated_research=automated)

        with patch("alpaca_bot.autonomy_runtime.load_production_runtime_v9_binding"):
            result = runner.run_phase(
                "nightly",
                state=AutonomyState.DETERMINISTIC_CANARY_READY,
                scheduled_for_utc=NOW,
            )

        self.assertEqual("BLOCKED_SAFE", result.status)
        self.assertEqual("NIGHTLY_WORKFLOW_EVIDENCE_REJECTED", result.reason_code)
        persisted = runner.status()["latest_receipts_by_phase"]["nightly"]
        process = persisted["workflow_subprocess_diagnostic"]
        self.assertEqual(37, process["process_exit_code"])
        self.assertIn("MetaDatasetCausalityError", process["stdout_excerpt"])
        self.assertEqual(result.receipt["receipt_sha256"], persisted["receipt_sha256"])
        serialized = json.dumps(persisted, sort_keys=True)
        self.assertNotIn("--fixture", serialized)
        self.assertFalse(process["secret_values_included"])
        self.assertFalse(process["provider_response_payloads_included"])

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
        runner = self.runner(
            invoker,
            adaptive_governance=governance,
            automated_research=FakeAutomatedResearch(),
        )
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


class ZeroMutationFailClosedRecoveryTests(unittest.TestCase):
    """The immediate-recovery branch must demand every piece of evidence.

    Regression for 2026-08-20: a dispatch-stage quote_stale rejection that
    submitted nothing and was owner-verified flat still cost the following
    full trading day, because recovery treated it exactly like a genuine
    risk event and waited for a complete elapsed market session.
    """

    DISABLED_AT = datetime(2026, 8, 19, 14, 38, 17, tzinfo=timezone.utc)

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        from alpaca_bot.storage import CoreStore

        self.store = CoreStore(Path(self.directory.name) / "core.sqlite3")
        self.addCleanup(self.store.close)

    def _append_full_evidence(self) -> None:
        moment = self.DISABLED_AT
        self.store.append_audit(
            "dispatch_blocked",
            "run-zm",
            {"intent_id": "intent-zm", "reason": "dispatch_risk_rejected"},
            occurred_at_utc=moment - timedelta(seconds=5),
        )
        self.store.append_audit(
            "controller_revoked_entry_retired",
            "run-zm",
            {
                "broker_mutations": 0,
                "broker_order_confirmed_absent": True,
                "submission_attempts": 0,
                "intent_id": "intent-zm",
            },
            occurred_at_utc=moment - timedelta(seconds=4),
        )
        self.store.append_audit(
            "execution_unfrozen",
            None,
            {
                "cleared_freeze_reason": "dispatch_risk_rejected",
                "reason": "verified_flat_owner_scoped_recovery_complete",
            },
            occurred_at_utc=moment,
        )

    @staticmethod
    def _flat_client(
        *,
        status: str = "ACTIVE",
        trading_blocked: bool = False,
        open_orders: tuple = (),
        positions: tuple = (),
    ) -> object:
        account = SimpleNamespace(status=status, trading_blocked=trading_blocked)
        return SimpleNamespace(
            get_account=lambda: account,
            list_open_orders=lambda: open_orders,
            list_positions=lambda: positions,
        )

    def _verify(self, client: object | None = None) -> bool:
        runner = object.__new__(ProductionPhaseRunner)
        return runner._zero_mutation_fail_closed_recovery_verified(
            self.store,
            client or self._flat_client(),
            disabled_at=self.DISABLED_AT,
        )

    def test_full_zero_mutation_evidence_recovers_immediately(self) -> None:
        self._append_full_evidence()
        self.assertTrue(self._verify())

    def test_missing_unfreeze_evidence_keeps_calendar_path(self) -> None:
        self._append_full_evidence()
        with self.store._transaction() as connection:
            connection.execute(
                "DELETE FROM audit_events WHERE event_type = 'execution_unfrozen'"
            )
        self.assertFalse(self._verify())

    def test_any_submission_attempt_keeps_calendar_path(self) -> None:
        moment = self.DISABLED_AT
        self.store.append_audit(
            "dispatch_blocked",
            "run-zm",
            {"intent_id": "intent-zm", "reason": "dispatch_risk_rejected"},
            occurred_at_utc=moment - timedelta(seconds=5),
        )
        self.store.append_audit(
            "controller_revoked_entry_retired",
            "run-zm",
            {
                "broker_mutations": 0,
                "broker_order_confirmed_absent": True,
                "submission_attempts": 1,
                "intent_id": "intent-zm",
            },
            occurred_at_utc=moment - timedelta(seconds=4),
        )
        self.store.append_audit(
            "execution_unfrozen",
            None,
            {
                "cleared_freeze_reason": "dispatch_risk_rejected",
                "reason": "verified_flat_owner_scoped_recovery_complete",
            },
            occurred_at_utc=moment,
        )
        self.assertFalse(self._verify())

    def test_nonzero_broker_mutations_keep_calendar_path(self) -> None:
        moment = self.DISABLED_AT
        self.store.append_audit(
            "dispatch_blocked",
            "run-zm",
            {"intent_id": "intent-zm", "reason": "dispatch_risk_rejected"},
            occurred_at_utc=moment - timedelta(seconds=5),
        )
        self.store.append_audit(
            "controller_revoked_entry_retired",
            "run-zm",
            {
                "broker_mutations": 1,
                "broker_order_confirmed_absent": True,
                "submission_attempts": 0,
                "intent_id": "intent-zm",
            },
            occurred_at_utc=moment - timedelta(seconds=4),
        )
        self.store.append_audit(
            "execution_unfrozen",
            None,
            {
                "cleared_freeze_reason": "dispatch_risk_rejected",
                "reason": "verified_flat_owner_scoped_recovery_complete",
            },
            occurred_at_utc=moment,
        )
        self.assertFalse(self._verify())

    def test_other_freeze_reason_keeps_calendar_path(self) -> None:
        moment = self.DISABLED_AT
        self.store.append_audit(
            "dispatch_blocked",
            "run-zm",
            {"intent_id": "intent-zm", "reason": "dispatch_ledger_invalid"},
            occurred_at_utc=moment - timedelta(seconds=5),
        )
        self._append_full_evidence()
        self.assertFalse(self._verify())

    def test_open_order_keeps_calendar_path(self) -> None:
        self._append_full_evidence()
        client = self._flat_client(open_orders=(SimpleNamespace(),))
        self.assertFalse(self._verify(client))

    def test_open_position_keeps_calendar_path(self) -> None:
        self._append_full_evidence()
        client = self._flat_client(positions=(SimpleNamespace(),))
        self.assertFalse(self._verify(client))

    def test_blocked_account_keeps_calendar_path(self) -> None:
        self._append_full_evidence()
        client = self._flat_client(trading_blocked=True)
        self.assertFalse(self._verify(client))

    def test_frozen_store_keeps_calendar_path(self) -> None:
        self._append_full_evidence()
        self.store.freeze("dispatch_risk_rejected")
        self.assertFalse(self._verify())

    def test_no_evidence_keeps_calendar_path(self) -> None:
        self.assertFalse(self._verify())


class StaleRecoveryAppointmentTests(unittest.TestCase):
    """Completed recoveries must retire their leftover future appointments.

    Regression for 2026-08-20T14:11Z: after the zero-mutation recovery
    re-armed the controller, a GET_ONLY_FIXED_RISK_RECOVERY row persisted
    earlier that morning (scheduled 2026-08-21T13:30Z) kept every watchdog
    tick on DUE_WORK_NOT_READY, blocking preflight for the whole day.
    """

    NOW = datetime(2026, 8, 20, 14, 20, tzinfo=timezone.utc)

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.work = PhaseWorkStore(Path(self.directory.name) / "phase_work.sqlite3")
        self.runner = object.__new__(ProductionPhaseRunner)
        self.runner.work = self.work

    def _persist_recovery(self) -> None:
        self.work.persist_due(
            phase="watchdog",
            work_kind="GET_ONLY_FIXED_RISK_RECOVERY",
            scheduled_for_utc=self.NOW + timedelta(hours=23),
            reason_code="NEXT_ELIGIBLE_CLEAN_SESSION_NOT_COMPLETE",
            now_utc=self.NOW - timedelta(minutes=10),
        )

    def _retire(self, state: AutonomyState):
        pending = self.work.next_due(phases=("watchdog",))
        return self.runner._retire_stale_safe_disabled_recovery_work(
            pending, due_phases=("watchdog",), state=state, now=self.NOW
        )

    def test_recovered_state_retires_the_stale_appointment(self) -> None:
        self._persist_recovery()
        remaining = self._retire(AutonomyState.READ_ONLY_PREFLIGHT)
        self.assertIsNone(remaining)
        self.assertIsNone(self.work.next_due(phases=("watchdog",)))

    def test_safe_disabled_keeps_its_appointment(self) -> None:
        self._persist_recovery()
        remaining = self._retire(AutonomyState.SAFE_DISABLED_STATE)
        self.assertIsNotNone(remaining)
        self.assertEqual(
            "GET_ONLY_FIXED_RISK_RECOVERY",
            str(self.work.next_due(phases=("watchdog",))["work_kind"]),
        )

    def test_other_work_kinds_are_never_retired(self) -> None:
        self.work.persist_due(
            phase="watchdog",
            work_kind="AUTONOMOUS_CANARY_SESSION",
            scheduled_for_utc=self.NOW + timedelta(hours=1),
            reason_code="OFFICIAL_SESSION_NOT_OPEN",
            now_utc=self.NOW - timedelta(minutes=10),
        )
        remaining = self._retire(AutonomyState.READ_ONLY_PREFLIGHT)
        self.assertIsNotNone(remaining)
        self.assertEqual("AUTONOMOUS_CANARY_SESSION", str(remaining["work_kind"]))

    def test_no_pending_work_is_a_no_op(self) -> None:
        self.assertIsNone(self._retire(AutonomyState.READ_ONLY_PREFLIGHT))


if __name__ == "__main__":
    unittest.main()
