from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import unittest

from alpaca_bot.model_registry import ImmutableModelRegistry, NO_TRADE
from alpaca_bot.static_guard import scan_tree


ROOT = Path(__file__).resolve().parents[1]


class ProjectContractTests(unittest.TestCase):
    def test_required_documents_exist(self) -> None:
        required = {
            "AUDIT_REPORT.md",
            "AUDIT_EVIDENCE.md",
            "CURRENT_ARCHITECTURE.md",
            "TARGET_ARCHITECTURE.md",
            "THREAT_MODEL.md",
            "RISK_REGISTER.md",
            "MIGRATION_PLAN.md",
            "IMPLEMENTATION_STATUS.md",
            "RESEARCH_PROTOCOL.md",
            "LEARNING_AND_PROMOTION_POLICY.md",
            "PAPER_EXECUTION_VALIDATION.md",
            "PAPER_RUN_REPORT.md",
            "OPERATIONS_RUNBOOK.md",
            "KNOWN_LIMITATIONS.md",
        }
        present = {path.name for path in (ROOT / "docs").glob("*.md")}
        self.assertEqual(set(), required - present)

    def test_required_tracked_artifact_contracts_exist(self) -> None:
        required = {
            "baseline": "artifacts/baseline/source_inventory.json",
            "audits": "artifacts/audits/prechange_security_scan.json",
            "experiments": "artifacts/experiments/initial_registry.json",
            "paper-runs": "artifacts/paper-runs/validated.json",
            "reconciliation": "artifacts/reconciliation/offline_status.json",
            "research": "artifacts/research/strategy_specification_v1_manifest.json",
        }
        for name, relative_path in required.items():
            with self.subTest(name=name):
                self.assertTrue((ROOT / relative_path).is_file())

    def test_dependency_lock_is_exact_and_has_no_remote_specs(self) -> None:
        lines = [
            line.strip()
            for line in (ROOT / "requirements.lock").read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        ]
        self.assertTrue(lines)
        for line in lines:
            with self.subTest(requirement=line):
                self.assertRegex(line, r"^[A-Za-z0-9_.-]+==[A-Za-z0-9_.+-]+$")
                self.assertIsNone(
                    re.search(r"(?i)(?:https?://|git\+|@)", line),
                    "dependency locks must not contain URL, VCS, or direct-reference specs",
                )

    def test_example_environment_contains_placeholders_only(self) -> None:
        text = (ROOT / ".env.example").read_text(encoding="utf-8")
        assignments = [line for line in text.splitlines() if line and not line.startswith("#")]
        self.assertTrue(assignments)
        for assignment in assignments:
            key, value = assignment.split("=", 1)
            with self.subTest(key=key):
                self.assertTrue(
                    value.startswith("<") or value.lower() in {"false", "true"},
                    "example environment must contain placeholders/booleans only",
                )
        self.assertIsNone(re.search(r"(?i)sk-[A-Za-z0-9]{12,}", text))

    def test_production_static_guard_passes(self) -> None:
        findings = scan_tree(ROOT)
        self.assertEqual((), findings, "\n".join(map(str, findings)))

    def test_input_manifest_verification_contains_exact_supplied_hashes(self) -> None:
        artifact = json.loads(
            (ROOT / "artifacts" / "audits" / "input_manifest_verification.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual("ALL_INPUT_HASHES_MATCH", artifact["status"])
        self.assertEqual(
            {
                "README_ALPACA_ADAPTIVE_V4.md": "93a2267a567dfbf5f927af25d1ba7b2a86a20c1ae924a0a53bac89489649f9c9",
                "ALPACA_BOT_DEVILS_ADVOCATE_AUDIT_V4.md": "f4721e8a054641f0d3ed722a33c2af4e88c882463dac8b2b28eff36432da972d",
                "ALPACA_ADAPTIVE_PAPER_TRADING_BLUEPRINT_V4.md": "aa9132d4d49edc27fa0fd1cbd54831c274b79d37b9f33262f2222ac4c0db732d",
                "CODEX_MASTER_PROMPT_ALPACA_ADAPTIVE_PAPER_BOT_V4.md": "4de00beff18aaa040080d7bb5c3559ee9451fb06deafca9517a4499f45d361d4",
            },
            artifact["files"],
        )

    def test_empty_runtime_registry_constructs_an_explicit_no_trade_pointer(self) -> None:
        fixed_now = datetime(2026, 7, 21, 15, 0, tzinfo=timezone.utc)
        with TemporaryDirectory() as temporary:
            runtime_root = Path(temporary) / "model-registry"
            self.assertFalse(runtime_root.exists())
            pointer = ImmutableModelRegistry(
                runtime_root,
                now=lambda: fixed_now,
            ).active_pointer()

        self.assertEqual(NO_TRADE, pointer.artifact_id)
        self.assertEqual(NO_TRADE, pointer.lifecycle_state)
        self.assertIsNone(pointer.artifact_sha256)
        self.assertEqual("REGISTRY_INITIALIZED_SAFE", pointer.reason_code)
        self.assertEqual(fixed_now, pointer.updated_at_utc)

    def test_research_and_paper_artifacts_preserve_current_evidence_labels(self) -> None:
        comparison = json.loads(
            (ROOT / "artifacts" / "experiments" / "price_vs_sentiment.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(0, comparison["trial_count"])
        self.assertEqual(0, comparison["failed_trial_count"])
        self.assertEqual("NO_EDGE_CLAIM", comparison["edge_claim"])
        self.assertEqual("NO_TRADE", comparison["champion"])
        self.assertFalse(comparison["paper_fills_used_as_alpha_labels"])

        precursor = json.loads(
            (ROOT / "artifacts" / "paper-runs" / "blocked_safely.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual("HISTORICAL_PRECURSOR_SNAPSHOT", precursor["evidence_scope"])
        self.assertEqual("BLOCKED_SAFELY", precursor["status"])
        self.assertTrue(precursor["superseded"])
        self.assertEqual("validated.json", precursor["superseded_by"])
        self.assertEqual(0, precursor["orders_submitted"])
        self.assertEqual(0, precursor["broker_mutations"])
        self.assertTrue(precursor["broker_truth_queried"])
        self.assertTrue(precursor["runtime_ledger_created"])
        self.assertEqual(0, precursor["broker_open_orders"])
        self.assertEqual(0, precursor["local_order_intents"])
        self.assertEqual(0, precursor["local_owned_fills"])
        self.assertEqual("USER_CONFIRMED", precursor["credential_rotation"])
        self.assertTrue(precursor["dedicated_paper_account_enrolled"])
        self.assertEqual(
            [{
                "symbol": "NVDA",
                "quantity": "30",
                "ownership": "UNOWNED_BY_REBUILT_RUNTIME",
            }],
            precursor["broker_positions"],
        )
        self.assertEqual("NOT_YET_REVALIDATED", precursor["post_rebuild_paper_execution"])

        paper = json.loads(
            (ROOT / "artifacts" / "paper-runs" / "validated.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual("CURRENT_STATIC_STATUS", paper["evidence_scope"])
        self.assertEqual("PAPER_EXECUTION_PATH_VALIDATED", paper["status"])
        self.assertEqual("PAPER_EXECUTION_PATH_VALIDATED", paper["completion_label"])
        self.assertTrue(paper["paper_execution_path_validated"])
        self.assertEqual("VALIDATED", paper["post_rebuild_paper_execution"])
        self.assertEqual("OPERATIONAL", paper["paper_execution_infrastructure"])
        self.assertEqual("pval_20260721T135314Z_09802ddd8d06", paper["validation_run_id"])
        self.assertEqual(3, paper["orders_submitted"])
        self.assertEqual(2, paper["paper_fills_observed"])
        self.assertEqual(4, paper["broker_mutations"])
        self.assertEqual(
            {
                "nonmarketable_probe": "canceled",
                "fillable_entry": "filled",
                "owned_exit": "filled",
            },
            paper["intent_states"],
        )
        self.assertTrue(paper["broker_truth_queried"])
        self.assertTrue(paper["flat"])
        self.assertEqual(0, paper["broker_open_orders"])
        self.assertEqual([], paper["broker_positions"])
        self.assertEqual("0", paper["local_owned_position_quantity"])
        self.assertEqual([], paper["restart_reconciliation_reason_codes"])
        self.assertEqual("paper_validation_failed_safe", paper["prior_freeze_reason"])
        self.assertTrue(paper["validation_freeze_cleared"])
        self.assertIsNone(paper["current_freeze_reason"])
        self.assertEqual(0, paper["unowned_objects_modified"])
        self.assertEqual("NO_TRADE", paper["adaptive_champion"])
        self.assertFalse(paper["strategy_edge_validated"])
        self.assertEqual("FORBIDDEN", paper["live_money_execution"])

        reconciliation = json.loads(
            (ROOT / "artifacts" / "reconciliation" / "offline_status.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual("RECONCILED_FLAT", reconciliation["status"])
        self.assertEqual(
            "POST_REBUILD_PAPER_EXECUTION_RESTART",
            reconciliation["evidence_scope"],
        )
        self.assertTrue(reconciliation["runtime_ledger_created"])
        self.assertEqual(0, reconciliation["local_owned_open_orders"])
        self.assertEqual(0, reconciliation["local_owned_positions"])
        self.assertEqual("0", reconciliation["local_owned_position_quantity"])
        self.assertEqual(3, reconciliation["local_order_intents"])
        self.assertEqual(3, reconciliation["local_terminal_intents"])
        self.assertEqual(2, reconciliation["local_owned_fills"])
        self.assertTrue(reconciliation["broker_truth_queried"])
        self.assertEqual(0, reconciliation["broker_open_orders"])
        self.assertEqual([], reconciliation["broker_positions"])
        self.assertEqual(4, reconciliation["broker_mutations"])
        self.assertIsNone(reconciliation["reason_code"])
        self.assertEqual([], reconciliation["reconciliation_reasons"])
        self.assertTrue(reconciliation["flat"])
        self.assertFalse(reconciliation["freeze_active"])
        self.assertTrue(reconciliation["validation_freeze_cleared"])
        self.assertIsNone(reconciliation["current_freeze_reason"])
        self.assertEqual(0, reconciliation["unowned_objects_modified"])

        lifecycle = json.loads(
            (ROOT / "artifacts" / "audits" / "post_rebuild_paper_lifecycle.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual("VALIDATED", lifecycle["status"])
        self.assertTrue(lifecycle["flat"])
        self.assertEqual(
            [
                "BLOCKED_BEFORE_BROKER_SUBMISSION",
                "FAILED_SAFE_WITH_OWNED_POSITION",
                "LIFECYCLE_FLAT_AWAITING_PROCESS_RESTART",
                "SUPERSEDED_INCOMPLETE_RESTART_EVIDENCE",
                "VALIDATED",
            ],
            [item["status"] for item in lifecycle["lifecycle_history"]],
        )
        self.assertFalse(lifecycle["lifecycle_history"][0]["broker_order_identity_created"])
        self.assertEqual(0, lifecycle["lifecycle_history"][0]["submission_attempts"])
        self.assertFalse(lifecycle["lifecycle_history"][1]["owner_scoped_cleanup_flat"])
        self.assertTrue(lifecycle["lifecycle_history"][-1]["validation_freeze_cleared"])
        self.assertIsNone(lifecycle["lifecycle_history"][-1]["current_freeze_reason"])

    def test_scheduler_templates_set_working_directory_and_stable_slot(self) -> None:
        for name, command in (
            ("run_nightly.ps1", "nightly"),
            ("run_weekly.ps1", "weekly"),
        ):
            with self.subTest(name=name):
                text = (ROOT / "ops" / name).read_text(encoding="utf-8")
                self.assertIn("Set-Location -LiteralPath $repo", text)
                self.assertIn(f"-m alpaca_bot.cli {command} --as-of $ScheduledForUtc", text)
                self.assertNotIn("schtasks", text.lower())


if __name__ == "__main__":
    unittest.main()
