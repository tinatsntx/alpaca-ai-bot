from __future__ import annotations

import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from tools.repository_preflight import (
    DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
    FORBIDDEN_WORKFLOW_COMMANDS,
    MAX_CANDIDATE_BYTES,
    REQUIRED_RELEASE_ARTIFACT_PATHS,
    REQUIRED_TRACKED_RELEASE_PATHS,
    REVIEWED_ARTIFACT_PATHS,
    RUNTIME_R21_ARTIFACT_PATH,
    RUNTIME_R23_ARTIFACT_PATH,
    RUNTIME_R24_ARTIFACT_PATH,
    RUNTIME_R25_ARTIFACT_PATH,
    RUNTIME_R26_ARTIFACT_PATH,
    RUNTIME_R27_ARTIFACT_PATH,
    RUNTIME_R28_ARTIFACT_PATH,
    RUNTIME_R29_ARTIFACT_PATH,
    RUNTIME_R30_ARTIFACT_PATH,
    RUNTIME_R31_ARTIFACT_PATH,
    RUNTIME_R32_ARTIFACT_PATH,
    RUNTIME_R33_ARTIFACT_PATH,
    RUNTIME_R34_ARTIFACT_PATH,
    RUNTIME_R35_ARTIFACT_PATH,
    RUNTIME_R36_ARTIFACT_PATH,
    RUNTIME_R37_ARTIFACT_PATH,
    RUNTIME_R38_ARTIFACT_PATH,
    RUNTIME_R39_ARTIFACT_PATH,
    RUNTIME_R40_ARTIFACT_PATH,
    RUNTIME_R41_ARTIFACT_PATH,
    RUNTIME_R42_ARTIFACT_PATH,
    RUNTIME_R43_ARTIFACT_PATH,
    RUNTIME_R44_ARTIFACT_PATH,
    RUNTIME_R45_ARTIFACT_PATH,
    RUNTIME_R46_ARTIFACT_PATH,
    RUNTIME_R47_ARTIFACT_PATH,
    RUNTIME_R48_ARTIFACT_PATH,
    RUNTIME_R49_ARTIFACT_PATH,
    RUNTIME_R50_ARTIFACT_PATH,
    RUNTIME_R51_ARTIFACT_PATH,
    RUNTIME_R52_ARTIFACT_PATH,
    RUNTIME_R53_ARTIFACT_PATH,
    RUNTIME_R54_ARTIFACT_PATH,
    RUNTIME_R55_ARTIFACT_PATH,
    WINDOWS_CP312_OFFLINE_RUNTIME_MANIFEST_PATH,
    _scan_bytes,
    is_private_path,
    scan_repository,
    scan_staged_index,
)


def _git(root: Path, *arguments: str) -> None:
    subprocess.run(
        ["git", *arguments],
        cwd=root,
        check=True,
        capture_output=True,
    )


class RepositoryPreflightTests(unittest.TestCase):
    def test_r15_dynamic_capture_artifact_is_release_allowlisted(self) -> None:
        self.assertIn(DYNAMIC_CAPTURE_R15_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(DYNAMIC_CAPTURE_R15_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(DYNAMIC_CAPTURE_R15_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(DYNAMIC_CAPTURE_R15_ARTIFACT_PATH))
        self.assertTrue(
            is_private_path(
                DYNAMIC_CAPTURE_R15_ARTIFACT_PATH.replace(".json", "_copy.json")
            )
        )

    def test_r55_phase13_preflight_correction_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R55_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R55_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R55_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R55_ARTIFACT_PATH))

    def test_r14_dynamic_capture_artifact_is_release_allowlisted(self) -> None:
        self.assertIn(DYNAMIC_CAPTURE_R14_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(DYNAMIC_CAPTURE_R14_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(DYNAMIC_CAPTURE_R14_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(DYNAMIC_CAPTURE_R14_ARTIFACT_PATH))

    def test_r51_final_tests_only_coverage_closure_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R51_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R51_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R51_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R51_ARTIFACT_PATH))

    def test_r52_phase13_reliability_scanner_closure_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R52_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R52_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R52_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R52_ARTIFACT_PATH))

    def test_r53_phase13_reliability_scanner_closure_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R53_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R53_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R53_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R53_ARTIFACT_PATH))

    def test_r54_phase13_reliability_scanner_closure_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R54_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R54_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R54_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R54_ARTIFACT_PATH))

    def test_r50_tests_only_coverage_closure_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R50_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R50_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R50_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R50_ARTIFACT_PATH))

    def test_r49_linux_ci_directory_closure_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R49_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R49_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R49_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R49_ARTIFACT_PATH))

    def test_r48_post_review_security_closure_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R48_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R48_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R48_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R48_ARTIFACT_PATH))

    def test_r47_combined_security_governance_closure_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R47_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R47_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R47_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R47_ARTIFACT_PATH))

    def test_r46_current_successor_compatibility_closure_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R46_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R46_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R46_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R46_ARTIFACT_PATH))

    def test_r45_linux_current_predecessor_closure_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R45_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R45_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R45_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R45_ARTIFACT_PATH))

    def test_r44_auxiliary_current_loader_closure_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R44_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R44_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R44_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R44_ARTIFACT_PATH))

    def test_r43_sensitive_output_security_closure_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R43_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R43_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R43_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R43_ARTIFACT_PATH))

    def test_r42_nightly_operator_relay_security_closure_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R42_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R42_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R42_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R42_ARTIFACT_PATH))

    def test_r41_final_protocol_projection_repair_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R41_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R41_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R41_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R41_ARTIFACT_PATH))

    def test_r40_nightly_ai_growth_governance_repair_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R40_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R40_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R40_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R40_ARTIFACT_PATH))

    def test_r39_session_receipt_projection_repair_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R39_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R39_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R39_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R39_ARTIFACT_PATH))

    def test_r38_historical_fixture_checkout_repair_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R38_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R38_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R38_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R38_ARTIFACT_PATH))

    def test_r37_checkout_stable_lock_repair_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R37_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R37_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R37_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R37_ARTIFACT_PATH))

    def test_r36_research_operator_truth_repair_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R36_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R36_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R36_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R36_ARTIFACT_PATH))

    def test_r35_runtime_entry_authority_reproof_fix_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R35_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R35_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R35_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R35_ARTIFACT_PATH))

    def test_r34_nightly_zero_candidate_fix_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R34_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R34_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R34_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R34_ARTIFACT_PATH))

    def test_r33_render_causal_order_fix_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R33_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R33_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R33_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R33_ARTIFACT_PATH))

    def test_r32_render_child_reaping_fix_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R32_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R32_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R32_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R32_ARTIFACT_PATH))

    def test_r31_render_nightly_schedule_change_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R31_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R31_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R31_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R31_ARTIFACT_PATH))

    def test_r30_render_nightly_capacity_upgrade_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R30_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R30_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R30_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R30_ARTIFACT_PATH))

    def test_r29_render_shutdown_controller_path_repair_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R29_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R29_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R29_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R29_ARTIFACT_PATH))

    def test_r28_render_shutdown_no_exposure_recovery_is_release_allowlisted(
        self,
    ) -> None:
        self.assertIn(RUNTIME_R28_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R28_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R28_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R28_ARTIFACT_PATH))

    def test_r27_render_engine_failure_recovery_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R27_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R27_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R27_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R27_ARTIFACT_PATH))

    def test_r26_render_session_recovery_repair_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R26_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R26_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R26_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R26_ARTIFACT_PATH))

    def test_r25_paper_only_render_repair_is_release_allowlisted(self) -> None:
        self.assertIn(RUNTIME_R25_ARTIFACT_PATH, REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertIn(RUNTIME_R25_ARTIFACT_PATH, REQUIRED_RELEASE_ARTIFACT_PATHS)
        self.assertIn(RUNTIME_R25_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(RUNTIME_R25_ARTIFACT_PATH))

    def test_r10_release_closure_is_exactly_allowlisted(self) -> None:
        self.assertTrue(
            {
                "alpaca_bot/dynamic_capture_r10_pins.py",
                DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
                "tests/test_build_dynamic_capture_source_successor_r10.py",
                "tools/build_dynamic_capture_source_successor_r10.py",
            }.issubset(REQUIRED_TRACKED_RELEASE_PATHS)
        )
        self.assertIn(
            DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
            REQUIRED_RELEASE_ARTIFACT_PATHS,
        )
        self.assertIn(DYNAMIC_CAPTURE_R10_ARTIFACT_PATH, REVIEWED_ARTIFACT_PATHS)
        self.assertFalse(is_private_path(DYNAMIC_CAPTURE_R10_ARTIFACT_PATH))
        self.assertTrue(
            is_private_path(
                DYNAMIC_CAPTURE_R10_ARTIFACT_PATH.replace(".json", "_copy.json")
            )
        )

    def test_exact_offline_runtime_manifest_has_a_bounded_large_scan_allowance(
        self,
    ) -> None:
        reviewed = b"{}" + b" " * MAX_CANDIDATE_BYTES
        self.assertEqual(
            [],
            _scan_bytes(reviewed, WINDOWS_CP312_OFFLINE_RUNTIME_MANIFEST_PATH),
        )
        self.assertEqual(
            "UNREVIEWED_LARGE_CANDIDATE",
            _scan_bytes(reviewed, "ops/autonomy/unreviewed-large.json")[0].rule_id,
        )
        oversized = b"{}" + b" " * 4_000_000
        self.assertEqual(
            "UNREVIEWED_LARGE_CANDIDATE",
            _scan_bytes(oversized, WINDOWS_CP312_OFFLINE_RUNTIME_MANIFEST_PATH)[
                0
            ].rule_id,
        )

    def test_required_tracking_fails_closed_without_git_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            report = scan_repository(Path(temporary))
        self.assertEqual("FAILED", report["status"])
        self.assertEqual(
            [
                {
                    "line": None,
                    "path": ".",
                    "rule_id": "REQUIRED_TRACKED_SET_UNAVAILABLE",
                }
            ],
            report["findings"],
        )

    def test_required_release_paths_must_exist_and_be_tracked(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _git(root, "init", "--quiet")
            missing_report = scan_repository(root)
            missing = {
                (item["rule_id"], item["path"]) for item in missing_report["findings"]
            }
            self.assertEqual(
                {
                    ("REQUIRED_RELEASE_PATH_MISSING", path)
                    for path in REQUIRED_TRACKED_RELEASE_PATHS
                },
                missing,
            )

            for relative_path in REQUIRED_TRACKED_RELEASE_PATHS:
                required_path = root / relative_path
                required_path.parent.mkdir(parents=True, exist_ok=True)
                required_path.write_text(
                    "# synthetic external pins\n"
                    if relative_path.endswith(".py")
                    else "{}\n",
                    encoding="utf-8",
                )
            (root / ".gitignore").write_text("artifacts/**\n", encoding="utf-8")
            ignored_artifact = RUNTIME_R21_ARTIFACT_PATH
            _git(
                root, "add", "--", ".gitignore", "alpaca_bot/dynamic_capture_r7_pins.py"
            )
            for relative_path in REQUIRED_TRACKED_RELEASE_PATHS:
                if relative_path != ignored_artifact:
                    _git(root, "add", "--force", "--", relative_path)
            untracked_report = scan_repository(root)
            untracked = {
                (item["rule_id"], item["path"])
                for item in untracked_report["findings"]
                if item["rule_id"].startswith("REQUIRED_RELEASE_PATH_")
            }
            self.assertEqual(
                {("REQUIRED_RELEASE_PATH_UNTRACKED", ignored_artifact)},
                untracked,
            )

            _git(root, "add", "--force", "--", ignored_artifact)
            self.assertEqual("PASSED", scan_repository(root)["status"])
            self.assertEqual("PASSED", scan_staged_index(root)["status"])

            duplicate = root / RUNTIME_R21_ARTIFACT_PATH.replace(".json", "_copy.json")
            duplicate.write_text("{}\n", encoding="utf-8")
            duplicate_ignored = scan_repository(root)
            self.assertEqual("FAILED", duplicate_ignored["status"])
            self.assertIn(
                {
                    "line": None,
                    "path": duplicate.relative_to(root).as_posix(),
                    "rule_id": "REQUIRED_RELEASE_ARTIFACT_DUPLICATE",
                },
                duplicate_ignored["findings"],
            )

            _git(root, "add", "--force", "--", duplicate.relative_to(root).as_posix())
            duplicate_worktree = scan_repository(root)
            duplicate_staged = scan_staged_index(root)
            self.assertEqual("FAILED", duplicate_worktree["status"])
            self.assertEqual("FAILED", duplicate_staged["status"])
            self.assertIn(
                {
                    "line": None,
                    "path": duplicate.relative_to(root).as_posix(),
                    "rule_id": "PRIVATE_PATH_IS_TRACKED",
                },
                duplicate_worktree["findings"],
            )
            self.assertIn(
                {
                    "line": None,
                    "path": duplicate.relative_to(root).as_posix(),
                    "rule_id": "REQUIRED_RELEASE_ARTIFACT_DUPLICATE",
                },
                duplicate_worktree["findings"],
            )
            self.assertIn(
                {
                    "line": None,
                    "path": duplicate.relative_to(root).as_posix(),
                    "rule_id": "PRIVATE_PATH_IS_STAGED",
                },
                duplicate_staged["findings"],
            )

    def test_private_operational_paths_are_never_candidates(self) -> None:
        for path in (
            ".env",
            ".env.local",
            "x application.txt",
            "logs/decisions.jsonl",
            "runtime/core.sqlite3",
            "secrets/alpaca.key",
            "provider_payloads/quote.json",
            "artifacts/baselines/example_source.zip",
            "artifacts/audits/offline_verification.json",
            "artifacts/audits/local_integration_materials.json",
            "artifacts/audits/unreviewed.json",
            "artifacts/models/champion.json",
            "data/bars.json",
            "state/local.json",
            "reports/private/account.md",
        ):
            with self.subTest(path=path):
                self.assertTrue(is_private_path(path))
        self.assertFalse(is_private_path(".env.example"))
        self.assertFalse(is_private_path("tests/fixtures/replay_session.json"))
        self.assertFalse(
            is_private_path("artifacts/audits/historical_paper_execution_baseline.json")
        )
        self.assertFalse(
            is_private_path("artifacts/research/strategy_experiment_ledger.jsonl")
        )
        self.assertFalse(
            is_private_path(
                "artifacts/baselines/production_paper_runtime_v9_manifest.json"
            )
        )
        for path in (
            "artifacts/audits/dynamic_universe_gap_scanner_audit.json",
            "artifacts/audits/dynamic_universe_gap_scanner_audit.md",
            "artifacts/audits/paper-lifecycles/pval_20260723T142728Z_60efb81ca65e.json",
            "artifacts/baselines/paper_execution_authority_source_binding_20260814_r1.json",
            "artifacts/baselines/paper_execution_validated_20260723.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260723.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260723_r2.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260724_r3.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260727_r4.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260728_r5.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260729_r6.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r7.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r8.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260803_r9.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r10.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r11.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r12.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r13.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260806_r14.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260807_r15.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260811_r16.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260812_r17.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r18.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r19.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r20.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260814_r21.json",
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260818_r22.json",
            RUNTIME_R23_ARTIFACT_PATH,
            RUNTIME_R24_ARTIFACT_PATH,
            "artifacts/baselines/adaptive_machine_gate_policy_v1.json",
            "artifacts/coverage_baseline.json",
            "artifacts/paper-runs/validated_20260723_pval_60efb81ca65e.json",
            "artifacts/reconciliation/offline_status_20260723_pval_60efb81ca65e.json",
            "artifacts/research/autonomy_ladder_v1_manifest-5b0ca59eb7d29de12c96ee0f3551f79ddff9bd126fe9a47c47d6ab235cf82f06.json",
            "artifacts/research/autonomy_ladder_v1_source_amendment-1d15314983587340d99fc5b4b9323fa91779a720a0ac7967907a4c7a59b8c737.json",
            "artifacts/research/basic_iex_cohort_cutoff_capture_v1_manifest-9d478fb9061c1bc79518503f493112250bfbddd0fa411a25ccacc760f4e350d2.json",
            "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment-eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3.json",
            "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2.json",
            "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260812_r6-769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c.json",
            "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260814_r7-2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3.json",
            DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
            DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
            "artifacts/research/dynamic_catalyst_watchlist_v10_completion.json",
            "artifacts/research/dynamic_catalyst_watchlist_v10_completion.md",
            "artifacts/research/dynamic_catalyst_watchlist_v10_manifest-890540932b53db5cae11886c67e519cb753ee6709129ba334f8ab4dbc06ff98b.json",
            "artifacts/research/dynamic_catalyst_watchlist_v10_manifest.json",
            "artifacts/research/dynamic_watchlist_entitlement_preflight_v10.json",
            "artifacts/research/eod_liquid_catalyst_swing_v1_hypothesis_20260813.json",
            "artifacts/research/strategy_specification_v1r2_manifest-a82b8d531e110188306bc12e21ba3268cf9ff1af6ff0888799634ffa830348ef.json",
        ):
            with self.subTest(path=path):
                self.assertFalse(is_private_path(path))
        self.assertTrue(
            is_private_path("artifacts/baselines/unreviewed_runtime_payload.json")
        )
        self.assertTrue(
            is_private_path(
                "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260812_r17_copy.json"
            )
        )
        self.assertTrue(
            is_private_path(
                "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r18_copy.json"
            )
        )
        self.assertTrue(
            is_private_path(
                "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r19_copy.json"
            )
        )
        self.assertTrue(
            is_private_path(
                "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r20_copy.json"
            )
        )
        self.assertTrue(
            is_private_path(
                "artifacts/baselines/paper_execution_authority_source_binding_20260814_r1_copy.json"
            )
        )
        self.assertTrue(
            is_private_path(
                "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260814_r21_copy.json"
            )
        )
        self.assertTrue(
            is_private_path(
                "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260812_r6-769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c-copy.json"
            )
        )
        self.assertTrue(
            is_private_path(
                "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260814_r7-2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3-copy.json"
            )
        )
        self.assertTrue(
            is_private_path(
                DYNAMIC_CAPTURE_R8_ARTIFACT_PATH.replace(".json", "-copy.json")
            )
        )
        self.assertTrue(
            is_private_path(
                DYNAMIC_CAPTURE_R9_ARTIFACT_PATH.replace(".json", "-copy.json")
            )
        )
        self.assertTrue(
            is_private_path(
                "artifacts/research/eod_liquid_catalyst_swing_v1_hypothesis_20260813-copy.json"
            )
        )
        self.assertTrue(
            is_private_path(
                "artifacts/audits/paper-lifecycles/unreviewed-lifecycle.json"
            )
        )

    def test_private_files_are_excluded_without_reading_values(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            private_line = "OPENAI_API" + "_KEY=sk-private-value"
            (root / ".env").write_text(private_line, encoding="utf-8")
            (root / "source.py").write_text("value = 1\n", encoding="utf-8")
            report = scan_repository(root, enforce_required_tracking=False)
        self.assertEqual("PASSED", report["status"])
        self.assertEqual([".env"], report["private_paths_present_but_excluded"])
        self.assertNotIn("private-value", json.dumps(report))

    def test_secret_shape_reports_only_path_rule_and_line(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            token_prefix = "token=sk-"
            (root / "bad.txt").write_text(
                token_prefix + "abcdefghijklmnopqrstuvwxyz123456\n", encoding="utf-8"
            )
            report = scan_repository(root, enforce_required_tracking=False)
        self.assertEqual("FAILED", report["status"])
        finding = report["findings"][0]
        self.assertEqual("OPENAI_SECRET_PREFIX", finding["rule_id"])
        self.assertEqual("bad.txt", finding["path"])
        self.assertEqual(1, finding["line"])
        self.assertNotIn("abcdefghijklmnopqrstuvwxyz", json.dumps(report))

    def test_github_workflow_cannot_reference_secrets_or_trading_commands(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            workflow = root / ".github" / "workflows" / "bad.yml"
            workflow.parent.mkdir(parents=True)
            command_lines = "\n".join(
                f"  - run: python -m alpaca_bot.cli {command}"
                for command in FORBIDDEN_WORKFLOW_COMMANDS
            )
            workflow.write_text(
                "key: ${{ secrets.ALPACA_API_KEY }}\n" + command_lines + "\n",
                encoding="utf-8",
            )
            report = scan_repository(root, enforce_required_tracking=False)
        rules = {item["rule_id"] for item in report["findings"]}
        self.assertIn("GITHUB_ACTION_SECRET_REFERENCE", rules)
        self.assertIn("GITHUB_ACTION_TRADING_COMMAND", rules)
        command_findings = [
            item
            for item in report["findings"]
            if item["rule_id"] == "GITHUB_ACTION_TRADING_COMMAND"
        ]
        self.assertEqual(len(FORBIDDEN_WORKFLOW_COMMANDS), len(command_findings))

    def test_placeholders_and_synthetic_test_values_are_allowed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / ".env.example").write_text(
                "ALPACA_API_KEY=<rotate-and-insert-paper-key>\n", encoding="utf-8"
            )
            (root / "test_source.py").write_text(
                'value = "ALPACA_SECRET_KEY=rotated-test-secret"\n', encoding="utf-8"
            )
            report = scan_repository(root, enforce_required_tracking=False)
        self.assertEqual("PASSED", report["status"])

    def test_placeholder_matching_does_not_accept_secret_substrings(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "config.yml").write_text(
                "password: contest-secret-value\n", encoding="utf-8"
            )
            report = scan_repository(root, enforce_required_tracking=False)
        rules = {item["rule_id"] for item in report["findings"]}
        self.assertIn("NON_PLACEHOLDER_SECRET_ASSIGNMENT", rules)

    def test_generic_credentials_and_bearer_tokens_are_rejected(self) -> None:
        credential_value = "Genuine-Passphrase-2026"
        bearer_value = (
            "aB3dE5fG7hJ9kLmN2pQrS4tUvW6xYz8A" + "cD1eF2gH3iJ4kL5mN6oP7qR8sT9uV0wX"
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "config.yml").write_text(
                "database_password: "
                + credential_value
                + "\ndatabase_url: postgresql://owner:"
                + credential_value
                + "@localhost/app\nauthorization: Bearer "
                + bearer_value
                + "\n",
                encoding="utf-8",
            )
            report = scan_repository(root, enforce_required_tracking=False)
        rules = {item["rule_id"] for item in report["findings"]}
        self.assertIn("NON_PLACEHOLDER_SECRET_ASSIGNMENT", rules)
        self.assertIn("CONNECTION_STRING_CREDENTIALS", rules)
        self.assertIn("BEARER_AUTHORIZATION", rules)

    def test_conservative_entropy_rule_rejects_opaque_token(self) -> None:
        opaque_value = (
            "aB3dE5fG7hJ9kLmN2pQrS4tUvW6xYz8A" + "cD1eF2gH3iJ4kL5mN6oP7qR8sT9uV0wX"
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "payload.txt").write_text(opaque_value + "\n", encoding="utf-8")
            report = scan_repository(root, enforce_required_tracking=False)
        rules = {item["rule_id"] for item in report["findings"]}
        self.assertIn("HIGH_ENTROPY_TOKEN", rules)

    def test_unsupported_candidate_binary_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "opaque.bin").write_bytes(b"\xff\xfe\x00\x81")
            report = scan_repository(root, enforce_required_tracking=False)
        self.assertEqual("FAILED", report["status"])
        self.assertEqual(
            "UNSUPPORTED_CANDIDATE_BINARY", report["findings"][0]["rule_id"]
        )

    def test_staged_scan_reads_index_blob_not_rewritten_worktree(self) -> None:
        provider_value = "sk-" + "Ab1Cd2Ef3Gh4Ij5Kl6Mn7Op8Qr9St0Uv"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _git(root, "init", "--quiet")
            candidate = root / "source.txt"
            candidate.write_text(
                "OPENAI_API_KEY=" + provider_value + "\n", encoding="utf-8"
            )
            _git(root, "add", "--", "source.txt")
            candidate.write_text(
                "OPENAI_API_KEY=<rotate-and-insert-key>\n", encoding="utf-8"
            )
            report = scan_staged_index(root)
        rules = {item["rule_id"] for item in report["findings"]}
        self.assertEqual("FAILED", report["status"])
        self.assertIn("OPENAI_SECRET_PREFIX", rules)
        self.assertNotIn(provider_value, json.dumps(report))

    def test_staged_private_path_fails_without_reading_value(self) -> None:
        private_value = "sk-" + "Zy9Xw8Vu7Ts6Rq5Po4Nm3Lk2Ji1Hg0Fe"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _git(root, "init", "--quiet")
            (root / ".env").write_text(
                "OPENAI_API_KEY=" + private_value + "\n", encoding="utf-8"
            )
            _git(root, "add", "--force", "--", ".env")
            report = scan_staged_index(root)
        self.assertEqual("FAILED", report["status"])
        self.assertEqual("PRIVATE_PATH_IS_STAGED", report["findings"][0]["rule_id"])
        self.assertNotIn(private_value, json.dumps(report))


if __name__ == "__main__":
    unittest.main()
