from __future__ import annotations

import unittest

from alpaca_bot.draft_radar import (
    ROUTINE,
    SAFETY_CRITICAL,
    DraftRadarError,
    classify_path,
    is_sealed_bound,
    parse_unified_diff_paths,
    radar_report,
)


ROUTINE_DIFF = """\
diff --git a/docs/OPERATIONS_RUNBOOK.md b/docs/OPERATIONS_RUNBOOK.md
index 1111111..2222222 100644
--- a/docs/OPERATIONS_RUNBOOK.md
+++ b/docs/OPERATIONS_RUNBOOK.md
@@ -1,2 +1,2 @@
-old
+new
 context
"""

CRITICAL_DIFF = """\
diff --git a/alpaca_bot/broker.py b/alpaca_bot/broker.py
index 1111111..2222222 100644
--- a/alpaca_bot/broker.py
+++ b/alpaca_bot/broker.py
@@ -1,1 +1,1 @@
-paper = True
+paper = "configurable"
"""

NEW_FILE_DIFF = """\
diff --git a/docs/NEW_GUIDE.md b/docs/NEW_GUIDE.md
new file mode 100644
index 0000000..2222222
--- /dev/null
+++ b/docs/NEW_GUIDE.md
@@ -0,0 +1,1 @@
+hello
"""

DELETED_FILE_DIFF = """\
diff --git a/alpaca_bot/safety.py b/alpaca_bot/safety.py
deleted file mode 100644
index 1111111..0000000
--- a/alpaca_bot/safety.py
+++ /dev/null
@@ -1,1 +0,0 @@
-ENFORCED = True
"""


class ParseTests(unittest.TestCase):
    def test_parses_modified_new_and_deleted_paths(self) -> None:
        self.assertEqual(
            ("docs/OPERATIONS_RUNBOOK.md",), parse_unified_diff_paths(ROUTINE_DIFF)
        )
        self.assertEqual(("docs/NEW_GUIDE.md",), parse_unified_diff_paths(NEW_FILE_DIFF))
        # A deletion touches the removed path; deleting a safety file is visible.
        self.assertEqual(
            ("alpaca_bot/safety.py",), parse_unified_diff_paths(DELETED_FILE_DIFF)
        )

    def test_multiple_files_are_sorted_and_unique(self) -> None:
        diff = ROUTINE_DIFF + CRITICAL_DIFF + CRITICAL_DIFF
        self.assertEqual(
            ("alpaca_bot/broker.py", "docs/OPERATIONS_RUNBOOK.md"),
            parse_unified_diff_paths(diff),
        )

    def test_fail_closed_on_malformed_input(self) -> None:
        for bad in (
            "",
            "   \n",
            "not a diff at all",
            "diff --git a/x\n+++ b/ok.py\n",
            "diff --git a/../evil b/../evil\n+++ b/../evil\n@@ -1 +1 @@\n-a\n+b\n",
            "diff --git a/x b/x\n+++ b/x\nsee https://evil.example\n",
        ):
            with self.assertRaises(DraftRadarError, msg=bad[:40]):
                parse_unified_diff_paths(bad)

    def test_oversized_diff_is_rejected(self) -> None:
        big = "diff --git a/docs/A.md b/docs/A.md\n+++ b/docs/A.md\n" + ("x" * 300_000)
        with self.assertRaises(DraftRadarError):
            parse_unified_diff_paths(big)


class ClassificationTests(unittest.TestCase):
    def test_safety_critical_set(self) -> None:
        for path in (
            "alpaca_bot/broker.py",
            "alpaca_bot/execution.py",
            "alpaca_bot/percent_equity_risk.py",
            "alpaca_bot/evolution/arena.py",
            "alpaca_bot/swing_ownership.py",
            "pyproject.toml",
            "requirements.lock",
            "AGENTS.md",
            ".github/workflows/ci.yml",
            "artifacts/baselines/anything.json",
            "tools/apply_draft.py",
            "tools/verify_release.py",
            "ops/autonomy/run_brain_operator.ps1",
        ):
            self.assertEqual(SAFETY_CRITICAL, classify_path(path), path)

    def test_routine_set(self) -> None:
        for path in (
            "docs/OPERATIONS_RUNBOOK.md",
            "tests/test_replay.py",
            "alpaca_bot/dashboard.py",
            "tools/soak_report.py",
            "README.md",
        ):
            self.assertEqual(ROUTINE, classify_path(path), path)

    def test_sealed_bound_detection(self) -> None:
        self.assertTrue(is_sealed_bound("alpaca_bot/cli.py"))
        self.assertTrue(is_sealed_bound("alpaca_bot/dashboard.py"))
        self.assertTrue(is_sealed_bound("artifacts/research/manifest.json"))
        self.assertTrue(is_sealed_bound("pyproject.toml"))
        self.assertFalse(is_sealed_bound("docs/OPERATIONS_RUNBOOK.md"))
        self.assertFalse(is_sealed_bound("tools/apply_draft.py"))


class ReportTests(unittest.TestCase):
    def test_routine_report(self) -> None:
        report = radar_report(ROUTINE_DIFF)
        self.assertEqual(ROUTINE, report["verdict"])
        self.assertIsNone(report["parse_error"])
        self.assertEqual([], report["safety_critical_files"])
        self.assertFalse(report["requires_reseal"])
        self.assertEqual(1, report["file_count"])

    def test_critical_report_names_files_and_reseal(self) -> None:
        report = radar_report(CRITICAL_DIFF)
        self.assertEqual(SAFETY_CRITICAL, report["verdict"])
        self.assertEqual(["alpaca_bot/broker.py"], report["safety_critical_files"])
        self.assertFalse(report["requires_reseal"])

    def test_malformed_diff_is_never_routine(self) -> None:
        report = radar_report("this is not a diff")
        self.assertEqual(SAFETY_CRITICAL, report["verdict"])
        self.assertIsNotNone(report["parse_error"])
        self.assertTrue(report["requires_reseal"])

    def test_gate_weakening_diff_screams(self) -> None:
        report = radar_report(CRITICAL_DIFF.replace("broker.py", "config.py"))
        self.assertEqual(SAFETY_CRITICAL, report["verdict"])
        gate_diff = CRITICAL_DIFF.replace(
            "alpaca_bot/broker.py", "tools/repository_preflight.py"
        )
        report = radar_report(gate_diff)
        self.assertEqual(SAFETY_CRITICAL, report["verdict"])
        self.assertTrue(report["requires_reseal"])


if __name__ == "__main__":
    unittest.main()
