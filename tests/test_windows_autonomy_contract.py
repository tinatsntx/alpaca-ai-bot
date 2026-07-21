from __future__ import annotations

import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
AUTONOMY_OPS = REPOSITORY_ROOT / "ops" / "autonomy"


class WindowsAutonomyContractTests(unittest.TestCase):
    def test_exact_six_task_wrappers_exist_and_use_control_service(self) -> None:
        wrappers = {
            "run_premarket.ps1": "premarket",
            "run_session.ps1": "session",
            "run_session_end.ps1": "session-end",
            "run_nightly_autonomy.ps1": "nightly",
            "run_weekly_autonomy.ps1": "weekly",
            "run_watchdog.ps1": "watchdog",
        }
        for filename, phase in wrappers.items():
            with self.subTest(filename=filename):
                text = (AUTONOMY_OPS / filename).read_text(encoding="utf-8")
                self.assertIn(phase, text)
                self.assertNotIn("ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS", text)
                self.assertNotIn("https://api.alpaca.markets", text)

    def test_installer_is_idempotent_least_privilege_and_does_not_bootstrap(self) -> None:
        text = (AUTONOMY_OPS / "install_windows_tasks.ps1").read_text(encoding="utf-8")
        for task_name in (
            "Premarket",
            "Session",
            "SessionEnd",
            "Nightly",
            "Weekly",
            "Watchdog",
        ):
            self.assertIn(f'Name = "{task_name}"', text)
        self.assertIn("Register-ScheduledTask", text)
        self.assertIn("-Force", text)
        self.assertIn("-RunLevel Limited", text)
        self.assertIn("-LogonType S4U", text)
        self.assertIn("-MultipleInstances IgnoreNew", text)
        self.assertIn("-AtStartup", text)
        self.assertIn("-RestartCount 3", text)
        self.assertIn("record-tasks-installed", text)
        self.assertNotIn("acknowledge-bootstrap", text)
        self.assertNotIn("ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS", text)
        self.assertNotIn("Get-Content", text)
        self.assertNotIn("https://api.alpaca.markets", text)

    def test_status_is_read_only_and_uninstaller_targets_only_exact_task_set(self) -> None:
        status = (AUTONOMY_OPS / "windows_task_status.ps1").read_text(encoding="utf-8")
        self.assertIn("autonomy_service", status)
        self.assertNotIn("Register-ScheduledTask", status)
        self.assertNotIn("Unregister-ScheduledTask", status)
        uninstall = (AUTONOMY_OPS / "uninstall_windows_tasks.ps1").read_text(
            encoding="utf-8"
        )
        self.assertIn("Unregister-ScheduledTask", uninstall)
        self.assertIn("record-tasks-uninstalled", uninstall)
        self.assertNotIn("Remove-Item", uninstall)
        self.assertNotIn(".env", uninstall)

    def test_watchdog_dashboard_is_loopback_only_and_hidden(self) -> None:
        text = (AUTONOMY_OPS / "run_watchdog.ps1").read_text(encoding="utf-8")
        self.assertIn("127.0.0.1", text)
        self.assertIn("-WindowStyle Hidden", text)
        self.assertNotIn("0.0.0.0", text)

    def test_phase_runner_has_bounded_log_rotation_and_no_credential_reads(self) -> None:
        text = (AUTONOMY_OPS / "Invoke-AutonomyPhase.ps1").read_text(encoding="utf-8")
        self.assertIn("Select-Object -Skip 20", text)
        self.assertIn("Remove-Item -LiteralPath", text)
        self.assertNotIn("--evidence-file", text)
        self.assertNotIn("inbox", text.lower())
        self.assertNotIn("Get-Content", text)
        self.assertNotIn(".env", text)


if __name__ == "__main__":
    unittest.main()
