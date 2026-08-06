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
        self.assertIn("restart_interval_seconds = 60", text)
        self.assertIn("execution_time_limit_seconds = 28800", text)
        self.assertIn('SecurityIdentifier]::new("S-1-5-18")', text)
        self.assertIn('SecurityIdentifier]::new("S-1-5-32-544")', text)
        self.assertIn("SetAccessRuleProtection($true, $false)", text)
        self.assertIn("SetOwner($windowsIdentity.User)", text)
        self.assertIn("AreAccessRulesProtected", text)
        self.assertIn("owner contract is invalid", text)
        self.assertIn("Assert-ExactPrivateAcl", text)
        self.assertIn("watchdog_repeat_start_boundary", text)
        self.assertIn("principal_current_user = $true", text)
        self.assertIn("Resolve-PrincipalSid", text)
        self.assertIn("$installedPrincipalSid", text)
        self.assertIn("exact_action_trigger_settings = $true", text)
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
        self.assertIn("prepare-tasks-uninstall", uninstall)
        self.assertIn("record-tasks-uninstalled", uninstall)
        self.assertLess(
            uninstall.index("prepare-tasks-uninstall"),
            uninstall.index("Disable-ScheduledTask"),
        )
        self.assertLess(
            uninstall.index("Unregister-ScheduledTask"),
            uninstall.index("record-tasks-uninstalled"),
        )
        self.assertIn("NOT_INSTALLED evidence was not recorded", uninstall)
        self.assertNotIn("Remove-Item", uninstall)
        self.assertNotIn(".env", uninstall)

    def test_status_reports_sanitized_exact_contract_checks(self) -> None:
        status = (AUTONOMY_OPS / "windows_task_status.ps1").read_text(
            encoding="utf-8"
        )
        for marker in (
            "exact_task_set",
            "principal_current_user",
            "Resolve-PrincipalSid",
            "identitySid",
            "action_contract_valid",
            "trigger_contract_valid",
            "settings_contract_valid",
            "unexpected_task_count",
        ):
            self.assertIn(marker, status)

    def test_watchdog_dashboard_is_loopback_only_and_hidden(self) -> None:
        text = (AUTONOMY_OPS / "run_watchdog.ps1").read_text(encoding="utf-8")
        self.assertIn("127.0.0.1", text)
        self.assertIn("alpaca_bot.live_dashboard", text)
        self.assertIn("-WindowStyle Hidden", text)
        self.assertIn("/api/health", text)
        self.assertIn("AAB4_DASHBOARD_HEALTH_V1", text)
        self.assertIn("approvals_route", text)
        self.assertIn("controls_enabled -eq $false", text)
        self.assertIn("read_only -eq $true", text)
        self.assertIn("netstat -ano -p TCP", text)
        self.assertIn("refusing to start a duplicate", text)
        self.assertNotIn('Invoke-WebRequest -Uri "http://127.0.0.1:8765/"', text)
        self.assertNotIn("0.0.0.0", text)

    def test_manual_start_opens_or_restores_read_only_status_monitor(self) -> None:
        text = (AUTONOMY_OPS / "start_bot_manual.ps1").read_text(
            encoding="utf-8"
        )
        monitor = (
            REPOSITORY_ROOT / "alpaca_bot" / "status_monitor.py"
        ).read_text(encoding="utf-8")

        self.assertIn(r".venv\Scripts\pythonw.exe", text)
        self.assertIn("-m alpaca_bot.status_monitor", text)
        self.assertIn("Request-StatusMonitor", text)
        self.assertIn("MONITOR_OPEN_OR_RESTORE_REQUESTED", text)
        self.assertIn("MONITOR_OPEN_OR_RESTORE_FAILED", text)
        self.assertIn("-WindowStyle Normal", text)
        self.assertNotIn("--start-minimized", text)
        self.assertLess(
            text.index("Start-ScheduledTask"),
            text.rindex("Request-StatusMonitor"),
        )
        self.assertIn(r"Local\\AlpacaPaperBotStatusV1", monitor)
        self.assertIn("_restore_existing_window()", monitor)
        self.assertNotIn(".env", text)
        self.assertNotIn("https://api.alpaca.markets", text)

    def test_phase_runner_has_bounded_log_rotation_and_no_credential_reads(self) -> None:
        text = (AUTONOMY_OPS / "Invoke-AutonomyPhase.ps1").read_text(encoding="utf-8")
        self.assertIn("Select-Object -Skip 20", text)
        self.assertIn("Remove-Item -LiteralPath", text)
        self.assertIn("$savedErrorActionPreference = $ErrorActionPreference", text)
        self.assertIn('$ErrorActionPreference = "Continue"', text)
        self.assertIn("$phaseExit = $LASTEXITCODE", text)
        self.assertIn(
            "$ErrorActionPreference = $savedErrorActionPreference",
            text,
        )
        self.assertNotIn("--evidence-file", text)
        self.assertNotIn("inbox", text.lower())
        self.assertNotIn("Get-Content", text)
        self.assertNotIn(".env", text)

    def test_research_wrappers_bind_exact_local_task_slots_before_utc_conversion(
        self,
    ) -> None:
        nightly = (AUTONOMY_OPS / "run_nightly_autonomy.ps1").read_text(
            encoding="utf-8"
        )
        weekly = (AUTONOMY_OPS / "run_weekly_autonomy.ps1").read_text(
            encoding="utf-8"
        )
        for text in (nightly, weekly):
            self.assertIn("[DateTime]::Today", text)
            self.assertIn("[TimeZoneInfo]::ConvertTimeToUtc", text)
            self.assertIn("[TimeZoneInfo]::Local", text)
            self.assertNotIn("UtcNow.UtcDateTime.Date", text)
            self.assertNotIn('T00:00:00Z', text)
        self.assertIn("AddHours(18)", nightly)
        self.assertNotIn("AddMinutes(30)", nightly)
        self.assertIn("AddHours(18).AddMinutes(30)", weekly)


if __name__ == "__main__":
    unittest.main()
