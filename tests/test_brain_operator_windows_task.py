from __future__ import annotations

import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
AUTONOMY_OPS = REPOSITORY_ROOT / "ops" / "autonomy"


class BrainOperatorWindowsTaskContractTests(unittest.TestCase):
    def test_dedicated_installer_is_exact_idempotent_and_research_only(self) -> None:
        text = (AUTONOMY_OPS / "install_brain_operator_task.ps1").read_text(
            encoding="utf-8"
        )

        self.assertIn('$taskPath = "\\AlpacaBrainOperator\\"', text)
        self.assertIn('$taskName = "BrainOperator"', text)
        self.assertEqual(1, text.count("Register-ScheduledTask"))
        self.assertIn("-Force", text)
        self.assertIn('"ops\\autonomy\\run_brain_operator.ps1"', text)
        self.assertIn("-WorkingDirectory $RepositoryRoot", text)
        self.assertIn("-LogonType Interactive", text)
        self.assertIn("-RunLevel Limited", text)
        self.assertIn("New-ScheduledTaskTrigger -Daily", text)
        self.assertIn("AddHours(19).AddMinutes(30)", text)
        self.assertNotIn("-AtStartup", text)
        self.assertNotIn("\\AlpacaAdaptivePaperV4\\", text)
        for forbidden in (
            "record-tasks-installed",
            "acknowledge-bootstrap",
            "Start-ScheduledTask",
            "Unregister-ScheduledTask",
            "Set-Acl",
            "Get-Acl",
            ".env",
            "runtime",
            "alpaca_bot",
            "https://api.alpaca.markets",
            "ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS",
        ):
            self.assertNotIn(forbidden, text)

    def test_missed_run_overlap_and_resource_settings_are_exact(self) -> None:
        text = (AUTONOMY_OPS / "install_brain_operator_task.ps1").read_text(
            encoding="utf-8"
        )

        for marker in (
            "-StartWhenAvailable",
            "-WakeToRun",
            "-RunOnlyIfNetworkAvailable",
            "-MultipleInstances IgnoreNew",
            "-RestartCount 3",
            "New-TimeSpan -Minutes 1",
            "New-TimeSpan -Hours 8",
            "-AllowStartIfOnBatteries",
            "-DontStopIfGoingOnBatteries",
            "$installed.Settings.StartWhenAvailable",
            "$installed.Settings.WakeToRun",
            "$installed.Settings.RunOnlyIfNetworkAvailable",
            'MultipleInstances -ne "IgnoreNew"',
            'RestartInterval -ne "PT1M"',
            'ExecutionTimeLimit -ne "PT8H"',
            "DisallowStartIfOnBatteries",
            "StopIfGoingOnBatteries",
            "AllowDemandStart",
        ):
            self.assertIn(marker, text)
        self.assertIn("after the next user logon", text)
        self.assertIn("cannot run before that interactive sign-in", text)

    def test_installer_requeries_and_verifies_every_registered_surface(self) -> None:
        text = (AUTONOMY_OPS / "install_brain_operator_task.ps1").read_text(
            encoding="utf-8"
        )

        registration = text.index("Register-ScheduledTask")
        requery = text.index("$installed = Get-ScheduledTask", registration)
        self.assertLess(registration, requery)
        self.assertIn("[String]::IsNullOrWhiteSpace($Actual)", text)
        self.assertIn("[String]::IsNullOrWhiteSpace($Expected)", text)
        for marker in (
            "$installed.Settings.Enabled",
            "$installed.Principal.RunLevel",
            "$installed.Principal.LogonType",
            "$installedPrincipalSid",
            "$installed.Actions",
            "$installedActions[0].Execute",
            "$installedActions[0].Arguments",
            "$installedActions[0].WorkingDirectory",
            "$installed.Triggers",
            'CimClassName -ne "MSFT_TaskDailyTrigger"',
            "$installedTriggers[0].DaysInterval",
            "$installedTriggers[0].StartBoundary",
            "$startBoundary.Hour",
            "$startBoundary.Minute",
        ):
            self.assertIn(marker, text[requery:])

    def test_status_script_is_sanitized_and_read_only(self) -> None:
        text = (AUTONOMY_OPS / "brain_operator_task_status.ps1").read_text(
            encoding="utf-8"
        )

        self.assertIn("Get-ScheduledTask", text)
        self.assertIn("Get-ScheduledTaskInfo", text)
        self.assertIn('read_only = $true', text)
        self.assertIn("run_only_if_network_available", text)
        self.assertIn('schema_version = "brain-operator-task-status-v1"', text)
        for forbidden in (
            "Register-ScheduledTask",
            "Set-ScheduledTask",
            "Start-ScheduledTask",
            "Stop-ScheduledTask",
            "Disable-ScheduledTask",
            "Enable-ScheduledTask",
            "Unregister-ScheduledTask",
            ".env",
            "Get-Content",
        ):
            self.assertNotIn(forbidden, text)


if __name__ == "__main__":
    unittest.main()
