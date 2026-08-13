from __future__ import annotations

from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class EodCatalystTaskContractTests(unittest.TestCase):
    def test_installer_is_separate_shadow_only_and_does_not_start_tasks(self) -> None:
        text = (
            ROOT / "ops" / "research" / "install_eod_catalyst_shadow_task.ps1"
        ).read_text(encoding="utf-8")
        self.assertIn('taskPath = "\\AlpacaResearch\\"', text)
        self.assertIn('taskName = "EodLiquidCatalystSwingShadow"', text)
        self.assertIn('DueAuthority = "OFFICIAL_EXCHANGE_CALENDAR_INPUT_ONLY"', text)
        self.assertIn(
            'ActivationGate = "ETF_FIVE_SESSION_STABILITY_PROOF_REQUIRED"', text
        )
        self.assertIn("--verify-stability-only", text)
        self.assertLess(
            text.index("--verify-stability-only"), text.index("Register-ScheduledTask")
        )
        self.assertNotIn("AlpacaAdaptivePaperV4", text)
        self.assertNotIn("Start-ScheduledTask", text)
        self.assertNotIn("TradingClient", text)
        for marker in (
            "-StartWhenAvailable",
            "-WakeToRun",
            "-RunOnlyIfNetworkAvailable",
            "-MultipleInstances IgnoreNew",
            "-RestartCount 3",
            "New-TimeSpan -Minutes 2",
            "New-TimeSpan -Minutes 15",
            "$installedActions[0].Execute",
            "$installedActions[0].Arguments",
            "$installedActions[0].WorkingDirectory",
            '$wakeTimes = @("12:20 PM", "12:50 PM", "1:20 PM", "1:50 PM", "2:20 PM", "2:50 PM", "3:20 PM")',
            '$expectedWakeTimes = @("12:20:00", "12:50:00", "13:20:00", "13:50:00", "14:20:00", "14:50:00", "15:20:00")',
            'CimClassName -ne "MSFT_TaskDailyTrigger"',
            "-not $triggerContractValid",
            "[String]::IsNullOrWhiteSpace($Actual)",
        ):
            self.assertIn(marker, text)

    def test_status_script_is_sanitized_and_read_only(self) -> None:
        text = (
            ROOT / "ops" / "research" / "eod_catalyst_shadow_task_status.ps1"
        ).read_text(encoding="utf-8")
        self.assertIn("Get-ScheduledTask", text)
        self.assertIn("ReadOnly = $true", text)
        for forbidden in (
            "Register-ScheduledTask",
            "Start-ScheduledTask",
            "Stop-ScheduledTask",
            "Enable-ScheduledTask",
            "Disable-ScheduledTask",
            "Unregister-ScheduledTask",
        ):
            self.assertNotIn(forbidden, text)

    def test_runner_requires_stability_proof_and_has_no_broker_cli(self) -> None:
        text = (ROOT / "ops" / "research" / "run_eod_catalyst_shadow.ps1").read_text(
            encoding="utf-8"
        )
        self.assertIn("ETF_FIVE_SESSION_STABILITY_NOT_PROVEN", text)
        self.assertIn("alpaca_bot.eod_catalyst_shadow_runner", text)
        self.assertNotIn("ALPACA_API_KEY", text)
        self.assertNotIn("submit_order", text.lower())
        self.assertNotIn("tradingclient", text.lower())


if __name__ == "__main__":
    unittest.main()
