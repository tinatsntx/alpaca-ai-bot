from __future__ import annotations

from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class MacroCalendarWindowsTaskTests(unittest.TestCase):
    def test_runner_is_shadow_only_and_invokes_only_macro_module(self) -> None:
        text = (ROOT / "ops/research/run_macro_calendar_shadow.ps1").read_text()

        self.assertIn('"-m", "alpaca_bot.macro_events", "collect"', text)
        self.assertIn("https://www.bls.gov/schedule/news_release/bls.ics", text)
        self.assertIn("https://www.whitehouse.gov/wp-content/", text)
        self.assertIn("https://apps.bea.gov/API/signup/release_dates.json", text)
        self.assertIn("https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", text)
        self.assertIn("$handler.AllowAutoRedirect = $false", text)
        self.assertIn("$handler.UseProxy = $false", text)
        self.assertIn("$handler.UseDefaultCredentials = $false", text)
        self.assertIn("$maximumSourceBytes = 5MB", text)
        self.assertIn("[Guid]::NewGuid()", text)
        self.assertIn("--omb-pfei-pdf-path", text)
        self.assertIn("--bea-json-path", text)
        self.assertIn("--fomc-html-path", text)
        self.assertNotIn("autonomy_service", text)
        self.assertNotIn("TradingClient", text)
        self.assertNotIn("Start-ScheduledTask", text)

    def test_installer_targets_only_dedicated_research_task(self) -> None:
        text = (ROOT / "ops/research/install_macro_calendar_task.ps1").read_text()

        self.assertIn('$taskPath = "\\AlpacaResearch\\"', text)
        self.assertIn('$taskName = "MacroCalendarShadow"', text)
        self.assertIn("-RunOnlyIfNetworkAvailable", text)
        self.assertIn("-StartWhenAvailable", text)
        self.assertIn("-WakeToRun", text)
        self.assertIn("-MultipleInstances IgnoreNew", text)
        self.assertIn("-ExecutionTimeLimit (New-TimeSpan -Minutes 10)", text)
        self.assertIn('(New-ScheduledTaskTrigger -Daily -At "7:15 AM")', text)
        self.assertIn('(New-ScheduledTaskTrigger -Daily -At "4:15 PM")', text)
        self.assertIn('$installed.Triggers.Count -ne 2', text)
        self.assertIn('"07:15:00,16:15:00"', text)
        self.assertIn('-LogonType Interactive', text)
        self.assertIn('-RunLevel Limited', text)
        self.assertIn("Resolve-PrincipalSid", text)
        self.assertIn("NTAccount", text)
        self.assertIn("SecurityIdentifier", text)
        self.assertIn("$installedSid -ne $user.User.Value", text)
        self.assertNotIn("AlpacaAdaptivePaperV4", text)
        self.assertNotIn("record-tasks-installed", text)
        self.assertNotIn("Start-ScheduledTask", text)
        self.assertNotIn("Stop-ScheduledTask", text)
        self.assertNotIn("Disable-ScheduledTask", text)

    def test_status_script_is_read_only_and_sanitized(self) -> None:
        text = (ROOT / "ops/research/macro_calendar_task_status.ps1").read_text()

        self.assertIn("Get-ScheduledTask", text)
        self.assertIn('Authority = "SHADOW_ONLY"', text)
        self.assertNotIn("Register-ScheduledTask", text)
        self.assertNotIn("Start-ScheduledTask", text)
        self.assertNotIn("Unregister-ScheduledTask", text)


if __name__ == "__main__":
    unittest.main()
