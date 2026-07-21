param([string]$ScheduledForUtc = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $ScheduledForUtc) {
    $today = [DateTimeOffset]::UtcNow.UtcDateTime.Date
    $daysSinceMonday = (([int]$today.DayOfWeek + 6) % 7)
    $ScheduledForUtc = $today.AddDays(-$daysSinceMonday).ToString("yyyy-MM-ddT00:00:00Z")
}
& (Join-Path $PSScriptRoot "Invoke-AutonomyPhase.ps1") -Phase weekly -ScheduledForUtc $ScheduledForUtc
exit $LASTEXITCODE
