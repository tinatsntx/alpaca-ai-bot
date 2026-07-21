param([string]$ScheduledForUtc = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $ScheduledForUtc) {
    $ScheduledForUtc = [DateTimeOffset]::UtcNow.UtcDateTime.Date.ToString("yyyy-MM-ddT00:00:00Z")
}
& (Join-Path $PSScriptRoot "Invoke-AutonomyPhase.ps1") -Phase nightly -ScheduledForUtc $ScheduledForUtc
exit $LASTEXITCODE
