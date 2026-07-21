param([string]$ScheduledForUtc = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
& (Join-Path $PSScriptRoot "Invoke-AutonomyPhase.ps1") -Phase premarket -ScheduledForUtc $ScheduledForUtc
exit $LASTEXITCODE
