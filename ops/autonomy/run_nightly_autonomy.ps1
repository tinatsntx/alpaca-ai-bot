param([string]$ScheduledForUtc = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $ScheduledForUtc) {
    # Bind every retry to the installed task's stable local 18:00 slot, then
    # convert that wall-clock instant to UTC with the host time-zone rules.
    $localSlot = [DateTime]::SpecifyKind(
        [DateTime]::Today.AddHours(18),
        [DateTimeKind]::Unspecified
    )
    $utcSlot = [TimeZoneInfo]::ConvertTimeToUtc(
        $localSlot,
        [TimeZoneInfo]::Local
    )
    $ScheduledForUtc = $utcSlot.ToString("yyyy-MM-ddTHH:mm:ssZ")
}
& (Join-Path $PSScriptRoot "Invoke-AutonomyPhase.ps1") -Phase nightly -ScheduledForUtc $ScheduledForUtc
exit $LASTEXITCODE
