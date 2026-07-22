param([string]$ScheduledForUtc = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $ScheduledForUtc) {
    # The installed trigger is Sunday 18:30 local.  Use that exact wall-clock
    # slot as the durable retry identity and let Windows apply the current UTC
    # offset, including daylight-saving rules.
    $localSlot = [DateTime]::SpecifyKind(
        [DateTime]::Today.AddHours(18).AddMinutes(30),
        [DateTimeKind]::Unspecified
    )
    $utcSlot = [TimeZoneInfo]::ConvertTimeToUtc(
        $localSlot,
        [TimeZoneInfo]::Local
    )
    $ScheduledForUtc = $utcSlot.ToString("yyyy-MM-ddTHH:mm:ssZ")
}
& (Join-Path $PSScriptRoot "Invoke-AutonomyPhase.ps1") -Phase weekly -ScheduledForUtc $ScheduledForUtc
exit $LASTEXITCODE
