param([string]$ScheduledForUtc = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
& (Join-Path $PSScriptRoot "Invoke-AutonomyPhase.ps1") -Phase premarket -ScheduledForUtc $ScheduledForUtc
$phaseExit = $LASTEXITCODE

# The stock-cohort capture is a separate read-only research lane.  Its result
# must never mask or grant authority to the validated ETF preflight.
if ($phaseExit -eq 0) {
    $powershell = Join-Path $env:SystemRoot "System32\WindowsPowerShell\v1.0\powershell.exe"
    & $powershell -NoProfile -NonInteractive -ExecutionPolicy RemoteSigned `
        -File (Join-Path $PSScriptRoot "run_dynamic_cohort_capture.ps1")
    $captureExit = $LASTEXITCODE
    if ($captureExit -ne 0) {
        exit $captureExit
    }
}

exit $phaseExit
