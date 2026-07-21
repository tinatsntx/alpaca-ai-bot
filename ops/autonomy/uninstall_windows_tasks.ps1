param([string]$RepositoryRoot = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $RepositoryRoot) {
    $RepositoryRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
} else {
    $RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
}
$python = Join-Path $RepositoryRoot ".venv\Scripts\python.exe"
$stateRoot = Join-Path $RepositoryRoot "runtime"
$taskPath = "\AlpacaAdaptivePaperV4\"
$taskNames = @("Premarket", "Session", "SessionEnd", "Nightly", "Weekly", "Watchdog")

if (Test-Path -LiteralPath $python -PathType Leaf) {
    & $python -m alpaca_bot.autonomy_service --state-root $stateRoot record-tasks-uninstalled
    if ($LASTEXITCODE -ne 0) {
        throw "The autonomy service could not record the fail-closed task removal."
    }
}

foreach ($taskName in $taskNames) {
    $task = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName -ErrorAction SilentlyContinue
    if ($null -ne $task) {
        Disable-ScheduledTask -TaskPath $taskPath -TaskName $taskName | Out-Null
        Unregister-ScheduledTask -TaskPath $taskPath -TaskName $taskName -Confirm:$false
    }
}

Write-Output "The exact paper-autonomy task set was removed. Credentials and durable evidence were retained."
