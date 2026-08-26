param([string]$RepositoryRoot = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
# This is an explicit elevated owner lifecycle action, never a registered task
# or a protected phase-launch identity.  It can only fail closed, disable, and
# remove the exact six tasks; it has no path that starts a trading phase.
if (-not $RepositoryRoot) {
    $RepositoryRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
} else {
    $RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
}
$python = Join-Path $RepositoryRoot ".venv\Scripts\python.exe"
$stateRoot = Join-Path $RepositoryRoot "runtime"
$taskPath = "\AlpacaAdaptivePaperV4\"
$taskNames = @("Premarket", "Session", "SessionEnd", "Nightly", "Weekly", "Watchdog")

if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "The repository virtual environment is required for fail-closed removal."
}
Push-Location -LiteralPath $RepositoryRoot
try {
    & $python -m alpaca_bot.autonomy_service --state-root $stateRoot prepare-tasks-uninstall
    if ($LASTEXITCODE -ne 0) {
        throw "The autonomy service could not enter fail-closed task removal."
    }
} finally {
    Pop-Location
}

foreach ($taskName in $taskNames) {
    $task = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName -ErrorAction SilentlyContinue
    if ($null -ne $task) {
        Disable-ScheduledTask -TaskPath $taskPath -TaskName $taskName | Out-Null
        Unregister-ScheduledTask -TaskPath $taskPath -TaskName $taskName -Confirm:$false
    }
}
$remaining = @(Get-ScheduledTask -TaskPath $taskPath -ErrorAction SilentlyContinue)
if ($remaining.Count -ne 0) {
    throw "Task removal is incomplete; NOT_INSTALLED evidence was not recorded."
}

Push-Location -LiteralPath $RepositoryRoot
try {
    & $python -m alpaca_bot.autonomy_service --state-root $stateRoot record-tasks-uninstalled
    if ($LASTEXITCODE -ne 0) {
        throw "The autonomy service could not prove and record completed task removal."
    }
} finally {
    Pop-Location
}

Write-Output "The exact paper-autonomy task set was removed. Credentials and durable evidence were retained."
