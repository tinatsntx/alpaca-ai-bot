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
$tasks = foreach ($taskName in $taskNames) {
    $task = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName -ErrorAction SilentlyContinue
    if ($null -eq $task) {
        [ordered]@{ name = $taskName; installed = $false; state = "NOT_INSTALLED" }
    } else {
        [ordered]@{ name = $taskName; installed = $true; state = [string]$task.State }
    }
}
$service = $null
if (Test-Path -LiteralPath $python -PathType Leaf) {
    $serviceText = & $python -m alpaca_bot.autonomy_service --state-root $stateRoot status
    if ($LASTEXITCODE -eq 0) {
        $service = $serviceText | ConvertFrom-Json
    }
}
[ordered]@{
    task_path = $taskPath
    tasks = @($tasks)
    autonomy_service = $service
    credentials_read = $false
} | ConvertTo-Json -Depth 8
