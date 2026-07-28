[CmdletBinding()]
param(
    [switch]$NoDialog
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$taskPath = "\AlpacaAdaptivePaperV4\"
$taskName = "Watchdog"

function Request-StatusMonitor {
    $repositoryRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..\..")).Path
    $pythonw = Join-Path $repositoryRoot ".venv\Scripts\pythonw.exe"
    $stateRoot = Join-Path $repositoryRoot "runtime"
    if (-not (Test-Path -LiteralPath $pythonw -PathType Leaf)) {
        throw "The project Python windowed launcher is unavailable."
    }
    if (-not (Test-Path -LiteralPath $stateRoot -PathType Container)) {
        throw "The bot runtime directory is unavailable."
    }

    $arguments = "-m alpaca_bot.status_monitor --state-root `"$stateRoot`""
    Start-Process -FilePath $pythonw -ArgumentList $arguments `
        -WorkingDirectory $repositoryRoot -WindowStyle Normal
}

function Show-LauncherMessage {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Message,
        [Parameter(Mandatory = $true)]
        [string]$Title,
        [Parameter(Mandatory = $true)]
        [int]$Icon
    )

    $popup = New-Object -ComObject WScript.Shell
    try {
        [void]$popup.Popup($Message, 0, $Title, $Icon)
    }
    finally {
        [System.Runtime.InteropServices.Marshal]::FinalReleaseComObject($popup) | Out-Null
    }
}

try {
    $task = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName
    if (-not $task.Settings.Enabled) {
        throw "The Alpaca watchdog task is installed but disabled."
    }

    $before = Get-ScheduledTaskInfo -TaskPath $taskPath -TaskName $taskName
    Start-ScheduledTask -TaskPath $taskPath -TaskName $taskName

    $deadline = [datetime]::UtcNow.AddSeconds(5)
    do {
        Start-Sleep -Milliseconds 250
        $taskAfter = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName
        $after = Get-ScheduledTaskInfo -TaskPath $taskPath -TaskName $taskName
    } while (
        $after.LastRunTime -le $before.LastRunTime -and
        $taskAfter.State -ne "Running" -and
        [datetime]::UtcNow -lt $deadline
    )

    $lastCheck = if ($after.LastRunTime -gt [datetime]::MinValue) {
        $after.LastRunTime.ToString("g")
    }
    else {
        "Not recorded yet"
    }

    $resultText = if ($taskAfter.State -eq "Running") {
        "Running now"
    }
    elseif ($after.LastTaskResult -eq 0) {
        "Successful (0)"
    }
    else {
        "Scheduler code $($after.LastTaskResult)"
    }

    $monitorStatus = "MONITOR_OPEN_OR_RESTORE_REQUESTED"
    try {
        Request-StatusMonitor
    }
    catch {
        $monitorStatus = "MONITOR_OPEN_OR_RESTORE_FAILED"
    }
    $monitorText = if ($monitorStatus -eq "MONITOR_OPEN_OR_RESTORE_REQUESTED") {
        "Monitor: opening now, or restored if it was already running"
    }
    else {
        "Monitor: could not open automatically; use the Alpaca Bot Status desktop shortcut"
    }

    $message = @"
Alpaca paper bot start request accepted.

Watchdog: $($taskAfter.State) and enabled
Last check: $lastCheck
Last result: $resultText
$monitorText

The watchdog runs briefly and then returns to Ready; that is normal. The bot remains paper-only and submits an order only when every market, strategy, and risk gate passes.
"@

    $result = [ordered]@{
        status = "START_REQUEST_ACCEPTED"
        task = "$taskPath$taskName"
        enabled = $true
        task_state = [string]$taskAfter.State
        last_run_time = $after.LastRunTime.ToString("o")
        last_task_result = [long]$after.LastTaskResult
        monitor_status = $monitorStatus
    }

    if ($NoDialog) {
        $result | ConvertTo-Json -Compress
    }
    else {
        Show-LauncherMessage -Message $message -Title "Alpaca Paper Bot" -Icon 64
    }
    exit 0
}
catch {
    $safeMessage = $_.Exception.Message
    if ($NoDialog) {
        [ordered]@{
            status = "START_FAILED"
            error = $safeMessage
        } | ConvertTo-Json -Compress
    }
    else {
        Show-LauncherMessage `
            -Message "The Alpaca paper bot could not be started.`r`n`r`n$safeMessage" `
            -Title "Alpaca Paper Bot - Start Failed" `
            -Icon 16
    }
    exit 1
}
