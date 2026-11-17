<#
.SYNOPSIS
    Registers (or removes) the nightly ledger backup as a Windows scheduled task for the current user.

.DESCRIPTION
    Task "paper-bot-ledger-backup" runs every day at 17:30 local time:
        <repo>\.venv\Scripts\python.exe <repo>\ops\backup\pull_backup.py
    with the repository root as its working directory. "Start when available" is on, so a run missed
    while the PC was off or asleep happens at the next opportunity.

    The task runs only while you are signed in (interactive logon), so Windows stores no password,
    and it can use your existing SSH key and OneDrive folder.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File ops\backup\register_backup_task.ps1 -WhatIf
    Prints what would be registered and changes nothing.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File ops\backup\register_backup_task.ps1
    Registers (or replaces) the task.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File ops\backup\register_backup_task.ps1 -Unregister
    Removes the task.
#>
[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [switch]$Unregister
)

$ErrorActionPreference = 'Stop'
$TaskName = 'paper-bot-ledger-backup'
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$Python = Join-Path $RepoRoot '.venv\Scripts\python.exe'
$Script = Join-Path $RepoRoot 'ops\backup\pull_backup.py'
$UserId = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name

if ($Unregister) {
    $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if (-not $existing) {
        Write-Host "No scheduled task named '$TaskName' is registered."
        return
    }
    if ($PSCmdlet.ShouldProcess($TaskName, 'Unregister scheduled task')) {
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
        Write-Host "Removed scheduled task '$TaskName'."
    }
    return
}

foreach ($path in @($Python, $Script)) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        Write-Warning "Not found: $path (the task would fail until it exists)."
    }
}

Write-Host "Scheduled task : $TaskName"
Write-Host "Runs as        : $UserId (only while signed in; no password stored)"
Write-Host "Schedule       : daily at 17:30 local time, start when available if missed"
Write-Host "Program        : $Python"
Write-Host "Arguments      : `"$Script`""
Write-Host "Start in       : $RepoRoot"

$action = New-ScheduledTaskAction -Execute $Python -Argument "`"$Script`"" -WorkingDirectory $RepoRoot
$trigger = New-ScheduledTaskTrigger -Daily -At '17:30'
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 30)
$principal = New-ScheduledTaskPrincipal -UserId $UserId -LogonType Interactive -RunLevel Limited

if ($PSCmdlet.ShouldProcess($TaskName, 'Register scheduled task')) {
    Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings `
        -Principal $principal -Description 'Nightly pull of the paper bot ledger backup (ops/backup/pull_backup.py).' `
        -Force | Out-Null
    Write-Host "Registered scheduled task '$TaskName'."
}
