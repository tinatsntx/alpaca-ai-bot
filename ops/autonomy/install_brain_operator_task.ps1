param(
    [string]$RepositoryRoot = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if (-not $RepositoryRoot) {
    $RepositoryRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
} else {
    $RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
}

$taskPath = "\AlpacaBrainOperator\"
$taskName = "BrainOperator"
$wrapperPath = (Resolve-Path -LiteralPath (
    Join-Path $RepositoryRoot "ops\autonomy\run_brain_operator.ps1"
)).Path
$powershell = Join-Path $env:SystemRoot "System32\WindowsPowerShell\v1.0\powershell.exe"
if (-not (Test-Path -LiteralPath $powershell -PathType Leaf)) {
    throw "The fixed Windows PowerShell executable is unavailable."
}

$windowsIdentity = [Security.Principal.WindowsIdentity]::GetCurrent()
$identity = $windowsIdentity.Name
$principal = New-ScheduledTaskPrincipal -UserId $identity `
    -LogonType Interactive -RunLevel Limited
$arguments = "-NoProfile -NonInteractive -ExecutionPolicy RemoteSigned -File `"$wrapperPath`""
$action = New-ScheduledTaskAction -Execute $powershell -Argument $arguments `
    -WorkingDirectory $RepositoryRoot
$trigger = New-ScheduledTaskTrigger -Daily `
    -At ([DateTime]::Today.AddHours(19).AddMinutes(30))
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew `
    -StartWhenAvailable -WakeToRun `
    -RunOnlyIfNetworkAvailable `
    -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
    -ExecutionTimeLimit (New-TimeSpan -Hours 8) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries

Register-ScheduledTask -TaskPath $taskPath -TaskName $taskName `
    -Action $action -Trigger $trigger -Principal $principal -Settings $settings `
    -Description "Alpaca research-only external brain operator" -Force | Out-Null

function Resolve-PrincipalSid {
    param([Parameter(Mandatory = $true)][string]$Principal)
    try {
        return ([Security.Principal.NTAccount]::new($Principal)).Translate(
            [Security.Principal.SecurityIdentifier]
        ).Value
    } catch {
        try {
            return [Security.Principal.SecurityIdentifier]::new($Principal).Value
        } catch {
            return ""
        }
    }
}

function Test-ExactPath {
    param(
        [Parameter(Mandatory = $true)][string]$Actual,
        [Parameter(Mandatory = $true)][string]$Expected
    )
    if ([String]::IsNullOrWhiteSpace($Actual) -or
        [String]::IsNullOrWhiteSpace($Expected)) {
        return $false
    }
    return [StringComparer]::OrdinalIgnoreCase.Equals(
        [IO.Path]::GetFullPath($Actual),
        [IO.Path]::GetFullPath($Expected)
    )
}

$installed = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName `
    -ErrorAction Stop
$installedPrincipalSid = Resolve-PrincipalSid `
    -Principal ([string]$installed.Principal.UserId)
if (-not $installed.Settings.Enabled -or [string]$installed.State -eq "Disabled") {
    throw "The BrainOperator task is not enabled."
}
if ($installed.Principal.RunLevel -ne "Limited" -or
    $installed.Principal.LogonType -ne "Interactive" -or
    $installedPrincipalSid -ne $windowsIdentity.User.Value) {
    throw "The BrainOperator principal contract is invalid."
}

$installedActions = @($installed.Actions)
if ($installedActions.Count -ne 1 -or
    -not (Test-ExactPath -Actual ([string]$installedActions[0].Execute) `
        -Expected $powershell) -or
    [string]$installedActions[0].Arguments -ne $arguments -or
    -not (Test-ExactPath -Actual ([string]$installedActions[0].WorkingDirectory) `
        -Expected $RepositoryRoot)) {
    throw "The BrainOperator action contract is invalid."
}

$installedTriggers = @($installed.Triggers)
if ($installedTriggers.Count -ne 1 -or
    $installedTriggers[0].CimClass.CimClassName -ne "MSFT_TaskDailyTrigger" -or
    -not $installedTriggers[0].Enabled -or
    [int]$installedTriggers[0].DaysInterval -ne 1 -or
    -not $installedTriggers[0].StartBoundary) {
    throw "The BrainOperator trigger contract is invalid."
}
$startBoundary = [DateTime]::Parse([string]$installedTriggers[0].StartBoundary)
if ($startBoundary.Hour -ne 19 -or $startBoundary.Minute -ne 30 -or
    $startBoundary.Second -ne 0) {
    throw "The BrainOperator trigger time contract is invalid."
}

if (-not $installed.Settings.StartWhenAvailable -or
    -not $installed.Settings.WakeToRun -or
    -not $installed.Settings.RunOnlyIfNetworkAvailable -or
    [string]$installed.Settings.MultipleInstances -ne "IgnoreNew" -or
    [int]$installed.Settings.RestartCount -ne 3 -or
    [string]$installed.Settings.RestartInterval -ne "PT1M" -or
    [string]$installed.Settings.ExecutionTimeLimit -ne "PT8H" -or
    $installed.Settings.DisallowStartIfOnBatteries -or
    $installed.Settings.StopIfGoingOnBatteries -or
    -not $installed.Settings.AllowDemandStart) {
    throw "The BrainOperator missed-run, overlap, or bounded-settings contract is invalid."
}

Write-Output (
    "BrainOperator task installed and verified. A missed run becomes eligible " +
    "after the next user logon; it cannot run before that interactive sign-in."
)
