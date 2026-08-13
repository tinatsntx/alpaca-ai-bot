param(
    [string]$RepositoryRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..\..")).Path
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
$taskPath = "\AlpacaResearch\"
$taskName = "EodLiquidCatalystSwingShadow"
$scriptPath = (Resolve-Path -LiteralPath (Join-Path $RepositoryRoot "ops\research\run_eod_catalyst_shadow.ps1")).Path
$python = Join-Path $RepositoryRoot ".venv\Scripts\python.exe"
$stateRoot = Join-Path $RepositoryRoot "runtime"
$stabilityProof = Join-Path $stateRoot "research\etf-stability\latest-passed.json"
$powershell = Join-Path $env:SystemRoot "System32\WindowsPowerShell\v1.0\powershell.exe"
if (-not (Test-Path -LiteralPath $powershell -PathType Leaf)) {
    throw "The fixed Windows PowerShell executable is unavailable."
}
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "The project Python runtime is unavailable."
}
if (-not (Test-Path -LiteralPath $stabilityProof -PathType Leaf)) {
    throw "The five-session ETF stability proof is unavailable; shadow-task installation is forbidden."
}

Push-Location -LiteralPath $RepositoryRoot
try {
    & $python -m alpaca_bot.eod_catalyst_shadow_runner `
        --verify-stability-only `
        --stability-proof $stabilityProof `
        --state-root $stateRoot | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "The five-session ETF stability proof did not validate; shadow-task installation is forbidden."
    }
}
finally {
    Pop-Location
}
$user = [System.Security.Principal.WindowsIdentity]::GetCurrent()
$arguments = "-NoProfile -NonInteractive -ExecutionPolicy RemoteSigned -File `"$scriptPath`""

$action = New-ScheduledTaskAction -Execute $powershell -Argument $arguments -WorkingDirectory $RepositoryRoot
# These are only bounded wake-ups covering both a 1:00 ET early close and a
# 4:00 ET regular close.  The signed exchange-calendar session in the input
# bundle remains the sole due authority; no wall-clock trigger can grant it.
$wakeTimes = @("12:20 PM", "12:50 PM", "1:20 PM", "1:50 PM", "2:20 PM", "2:50 PM", "3:20 PM")
$triggers = @($wakeTimes | ForEach-Object { New-ScheduledTaskTrigger -Daily -At $_ })
$settings = New-ScheduledTaskSettingsSet `
    -StartWhenAvailable `
    -WakeToRun `
    -RunOnlyIfNetworkAvailable `
    -MultipleInstances IgnoreNew `
    -RestartCount 3 `
    -RestartInterval (New-TimeSpan -Minutes 2) `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 15) `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries
$principal = New-ScheduledTaskPrincipal `
    -UserId $user.User.Value `
    -LogonType Interactive `
    -RunLevel Limited

Register-ScheduledTask -TaskPath $taskPath -TaskName $taskName -Action $action -Trigger $triggers -Settings $settings -Principal $principal -Force | Out-Null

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

$installed = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName -ErrorAction Stop
$installedActions = @($installed.Actions)
$installedTriggers = @($installed.Triggers | Sort-Object { [datetime]$_.StartBoundary })
$principalSid = Resolve-PrincipalSid -Principal ([string]$installed.Principal.UserId)
$expectedWakeTimes = @("12:20:00", "12:50:00", "13:20:00", "13:50:00", "14:20:00", "14:50:00", "15:20:00")
$triggerContractValid = $installedTriggers.Count -eq $expectedWakeTimes.Count
for ($index = 0; $triggerContractValid -and $index -lt $installedTriggers.Count; $index++) {
    $candidate = $installedTriggers[$index]
    if ($candidate.CimClass.CimClassName -ne "MSFT_TaskDailyTrigger" -or
        -not $candidate.Enabled -or
        [int]$candidate.DaysInterval -ne 1 -or
        ([datetime]$candidate.StartBoundary).ToString("HH:mm:ss") -ne $expectedWakeTimes[$index]) {
        $triggerContractValid = $false
    }
}
if (-not $installed.Settings.Enabled -or [string]$installed.State -eq "Disabled" -or
    [string]$installed.Settings.MultipleInstances -ne "IgnoreNew" -or
    -not $installed.Settings.StartWhenAvailable -or
    -not $installed.Settings.WakeToRun -or
    -not $installed.Settings.RunOnlyIfNetworkAvailable -or
    [int]$installed.Settings.RestartCount -ne 3 -or
    [string]$installed.Settings.RestartInterval -ne "PT2M" -or
    [string]$installed.Settings.ExecutionTimeLimit -ne "PT15M" -or
    $installed.Settings.DisallowStartIfOnBatteries -or
    $installed.Settings.StopIfGoingOnBatteries -or
    [string]$installed.Principal.LogonType -ne "Interactive" -or
    [string]$installed.Principal.RunLevel -ne "Limited" -or
    $principalSid -ne $user.User.Value -or
    $installedActions.Count -ne 1 -or
    -not (Test-ExactPath -Actual ([string]$installedActions[0].Execute) -Expected $powershell) -or
    [string]$installedActions[0].Arguments -ne $arguments -or
    -not (Test-ExactPath -Actual ([string]$installedActions[0].WorkingDirectory) -Expected $RepositoryRoot) -or
    -not $triggerContractValid) {
    throw "The EOD catalyst shadow task differs from its bounded research contract."
}

[pscustomobject]@{
    TaskPath = $taskPath
    TaskName = $taskName
    Enabled = $installed.Settings.Enabled
    DueAuthority = "OFFICIAL_EXCHANGE_CALENDAR_INPUT_ONLY"
    WakeupWindowLocal = "12:20-15:20_EVERY_30_MINUTES"
    ActivationGate = "ETF_FIVE_SESSION_STABILITY_PROOF_REQUIRED"
    Authority = "SHADOW_ONLY"
    BrokerClientsCreated = 0
    OrdersSubmitted = 0
    LiveMoney = "STRUCTURALLY_FORBIDDEN"
} | ConvertTo-Json -Compress
