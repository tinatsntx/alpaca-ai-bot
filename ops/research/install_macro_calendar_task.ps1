param(
    [string]$RepositoryRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..\..")).Path
)

$ErrorActionPreference = "Stop"
$taskPath = "\AlpacaResearch\"
$taskName = "MacroCalendarShadow"
$scriptPath = (Resolve-Path -LiteralPath (Join-Path $RepositoryRoot "ops\research\run_macro_calendar_shadow.ps1")).Path
$powershell = (Get-Command powershell.exe -CommandType Application -ErrorAction Stop).Source
$user = [System.Security.Principal.WindowsIdentity]::GetCurrent()
$arguments = "-NoProfile -NonInteractive -ExecutionPolicy RemoteSigned -File `"$scriptPath`""

$action = New-ScheduledTaskAction -Execute $powershell -Argument $arguments -WorkingDirectory $RepositoryRoot
$triggers = @(
    (New-ScheduledTaskTrigger -Daily -At "7:15 AM"),
    (New-ScheduledTaskTrigger -Daily -At "4:15 PM")
)
$settings = New-ScheduledTaskSettingsSet `
    -StartWhenAvailable `
    -WakeToRun `
    -RunOnlyIfNetworkAvailable `
    -MultipleInstances IgnoreNew `
    -RestartCount 3 `
    -RestartInterval (New-TimeSpan -Minutes 2) `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 10) `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries
$principal = New-ScheduledTaskPrincipal `
    -UserId $user.User.Value `
    -LogonType Interactive `
    -RunLevel Limited

function Resolve-PrincipalSid([string]$UserId) {
    if ([string]::IsNullOrWhiteSpace($UserId)) {
        return ""
    }
    try {
        if ($UserId -match '^S-\d-') {
            return ([System.Security.Principal.SecurityIdentifier]$UserId).Value
        }
        return ([System.Security.Principal.NTAccount]$UserId).Translate(
            [System.Security.Principal.SecurityIdentifier]
        ).Value
    }
    catch {
        return ""
    }
}

Register-ScheduledTask `
    -TaskPath $taskPath `
    -TaskName $taskName `
    -Action $action `
    -Trigger $triggers `
    -Settings $settings `
    -Principal $principal `
    -Force | Out-Null

$installed = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName -ErrorAction Stop
$installedSid = Resolve-PrincipalSid -UserId ([string]$installed.Principal.UserId)
if (-not $installed.Settings.Enabled -or
    -not $installed.Settings.StartWhenAvailable -or
    -not $installed.Settings.WakeToRun -or
    -not $installed.Settings.RunOnlyIfNetworkAvailable -or
    [string]$installed.Settings.MultipleInstances -ne "IgnoreNew" -or
    $installedSid -ne $user.User.Value -or
    [string]$installed.Principal.LogonType -ne "Interactive" -or
    [string]$installed.Principal.RunLevel -ne "Limited" -or
    $installed.Actions.Count -ne 1 -or
    [IO.Path]::GetFullPath([string]$installed.Actions[0].Execute) -ne [IO.Path]::GetFullPath($powershell) -or
    [string]$installed.Actions[0].Arguments -ne $arguments -or
    [string]::IsNullOrWhiteSpace([string]$installed.Actions[0].WorkingDirectory) -or
    [IO.Path]::GetFullPath([string]$installed.Actions[0].WorkingDirectory) -ne [IO.Path]::GetFullPath($RepositoryRoot) -or
    $installed.Triggers.Count -ne 2) {
    throw "The macro calendar shadow task does not match its bounded research contract."
}
$triggerTimes = @(
    $installed.Triggers |
        ForEach-Object { ([datetime]$_.StartBoundary).ToString("HH:mm:ss") } |
        Sort-Object
)
if (($triggerTimes -join ",") -ne "07:15:00,16:15:00") {
    throw "The macro calendar shadow task trigger times differ from the research contract."
}

[pscustomobject]@{
    TaskPath = $taskPath
    TaskName = $taskName
    Enabled = $installed.Settings.Enabled
    Authority = "SHADOW_ONLY"
    ExecutionAuthority = "NONE"
    BrokerClientsCreated = 0
    OrdersSubmitted = 0
    LiveMoneyAuthority = "STRUCTURALLY_FORBIDDEN"
} | ConvertTo-Json -Compress
