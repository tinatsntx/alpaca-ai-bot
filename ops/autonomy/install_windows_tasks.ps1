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

$python = Join-Path $RepositoryRoot ".venv\Scripts\python.exe"
$envPath = Join-Path $RepositoryRoot ".env"
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "Create the documented Python 3.12 virtual environment first."
}
if (-not (Test-Path -LiteralPath $envPath -PathType Leaf)) {
    throw "Place the paper-only credentials in the private .env file before installation."
}

$windowsIdentity = [Security.Principal.WindowsIdentity]::GetCurrent()
$identity = $windowsIdentity.Name
$privateAclSids = @(
    $windowsIdentity.User,
    [Security.Principal.SecurityIdentifier]::new("S-1-5-18"),
    [Security.Principal.SecurityIdentifier]::new("S-1-5-32-544")
)
$stateRoot = Join-Path $RepositoryRoot "runtime"
$privateRoot = Join-Path $stateRoot "autonomy"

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

foreach ($directory in @(
    $stateRoot,
    $privateRoot,
    (Join-Path $privateRoot "logs")
)) {
    if (-not (Test-Path -LiteralPath $directory -PathType Container)) {
        New-Item -ItemType Directory -Path $directory -Force | Out-Null
    }
}

function Set-ExactPrivateAcl {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][bool]$IsContainer
    )
    $acl = Get-Acl -LiteralPath $Path
    $acl.SetAccessRuleProtection($true, $false)
    $acl.SetOwner($windowsIdentity.User)
    $existing = @($acl.GetAccessRules(
        $true,
        $true,
        [Security.Principal.SecurityIdentifier]
    ))
    foreach ($rule in $existing) {
        [void]$acl.RemoveAccessRuleSpecific($rule)
    }
    $inheritance = if ($IsContainer) {
        [Security.AccessControl.InheritanceFlags]::ContainerInherit -bor `
            [Security.AccessControl.InheritanceFlags]::ObjectInherit
    } else {
        [Security.AccessControl.InheritanceFlags]::None
    }
    foreach ($sid in $privateAclSids) {
        $rule = [Security.AccessControl.FileSystemAccessRule]::new(
            $sid,
            [Security.AccessControl.FileSystemRights]::FullControl,
            $inheritance,
            [Security.AccessControl.PropagationFlags]::None,
            [Security.AccessControl.AccessControlType]::Allow
        )
        [void]$acl.AddAccessRule($rule)
    }
    Set-Acl -LiteralPath $Path -AclObject $acl
}

function Assert-ExactPrivateAcl {
    param([Parameter(Mandatory = $true)][string]$Path)
    $acl = Get-Acl -LiteralPath $Path
    try {
        $ownerSid = ([Security.Principal.NTAccount]::new(
            $acl.Owner
        )).Translate([Security.Principal.SecurityIdentifier]).Value
    } catch {
        try {
            $ownerSid = [Security.Principal.SecurityIdentifier]::new($acl.Owner).Value
        } catch {
            throw "A private runtime ACL owner is invalid."
        }
    }
    $rules = @($acl.GetAccessRules(
        $true,
        $true,
        [Security.Principal.SecurityIdentifier]
    ))
    $expected = @($privateAclSids | ForEach-Object { $_.Value } | Sort-Object -Unique)
    $actual = @($rules | ForEach-Object { $_.IdentityReference.Value } | Sort-Object -Unique)
    if (-not $acl.AreAccessRulesProtected -or $expected -notcontains $ownerSid) {
        throw "A private runtime ACL inheritance or owner contract is invalid."
    }
    if (@(Compare-Object -ReferenceObject $expected -DifferenceObject $actual).Count -ne 0) {
        throw "A private runtime ACL contains an unexpected principal."
    }
    foreach ($rule in $rules) {
        if ($rule.AccessControlType -ne [Security.AccessControl.AccessControlType]::Allow -or
            (($rule.FileSystemRights -band [Security.AccessControl.FileSystemRights]::FullControl) -ne
                [Security.AccessControl.FileSystemRights]::FullControl)) {
            throw "A private runtime ACL is not exact full control."
        }
    }
}

$stateItems = @(
    (Get-Item -LiteralPath $stateRoot -Force)
) + @(Get-ChildItem -LiteralPath $stateRoot -Force -Recurse)
foreach ($item in $stateItems) {
    if (($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "A reparse point is forbidden inside private runtime state."
    }
    Set-ExactPrivateAcl -Path $item.FullName -IsContainer $item.PSIsContainer
}
Set-ExactPrivateAcl -Path $envPath -IsContainer $false
foreach ($item in $stateItems) {
    Assert-ExactPrivateAcl -Path $item.FullName
}
Assert-ExactPrivateAcl -Path $envPath

$taskPath = "\AlpacaAdaptivePaperV4\"
$powershell = "$env:SystemRoot\System32\WindowsPowerShell\v1.0\powershell.exe"
$principal = New-ScheduledTaskPrincipal -UserId $identity -LogonType S4U -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable `
    -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
    -ExecutionTimeLimit (New-TimeSpan -Hours 8) -WakeToRun `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries

function New-AutonomyTaskAction {
    param([string]$Wrapper)
    $wrapperPath = Join-Path $PSScriptRoot $Wrapper
    if (-not (Test-Path -LiteralPath $wrapperPath -PathType Leaf)) {
        throw "A required autonomy task wrapper is missing."
    }
    $arguments = "-NoProfile -NonInteractive -ExecutionPolicy RemoteSigned -File `"$wrapperPath`""
    return New-ScheduledTaskAction -Execute $powershell -Argument $arguments -WorkingDirectory $RepositoryRoot
}

$watchdogRepeatStart = [DateTime]::Now.AddMinutes(1)
$definitions = @(
    @{
        Name = "Premarket"
        Wrapper = "run_premarket.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Daily -At ([DateTime]::Today.AddHours(7).AddMinutes(45)))
    },
    @{
        Name = "Session"
        Wrapper = "run_session.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Daily -At ([DateTime]::Today.AddHours(8).AddMinutes(31)))
    },
    @{
        Name = "SessionEnd"
        Wrapper = "run_session_end.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Daily -At ([DateTime]::Today.AddHours(15).AddMinutes(5)))
    },
    @{
        Name = "Nightly"
        Wrapper = "run_nightly_autonomy.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Daily -At ([DateTime]::Today.AddHours(18)))
    },
    @{
        Name = "Weekly"
        Wrapper = "run_weekly_autonomy.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Weekly -DaysOfWeek Sunday -At ([DateTime]::Today.AddHours(18).AddMinutes(30)))
    },
    @{
        Name = "Watchdog"
        Wrapper = "run_watchdog.ps1"
        Triggers = @(
            (New-ScheduledTaskTrigger -AtStartup),
            (New-ScheduledTaskTrigger -Once -At $watchdogRepeatStart `
                -RepetitionInterval (New-TimeSpan -Minutes 5) `
                -RepetitionDuration (New-TimeSpan -Days 3650))
        )
    }
)

foreach ($definition in $definitions) {
    $action = New-AutonomyTaskAction -Wrapper $definition.Wrapper
    Register-ScheduledTask -TaskPath $taskPath -TaskName $definition.Name `
        -Action $action -Trigger $definition.Triggers -Principal $principal `
        -Settings $settings -Description "Alpaca paper-only autonomy: $($definition.Name)" `
        -Force | Out-Null
}

$taskNames = @("Premarket", "Session", "SessionEnd", "Nightly", "Weekly", "Watchdog")
foreach ($taskName in $taskNames) {
    $installed = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName -ErrorAction Stop
    $installedPrincipalSid = Resolve-PrincipalSid -Principal ([string]$installed.Principal.UserId)
    if ($installed.Principal.RunLevel -ne "Limited" -or
        $installed.Principal.LogonType -ne "S4U" -or
        $installedPrincipalSid -ne $windowsIdentity.User.Value) {
        throw "A registered autonomy task failed the least-privilege verification."
    }
}
$watchdog = Get-ScheduledTask -TaskPath $taskPath -TaskName "Watchdog" -ErrorAction Stop
$watchdogTimeTriggers = @($watchdog.Triggers | Where-Object {
    $_.CimClass.CimClassName -eq "MSFT_TaskTimeTrigger"
})
if ($watchdogTimeTriggers.Count -ne 1 -or -not $watchdogTimeTriggers[0].StartBoundary) {
    throw "The watchdog repeat trigger could not be bound to installation evidence."
}
$watchdogRepeatStartBoundary = [string]$watchdogTimeTriggers[0].StartBoundary

$manifestPath = Join-Path $privateRoot "windows_tasks_installation.json"
$manifest = [ordered]@{
    schema_version = 1
    task_set_id = "AAB4_WINDOWS_AUTONOMY_V1"
    task_path = $taskPath
    task_names = $taskNames
    run_level = "LIMITED"
    logon_type = "S4U"
    multiple_instances = "IGNORE_NEW"
    principal_current_user = $true
    tasks_enabled = $true
    exact_action_trigger_settings = $true
    restart_count = 3
    restart_interval_seconds = 60
    execution_time_limit_seconds = 28800
    acl_principals = @("CURRENT_USER", "SYSTEM", "ADMINISTRATORS")
    runtime_parent_acl_applied = $true
    private_state_acl_applied = $true
    private_credential_acl_applied = $true
    paper_only = $true
    live_endpoint_absent = $true
    loopback_dashboard = $true
    watchdog_repeat_start_boundary = $watchdogRepeatStartBoundary
    installed_at_utc = [DateTimeOffset]::UtcNow.ToString("o")
}
$manifest | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath $manifestPath -Encoding UTF8

Push-Location -LiteralPath $RepositoryRoot
try {
    & $python -m alpaca_bot.autonomy_service --state-root $stateRoot `
        record-tasks-installed --manifest $manifestPath
    if ($LASTEXITCODE -ne 0) {
        throw "The autonomy service rejected the task installation receipt."
    }
} finally {
    Pop-Location
}

Write-Output "The six paper-only autonomy tasks are installed. Bootstrap acknowledgement is still required."
