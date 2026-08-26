param([string]$RepositoryRoot = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
# Owner-invoked, read-only diagnostics are deliberately outside the sealed
# scheduled-phase launcher.  This script cannot register, start, stop, disable,
# or remove a task and is not an allowlisted bootstrap task identity.
if (-not $RepositoryRoot) {
    $RepositoryRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
} else {
    $RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
}
$python = Join-Path $RepositoryRoot ".venv\Scripts\python.exe"
$stateRoot = Join-Path $RepositoryRoot "runtime"
$taskPath = "\AlpacaAdaptivePaperV4\"
$taskNames = @("Premarket", "Session", "SessionEnd", "Nightly", "Weekly", "Watchdog")
$wrappers = @{
    Premarket = "run_premarket.ps1"
    Session = "run_session.ps1"
    SessionEnd = "run_session_end.ps1"
    Nightly = "run_nightly_autonomy.ps1"
    Weekly = "run_weekly_autonomy.ps1"
    Watchdog = "run_watchdog.ps1"
}
$expectedTimes = @{
    Premarket = "07:45"
    Session = "08:31"
    SessionEnd = "15:05"
    Nightly = "18:00"
    Weekly = "18:30"
}
$identitySid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$systemCmd = Join-Path ([Environment]::SystemDirectory) "cmd.exe"
$bootstrapRoot = "C:\ProgramData\AlpacaAdaptivePaperV4\BootstrapV1"
$bootstrapLauncher = Join-Path $bootstrapRoot "Invoke-TrustedAutonomyBootstrap.ps1"
$bootstrapContract = Join-Path $bootstrapRoot "runtime-contract.json"
$nativeLauncher = Join-Path $bootstrapRoot "Launch-TrustedAutonomy.cmd"
$bootstrapContractSha256 = if (Test-Path -LiteralPath $bootstrapContract -PathType Leaf) {
    (Get-FileHash -LiteralPath $bootstrapContract -Algorithm SHA256).Hash.ToLowerInvariant()
} else { "" }
$allTasks = @(Get-ScheduledTask -TaskPath $taskPath -ErrorAction SilentlyContinue)
$taskScheduler = New-Object -ComObject "Schedule.Service"
$taskScheduler.Connect()
$taskFolder = $taskScheduler.GetFolder($taskPath)

function Resolve-PrincipalSid {
    param([string]$Principal)
    if ([string]::IsNullOrWhiteSpace($Principal)) {
        return ""
    }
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

function Get-DurationSeconds {
    param($Value)
    if ([string]::IsNullOrWhiteSpace([string]$Value)) {
        return 0
    }
    try {
        return [int64][Xml.XmlConvert]::ToTimeSpan([string]$Value).TotalSeconds
    } catch {
        return -1
    }
}

function Get-PropertyValue {
    param($Object, [string]$Name)
    if ($null -eq $Object) {
        return $null
    }
    $property = $Object.PSObject.Properties[$Name]
    if ($null -eq $property) {
        return $null
    }
    return $property.Value
}

function Get-RepetitionValue {
    param($Trigger, [string]$Name)
    $repetition = Get-PropertyValue -Object $Trigger -Name "Repetition"
    return Get-PropertyValue -Object $repetition -Name $Name
}

function Test-TriggerContract {
    param([string]$Name, $Task)
    $triggers = @($Task.Triggers)
    if (@($triggers | Where-Object { -not $_.Enabled }).Count -ne 0) {
        return $false
    }
    if ($Name -eq "Watchdog") {
        if ($triggers.Count -ne 2) {
            return $false
        }
        $boot = @($triggers | Where-Object {
            $_.CimClass.CimClassName -eq "MSFT_TaskBootTrigger"
        })
        $repeat = @($triggers | Where-Object {
            $_.CimClass.CimClassName -eq "MSFT_TaskTimeTrigger"
        })
        return $boot.Count -eq 1 -and $repeat.Count -eq 1 -and
            (Get-DurationSeconds (Get-PropertyValue $boot[0] "Delay")) -eq 0 -and
            (-not [bool](Get-PropertyValue $boot[0] "StartBoundary")) -and
            (Get-DurationSeconds (Get-PropertyValue $boot[0] "RandomDelay")) -eq 0 -and
            (Get-DurationSeconds (Get-RepetitionValue $boot[0] "Interval")) -eq 0 -and
            (Get-DurationSeconds (Get-RepetitionValue $boot[0] "Duration")) -eq 0 -and
            [bool](Get-PropertyValue $repeat[0] "StartBoundary") -and
            (Get-DurationSeconds (Get-PropertyValue $repeat[0] "Delay")) -eq 0 -and
            (Get-DurationSeconds (Get-PropertyValue $repeat[0] "RandomDelay")) -eq 0 -and
            (Get-DurationSeconds (Get-RepetitionValue $repeat[0] "Interval")) -eq 300 -and
            (Get-DurationSeconds (Get-RepetitionValue $repeat[0] "Duration")) -eq 315360000 -and
            [bool](Get-RepetitionValue $repeat[0] "StopAtDurationEnd")
    }
    if ($triggers.Count -ne 1) {
        return $false
    }
    $trigger = $triggers[0]
    try {
        $time = ([DateTime]$trigger.StartBoundary).ToString("HH:mm")
    } catch {
        return $false
    }
    if ($time -ne $expectedTimes[$Name] -or
        (Get-DurationSeconds (Get-PropertyValue $trigger "Delay")) -ne 0 -or
        (Get-DurationSeconds (Get-PropertyValue $trigger "RandomDelay")) -ne 0 -or
        (Get-DurationSeconds (Get-RepetitionValue $trigger "Interval")) -ne 0 -or
        (Get-DurationSeconds (Get-RepetitionValue $trigger "Duration")) -ne 0) {
        return $false
    }
    if ($Name -eq "Weekly") {
        return $trigger.CimClass.CimClassName -eq "MSFT_TaskWeeklyTrigger" -and
            [int]$trigger.DaysOfWeek -eq 1 -and [int]$trigger.WeeksInterval -eq 1
    }
    return $trigger.CimClass.CimClassName -eq "MSFT_TaskDailyTrigger" -and
        [int]$trigger.DaysInterval -eq 1
}

function Test-TaskSecurityContract {
    param([string]$Name)
    try {
        $registered = $taskFolder.GetTask($Name)
        $descriptor = [Security.AccessControl.RawSecurityDescriptor]::new(
            [string]$registered.GetSecurityDescriptor(7)
        )
        if (($descriptor.ControlFlags -band
            [Security.AccessControl.ControlFlags]::DiscretionaryAclProtected) -eq 0 -or
            $descriptor.Owner.Value -ne "S-1-5-32-544") {
            return $false
        }
        $expected = @{
            "S-1-5-18" = [uint32]0x10000000
            "S-1-5-32-544" = [uint32]0x10000000
            $identitySid = [uint32]0xA0000000
        }
        $aces = @($descriptor.DiscretionaryAcl)
        if ($aces.Count -ne $expected.Count) { return $false }
        foreach ($ace in $aces) {
            if ($ace.IsInherited -or
                $ace.AceQualifier -ne [Security.AccessControl.AceQualifier]::AccessAllowed -or
                -not $expected.ContainsKey($ace.SecurityIdentifier.Value) -or
                [uint32]$ace.AccessMask -ne $expected[$ace.SecurityIdentifier.Value]) {
                return $false
            }
        }
        return $true
    } catch {
        return $false
    }
}

$tasks = foreach ($taskName in $taskNames) {
    $task = @($allTasks | Where-Object { $_.TaskName -eq $taskName }) | Select-Object -First 1
    if ($null -eq $task) {
        [ordered]@{ name = $taskName; installed = $false; state = "NOT_INSTALLED" }
    } else {
        $actions = @($task.Actions)
        $expectedArguments = "/D /Q /V:OFF /C " +
            "`"`"$nativeLauncher`" `"$taskName`" `"$bootstrapContractSha256`" `"`"`""
        $action = if ($actions.Count -eq 1) { $actions[0] } else { $null }
        $actionContract = $actions.Count -eq 1 -and
            [string]$action.Execute -ieq $systemCmd -and
            [string]$action.Arguments -ceq $expectedArguments -and
            [string]$action.WorkingDirectory -ieq $bootstrapRoot
        $settingsContract = [string]$task.Settings.MultipleInstances -ieq "IgnoreNew" -and
            [int]$task.Settings.RestartCount -eq 3 -and
            (Get-DurationSeconds $task.Settings.RestartInterval) -eq 60 -and
            (Get-DurationSeconds $task.Settings.ExecutionTimeLimit) -eq 28800 -and
            $task.Settings.StartWhenAvailable -and $task.Settings.WakeToRun -and
            -not $task.Settings.DisallowStartIfOnBatteries -and
            -not $task.Settings.StopIfGoingOnBatteries
        [ordered]@{
            name = $taskName
            installed = $true
            state = [string]$task.State
            enabled = [bool]$task.Settings.Enabled -and [string]$task.State -ne "Disabled"
            principal_current_user = (
                (Resolve-PrincipalSid -Principal ([string]$task.Principal.UserId)) -eq
                $identitySid
            )
            logon_type = [string]$task.Principal.LogonType
            run_level = [string]$task.Principal.RunLevel
            action_count = $actions.Count
            action_contract_valid = $actionContract
            task_security_contract_valid = (Test-TaskSecurityContract -Name $taskName)
            trigger_count = @($task.Triggers).Count
            trigger_contract_valid = (Test-TriggerContract -Name $taskName -Task $task)
            settings_contract_valid = $settingsContract
        }
    }
}
$actualNames = @($allTasks | ForEach-Object { $_.TaskName } | Sort-Object -Unique)
$expectedNames = @($taskNames | Sort-Object -Unique)
$exactTaskSet = @(
    Compare-Object -ReferenceObject $expectedNames -DifferenceObject $actualNames
).Count -eq 0
$service = $null
if (Test-Path -LiteralPath $python -PathType Leaf) {
    $serviceText = & $python -m alpaca_bot.autonomy_service --state-root $stateRoot status
    if ($LASTEXITCODE -eq 0) {
        $service = $serviceText | ConvertFrom-Json
    }
}
[ordered]@{
    task_path = $taskPath
    exact_task_set = $exactTaskSet
    expected_task_count = $taskNames.Count
    observed_task_count = $allTasks.Count
    unexpected_task_count = @($actualNames | Where-Object { $taskNames -notcontains $_ }).Count
    tasks = @($tasks)
    autonomy_service = $service
    credentials_read = $false
} | ConvertTo-Json -Depth 8
