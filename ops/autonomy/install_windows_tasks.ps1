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

$identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$stateRoot = Join-Path $RepositoryRoot "runtime"
$privateRoot = Join-Path $stateRoot "autonomy"
foreach ($directory in @(
    $stateRoot,
    $privateRoot,
    (Join-Path $privateRoot "logs")
)) {
    if (-not (Test-Path -LiteralPath $directory -PathType Container)) {
        New-Item -ItemType Directory -Path $directory -Force | Out-Null
    }
}

& icacls.exe $privateRoot /inheritance:r /grant:r "${identity}:(OI)(CI)F" /c | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw "Unable to apply the private autonomy-state ACL."
}
& icacls.exe $envPath /inheritance:r /grant:r "${identity}:F" /c | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw "Unable to apply the private credential-file ACL."
}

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
            (New-ScheduledTaskTrigger -Once -At ([DateTime]::Now.AddMinutes(1)) `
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
    if ($installed.Principal.RunLevel -ne "Limited" -or $installed.Principal.LogonType -ne "S4U") {
        throw "A registered autonomy task failed the least-privilege verification."
    }
}

$manifestPath = Join-Path $privateRoot "windows_tasks_installation.json"
$manifest = [ordered]@{
    schema_version = 1
    task_set_id = "AAB4_WINDOWS_AUTONOMY_V1"
    task_path = $taskPath
    task_names = $taskNames
    run_level = "LIMITED"
    logon_type = "S4U"
    multiple_instances = "IGNORE_NEW"
    private_state_acl_applied = $true
    private_credential_acl_applied = $true
    paper_only = $true
    live_endpoint_absent = $true
    loopback_dashboard = $true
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
