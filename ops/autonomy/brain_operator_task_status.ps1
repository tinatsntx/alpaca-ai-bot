Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$taskPath = "\AlpacaBrainOperator\"
$taskName = "BrainOperator"
$task = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName `
    -ErrorAction SilentlyContinue
if ($null -eq $task) {
    [ordered]@{
        schema_version = "brain-operator-task-status-v1"
        installed = $false
        task_path = $taskPath
        task_name = $taskName
    } | ConvertTo-Json
    exit 0
}

$info = Get-ScheduledTaskInfo -TaskPath $taskPath -TaskName $taskName `
    -ErrorAction Stop
$lastResult = "0x{0:X8}" -f ([uint32]$info.LastTaskResult)
[ordered]@{
    schema_version = "brain-operator-task-status-v1"
    installed = $true
    task_path = $taskPath
    task_name = $taskName
    state = [string]$task.State
    enabled = [bool]$task.Settings.Enabled
    interactive_logon = ([string]$task.Principal.LogonType -eq "Interactive")
    run_level_limited = ([string]$task.Principal.RunLevel -eq "Limited")
    start_when_available = [bool]$task.Settings.StartWhenAvailable
    wake_to_run = [bool]$task.Settings.WakeToRun
    run_only_if_network_available = [bool]$task.Settings.RunOnlyIfNetworkAvailable
    multiple_instances = [string]$task.Settings.MultipleInstances
    last_run_time = $info.LastRunTime.ToString("o")
    last_task_result = $lastResult
    next_run_time = $info.NextRunTime.ToString("o")
    read_only = $true
} | ConvertTo-Json
