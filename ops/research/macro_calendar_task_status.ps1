$ErrorActionPreference = "Stop"
$taskPath = "\AlpacaResearch\"
$taskName = "MacroCalendarShadow"

try {
    $task = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName -ErrorAction Stop
    $info = Get-ScheduledTaskInfo -TaskPath $taskPath -TaskName $taskName -ErrorAction Stop
    [pscustomobject]@{
        Installed = $true
        Enabled = [bool]$task.Settings.Enabled
        State = [string]$task.State
        LastRunTime = $info.LastRunTime.ToUniversalTime().ToString("o")
        LastTaskResult = [int]$info.LastTaskResult
        NextRunTime = $info.NextRunTime.ToUniversalTime().ToString("o")
        StartWhenAvailable = [bool]$task.Settings.StartWhenAvailable
        WakeToRun = [bool]$task.Settings.WakeToRun
        RunOnlyIfNetworkAvailable = [bool]$task.Settings.RunOnlyIfNetworkAvailable
        Authority = "SHADOW_ONLY"
        ExecutionAuthority = "NONE"
    } | ConvertTo-Json -Compress
}
catch {
    [pscustomobject]@{
        Installed = $false
        Authority = "SHADOW_ONLY"
        ExecutionAuthority = "NONE"
    } | ConvertTo-Json -Compress
    exit 3
}
