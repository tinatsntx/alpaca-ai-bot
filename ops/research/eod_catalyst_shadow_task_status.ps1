$ErrorActionPreference = "Stop"
$taskPath = "\AlpacaResearch\"
$taskName = "EodLiquidCatalystSwingShadow"

try {
    $task = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName -ErrorAction Stop
    $info = Get-ScheduledTaskInfo -TaskPath $taskPath -TaskName $taskName -ErrorAction Stop
    [pscustomobject]@{
        Installed = $true
        Enabled = [bool]$task.Settings.Enabled
        State = [string]$task.State
        StartWhenAvailable = [bool]$task.Settings.StartWhenAvailable
        WakeToRun = [bool]$task.Settings.WakeToRun
        RunOnlyIfNetworkAvailable = [bool]$task.Settings.RunOnlyIfNetworkAvailable
        MultipleInstances = [string]$task.Settings.MultipleInstances
        LastRunTime = $info.LastRunTime.ToUniversalTime().ToString("o")
        LastTaskResult = [int]$info.LastTaskResult
        NextRunTime = $info.NextRunTime.ToUniversalTime().ToString("o")
        DueAuthority = "OFFICIAL_EXCHANGE_CALENDAR_INPUT_ONLY"
        WakeupWindowLocal = "12:20-15:20_EVERY_30_MINUTES"
        ActivationGate = "ETF_FIVE_SESSION_STABILITY_PROOF_REQUIRED"
        Authority = "SHADOW_ONLY"
        ExecutionAuthority = "NONE"
        ReadOnly = $true
    } | ConvertTo-Json -Compress
}
catch {
    [pscustomobject]@{
        Installed = $false
        DueAuthority = "OFFICIAL_EXCHANGE_CALENDAR_INPUT_ONLY"
        ActivationGate = "ETF_FIVE_SESSION_STABILITY_PROOF_REQUIRED"
        Authority = "SHADOW_ONLY"
        ExecutionAuthority = "NONE"
        ReadOnly = $true
    } | ConvertTo-Json -Compress
    exit 3
}
