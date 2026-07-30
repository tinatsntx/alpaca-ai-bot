# Open exactly one fresh Alpaca Bot Status monitor running current code.
# Long-running monitor windows go stale whenever the bot's source updates
# underneath them, so this launcher first stops any existing monitor
# processes, then starts a single new one from the project venv.
$ErrorActionPreference = "Stop"
$repositoryRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..\..")).Path
$pythonw = Join-Path $repositoryRoot ".venv\Scripts\pythonw.exe"
$stateRoot = Join-Path $repositoryRoot "runtime"
if (-not (Test-Path -LiteralPath $pythonw -PathType Leaf)) {
    throw "The project Python windowed launcher is unavailable."
}
if (-not (Test-Path -LiteralPath $stateRoot -PathType Container)) {
    throw "The bot runtime directory is unavailable."
}
Get-CimInstance Win32_Process -Filter "Name like 'python%'" |
    Where-Object { $_.CommandLine -match "status_monitor" } |
    ForEach-Object {
        try {
            Stop-Process -Id $_.ProcessId -Force -Confirm:$false -ErrorAction Stop
        }
        catch {}
    }
Start-Process -FilePath $pythonw `
    -ArgumentList "-m alpaca_bot.status_monitor --state-root `"$stateRoot`"" `
    -WorkingDirectory $repositoryRoot -WindowStyle Normal
