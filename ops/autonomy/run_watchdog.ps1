param([string]$ScheduledForUtc = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$python = Join-Path $repoRoot ".venv\Scripts\python.exe"
$stateRoot = Join-Path $repoRoot "runtime"
$logRoot = Join-Path $stateRoot "autonomy\logs"
if (-not (Test-Path -LiteralPath $logRoot -PathType Container)) {
    New-Item -ItemType Directory -Path $logRoot -Force | Out-Null
}

& (Join-Path $PSScriptRoot "Invoke-AutonomyPhase.ps1") -Phase watchdog -ScheduledForUtc $ScheduledForUtc
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

$dashboardHealthy = $false
try {
    $response = Invoke-WebRequest -Uri "http://127.0.0.1:8765/" -UseBasicParsing -TimeoutSec 2
    $dashboardHealthy = $response.StatusCode -eq 200
} catch {
    $dashboardHealthy = $false
}
if (-not $dashboardHealthy) {
    $stdout = Join-Path $logRoot "dashboard-stdout.log"
    $stderr = Join-Path $logRoot "dashboard-stderr.log"
    foreach ($path in @($stdout, $stderr)) {
        if ((Test-Path -LiteralPath $path -PathType Leaf) -and
            (Get-Item -LiteralPath $path).Length -gt 10MB) {
            $archived = "$path.$([DateTimeOffset]::UtcNow.ToString('yyyyMMddTHHmmssZ'))"
            Move-Item -LiteralPath $path -Destination $archived
        }
    }
    $dashboardArchives = @(Get-ChildItem -LiteralPath $logRoot -File -Filter "dashboard-*.log.*" |
        Sort-Object LastWriteTimeUtc -Descending)
    foreach ($archive in $dashboardArchives | Select-Object -Skip 10) {
        Remove-Item -LiteralPath $archive.FullName -Force
    }
    $dashboardArguments = @(
        "-m", "alpaca_bot.cli", "--state-root", $stateRoot,
        "dashboard", "--host", "127.0.0.1", "--port", "8765"
    )
    Start-Process -FilePath $python -ArgumentList $dashboardArguments -WorkingDirectory $repoRoot `
        -WindowStyle Hidden -RedirectStandardOutput $stdout -RedirectStandardError $stderr | Out-Null
}
exit 0
