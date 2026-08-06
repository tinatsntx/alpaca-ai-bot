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

$dashboardHealthUri = "http://127.0.0.1:8765/api/health"
$dashboardHealthy = $false
try {
    $health = Invoke-RestMethod -Uri $dashboardHealthUri -TimeoutSec 2
    $dashboardHealthy = (
        $health.status -eq "ok" -and
        $health.protocol -eq "AAB4_DASHBOARD_HEALTH_V1" -and
        $health.approvals_route -eq $true -and
        $health.controls_enabled -eq $false -and
        $health.read_only -eq $true
    )
} catch {
    $dashboardHealthy = $false
}
if (-not $dashboardHealthy) {
    $occupied = @(netstat -ano -p TCP | Select-String `
        '^\s*TCP\s+127\.0\.0\.1:8765\s+\S+\s+LISTENING\s+\d+\s*$')
    if ($occupied.Count -gt 0) {
        Write-Error "Dashboard port 8765 is occupied by an untrusted or stale listener; refusing to start a duplicate."
        exit 1
    }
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
        "-m", "alpaca_bot.live_dashboard", "--state-root", $stateRoot,
        "--host", "127.0.0.1", "--port", "8765"
    )
    Start-Process -FilePath $python -ArgumentList $dashboardArguments -WorkingDirectory $repoRoot `
        -WindowStyle Hidden -RedirectStandardOutput $stdout -RedirectStandardError $stderr | Out-Null

    $deadline = [DateTimeOffset]::UtcNow.AddSeconds(15)
    do {
        Start-Sleep -Milliseconds 250
        try {
            $health = Invoke-RestMethod -Uri $dashboardHealthUri -TimeoutSec 2
            $dashboardHealthy = (
                $health.status -eq "ok" -and
                $health.protocol -eq "AAB4_DASHBOARD_HEALTH_V1" -and
                $health.approvals_route -eq $true -and
                $health.controls_enabled -eq $false -and
                $health.read_only -eq $true
            )
        } catch {
            $dashboardHealthy = $false
        }
    } while (-not $dashboardHealthy -and [DateTimeOffset]::UtcNow -lt $deadline)
    if (-not $dashboardHealthy) {
        Write-Error "Dashboard did not publish the trusted read-only health contract within 15 seconds."
        exit 1
    }
}
exit 0
