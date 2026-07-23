param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("premarket", "session", "session-end", "nightly", "weekly", "watchdog")]
    [string]$Phase,
    [string]$ScheduledForUtc = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$python = Join-Path $repoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "Create the documented Python 3.12 virtual environment first."
}

$stateRoot = Join-Path $repoRoot "runtime"
$autonomyRoot = Join-Path $stateRoot "autonomy"
$logRoot = Join-Path $autonomyRoot "logs"
foreach ($directory in @($autonomyRoot, $logRoot)) {
    if (-not (Test-Path -LiteralPath $directory -PathType Container)) {
        New-Item -ItemType Directory -Path $directory -Force | Out-Null
    }
}

function Remove-ExpiredAutonomyLogs {
    param([string]$Directory, [string]$Prefix)
    $files = @(Get-ChildItem -LiteralPath $Directory -File -Filter "$Prefix-*.log" |
        Sort-Object LastWriteTimeUtc -Descending)
    foreach ($file in $files | Select-Object -Skip 20) {
        Remove-Item -LiteralPath $file.FullName -Force
    }
}

if (-not $ScheduledForUtc) {
    $ScheduledForUtc = [DateTimeOffset]::UtcNow.ToString("yyyy-MM-ddTHH:mm:00Z")
}

Remove-ExpiredAutonomyLogs -Directory $logRoot -Prefix $Phase
$stamp = [DateTimeOffset]::UtcNow.ToString("yyyyMMddTHHmmssZ")
$logPath = Join-Path $logRoot "$Phase-$stamp.log"
$arguments = @(
    "-m", "alpaca_bot.autonomy_service",
    "--state-root", $stateRoot,
    "run-phase", "--phase", $Phase,
    "--scheduled-for-utc", $ScheduledForUtc
)

Push-Location -LiteralPath $repoRoot
try {
    # Windows PowerShell 5.1 wraps native stderr as a non-native ErrorRecord
    # after 2>&1.  Provider SDK diagnostics are expected to be handled by the
    # Python stream supervisor; they must not terminate this wrapper before
    # the Python process can return its real exit code.
    $savedErrorActionPreference = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $python @arguments 2>&1 | Tee-Object -FilePath $logPath
        $phaseExit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $savedErrorActionPreference
    }
} finally {
    Pop-Location
}

exit $phaseExit
