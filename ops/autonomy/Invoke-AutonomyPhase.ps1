param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("premarket", "session", "session-end", "nightly", "weekly", "watchdog")]
    [string]$Phase,
    [string]$ScheduledForUtc = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$trustedNames = @(
    "AAB4_TRUSTED_PYTHON", "AAB4_TRUSTED_ENTRYPOINT", "AAB4_TRUSTED_STDLIB",
    "AAB4_TRUSTED_DLLS", "AAB4_TRUSTED_SITE_PACKAGES",
    "AAB4_TRUSTED_SOURCE_ROOT", "AAB4_TRUSTED_SOURCE_MAP",
    "AAB4_TRUSTED_DEPENDENCY_ENTRIES", "AAB4_TRUSTED_IMAGE_INVENTORY"
)
if ($env:AAB4_TRUSTED_BOUNDARY_V1 -cnotmatch "^[0-9a-f]{64}$") {
    throw "The verified pre-Python boundary token is unavailable."
}
foreach ($name in $trustedNames) {
    if (-not [Environment]::GetEnvironmentVariable($name, "Process")) {
        throw "The protected Python image contract is incomplete."
    }
}
$python = $env:AAB4_TRUSTED_PYTHON
$entrypoint = $env:AAB4_TRUSTED_ENTRYPOINT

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
    "-I", "-S", "-B", $entrypoint,
    $env:AAB4_TRUSTED_STDLIB,
    $env:AAB4_TRUSTED_DLLS,
    $env:AAB4_TRUSTED_SITE_PACKAGES,
    $env:AAB4_TRUSTED_SOURCE_ROOT,
    $env:AAB4_TRUSTED_SOURCE_MAP,
    $env:AAB4_TRUSTED_DEPENDENCY_ENTRIES,
    $env:AAB4_TRUSTED_IMAGE_INVENTORY,
    "AUTONOMY_SERVICE",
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
