Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$python = Join-Path $repoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    exit 3
}

$stateRoot = Join-Path $repoRoot "runtime"
$envFile = Join-Path $repoRoot ".env"
$logRoot = Join-Path $stateRoot "autonomy\logs"
if (-not (Test-Path -LiteralPath $logRoot -PathType Container)) {
    New-Item -ItemType Directory -Path $logRoot -Force | Out-Null
}

$files = @(Get-ChildItem -LiteralPath $logRoot -File -Filter "dynamic-cohort-capture-*.log" |
    Sort-Object LastWriteTimeUtc -Descending)
foreach ($file in $files | Select-Object -Skip 20) {
    Remove-Item -LiteralPath $file.FullName -Force
}

$stamp = [DateTimeOffset]::UtcNow.ToString("yyyyMMddTHHmmssZ")
$logPath = Join-Path $logRoot "dynamic-cohort-capture-$stamp.log"
$arguments = @(
    "-m", "alpaca_bot.dynamic_cohort_capture",
    "--state-root", $stateRoot,
    "--env-file", $envFile
)

Push-Location -LiteralPath $repoRoot
try {
    $savedErrorActionPreference = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $python @arguments 2>&1 | Tee-Object -FilePath $logPath
        $captureExit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $savedErrorActionPreference
    }
} finally {
    Pop-Location
}

exit $captureExit
