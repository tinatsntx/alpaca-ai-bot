Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
if ($env:AAB4_TRUSTED_BOUNDARY_V1 -cnotmatch "^[0-9a-f]{64}$") {
    throw "The verified pre-Python boundary token is unavailable."
}
foreach ($name in @(
    "AAB4_TRUSTED_PYTHON", "AAB4_TRUSTED_ENTRYPOINT", "AAB4_TRUSTED_STDLIB",
    "AAB4_TRUSTED_DLLS", "AAB4_TRUSTED_SITE_PACKAGES",
    "AAB4_TRUSTED_SOURCE_ROOT", "AAB4_TRUSTED_SOURCE_MAP",
    "AAB4_TRUSTED_DEPENDENCY_ENTRIES", "AAB4_TRUSTED_IMAGE_INVENTORY"
)) {
    if (-not [Environment]::GetEnvironmentVariable($name, "Process")) {
        throw "The protected Python image contract is incomplete."
    }
}
$python = $env:AAB4_TRUSTED_PYTHON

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
    "-I", "-S", "-B", $env:AAB4_TRUSTED_ENTRYPOINT,
    $env:AAB4_TRUSTED_STDLIB,
    $env:AAB4_TRUSTED_DLLS,
    $env:AAB4_TRUSTED_SITE_PACKAGES,
    $env:AAB4_TRUSTED_SOURCE_ROOT,
    $env:AAB4_TRUSTED_SOURCE_MAP,
    $env:AAB4_TRUSTED_DEPENDENCY_ENTRIES,
    $env:AAB4_TRUSTED_IMAGE_INVENTORY,
    "DYNAMIC_COHORT_CAPTURE",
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
