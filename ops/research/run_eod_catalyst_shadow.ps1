Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$repositoryRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..\..")).Path
$python = Join-Path $repositoryRoot ".venv\Scripts\python.exe"
$stateRoot = Join-Path $repositoryRoot "runtime"
$inputPointer = Join-Path $stateRoot "research\eod-liquid-catalyst-swing\input\latest.json"
$stabilityProof = Join-Path $stateRoot "research\etf-stability\latest-passed.json"

if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "The project Python runtime is unavailable."
}
if (-not (Test-Path -LiteralPath $inputPointer -PathType Leaf)) {
    Write-Output '{"status":"BLOCKED_SAFE","reason_code":"EOD_INPUT_NOT_PRESTAGED","broker_clients_created":0,"orders_submitted":0,"live_money":"STRUCTURALLY_FORBIDDEN"}'
    exit 3
}
if (-not (Test-Path -LiteralPath $stabilityProof -PathType Leaf)) {
    Write-Output '{"status":"BLOCKED_SAFE","reason_code":"ETF_FIVE_SESSION_STABILITY_NOT_PROVEN","broker_clients_created":0,"orders_submitted":0,"live_money":"STRUCTURALLY_FORBIDDEN"}'
    exit 3
}

$pointer = Get-Content -LiteralPath $inputPointer -Raw | ConvertFrom-Json
if ([string]::IsNullOrWhiteSpace([string]$pointer.input_bundle_path)) {
    throw "The EOD input pointer is invalid."
}
if ([string]$pointer.input_bundle_sha256 -notmatch '^[0-9a-f]{64}$') {
    throw "The EOD input pointer hash is invalid."
}
$inputBundle = [IO.Path]::GetFullPath([string]$pointer.input_bundle_path)
$inputRoot = [IO.Path]::GetFullPath((Join-Path $stateRoot "research\eod-liquid-catalyst-swing\input")).TrimEnd('\')
if (-not $inputBundle.StartsWith($inputRoot + "\", [StringComparison]::OrdinalIgnoreCase)) {
    throw "The EOD input pointer escaped its fixed root."
}
if ([IO.Path]::GetFileName($inputBundle) -cne ([string]$pointer.input_bundle_sha256 + ".json")) {
    throw "The EOD input bundle is not content-addressed."
}

Push-Location -LiteralPath $repositoryRoot
try {
    & $python -m alpaca_bot.eod_catalyst_shadow_runner `
        --input-bundle $inputBundle `
        --input-bundle-sha256 ([string]$pointer.input_bundle_sha256) `
        --stability-proof $stabilityProof `
        --state-root $stateRoot
    exit $LASTEXITCODE
}
finally {
    Pop-Location
}
