param(
    [string]$ScheduledForUtc = ""
)

$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$python = Join-Path $repo ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "Create the documented Python 3.12 virtual environment first."
}
Set-Location -LiteralPath $repo
if (-not $ScheduledForUtc) {
    $ScheduledForUtc = (Get-Date).Date.AddHours(18).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
}
& $python -m alpaca_bot.cli nightly --as-of $ScheduledForUtc
exit $LASTEXITCODE
