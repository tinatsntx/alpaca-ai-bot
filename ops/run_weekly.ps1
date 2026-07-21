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
    $now = Get-Date
    $ScheduledForUtc = $now.Date.AddDays(-[int]$now.DayOfWeek).AddHours(18).AddMinutes(30).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
}
& $python -m alpaca_bot.cli weekly --as-of $ScheduledForUtc
exit $LASTEXITCODE
