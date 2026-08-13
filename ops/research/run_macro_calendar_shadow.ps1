$ErrorActionPreference = "Stop"
Add-Type -AssemblyName System.Net.Http

$repositoryRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..\..")).Path
$python = Join-Path $repositoryRoot ".venv\Scripts\python.exe"
$stateRoot = Join-Path $repositoryRoot "runtime"
$blsUrl = "https://www.bls.gov/schedule/news_release/bls.ics"
$ombUrl = "https://www.whitehouse.gov/wp-content/uploads/2025/09/pfei_schedule_release_dates_cy2026.pdf"
$beaUrl = "https://apps.bea.gov/API/signup/release_dates.json"
$fomcUrl = "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"
$maximumSourceBytes = 5MB

if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "The project Python runtime is unavailable."
}
if (-not (Test-Path -LiteralPath $stateRoot -PathType Container)) {
    throw "The runtime state root is unavailable."
}
if ([string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) {
    throw "The local application-data root is unavailable."
}

function Assert-OrdinaryDirectory {
    param([Parameter(Mandatory = $true)][string]$Path)
    $item = Get-Item -LiteralPath $Path -Force -ErrorAction Stop
    if (-not $item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw "The macro calendar staging directory is unsafe."
    }
}

function Read-OfficialSource {
    param(
        [Parameter(Mandatory = $true)][string]$Uri,
        [Parameter(Mandatory = $true)][string]$Destination
    )
    $handler = [System.Net.Http.HttpClientHandler]::new()
    $handler.AllowAutoRedirect = $false
    $handler.UseProxy = $false
    $handler.UseDefaultCredentials = $false
    $client = [System.Net.Http.HttpClient]::new($handler)
    $client.Timeout = [TimeSpan]::FromSeconds(20)
    $client.DefaultRequestHeaders.UserAgent.ParseAdd("alpaca-paper-macro-shadow/1.0")
    try {
        $response = $client.GetAsync(
            $Uri,
            [System.Net.Http.HttpCompletionOption]::ResponseHeadersRead
        ).GetAwaiter().GetResult()
        try {
            if (-not $response.IsSuccessStatusCode) {
                throw "OFFICIAL_SOURCE_HTTP_ERROR"
            }
            if ([string]$response.RequestMessage.RequestUri.AbsoluteUri -ne $Uri) {
                throw "OFFICIAL_SOURCE_REDIRECTED"
            }
            $declared = $response.Content.Headers.ContentLength
            if ($null -ne $declared -and ($declared -le 0 -or $declared -gt $maximumSourceBytes)) {
                throw "OFFICIAL_SOURCE_LENGTH_INVALID"
            }
            $inputStream = $response.Content.ReadAsStreamAsync().GetAwaiter().GetResult()
            $outputStream = [IO.File]::Open(
                $Destination,
                [IO.FileMode]::CreateNew,
                [IO.FileAccess]::Write,
                [IO.FileShare]::None
            )
            try {
                $buffer = New-Object byte[] 65536
                $total = 0
                while (($read = $inputStream.Read($buffer, 0, $buffer.Length)) -gt 0) {
                    $total += $read
                    if ($total -gt $maximumSourceBytes) {
                        throw "OFFICIAL_SOURCE_OVERSIZED"
                    }
                    $outputStream.Write($buffer, 0, $read)
                }
                if ($total -le 0) {
                    throw "OFFICIAL_SOURCE_EMPTY"
                }
            }
            finally {
                $outputStream.Dispose()
                $inputStream.Dispose()
            }
        }
        finally {
            $response.Dispose()
        }
    }
    finally {
        $client.Dispose()
        $handler.Dispose()
    }
}

$operatorRoot = Join-Path $env:LOCALAPPDATA "AlpacaMacroCalendar"
$runsRoot = Join-Path $operatorRoot "runs"
New-Item -ItemType Directory -Path $operatorRoot -Force | Out-Null
Assert-OrdinaryDirectory -Path $operatorRoot
New-Item -ItemType Directory -Path $runsRoot -Force | Out-Null
Assert-OrdinaryDirectory -Path $runsRoot
$runRoot = Join-Path $runsRoot ([Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $runRoot -ErrorAction Stop | Out-Null
Assert-OrdinaryDirectory -Path $runRoot

$blsPath = Join-Path $runRoot "bls.ics"
$ombPath = Join-Path $runRoot "pfei-2026.pdf"
$beaPath = Join-Path $runRoot "release-dates.json"
$fomcPath = Join-Path $runRoot "fomc-calendar.html"
try {
    $blsAvailable = $true
    try {
        Read-OfficialSource -Uri $blsUrl -Destination $blsPath
    }
    catch {
        $blsAvailable = $false
        Write-Output '{"source":"BLS","status":"UNAVAILABLE_USING_HASH_PINNED_OMB_FALLBACK"}'
    }
    Read-OfficialSource -Uri $ombUrl -Destination $ombPath
    Read-OfficialSource -Uri $beaUrl -Destination $beaPath
    Read-OfficialSource -Uri $fomcUrl -Destination $fomcPath

    Set-Location -LiteralPath $repositoryRoot
    $arguments = @(
        "-m", "alpaca_bot.macro_events", "collect",
        "--state-root", $stateRoot,
        "--omb-pfei-pdf-path", $ombPath,
        "--bea-json-path", $beaPath,
        "--fomc-html-path", $fomcPath
    )
    if ($blsAvailable) {
        $arguments += @("--bls-ics-path", $blsPath)
    }
    & $python @arguments
    $exitCode = $LASTEXITCODE
    if ($exitCode -notin @(0, 3)) {
        throw "Macro calendar shadow collection failed before a bounded receipt was published."
    }
    exit $exitCode
}
finally {
    if (Test-Path -LiteralPath $runRoot -PathType Container) {
        $resolvedRuns = (Resolve-Path -LiteralPath $runsRoot).Path.TrimEnd('\')
        $resolvedRun = (Resolve-Path -LiteralPath $runRoot).Path
        if ($resolvedRun.StartsWith($resolvedRuns + "\", [StringComparison]::OrdinalIgnoreCase)) {
            Remove-Item -LiteralPath $resolvedRun -Recurse -Force
        }
    }
}
