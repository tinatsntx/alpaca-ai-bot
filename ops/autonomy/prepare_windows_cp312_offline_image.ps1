param(
    [Parameter(Mandatory = $true)][string]$OutputRoot,
    [string]$RepositoryRoot = "",
    [string]$ManifestOutputPath = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
# Windows PowerShell 5.1 can otherwise negotiate obsolete defaults.  Keep
# ordinary certificate-chain and hostname validation; only require TLS 1.2.
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
if (-not $RepositoryRoot) {
    $RepositoryRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
} else {
    $RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
}
if (-not $ManifestOutputPath) {
    $ManifestOutputPath = Join-Path $PSScriptRoot `
        "windows-cp312-offline-runtime-manifest.json"
}
$OutputRoot = [IO.Path]::GetFullPath($OutputRoot)
$ManifestOutputPath = [IO.Path]::GetFullPath($ManifestOutputPath)
$probe = $OutputRoot
while ($probe -and -not [IO.Directory]::Exists($probe)) {
    $probe = [IO.Path]::GetDirectoryName($probe)
}
while ($probe) {
    if (([IO.File]::GetAttributes($probe) -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "A reparse point is forbidden in the offline acquisition ancestry."
    }
    $parent = [IO.Path]::GetDirectoryName($probe)
    if (-not $parent -or $parent -eq $probe) { break }
    $probe = $parent
}
$manifestProbe = [IO.Path]::GetDirectoryName($ManifestOutputPath)
while ($manifestProbe -and -not [IO.Directory]::Exists($manifestProbe)) {
    $manifestProbe = [IO.Path]::GetDirectoryName($manifestProbe)
}
while ($manifestProbe) {
    if (([IO.File]::GetAttributes($manifestProbe) -band
        [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "A reparse point is forbidden in the manifest output ancestry."
    }
    $parent = [IO.Path]::GetDirectoryName($manifestProbe)
    if (-not $parent -or $parent -eq $manifestProbe) { break }
    $manifestProbe = $parent
}
$requirementsLock = Join-Path $RepositoryRoot "requirements.lock"
if (-not [IO.File]::Exists($requirementsLock)) {
    throw "The exact runtime dependency lock is unavailable."
}
if ([IO.Directory]::Exists($OutputRoot) -and
    [IO.Directory]::GetFileSystemEntries($OutputRoot).Count -ne 0) {
    throw "The offline acquisition output must be a new or empty directory."
}
if ([IO.File]::Exists($ManifestOutputPath)) {
    throw "Refusing to overwrite an existing committed offline trust manifest."
}

$pythonVersion = "3.12.10"
$pythonArchiveName = "python-$pythonVersion-embed-amd64.zip"
$pythonArchiveSha256 = "4acbed6dd1c744b0376e3b1cf57ce906f9dc9e95e68824584c8099a63025a3c3"
$pythonArchiveSize = 11133606
$pythonArchiveUri = "https://www.python.org/ftp/python/$pythonVersion/$pythonArchiveName"
$pythonSigstoreName = "$pythonArchiveName.sigstore"
$pythonSigstoreUri = "$pythonArchiveUri.sigstore"
$pythonSigstoreSize = 4915
$pythonSigstoreSha256 = "8aa5b4e555fd8b73b3dfef2f04328739f52d30706655930dcdf6111603d015be"
$pythonSigstoreIdentity = "thomas@python.org"
$pythonSigstoreIssuer = "https://accounts.google.com"
$pythonSigstoreVerification = "NOT_PERFORMED_PINNED_BUNDLE_ONLY"
$artifactsRoot = Join-Path $OutputRoot "artifacts"
$wheelhouse = Join-Path $artifactsRoot "wheels"
$runtimeRoot = Join-Path $OutputRoot "runtime"
$dependencyRoot = Join-Path $OutputRoot "dependencies"
foreach ($directory in @(
    $OutputRoot, $artifactsRoot, $wheelhouse, $runtimeRoot, $dependencyRoot
)) {
    [IO.Directory]::CreateDirectory($directory) | Out-Null
    if (([IO.File]::GetAttributes($directory) -band
        [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "A reparse point is forbidden in the offline acquisition output."
    }
}

function Get-Sha256 {
    param([Parameter(Mandatory = $true)][string]$Path)
    $stream = [IO.File]::Open(
        $Path, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::Read
    )
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        return ([BitConverter]::ToString($provider.ComputeHash($stream))).Replace(
            "-", ""
        ).ToLowerInvariant()
    } finally {
        $provider.Dispose()
        $stream.Dispose()
    }
}

function Assert-ExactDownloadedArtifact {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][int64]$ExpectedSize,
        [Parameter(Mandatory = $true)][string]$ExpectedSha256,
        [Parameter(Mandatory = $true)][string]$FailureMessage
    )
    if ((Get-Item -LiteralPath $Path).Length -ne $ExpectedSize -or
        (Get-Sha256 -Path $Path) -cne $ExpectedSha256) {
        throw $FailureMessage
    }
}

function Open-ExactDownloadedArtifact {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][int64]$ExpectedSize,
        [Parameter(Mandatory = $true)][string]$ExpectedSha256,
        [Parameter(Mandatory = $true)][string]$FailureMessage
    )
    if (([IO.File]::GetAttributes($Path) -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw $FailureMessage
    }
    $stream = [IO.File]::Open(
        $Path, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::Read
    )
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        $digest = ([BitConverter]::ToString($provider.ComputeHash($stream))).Replace(
            "-", ""
        ).ToLowerInvariant()
        if ($stream.Length -ne $ExpectedSize -or $digest -cne $ExpectedSha256) {
            throw $FailureMessage
        }
        $stream.Position = 0
        return $stream
    } catch {
        $stream.Dispose()
        throw
    } finally {
        $provider.Dispose()
    }
}

function Read-ExactStreamBytes {
    param(
        [Parameter(Mandatory = $true)][IO.Stream]$Stream,
        [Parameter(Mandatory = $true)][int64]$MaximumSize
    )
    if ($Stream.Length -gt $MaximumSize) {
        throw "A held offline artifact exceeds its fixed byte bound."
    }
    $Stream.Position = 0
    $output = [IO.MemoryStream]::new()
    try {
        $Stream.CopyTo($output)
        $Stream.Position = 0
        return $output.ToArray()
    } finally { $output.Dispose() }
}

$requirementsLockSha256 =
    "131a763b9dfb50e511d7ac5bc682f8d15bcf2eb93dab4a9993fe00228a023e73"
$requirementsStream = Open-ExactDownloadedArtifact -Path $requirementsLock `
    -ExpectedSize ([IO.FileInfo]::new($requirementsLock).Length) `
    -ExpectedSha256 $requirementsLockSha256 `
    -FailureMessage "The exact 31-package runtime dependency lock hash changed."
$requirementsText = [Text.Encoding]::UTF8.GetString(
    (Read-ExactStreamBytes -Stream $requirementsStream -MaximumSize 1MB)
)

function Get-RelativeChildPath {
    param(
        [Parameter(Mandatory = $true)][string]$Root,
        [Parameter(Mandatory = $true)][string]$Path
    )
    $rootPath = [IO.Path]::GetFullPath($Root).TrimEnd("\") + "\"
    $child = [IO.Path]::GetFullPath($Path)
    if (-not $child.StartsWith($rootPath, [StringComparison]::OrdinalIgnoreCase)) {
        throw "An offline artifact path escaped its fixed image root."
    }
    return $child.Substring($rootPath.Length).Replace("\", "/")
}

function Get-InventoryDigest {
    param(
        [Parameter(Mandatory = $true)][object[]]$Entries,
        [switch]$IncludeWheel
    )
    $lines = [string[]]@($Entries | ForEach-Object {
        $line = "$($_.relative_path)`0$($_.size)`0$($_.sha256)"
        if ($IncludeWheel) {
            $line += "`0$($_.wheel_filename)`0$($_.archive_path)`0$($_.install_scheme)"
        }
        $line
    })
    [Array]::Sort($lines, [StringComparer]::Ordinal)
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [Text.Encoding]::UTF8.GetBytes(($lines -join "`n"))
        return ([BitConverter]::ToString($provider.ComputeHash($bytes))).Replace(
            "-", ""
        ).ToLowerInvariant()
    } finally {
        $provider.Dispose()
    }
}

function Get-WheelInventoryDigest {
    param([Parameter(Mandatory = $true)][object[]]$Entries)
    $lines = [string[]]@($Entries | ForEach-Object {
        "$($_.distribution)`0$($_.version)`0$($_.filename)`0$($_.size)`0$($_.sha256)"
    })
    [Array]::Sort($lines, [StringComparer]::Ordinal)
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [Text.Encoding]::UTF8.GetBytes(($lines -join "`n"))
        return ([BitConverter]::ToString($provider.ComputeHash($bytes))).Replace(
            "-", ""
        ).ToLowerInvariant()
    } finally { $provider.Dispose() }
}

function Sort-RecordsOrdinal {
    param(
        [Parameter(Mandatory = $true)][object[]]$Entries,
        [Parameter(Mandatory = $true)][string]$Property
    )
    $byKey = [Collections.Generic.Dictionary[string, object]]::new(
        [StringComparer]::Ordinal
    )
    foreach ($entry in $Entries) {
        $key = [string]$entry.$Property
        if (-not $key -or $byKey.ContainsKey($key)) {
            throw "A deterministic manifest inventory key is empty or duplicated."
        }
        $byKey.Add($key, $entry)
    }
    $keys = [string[]]@($byKey.Keys)
    [Array]::Sort($keys, [StringComparer]::Ordinal)
    return @($keys | ForEach-Object { $byKey[$_] })
}

function Get-SafeArchiveRelativePath {
    param([Parameter(Mandatory = $true)]$Entry)
    $relative = ([string]$Entry.FullName).Replace("\", "/")
    if ($relative.Normalize([Text.NormalizationForm]::FormC) -cne $relative) {
        throw "An archive member path is not Unicode-canonical."
    }
    if (-not $relative -or $relative.StartsWith("/") -or
        $relative -match '(^|/)\.\.(/|$)' -or
        $relative -match '[:<>"|?*\x00-\x1f]' -or
        [IO.Path]::IsPathRooted($relative)) {
        throw "An archive member has an unsafe Windows path."
    }
    foreach ($segment in $relative.TrimEnd("/").Split("/")) {
        $stem = $segment.Split(".")[0]
        if (-not $segment -or $segment.EndsWith(".") -or
            $segment.EndsWith(" ") -or
            $stem -match '^(?i:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])$') {
            throw "An archive member has a non-canonical Windows path segment."
        }
    }
    $external = [uint32]([int64]$Entry.ExternalAttributes -band 0xffffffffL)
    $unixType = ($external -shr 16) -band 0xF000
    if ($unixType -eq 0xA000) {
        throw "An archive symlink is forbidden."
    }
    if ([int64]$Entry.Length -lt 0 -or [int64]$Entry.Length -gt 512MB -or
        [int64]$Entry.CompressedLength -lt 0 -or
        [int64]$Entry.CompressedLength -gt 512MB) {
        throw "An archive member exceeds its fixed compressed or expanded bound."
    }
    return $relative
}

function Get-ZipEntryBytes {
    param([Parameter(Mandatory = $true)]$Entry)
    $input = $Entry.Open()
    $output = [IO.MemoryStream]::new()
    try {
        $input.CopyTo($output)
        if ($output.Length -ne [int64]$Entry.Length) {
            throw "An archive member expanded to an unexpected byte count."
        }
        return ,([byte[]]$output.ToArray())
    } finally { $output.Dispose(); $input.Dispose() }
}

function Get-Base64UrlSha256 {
    param(
        [Parameter(Mandatory = $true)]
        [AllowEmptyCollection()]
        [byte[]]$Bytes
    )
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        return [Convert]::ToBase64String($provider.ComputeHash($Bytes)).TrimEnd("=").Replace(
            "+", "-"
        ).Replace("/", "_")
    } finally { $provider.Dispose() }
}

function Get-NormalizedDistributionName {
    param([Parameter(Mandatory = $true)][string]$Name)
    return [regex]::Replace($Name.ToLowerInvariant(), "[-_.]+", "-")
}

function Copy-ZipEntryExact {
    param(
        [Parameter(Mandatory = $true)]$Entry,
        [Parameter(Mandatory = $true)][string]$DestinationRoot,
        [Parameter(Mandatory = $true)][string]$RelativePath
    )
    $relative = $RelativePath.Replace("\", "/")
    if (-not $relative -or $relative.StartsWith("/") -or
        $relative -match '(^|/)\.\.(/|$)' -or
        [IO.Path]::IsPathRooted($relative)) {
        throw "A ZIP entry escaped the offline image."
    }
    $destination = [IO.Path]::GetFullPath((Join-Path $DestinationRoot $relative))
    $rootPrefix = [IO.Path]::GetFullPath($DestinationRoot).TrimEnd("\") + "\"
    if (-not $destination.StartsWith(
        $rootPrefix, [StringComparison]::OrdinalIgnoreCase
    )) {
        throw "A ZIP entry escaped the offline image."
    }
    if ($Entry.FullName.EndsWith("/")) {
        [IO.Directory]::CreateDirectory($destination) | Out-Null
        return
    }
    [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($destination)) |
        Out-Null
    if ([IO.File]::Exists($destination)) {
        throw "Two offline archives attempted to provide the same dependency file."
    }
    $input = $Entry.Open()
    $output = [IO.File]::Open(
        $destination,
        [IO.FileMode]::CreateNew,
        [IO.FileAccess]::Write,
        [IO.FileShare]::None
    )
    try { $input.CopyTo($output) } finally { $output.Dispose(); $input.Dispose() }
}

function Expand-ExactArchive {
    param(
        [Parameter(Mandatory = $true)][IO.Stream]$ArchiveStream,
        [Parameter(Mandatory = $true)][string]$DestinationRoot
    )
    Add-Type -AssemblyName System.IO.Compression
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $ArchiveStream.Position = 0
    $archive = [IO.Compression.ZipArchive]::new(
        $ArchiveStream, [IO.Compression.ZipArchiveMode]::Read, $true
    )
    try {
        if ($archive.Entries.Count -lt 1 -or $archive.Entries.Count -gt 50000) {
            throw "An offline archive entry count is outside its fixed bound."
        }
        $seen = [Collections.Generic.HashSet[string]]::new(
            [StringComparer]::OrdinalIgnoreCase
        )
        $expandedTotal = [int64]0
        $compressedTotal = [int64]0
        foreach ($entry in $archive.Entries) {
            $relative = Get-SafeArchiveRelativePath -Entry $entry
            if (-not $seen.Add($relative)) {
                throw "An archive contains a duplicate or case-colliding Windows path."
            }
            $expandedTotal += [int64]$entry.Length
            $compressedTotal += [int64]$entry.CompressedLength
            if ($expandedTotal -gt 2GB -or $compressedTotal -gt 1GB) {
                throw "An archive exceeds its fixed total compressed or expanded bound."
            }
            Copy-ZipEntryExact -Entry $entry -DestinationRoot $DestinationRoot `
                -RelativePath $relative
        }
    } finally {
        $archive.Dispose()
    }
}

function Get-WheelCompatibilityScore {
    param([Parameter(Mandatory = $true)][string]$Filename)
    if (-not $Filename.EndsWith(".whl", [StringComparison]::OrdinalIgnoreCase)) {
        return -1
    }
    $parts = $Filename.Substring(0, $Filename.Length - 4).Split("-")
    if ($parts.Count -lt 5) { return -1 }
    $pythonTag = $parts[$parts.Count - 3]
    $abiTag = $parts[$parts.Count - 2]
    $platformTag = $parts[$parts.Count - 1]
    if ($platformTag -eq "win_amd64" -and $pythonTag -eq "cp312" -and
        $abiTag -eq "cp312") { return 400 }
    if ($platformTag -eq "win_amd64" -and $abiTag -eq "abi3" -and
        $pythonTag -match '^cp3([0-9]+)$' -and [int]$Matches[1] -le 12) {
        return 300 + [int]$Matches[1]
    }
    if ($platformTag -eq "any" -and $abiTag -eq "none" -and
        $pythonTag -in @("py3", "py2.py3")) { return 200 }
    return -1
}

function Install-VerifiedWheel {
    param(
        [Parameter(Mandatory = $true)][IO.Stream]$WheelStream,
        [Parameter(Mandatory = $true)][string]$WheelFilename,
        [Parameter(Mandatory = $true)][string]$ExpectedDistribution,
        [Parameter(Mandatory = $true)][string]$ExpectedVersion,
        [Parameter(Mandatory = $true)][string]$DestinationRoot,
        [Parameter(Mandatory = $true)]$TargetOwners
    )
    Add-Type -AssemblyName System.IO.Compression
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $WheelStream.Position = 0
    $archive = [IO.Compression.ZipArchive]::new(
        $WheelStream, [IO.Compression.ZipArchiveMode]::Read, $true
    )
    try {
        if ($archive.Entries.Count -lt 4 -or $archive.Entries.Count -gt 50000) {
            throw "A wheel archive entry count is outside its fixed bound."
        }
        $entries = [Collections.Generic.Dictionary[string, object]]::new(
            [StringComparer]::OrdinalIgnoreCase
        )
        $expandedTotal = [int64]0
        $compressedTotal = [int64]0
        foreach ($entry in $archive.Entries) {
            $relative = Get-SafeArchiveRelativePath -Entry $entry
            if ($entry.FullName.EndsWith("/")) { continue }
            if ($entries.ContainsKey($relative)) {
                throw "A wheel contains a duplicate or case-colliding Windows path."
            }
            $entries.Add($relative, $entry)
            $expandedTotal += [int64]$entry.Length
            $compressedTotal += [int64]$entry.CompressedLength
        }
        if ($expandedTotal -gt 2GB -or $compressedTotal -gt 1GB) {
            throw "A wheel exceeds its fixed total compressed or expanded bound."
        }
        $metadataPaths = @($entries.Keys | Where-Object {
            $_ -cmatch '^[^/]+\.dist-info/METADATA$'
        })
        $wheelPaths = @($entries.Keys | Where-Object {
            $_ -cmatch '^[^/]+\.dist-info/WHEEL$'
        })
        $recordPaths = @($entries.Keys | Where-Object {
            $_ -cmatch '^[^/]+\.dist-info/RECORD$'
        })
        if ($metadataPaths.Count -ne 1 -or $wheelPaths.Count -ne 1 -or
            $recordPaths.Count -ne 1 -or
            [IO.Path]::GetDirectoryName($metadataPaths[0]).Replace("\", "/") -cne
                [IO.Path]::GetDirectoryName($wheelPaths[0]).Replace("\", "/") -or
            [IO.Path]::GetDirectoryName($metadataPaths[0]).Replace("\", "/") -cne
                [IO.Path]::GetDirectoryName($recordPaths[0]).Replace("\", "/")) {
            throw "A wheel has an incomplete or ambiguous dist-info identity."
        }
        $distInfoDirectory = [IO.Path]::GetDirectoryName($metadataPaths[0]).Replace(
            "\", "/"
        )
        $expectedDistInfo = [regex]::Replace(
            $ExpectedDistribution, "[-_.]+", "_"
        ) + "-" + $ExpectedVersion + ".dist-info"
        if ($distInfoDirectory -ine $expectedDistInfo) {
            throw "The wheel dist-info directory does not match its locked identity."
        }
        $strictUtf8 = [Text.UTF8Encoding]::new($false, $true)
        $metadataText = $strictUtf8.GetString(
            (Get-ZipEntryBytes -Entry $entries[$metadataPaths[0]])
        )
        $metadataHeader = @($metadataText -split "`r?`n`r?`n", 2)[0]
        $names = @($metadataHeader -split "`r?`n" | ForEach-Object {
            if ($_ -cmatch '^Name:\s*(.+?)\s*$') { $Matches[1] }
        })
        $versions = @($metadataHeader -split "`r?`n" | ForEach-Object {
            if ($_ -cmatch '^Version:\s*(.+?)\s*$') { $Matches[1] }
        })
        if ($names.Count -ne 1 -or $versions.Count -ne 1 -or
            (Get-NormalizedDistributionName -Name $names[0]) -cne
                (Get-NormalizedDistributionName -Name $ExpectedDistribution) -or
            [string]$versions[0] -cne $ExpectedVersion) {
            throw "Wheel METADATA does not match the exact locked distribution."
        }
        $wheelText = $strictUtf8.GetString(
            (Get-ZipEntryBytes -Entry $entries[$wheelPaths[0]])
        )
        $pureValues = @($wheelText -split "`r?`n" | ForEach-Object {
            if ($_ -cmatch '^Root-Is-Purelib:\s*(true|false)\s*$') { $Matches[1] }
        })
        $tags = @($wheelText -split "`r?`n" | ForEach-Object {
            if ($_ -cmatch '^Tag:\s*([^\s]+)\s*$') { $Matches[1] }
        })
        $wheelVersions = @($wheelText -split "`r?`n" | ForEach-Object {
            if ($_ -cmatch '^Wheel-Version:\s*([^\s]+)\s*$') { $Matches[1] }
        })
        $filenameScore = Get-WheelCompatibilityScore -Filename $WheelFilename
        $expectedPure = if ($filenameScore -eq 200) { "true" } else { "false" }
        $wheelStemParts = $WheelFilename.Substring(0, $WheelFilename.Length - 4).Split("-")
        $filenameTags = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
        foreach ($python in $wheelStemParts[$wheelStemParts.Count - 3].Split(".")) {
            foreach ($abi in $wheelStemParts[$wheelStemParts.Count - 2].Split(".")) {
                foreach ($platform in $wheelStemParts[$wheelStemParts.Count - 1].Split(".")) {
                    [void]$filenameTags.Add("$python-$abi-$platform")
                }
            }
        }
        $wheelTagSet = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
        foreach ($tag in $tags) {
            if (-not $wheelTagSet.Add([string]$tag)) {
                throw "Wheel WHEEL metadata contains a duplicate Tag."
            }
        }
        if ($wheelVersions.Count -ne 1 -or $wheelVersions[0] -cne "1.0" -or
            $pureValues.Count -ne 1 -or $pureValues[0] -cne $expectedPure -or
            $tags.Count -lt 1 -or @($tags | Where-Object {
                (Get-WheelCompatibilityScore -Filename "x-0-$($_).whl") -ge 0
            }).Count -lt 1 -or $wheelTagSet.Count -ne $filenameTags.Count -or
            @($wheelTagSet | Where-Object { -not $filenameTags.Contains($_) }).Count -ne 0) {
            throw "Wheel WHEEL tags or install-root semantics are incompatible with cp312."
        }

        $recordText = $strictUtf8.GetString(
            (Get-ZipEntryBytes -Entry $entries[$recordPaths[0]])
        )
        $rows = @($recordText | ConvertFrom-Csv -Header path,hash,size)
        $recorded = [Collections.Generic.HashSet[string]]::new(
            [StringComparer]::OrdinalIgnoreCase
        )
        if ($rows.Count -ne $entries.Count) {
            throw "Wheel RECORD does not cover the exact archive file set."
        }
        foreach ($row in $rows) {
            $path = ([string]$row.path).Replace("\", "/")
            if (-not $entries.ContainsKey($path) -or -not $recorded.Add($path)) {
                throw "Wheel RECORD contains a missing, duplicate, or case-colliding path."
            }
            if ($path -ceq $recordPaths[0]) {
                if ([string]$row.hash -or [string]$row.size) {
                    throw "Wheel RECORD self-entry must have empty hash and size."
                }
                continue
            }
            $bytes = Get-ZipEntryBytes -Entry $entries[$path]
            $expectedHash = "sha256=" + (Get-Base64UrlSha256 -Bytes $bytes)
            if ([string]$row.hash -cne $expectedHash -or
                [string]$row.size -cne ([string]$bytes.Length)) {
                throw "Wheel RECORD content hash or size did not verify."
            }
        }

        $fileRecords = @()
        $archivePaths = [string[]]@($entries.Keys)
        [Array]::Sort($archivePaths, [StringComparer]::Ordinal)
        foreach ($archivePath in $archivePaths) {
            $relative = $archivePath
            $scheme = "root"
            if ($relative -match '^([^/]+\.data)/(purelib|platlib)/(.*)$') {
                $scheme = $Matches[2]
                $relative = $Matches[3]
            } elseif ($relative -match '^[^/]+\.data/(scripts|headers|data)/') {
                throw "Wheel scripts, headers, or prefix data are forbidden in the runtime image."
            }
            $lower = [IO.Path]::GetFileName($relative).ToLowerInvariant()
            if ($relative -imatch '(^|/)__pycache__(/|$)' -or
                $lower.EndsWith(".pyc") -or $lower.EndsWith(".pyo") -or
                $lower.EndsWith(".pth") -or $lower.EndsWith(".egg-link") -or
                $lower.StartsWith("__editable__") -or
                $lower -eq "sitecustomize.py" -or $lower -eq "usercustomize.py") {
                throw "A wheel contains a forbidden Python startup artifact."
            }
            if ($TargetOwners.ContainsKey($relative)) {
                throw "Two wheels target the same case-canonical dependency path."
            }
            $TargetOwners.Add($relative, $WheelFilename)
            Copy-ZipEntryExact -Entry $entries[$archivePath] `
                -DestinationRoot $DestinationRoot -RelativePath $relative
            $destination = Join-Path $DestinationRoot $relative
            $fileRecords += [ordered]@{
                relative_path = $relative
                archive_path = $archivePath
                install_scheme = $scheme
                size = (Get-Item -LiteralPath $destination).Length
                sha256 = Get-Sha256 -Path $destination
                wheel_filename = $WheelFilename
            }
        }
        return @($fileRecords)
    } finally { $archive.Dispose() }
}

$requirements = @()
foreach ($line in ($requirementsText -split "`r?`n")) {
    if ($line -match '^\s*([A-Za-z0-9_.-]+)==([^\s#]+)\s*$') {
        $requirements += [pscustomobject]@{
            distribution = $Matches[1]
            version = $Matches[2]
        }
    }
}
if ($requirements.Count -ne 31 -or
    @($requirements | Where-Object { $_.distribution -ieq "tzdata" }).Count -ne 1) {
    throw "The Windows runtime lock must contain the exact 31-package closure including tzdata."
}

$pythonArchivePath = Join-Path $artifactsRoot $pythonArchiveName
Invoke-WebRequest -UseBasicParsing -Uri $pythonArchiveUri -OutFile $pythonArchivePath
$pythonArchiveStream = Open-ExactDownloadedArtifact -Path $pythonArchivePath `
    -ExpectedSize $pythonArchiveSize -ExpectedSha256 $pythonArchiveSha256 `
    -FailureMessage "The official CPython 3.12.10 embeddable archive failed its fixed hash anchor."
$pythonSigstorePath = Join-Path $artifactsRoot $pythonSigstoreName
Invoke-WebRequest -UseBasicParsing -Uri $pythonSigstoreUri -OutFile $pythonSigstorePath
$pythonSigstoreStream = Open-ExactDownloadedArtifact -Path $pythonSigstorePath `
    -ExpectedSize $pythonSigstoreSize -ExpectedSha256 $pythonSigstoreSha256 `
    -FailureMessage "The pinned CPython Sigstore provenance bundle changed."
Expand-ExactArchive -ArchiveStream $pythonArchiveStream -DestinationRoot $runtimeRoot
if (-not [IO.File]::Exists((Join-Path $runtimeRoot "python312._pth")) -or
    -not [IO.File]::Exists((Join-Path $runtimeRoot "python312.zip")) -or
    -not [IO.File]::Exists((Join-Path $runtimeRoot "python.exe"))) {
    throw "The official CPython embeddable layout is incomplete."
}
$pthLines = @([IO.File]::ReadAllLines((Join-Path $runtimeRoot "python312._pth")))
if (@($pthLines | Where-Object { $_ -match '^\s*import\s+site\s*$' }).Count -ne 0) {
    throw "The bound CPython ._pth unexpectedly enables site import."
}

$wheelRecords = @()
$dependencyFileRecords = @()
$dependencyTargetOwners = [Collections.Generic.Dictionary[string, string]]::new(
    [StringComparer]::OrdinalIgnoreCase
)
$wheelArtifactNames = [Collections.Generic.HashSet[string]]::new(
    [StringComparer]::OrdinalIgnoreCase
)
foreach ($requirement in $requirements) {
    $escapedName = [Uri]::EscapeDataString([string]$requirement.distribution)
    $escapedVersion = [Uri]::EscapeDataString([string]$requirement.version)
    $metadataUri = "https://pypi.org/pypi/$escapedName/$escapedVersion/json"
    $metadata = Invoke-RestMethod -UseBasicParsing -Uri $metadataUri
    $candidates = @($metadata.urls | Where-Object {
        $_.packagetype -eq "bdist_wheel" -and
        (Get-WheelCompatibilityScore -Filename ([string]$_.filename)) -ge 0
    } | ForEach-Object {
        [pscustomobject]@{
            item = $_
            score = Get-WheelCompatibilityScore -Filename ([string]$_.filename)
        }
    } | Sort-Object -Property score -Descending)
    if ($candidates.Count -lt 1) {
        throw "No exact Windows cp312-compatible wheel exists for $($requirement.distribution)."
    }
    $topScore = $candidates[0].score
    $selected = @($candidates | Where-Object { $_.score -eq $topScore })
    if ($selected.Count -ne 1) {
        throw "The exact Windows wheel selection is ambiguous for $($requirement.distribution)."
    }
    $artifact = $selected[0].item
    $artifactUri = [Uri]([string]$artifact.url)
    if ($artifactUri.Scheme -ne "https" -or
        $artifactUri.Host -ne "files.pythonhosted.org") {
        throw "A PyPI wheel URL escaped the official artifact host."
    }
    $artifactName = [string]$artifact.filename
    if (-not $artifactName -or
        [IO.Path]::GetFileName($artifactName) -cne $artifactName -or
        $artifactName -match '[:\\/<>":|?*\x00-\x1f]' -or
        $artifactName.EndsWith(".") -or $artifactName.EndsWith(" ") -or
        $artifactName.Normalize([Text.NormalizationForm]::FormC) -cne $artifactName -or
        -not $wheelArtifactNames.Add($artifactName)) {
        throw "A PyPI wheel filename is not a unique safe artifact leaf."
    }
    $wheelPath = Join-Path $wheelhouse $artifactName
    Invoke-WebRequest -UseBasicParsing -Uri $artifactUri.AbsoluteUri -OutFile $wheelPath
    $expectedWheelSha = ([string]$artifact.digests.sha256).ToLowerInvariant()
    $wheelStream = Open-ExactDownloadedArtifact -Path $wheelPath `
        -ExpectedSize ([int64]$artifact.size) -ExpectedSha256 $expectedWheelSha `
        -FailureMessage "A PyPI wheel failed its official JSON digest."
    try {
        $dependencyFileRecords += @(Install-VerifiedWheel -WheelStream $wheelStream `
            -WheelFilename $artifactName `
            -ExpectedDistribution ([string]$requirement.distribution) `
            -ExpectedVersion ([string]$requirement.version) `
            -DestinationRoot $dependencyRoot -TargetOwners $dependencyTargetOwners)
    } finally { $wheelStream.Dispose() }
    $wheelRecords += [ordered]@{
        distribution = [string]$requirement.distribution
        version = [string]$requirement.version
        filename = $artifactName
        size = [int64]$artifact.size
        sha256 = $expectedWheelSha
    }
}
$pythonSigstoreStream.Dispose()
$pythonArchiveStream.Dispose()
$wheelRecords = @(Sort-RecordsOrdinal -Entries $wheelRecords -Property "distribution")

$runtimeFiles = @([IO.Directory]::GetFiles(
    $runtimeRoot, "*", [IO.SearchOption]::AllDirectories
) | ForEach-Object {
    [ordered]@{
        relative_path = Get-RelativeChildPath -Root $runtimeRoot -Path $_
        size = (Get-Item -LiteralPath $_).Length
        sha256 = Get-Sha256 -Path $_
    }
})
$runtimeFiles = @(
    Sort-RecordsOrdinal -Entries $runtimeFiles -Property "relative_path"
)

$dependencyFiles = @(
    Sort-RecordsOrdinal -Entries $dependencyFileRecords -Property "relative_path"
)
$observedDependencyFiles = @([IO.Directory]::GetFiles(
    $dependencyRoot, "*", [IO.SearchOption]::AllDirectories
))
if ($runtimeFiles.Count -lt 1 -or $runtimeFiles.Count -gt 10000 -or
    $dependencyFiles.Count -lt 1 -or $dependencyFiles.Count -gt 100000 -or
    $observedDependencyFiles.Count -ne $dependencyFiles.Count) {
    throw "The prepared offline file inventory is outside its fixed bound."
}
$expectedDependencyFiles = [Collections.Generic.Dictionary[string, object]]::new(
    [StringComparer]::OrdinalIgnoreCase
)
foreach ($record in $dependencyFiles) {
    if ($expectedDependencyFiles.ContainsKey([string]$record.relative_path)) {
        throw "The prepared dependency inventory contains a case collision."
    }
    $expectedDependencyFiles.Add([string]$record.relative_path, $record)
}
foreach ($observedPath in $observedDependencyFiles) {
    if (([IO.File]::GetAttributes($observedPath) -band
        [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "A prepared dependency file became a reparse point."
    }
    $relative = Get-RelativeChildPath -Root $dependencyRoot -Path $observedPath
    if (-not $expectedDependencyFiles.ContainsKey($relative)) {
        throw "An unlisted prepared dependency file exists."
    }
    $expected = $expectedDependencyFiles[$relative]
    if ([int64]([IO.FileInfo]::new($observedPath).Length) -ne [int64]$expected.size -or
        (Get-Sha256 -Path $observedPath) -cne [string]$expected.sha256) {
        throw "A prepared dependency file changed after verified wheel extraction."
    }
}
$runtimeInventorySha256 = Get-InventoryDigest -Entries $runtimeFiles
if ($runtimeFiles.Count -ne 35 -or
    $runtimeInventorySha256 -cne
        "33fde7ec850b34f9981a1f929ec4ed589162df5b2881e7243629ecc32331b932") {
    throw "The official CPython embeddable member inventory changed."
}
$wheelInventorySha256 = Get-WheelInventoryDigest -Entries $wheelRecords
if ($wheelInventorySha256 -cne
    "86e9ca8b330d504ccded5b58bf270756a450eb89dc1f81766d6400eac2a3795c") {
    throw "The official 31-wheel artifact inventory changed."
}

$manifest = [ordered]@{
    schema_version = 1
    manifest_type = "AAB4_WINDOWS_CP312_OFFLINE_IMAGE_V1"
    python_version = $pythonVersion
    python_tag = "cp312"
    abi_tag = "cp312"
    platform_tag = "win_amd64"
    requirements_lock_sha256 = $requirementsLockSha256
    python_archive = [ordered]@{
        filename = $pythonArchiveName
        size = $pythonArchiveSize
        sha256 = $pythonArchiveSha256
    }
    python_sigstore_filename = $pythonSigstoreName
    python_sigstore_size = $pythonSigstoreSize
    python_sigstore_sha256 = $pythonSigstoreSha256
    python_sigstore_identity = $pythonSigstoreIdentity
    python_sigstore_issuer = $pythonSigstoreIssuer
    python_sigstore_verification = $pythonSigstoreVerification
    wheel_count = $wheelRecords.Count
    wheel_inventory_sha256 = $wheelInventorySha256
    runtime_file_count = $runtimeFiles.Count
    dependency_file_count = $dependencyFiles.Count
    runtime_inventory_sha256 = $runtimeInventorySha256
    dependency_inventory_sha256 = Get-InventoryDigest `
        -Entries $dependencyFiles -IncludeWheel
    wheels = $wheelRecords
    runtime_files = $runtimeFiles
    dependency_files = $dependencyFiles
}
[IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($ManifestOutputPath)) |
    Out-Null
$manifestBytes = [Text.UTF8Encoding]::new($false).GetBytes(
    ($manifest | ConvertTo-Json -Depth 7) + "`n"
)
$manifestStream = [IO.File]::Open(
    $ManifestOutputPath,
    [IO.FileMode]::CreateNew,
    [IO.FileAccess]::ReadWrite,
    [IO.FileShare]::Read
)
$manifestProvider = [Security.Cryptography.SHA256]::Create()
try {
    $manifestStream.Write($manifestBytes, 0, $manifestBytes.Length)
    $manifestStream.Flush($true)
    $manifestStream.Position = 0
    $manifestSha256 = ([BitConverter]::ToString(
        $manifestProvider.ComputeHash($manifestStream)
    )).Replace("-", "").ToLowerInvariant()
} finally {
    $manifestProvider.Dispose()
    $manifestStream.Dispose()
    $requirementsStream.Dispose()
}
Write-Output ([ordered]@{
    status = "OFFLINE_CP312_IMAGE_PREPARED"
    output_root = $OutputRoot
    manifest_path = $ManifestOutputPath
    manifest_sha256 = $manifestSha256
    wheel_count = $wheelRecords.Count
    runtime_file_count = $runtimeFiles.Count
    dependency_file_count = $dependencyFiles.Count
} | ConvertTo-Json -Compress)
