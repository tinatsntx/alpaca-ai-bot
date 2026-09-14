param(
    [string]$RepositoryRoot = "",
    [Parameter(Mandatory = $true)]
    [ValidatePattern("^[0-9a-f]{64}$")]
    [string]$OfflineManifestSha256,
    [Parameter(Mandatory = $true)][string]$ReleaseManifestPath,
    [Parameter(Mandatory = $true)]
    [ValidatePattern("^[0-9a-f]{64}$")]
    [string]$ReleaseManifestSha256
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $RepositoryRoot) {
    $RepositoryRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
} else {
    $RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
}

$envPath = Join-Path $RepositoryRoot ".env"
if (-not (Test-Path -LiteralPath $envPath -PathType Leaf)) {
    throw "Place the paper-only credentials in the private .env file before installation."
}

$windowsIdentity = [Security.Principal.WindowsIdentity]::GetCurrent()
$identity = $windowsIdentity.Name
$windowsPrincipal = [Security.Principal.WindowsPrincipal]::new($windowsIdentity)
if (-not $windowsPrincipal.IsInRole(
    [Security.Principal.WindowsBuiltInRole]::Administrator
)) {
    throw "Installing the trusted autonomy bootstrap requires an elevated administrator session."
}
$privateAclSids = @(
    $windowsIdentity.User,
    [Security.Principal.SecurityIdentifier]::new("S-1-5-18"),
    [Security.Principal.SecurityIdentifier]::new("S-1-5-32-544")
)
$stateRoot = Join-Path $RepositoryRoot "runtime"
$privateRoot = Join-Path $stateRoot "autonomy"
$manifestPath = Join-Path $privateRoot "windows_tasks_installation.json"
$bootstrapRoot = "C:\ProgramData\AlpacaAdaptivePaperV4\BootstrapV1"
$bootstrapLauncher = Join-Path $bootstrapRoot "Invoke-TrustedAutonomyBootstrap.ps1"
$bootstrapContract = Join-Path $bootstrapRoot "runtime-contract.json"
$bootstrapSource = Join-Path $PSScriptRoot "Invoke-TrustedAutonomyBootstrap.ps1"
$nativeLauncher = Join-Path $bootstrapRoot "Launch-TrustedAutonomy.cmd"
$trustedPythonRoot = Join-Path $bootstrapRoot "Python312V1"
$trustedPython = Join-Path $trustedPythonRoot "python.exe"
$trustedStdlib = Join-Path $trustedPythonRoot "python312.zip"
$trustedDllRoot = $trustedPythonRoot
$trustedSitePackages = Join-Path $trustedPythonRoot "Lib\site-packages"
$trustedSourceRoot = Join-Path $bootstrapRoot "SourceV1"
$trustedPackageRoot = Join-Path $trustedSourceRoot "alpaca_bot"
$trustedEntrypoint = Join-Path $bootstrapRoot "VerifiedPythonEntrypoint.py"
$trustedSourceMap = Join-Path $bootstrapRoot "verified-source-map.json"
$trustedDependencyEntries = Join-Path $bootstrapRoot "dependency-entries.json"
$trustedImageInventory = Join-Path $bootstrapRoot "python-image-inventory.json"
$committedOfflineManifest = Join-Path $PSScriptRoot `
    "windows-cp312-offline-runtime-manifest.json"
$trustedOfflineImageRoot = "C:\ProgramData\AlpacaAdaptivePaperV4\OfflineCp312V1"
$trustedOfflineManifest = Join-Path $trustedOfflineImageRoot "trusted-manifest.json"
$trustedOfflineArtifactRoot = Join-Path $trustedOfflineImageRoot "artifacts"
$trustedOfflineWheelhouse = Join-Path $trustedOfflineArtifactRoot "wheels"
$trustedOfflineRuntimeRoot = Join-Path $trustedOfflineImageRoot "runtime"
$trustedOfflineDependencyRoot = Join-Path $trustedOfflineImageRoot "dependencies"
$ReleaseManifestPath = [IO.Path]::GetFullPath($ReleaseManifestPath)
$expectedReleaseManifestPath = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot `
    "windows-release-source-manifest.json"))
if (-not $ReleaseManifestPath.Equals(
    $expectedReleaseManifestPath, [StringComparison]::OrdinalIgnoreCase
)) {
    throw "The reviewed release manifest is outside its fixed repository identity."
}
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
using System.Text;

public static class TrustedSystemPaths
{
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern uint GetWindowsDirectory(StringBuilder buffer, uint size);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern uint GetSystemDirectory(StringBuilder buffer, uint size);

    private static string Resolve(Func<StringBuilder, uint, uint> resolver)
    {
        StringBuilder buffer = new StringBuilder(512);
        uint length = resolver(buffer, (uint)buffer.Capacity);
        if (length == 0 || length >= buffer.Capacity)
            throw new InvalidOperationException("An OS-owned system path could not be resolved.");
        return buffer.ToString();
    }

    public static string WindowsDirectory { get { return Resolve(GetWindowsDirectory); } }
    public static string SystemDirectory { get { return Resolve(GetSystemDirectory); } }
}
'@ -Language CSharp
$windowsDirectory = [TrustedSystemPaths]::WindowsDirectory
$systemDirectory = [TrustedSystemPaths]::SystemDirectory
$systemCmd = Join-Path $systemDirectory "cmd.exe"
$systemPowerShell = Join-Path $systemDirectory "WindowsPowerShell\v1.0\powershell.exe"
if (-not (Test-Path -LiteralPath $systemCmd -PathType Leaf) -or
    -not (Test-Path -LiteralPath $systemPowerShell -PathType Leaf)) {
    throw "The exact OS-owned command boundary is unavailable."
}

function Resolve-PrincipalSid {
    param([Parameter(Mandatory = $true)][string]$Principal)
    try {
        return ([Security.Principal.NTAccount]::new($Principal)).Translate(
            [Security.Principal.SecurityIdentifier]
        ).Value
    } catch {
        try {
            return [Security.Principal.SecurityIdentifier]::new($Principal).Value
        } catch {
            return ""
        }
    }
}

function Set-ExactPrivateAcl {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][bool]$IsContainer
    )
    $acl = Get-Acl -LiteralPath $Path
    $acl.SetAccessRuleProtection($true, $false)
    $acl.SetOwner($windowsIdentity.User)
    $existing = @($acl.GetAccessRules(
        $true,
        $true,
        [Security.Principal.SecurityIdentifier]
    ))
    foreach ($rule in $existing) {
        [void]$acl.RemoveAccessRuleSpecific($rule)
    }
    $inheritance = if ($IsContainer) {
        [Security.AccessControl.InheritanceFlags]::ContainerInherit -bor `
            [Security.AccessControl.InheritanceFlags]::ObjectInherit
    } else {
        [Security.AccessControl.InheritanceFlags]::None
    }
    foreach ($sid in $privateAclSids) {
        $rule = [Security.AccessControl.FileSystemAccessRule]::new(
            $sid,
            [Security.AccessControl.FileSystemRights]::FullControl,
            $inheritance,
            [Security.AccessControl.PropagationFlags]::None,
            [Security.AccessControl.AccessControlType]::Allow
        )
        [void]$acl.AddAccessRule($rule)
    }
    Set-Acl -LiteralPath $Path -AclObject $acl
}

function Assert-ExactPrivateAcl {
    param([Parameter(Mandatory = $true)][string]$Path)
    $acl = Get-Acl -LiteralPath $Path
    try {
        $ownerSid = ([Security.Principal.NTAccount]::new(
            $acl.Owner
        )).Translate([Security.Principal.SecurityIdentifier]).Value
    } catch {
        try {
            $ownerSid = [Security.Principal.SecurityIdentifier]::new($acl.Owner).Value
        } catch {
            throw "A private runtime ACL owner is invalid."
        }
    }
    $rules = @($acl.GetAccessRules(
        $true,
        $true,
        [Security.Principal.SecurityIdentifier]
    ))
    $expected = @($privateAclSids | ForEach-Object { $_.Value } | Sort-Object -Unique)
    $actual = @($rules | ForEach-Object { $_.IdentityReference.Value } | Sort-Object -Unique)
    if (-not $acl.AreAccessRulesProtected -or $expected -notcontains $ownerSid) {
        throw "A private runtime ACL inheritance or owner contract is invalid."
    }
    if (@(Compare-Object -ReferenceObject $expected -DifferenceObject $actual).Count -ne 0) {
        throw "A private runtime ACL contains an unexpected principal."
    }
    foreach ($rule in $rules) {
        if ($rule.AccessControlType -ne [Security.AccessControl.AccessControlType]::Allow -or
            (($rule.FileSystemRights -band [Security.AccessControl.FileSystemRights]::FullControl) -ne
                [Security.AccessControl.FileSystemRights]::FullControl)) {
            throw "A private runtime ACL is not exact full control."
        }
    }
}

function Set-ExactBootstrapAcl {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][bool]$IsContainer
    )
    $administrators = [Security.Principal.SecurityIdentifier]::new("S-1-5-32-544")
    $system = [Security.Principal.SecurityIdentifier]::new("S-1-5-18")
    $acl = Get-Acl -LiteralPath $Path
    $acl.SetAccessRuleProtection($true, $false)
    $acl.SetOwner($administrators)
    foreach ($rule in @($acl.GetAccessRules(
        $true,
        $true,
        [Security.Principal.SecurityIdentifier]
    ))) {
        [void]$acl.RemoveAccessRuleSpecific($rule)
    }
    $inheritance = if ($IsContainer) {
        [Security.AccessControl.InheritanceFlags]::ContainerInherit -bor `
            [Security.AccessControl.InheritanceFlags]::ObjectInherit
    } else {
        [Security.AccessControl.InheritanceFlags]::None
    }
    foreach ($sid in @($system, $administrators)) {
        [void]$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
            $sid,
            [Security.AccessControl.FileSystemRights]::FullControl,
            $inheritance,
            [Security.AccessControl.PropagationFlags]::None,
            [Security.AccessControl.AccessControlType]::Allow
        ))
    }
    [void]$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
        $windowsIdentity.User,
        [Security.AccessControl.FileSystemRights]::ReadAndExecute,
        $inheritance,
        [Security.AccessControl.PropagationFlags]::None,
        [Security.AccessControl.AccessControlType]::Allow
    ))
    Set-Acl -LiteralPath $Path -AclObject $acl
}

function Assert-ExactBootstrapAcl {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][bool]$IsContainer
    )
    $acl = Get-Acl -LiteralPath $Path
    $administrators = "S-1-5-32-544"
    $system = "S-1-5-18"
    $owner = Resolve-PrincipalSid -Principal ([string]$acl.Owner)
    $rules = @($acl.GetAccessRules(
        $true,
        $true,
        [Security.Principal.SecurityIdentifier]
    ))
    $expected = @($system, $administrators, $windowsIdentity.User.Value) | Sort-Object
    $actual = @($rules | ForEach-Object { $_.IdentityReference.Value }) | Sort-Object
    if (-not $acl.AreAccessRulesProtected -or $owner -ne $administrators -or
        @(Compare-Object -ReferenceObject $expected -DifferenceObject $actual).Count -ne 0) {
        throw "The administrator-owned bootstrap ACL principal contract is invalid."
    }
    foreach ($rule in $rules) {
        if ($rule.IsInherited -or
            $rule.AccessControlType -ne [Security.AccessControl.AccessControlType]::Allow) {
            throw "The administrator-owned bootstrap DACL is not exact."
        }
        if ($rule.IdentityReference.Value -eq $windowsIdentity.User.Value) {
            $forbidden = [Security.AccessControl.FileSystemRights]::Write -bor `
                [Security.AccessControl.FileSystemRights]::Delete -bor `
                [Security.AccessControl.FileSystemRights]::ChangePermissions -bor `
                [Security.AccessControl.FileSystemRights]::TakeOwnership
            if (($rule.FileSystemRights -band $forbidden) -ne 0 -or
                ($rule.FileSystemRights -band [Security.AccessControl.FileSystemRights]::ReadAndExecute) -ne
                    [Security.AccessControl.FileSystemRights]::ReadAndExecute) {
                throw "The scheduled principal can mutate the bootstrap trust root."
            }
        } elseif (($rule.FileSystemRights -band [Security.AccessControl.FileSystemRights]::FullControl) -ne
            [Security.AccessControl.FileSystemRights]::FullControl) {
            throw "A bootstrap administrator lacks exact full control."
        }
    }
}

function Get-RelativeChildPath {
    param(
        [Parameter(Mandatory = $true)][string]$Root,
        [Parameter(Mandatory = $true)][string]$Path
    )
    $rootPath = [IO.Path]::GetFullPath($Root).TrimEnd(
        [IO.Path]::DirectorySeparatorChar,
        [IO.Path]::AltDirectorySeparatorChar
    ) + [IO.Path]::DirectorySeparatorChar
    $childPath = [IO.Path]::GetFullPath($Path)
    if (-not $childPath.StartsWith($rootPath, [StringComparison]::OrdinalIgnoreCase)) {
        throw "A trusted-image source escaped its fixed root."
    }
    return $childPath.Substring($rootPath.Length)
}

function Get-NormalizedDistributionName {
    param([Parameter(Mandatory = $true)][string]$Name)
    return [regex]::Replace($Name.ToLowerInvariant(), "[-_.]+", "-")
}

Add-Type -TypeDefinition @'
using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Win32.SafeHandles;

public sealed class TrustedOfflineArtifactLease : IDisposable
{
    private const uint FileReadData = 0x0001;
    private const uint FileReadAttributes = 0x0080;
    private const uint ReadControl = 0x00020000;
    private const uint FileFlagBackupSemantics = 0x02000000;
    private const uint FileFlagOpenReparsePoint = 0x00200000;
    private const uint OpenExisting = 3;
    private const uint FileAttributeReparsePoint = 0x00000400;
    private const uint FileShareRead = 0x00000001;

    [StructLayout(LayoutKind.Sequential)]
    private struct ByHandleFileInformation
    {
        public uint FileAttributes;
        public System.Runtime.InteropServices.ComTypes.FILETIME CreationTime;
        public System.Runtime.InteropServices.ComTypes.FILETIME LastAccessTime;
        public System.Runtime.InteropServices.ComTypes.FILETIME LastWriteTime;
        public uint VolumeSerialNumber;
        public uint FileSizeHigh;
        public uint FileSizeLow;
        public uint NumberOfLinks;
        public uint FileIndexHigh;
        public uint FileIndexLow;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafeFileHandle CreateFile(
        string path, uint access, uint share, IntPtr security, uint creation,
        uint flags, IntPtr template);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetFileInformationByHandle(
        SafeFileHandle handle, out ByHandleFileInformation information);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern uint GetFinalPathNameByHandle(
        SafeFileHandle handle, StringBuilder path, uint length, uint flags);

    private readonly SafeFileHandle handle;

    private TrustedOfflineArtifactLease(SafeFileHandle value) { handle = value; }

    private static string Canonical(string value)
    {
        string path = value;
        if (path.StartsWith(@"\\?\UNC\", StringComparison.OrdinalIgnoreCase))
            path = @"\\" + path.Substring(8);
        else if (path.StartsWith(@"\\?\", StringComparison.OrdinalIgnoreCase))
            path = path.Substring(4);
        return Path.GetFullPath(path).TrimEnd(Path.DirectorySeparatorChar);
    }

    private static ByHandleFileInformation Information(SafeFileHandle value)
    {
        ByHandleFileInformation information;
        if (!GetFileInformationByHandle(value, out information))
            throw new IOException("The offline image identity could not be queried.");
        return information;
    }

    private static string FinalPath(SafeFileHandle value)
    {
        StringBuilder path = new StringBuilder(32768);
        uint length = GetFinalPathNameByHandle(value, path, (uint)path.Capacity, 0);
        if (length == 0 || length >= path.Capacity)
            throw new IOException("The offline image final path could not be resolved.");
        return Canonical(path.ToString());
    }

    private static string Hash(SafeFileHandle value)
    {
        using (SafeFileHandle borrowed = new SafeFileHandle(value.DangerousGetHandle(), false))
        using (FileStream stream = new FileStream(borrowed, FileAccess.Read, 65536, false))
        using (SHA256 provider = SHA256.Create())
        {
            stream.Position = 0;
            byte[] digest = provider.ComputeHash(stream);
            return BitConverter.ToString(digest).Replace("-", "").ToLowerInvariant();
        }
    }

    public static TrustedOfflineArtifactLease Open(
        string path, bool directory, long expectedSize, string expectedSha256)
    {
        string expected = Canonical(path);
        uint access = FileReadAttributes | ReadControl | (directory ? 0u : FileReadData);
        uint flags = FileFlagOpenReparsePoint | (directory ? FileFlagBackupSemantics : 0u);
        SafeFileHandle value = CreateFile(
            expected, access, FileShareRead, IntPtr.Zero, OpenExisting, flags, IntPtr.Zero);
        if (value.IsInvalid) throw new IOException("An offline image path could not be locked.");
        try
        {
            ByHandleFileInformation information = Information(value);
            bool observedDirectory = (information.FileAttributes & 0x10u) != 0;
            ulong size = ((ulong)information.FileSizeHigh << 32) | information.FileSizeLow;
            if ((information.FileAttributes & FileAttributeReparsePoint) != 0 ||
                observedDirectory != directory ||
                !FinalPath(value).Equals(expected, StringComparison.OrdinalIgnoreCase) ||
                (!directory && information.NumberOfLinks != 1) ||
                (!directory && expectedSize >= 0 && size != (ulong)expectedSize))
                throw new IOException("An offline image identity contract failed.");
            if (!directory && !String.IsNullOrEmpty(expectedSha256) &&
                !Hash(value).Equals(expectedSha256, StringComparison.Ordinal))
                throw new IOException("An offline image content hash changed.");
            return new TrustedOfflineArtifactLease(value);
        }
        catch { value.Dispose(); throw; }
    }

    public byte[] ReadAllBytes(int maximumBytes)
    {
        using (SafeFileHandle borrowed = new SafeFileHandle(handle.DangerousGetHandle(), false))
        using (FileStream stream = new FileStream(borrowed, FileAccess.Read, 65536, false))
        using (MemoryStream output = new MemoryStream())
        {
            if (stream.Length < 0 || stream.Length > maximumBytes)
                throw new IOException("An offline document exceeded its fixed byte bound.");
            stream.Position = 0;
            stream.CopyTo(output);
            return output.ToArray();
        }
    }

    public void Dispose() { handle.Dispose(); }
}
'@ -Language CSharp

function Get-TrustedManifestRelativePath {
    param([Parameter(Mandatory = $true)][object]$Value)
    $relative = [string]$Value
    if (-not $relative -or $relative.Contains("\") -or
        $relative.Normalize([Text.NormalizationForm]::FormC) -cne $relative -or
        $relative.StartsWith("/") -or $relative.Contains("//") -or
        $relative -match '(^|/)\.\.(/|$)' -or
        $relative -match '(^|/)\.(/|$)' -or
        $relative -match '[:<>"|?*\x00-\x1f]' -or
        [IO.Path]::IsPathRooted($relative)) {
        throw "An offline manifest path is not an exact relative identity."
    }
    foreach ($segment in $relative.Split("/")) {
        $stem = $segment.Split(".")[0]
        if (-not $segment -or $segment.EndsWith(".") -or
            $segment.EndsWith(" ") -or
            $stem -match '^(?i:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])$') {
            throw "An offline manifest path has a non-canonical Windows segment."
        }
    }
    return $relative
}

function Get-ManifestInventoryDigest {
    param(
        [Parameter(Mandatory = $true)][object[]]$Entries,
        [switch]$IncludeWheel
    )
    $lines = [string[]]@($Entries | ForEach-Object {
        $relative = Get-TrustedManifestRelativePath -Value $_.relative_path
        $line = "$relative`0$([int64]$_.size)`0$([string]$_.sha256)"
        if ($IncludeWheel) {
            $line += "`0$([string]$_.wheel_filename)`0$([string]$_.archive_path)" +
                "`0$([string]$_.install_scheme)"
        }
        $line
    })
    [Array]::Sort($lines, [StringComparer]::Ordinal)
    return Get-Sha256Text -Text ($lines -join "`n")
}

function Get-ManifestWheelDigest {
    param([Parameter(Mandatory = $true)][object[]]$Entries)
    $lines = [string[]]@($Entries | ForEach-Object {
        "$([string]$_.distribution)`0$([string]$_.version)`0" +
            "$([string]$_.filename)`0$([int64]$_.size)`0$([string]$_.sha256)"
    })
    [Array]::Sort($lines, [StringComparer]::Ordinal)
    return Get-Sha256Text -Text ($lines -join "`n")
}

function Open-TrustedOfflineImage {
    param(
        [Parameter(Mandatory = $true)][string]$ManifestPath,
        [Parameter(Mandatory = $true)][string]$CommittedManifestPath,
        [Parameter(Mandatory = $true)][string]$ImageRoot,
        [Parameter(Mandatory = $true)][string]$ExpectedManifestSha256,
        [Parameter(Mandatory = $true)][string]$RequirementsLock
    )
    if ($ExpectedManifestSha256 -cnotmatch '^[0-9a-f]{64}$') {
        throw "The independently supplied offline manifest digest is invalid."
    }
    $leases = [Collections.Generic.List[IDisposable]]::new()
    try {
        Assert-ExactBootstrapAcl -Path $ImageRoot -IsContainer $true
        $rootLease = [TrustedOfflineArtifactLease]::Open($ImageRoot, $true, 0, "")
        $leases.Add($rootLease)
        Assert-ExactBootstrapAcl -Path $ManifestPath -IsContainer $false
        $manifestLease = [TrustedOfflineArtifactLease]::Open(
            $ManifestPath, $false, -1, $ExpectedManifestSha256
        )
        $leases.Add($manifestLease)
        $committedManifestLease = [TrustedOfflineArtifactLease]::Open(
            $CommittedManifestPath, $false, -1, $ExpectedManifestSha256
        )
        $leases.Add($committedManifestLease)
    } catch {
        foreach ($lease in $leases) { $lease.Dispose() }
        throw "PREPARATION_REQUIRED: the sealed offline CPython image is absent or invalid. $($_.Exception.Message)"
    }
    $manifestBytes = $manifestLease.ReadAllBytes(32MB)
    if ($manifestBytes.Length -lt 1 -or $manifestBytes.Length -gt 32MB) {
        throw "The committed offline manifest byte count is invalid."
    }
    $document = [Text.Encoding]::UTF8.GetString($manifestBytes) | ConvertFrom-Json
    if ([int]$document.schema_version -ne 1 -or
        [string]$document.manifest_type -cne "AAB4_WINDOWS_CP312_OFFLINE_IMAGE_V1" -or
        [string]$document.python_version -cne "3.12.10" -or
        [string]$document.python_tag -cne "cp312" -or
        [string]$document.abi_tag -cne "cp312" -or
        [string]$document.platform_tag -cne "win_amd64") {
        throw "The committed offline manifest header is invalid."
    }
    $requirementsLease = [TrustedOfflineArtifactLease]::Open(
        $RequirementsLock, $false, -1,
        "131a763b9dfb50e511d7ac5bc682f8d15bcf2eb93dab4a9993fe00228a023e73"
    )
    $leases.Add($requirementsLease)
    $requirementsBytes = $requirementsLease.ReadAllBytes(1MB)
    if ([string]$document.requirements_lock_sha256 -cne
        "131a763b9dfb50e511d7ac5bc682f8d15bcf2eb93dab4a9993fe00228a023e73") {
        throw "The offline manifest is not rooted in the exact runtime dependency lock."
    }
    $archive = $document.python_archive
    if ([string]$archive.filename -cne "python-3.12.10-embed-amd64.zip" -or
        [int64]$archive.size -ne 11133606 -or
        [string]$archive.sha256 -cne
            "4acbed6dd1c744b0376e3b1cf57ce906f9dc9e95e68824584c8099a63025a3c3") {
        throw "The offline manifest lost the official CPython archive anchor."
    }
    if ([string]$document.python_sigstore_filename -cne
            "python-3.12.10-embed-amd64.zip.sigstore" -or
        [int64]$document.python_sigstore_size -ne 4915 -or
        [string]$document.python_sigstore_sha256 -cne
            "8aa5b4e555fd8b73b3dfef2f04328739f52d30706655930dcdf6111603d015be" -or
        [string]$document.python_sigstore_identity -cne "thomas@python.org" -or
        [string]$document.python_sigstore_issuer -cne
            "https://accounts.google.com" -or
        [string]$document.python_sigstore_verification -cne
            "NOT_PERFORMED_PINNED_BUNDLE_ONLY") {
        throw "The offline manifest lost the official CPython Sigstore identity anchor."
    }
    $wheels = @($document.wheels)
    $runtimeFiles = @($document.runtime_files)
    $dependencyFiles = @($document.dependency_files)
    if ($wheels.Count -ne 31 -or [int]$document.wheel_count -ne 31 -or
        $runtimeFiles.Count -ne 35 -or
        [int]$document.runtime_file_count -ne $runtimeFiles.Count -or
        $dependencyFiles.Count -ne 5925 -or
        [int]$document.dependency_file_count -ne $dependencyFiles.Count) {
        throw "An offline manifest inventory count is invalid."
    }
    if ((Get-ManifestInventoryDigest -Entries $runtimeFiles) -cne
            [string]$document.runtime_inventory_sha256 -or
        (Get-ManifestInventoryDigest -Entries $dependencyFiles -IncludeWheel) -cne
            [string]$document.dependency_inventory_sha256) {
        throw "An offline manifest inventory digest is invalid."
    }
    if ([string]$document.runtime_inventory_sha256 -cne
        "33fde7ec850b34f9981a1f929ec4ed589162df5b2881e7243629ecc32331b932") {
        throw "The exact CPython embeddable member aggregate is invalid."
    }
    if ([string]$document.wheel_inventory_sha256 -cne
            "86e9ca8b330d504ccded5b58bf270756a450eb89dc1f81766d6400eac2a3795c" -or
        (Get-ManifestWheelDigest -Entries $wheels) -cne
            [string]$document.wheel_inventory_sha256) {
        throw "The exact 31-wheel manifest aggregate is invalid."
    }

    $locked = @{}
    $requirementsText = [Text.Encoding]::UTF8.GetString($requirementsBytes)
    foreach ($line in ($requirementsText -split "`r?`n")) {
        if ($line -match '^\s*([A-Za-z0-9_.-]+)==([^\s#]+)\s*$') {
            $locked[(Get-NormalizedDistributionName -Name $Matches[1])] = $Matches[2]
        }
    }
    if ($locked.Count -ne 31 -or -not $locked.ContainsKey("tzdata")) {
        throw "The exact 31-package runtime dependency closure is unavailable."
    }
    $wheelNames = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
    $wheelDistributions = @{}
    foreach ($wheel in $wheels) {
        $distribution = Get-NormalizedDistributionName -Name ([string]$wheel.distribution)
        $filename = Get-TrustedManifestRelativePath -Value $wheel.filename
        if ($filename.Contains("/") -or -not $filename.EndsWith(".whl") -or
            [string]$wheel.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            [int64]$wheel.size -lt 1 -or -not $wheelNames.Add($filename) -or
            $wheelDistributions.ContainsKey($distribution) -or
            -not $locked.ContainsKey($distribution) -or
            [string]$locked[$distribution] -cne [string]$wheel.version) {
            throw "An exact offline wheel identity is invalid."
        }
        $wheelDistributions[$distribution] = $filename
    }
    if ($wheelDistributions.Count -ne $locked.Count) {
        throw "The offline wheel set is not the exact runtime dependency closure."
    }

    $expectedFiles = [Collections.Generic.Dictionary[string, object]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    function Add-ExpectedOfflineFile {
        param([string]$Relative, [object]$Record)
        if ($expectedFiles.ContainsKey($Relative)) {
            throw "The offline manifest contains a duplicate file identity."
        }
        $expectedFiles.Add($Relative, $Record)
    }
    Add-ExpectedOfflineFile -Relative "trusted-manifest.json" -Record ([pscustomobject]@{
        size = [int64]$manifestBytes.Length
        sha256 = $ExpectedManifestSha256
    })
    Add-ExpectedOfflineFile -Relative ("artifacts/" + [string]$archive.filename) `
        -Record $archive
    Add-ExpectedOfflineFile -Relative (
        "artifacts/" + [string]$document.python_sigstore_filename
    ) -Record ([pscustomobject]@{
        size = [int64]$document.python_sigstore_size
        sha256 = [string]$document.python_sigstore_sha256
    })
    foreach ($wheel in $wheels) {
        Add-ExpectedOfflineFile -Relative ("artifacts/wheels/" + [string]$wheel.filename) `
            -Record $wheel
    }
    $runtimeNames = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
    foreach ($record in $runtimeFiles) {
        $relative = Get-TrustedManifestRelativePath -Value $record.relative_path
        if ([string]$record.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            [int64]$record.size -lt 0 -or -not $runtimeNames.Add($relative)) {
            throw "An offline CPython runtime file identity is invalid."
        }
        Add-ExpectedOfflineFile -Relative "runtime/$relative" -Record $record
    }
    if (-not $runtimeNames.Contains("python.exe") -or
        -not $runtimeNames.Contains("python312.dll") -or
        -not $runtimeNames.Contains("python312.zip") -or
        -not $runtimeNames.Contains("python312._pth")) {
        throw "The exact embeddable CPython runtime layout is incomplete."
    }
    $dependencyNames = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
    foreach ($record in $dependencyFiles) {
        $relative = Get-TrustedManifestRelativePath -Value $record.relative_path
        $archiveRelative = Get-TrustedManifestRelativePath -Value $record.archive_path
        $installScheme = [string]$record.install_scheme
        $lowerName = [IO.Path]::GetFileName($relative).ToLowerInvariant()
        if ([string]$record.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            [int64]$record.size -lt 0 -or
            -not $wheelNames.Contains([string]$record.wheel_filename) -or
            $installScheme -notin @("root", "purelib", "platlib") -or
            ($installScheme -eq "root" -and $archiveRelative -cne $relative) -or
            ($installScheme -ne "root" -and
                $archiveRelative -cnotmatch '^[^/]+\.data/(?:purelib|platlib)/') -or
            -not $dependencyNames.Add($relative) -or
            $relative -imatch '(^|/)__pycache__(/|$)' -or
            $lowerName.EndsWith(".pyc") -or $lowerName.EndsWith(".pyo") -or
            $lowerName.EndsWith(".pth") -or $lowerName.EndsWith(".egg-link") -or
            $lowerName.StartsWith("__editable__") -or
            $lowerName -eq "sitecustomize.py" -or $lowerName -eq "usercustomize.py") {
            throw "An offline dependency file identity is invalid."
        }
        Add-ExpectedOfflineFile -Relative "dependencies/$relative" -Record $record
    }

    $observedFiles = [Collections.Generic.List[string]]::new()
    $pendingDirectories = [Collections.Generic.Stack[string]]::new()
    $pendingDirectories.Push([IO.Path]::GetFullPath($ImageRoot))
    $observedEntryCount = 0
    while ($pendingDirectories.Count -gt 0) {
        $currentDirectory = $pendingDirectories.Pop()
        foreach ($entry in [IO.Directory]::GetFileSystemEntries($currentDirectory)) {
            $observedEntryCount += 1
            if ($observedEntryCount -gt 100000) {
                throw "The administrator-owned offline tree exceeded its fixed bound."
            }
            $attributes = [IO.File]::GetAttributes($entry)
            if (($attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
                throw "A reparse point exists in the administrator-owned offline image."
            }
            if (($attributes -band [IO.FileAttributes]::Directory) -ne 0) {
                Assert-ExactBootstrapAcl -Path $entry -IsContainer $true
                $leases.Add([TrustedOfflineArtifactLease]::Open(
                    $entry, $true, 0, ""
                ))
                $pendingDirectories.Push($entry)
            } else {
                $observedFiles.Add($entry)
            }
        }
    }
    if ($observedFiles.Count -ne $expectedFiles.Count) {
        throw "The administrator-owned offline file inventory changed."
    }
    $heldFiles = @{}
    $heldFiles["trusted-manifest.json"] = $manifestLease
    foreach ($file in $observedFiles) {
        $relative = (Get-RelativeChildPath -Root $ImageRoot -Path $file).Replace("\", "/")
        if (-not $expectedFiles.ContainsKey($relative)) {
            throw "An unlisted file exists in the administrator-owned offline image."
        }
        $record = $expectedFiles[$relative]
        if ($relative -ceq "trusted-manifest.json") { continue }
        Assert-ExactBootstrapAcl -Path $file -IsContainer $false
        $fileLease = [TrustedOfflineArtifactLease]::Open(
            $file, $false, [int64]$record.size, [string]$record.sha256
        )
        $leases.Add($fileLease)
        $heldFiles[$relative] = $fileLease
    }
    $pthText = [Text.Encoding]::UTF8.GetString(
        $heldFiles["runtime/python312._pth"].ReadAllBytes(64KB)
    )
    if (@($pthText -split "`r?`n" | Where-Object {
        $_ -match '^\s*import\s+site\s*$'
    }).Count -ne 0) {
        throw "The exact embeddable CPython path contract enables site import."
    }
    return [pscustomobject]@{ Document = $document; Leases = $leases }
}

function Get-ReleaseInventoryDigest {
    param([Parameter(Mandatory = $true)][object[]]$Entries)
    $lines = [string[]]@($Entries | ForEach-Object {
        $relative = Get-TrustedManifestRelativePath -Value $_.relative_path
        "$relative`0$([string]$_.role)`0$([int64]$_.size)`0$([string]$_.sha256)"
    })
    [Array]::Sort($lines, [StringComparer]::Ordinal)
    return Get-Sha256Text -Text ($lines -join "`n")
}

function Open-TrustedReleaseSource {
    param(
        [Parameter(Mandatory = $true)][string]$ManifestPath,
        [Parameter(Mandatory = $true)][string]$ExpectedManifestSha256,
        [Parameter(Mandatory = $true)][string]$Root
    )
    $leases = [Collections.Generic.List[IDisposable]]::new()
    $manifestLease = [TrustedOfflineArtifactLease]::Open(
        $ManifestPath, $false, -1, $ExpectedManifestSha256
    )
    $leases.Add($manifestLease)
    $bytes = $manifestLease.ReadAllBytes(32MB)
    $document = [Text.Encoding]::UTF8.GetString($bytes) | ConvertFrom-Json
    $records = @($document.files)
    if ([int]$document.schema_version -ne 1 -or
        [string]$document.manifest_type -cne "AAB4_WINDOWS_RELEASE_SOURCE_V1" -or
        $records.Count -lt 10 -or $records.Count -gt 4096 -or
        [int]$document.file_count -ne $records.Count -or
        (Get-ReleaseInventoryDigest -Entries $records) -cne
            [string]$document.aggregate_sha256) {
        throw "PREPARATION_REQUIRED: the independently reviewed release manifest is invalid."
    }
    $requiredWrappers = @(
        "ops/autonomy/Invoke-AutonomyPhase.ps1",
        "ops/autonomy/run_premarket.ps1",
        "ops/autonomy/run_session.ps1",
        "ops/autonomy/run_session_end.ps1",
        "ops/autonomy/run_nightly_autonomy.ps1",
        "ops/autonomy/run_weekly_autonomy.ps1",
        "ops/autonomy/run_watchdog.ps1",
        "ops/autonomy/run_dynamic_cohort_capture.ps1"
    )
    $recordByRelative = [Collections.Generic.Dictionary[string, object]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    $observedWrappers = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::Ordinal
    )
    $r24BindingCount = 0
    $r50BindingCount = 0
    $r51BindingCount = 0
    $r52BindingCount = 0
    $r53BindingCount = 0
    $r54BindingCount = 0
    $r55BindingCount = 0
    $r56BindingCount = 0
    $r57BindingCount = 0
    $r61BindingCount = 0
    foreach ($record in $records) {
        $relative = Get-TrustedManifestRelativePath -Value $record.relative_path
        $role = [string]$record.role
        $validRolePath = switch ($role) {
            "bootstrap" {
                $relative -ceq "ops/autonomy/Invoke-TrustedAutonomyBootstrap.ps1"
            }
            "wrapper" {
                [void]$observedWrappers.Add($relative)
                $requiredWrappers -ccontains $relative
            }
            "application" {
                $relative -cmatch '^alpaca_bot/(?:[A-Za-z0-9_]+/)*[A-Za-z0-9_]+\.py$'
            }
            "research_binding" {
                $ordinaryResearchBinding = $relative -cmatch `
                    '^artifacts/research/[A-Za-z0-9_.-]+\.json$'
                $r24Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260824_r24.json'
                $r50Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r50.json'
                $r51Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r51.json'
                $r52Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json'
                $r53Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r53.json'
                $r54Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r54.json'
                $r55Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r55.json'
                $r56Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260909_r56.json'
                $r57Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260910_r57.json'
                $r61Binding = $relative -ceq `
                    'artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260914_r61.json'
                if ($r24Binding) { $r24BindingCount += 1 }
                if ($r50Binding) { $r50BindingCount += 1 }
                if ($r51Binding) { $r51BindingCount += 1 }
                if ($r52Binding) { $r52BindingCount += 1 }
                if ($r53Binding) { $r53BindingCount += 1 }
                if ($r54Binding) { $r54BindingCount += 1 }
                if ($r55Binding) { $r55BindingCount += 1 }
                if ($r56Binding) { $r56BindingCount += 1 }
                if ($r57Binding) { $r57BindingCount += 1 }
                if ($r61Binding) { $r61BindingCount += 1 }
                $ordinaryResearchBinding -or $r24Binding -or $r50Binding -or `
                    $r51Binding -or $r52Binding -or $r53Binding -or $r54Binding -or `
                    $r55Binding -or $r56Binding -or $r57Binding -or $r61Binding
            }
            default { $false }
        }
        if (-not $validRolePath -or [int64]$record.size -lt 0 -or
            [int64]$record.size -gt 64MB -or
            [string]$record.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            $recordByRelative.ContainsKey($relative)) {
            throw "The reviewed release manifest contains an invalid file identity."
        }
        $path = [IO.Path]::GetFullPath((Join-Path $Root $relative))
        if ((Get-RelativeChildPath -Root $Root -Path $path).Replace("\", "/") -cne
            $relative) {
            throw "A reviewed release path is not canonical."
        }
        $lease = [TrustedOfflineArtifactLease]::Open(
            $path, $false, [int64]$record.size, [string]$record.sha256
        )
        $leases.Add($lease)
        $recordByRelative.Add($relative, [pscustomobject]@{
            Record = $record
            Path = $path
            Lease = $lease
        })
    }
    if (-not $observedWrappers.SetEquals($requiredWrappers) -or
        @($records | Where-Object { [string]$_.role -ceq "bootstrap" }).Count -ne 1 -or
        @($records | Where-Object { [string]$_.role -ceq "application" }).Count -lt 1 -or
        @($records | Where-Object { [string]$_.role -ceq "research_binding" }).Count -lt 1 -or
        $r24BindingCount -ne 1 -or
        $r50BindingCount -ne 1 -or
        $r51BindingCount -ne 1 -or
        $r52BindingCount -ne 1 -or
        $r53BindingCount -ne 1 -or
        $r54BindingCount -ne 1 -or
        $r55BindingCount -ne 1 -or
        $r56BindingCount -ne 1 -or
        $r57BindingCount -ne 1 -or
        $r61BindingCount -ne 1) {
        throw "The reviewed release manifest is not the complete scheduled source set."
    }
    return [pscustomobject]@{
        Document = $document
        Records = $recordByRelative
        Leases = $leases
    }
}

function Copy-TrustedReleaseFile {
    param(
        [Parameter(Mandatory = $true)]$ReleaseSource,
        [Parameter(Mandatory = $true)][string]$RelativePath,
        [Parameter(Mandatory = $true)][string]$Destination
    )
    $item = $ReleaseSource.Records[$RelativePath]
    if ($null -eq $item) { throw "A required held release source is unavailable." }
    $bytes = $item.Lease.ReadAllBytes(64MB)
    if ($bytes.Length -ne [int64]$item.Record.size) {
        throw "A held release source changed size before copy."
    }
    [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($Destination)) |
        Out-Null
    [IO.File]::WriteAllBytes($Destination, $bytes)
}

function Copy-TrustedOfflineFiles {
    param(
        [Parameter(Mandatory = $true)][object[]]$Records,
        [Parameter(Mandatory = $true)][string]$SourceRoot,
        [Parameter(Mandatory = $true)][string]$DestinationRoot
    )
    foreach ($record in $Records) {
        $relative = Get-TrustedManifestRelativePath -Value $record.relative_path
        $source = Join-Path $SourceRoot $relative
        $destination = Join-Path $DestinationRoot $relative
        [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($destination)) |
            Out-Null
        [IO.File]::Copy($source, $destination, $true)
        if ((Get-FileHash -LiteralPath $destination -Algorithm SHA256).Hash.ToLowerInvariant() -cne
            [string]$record.sha256) {
            throw "A protected offline-image copy changed during staging."
        }
    }
}

function Set-ExactBootstrapTreeAcl {
    param([Parameter(Mandatory = $true)][string]$Root)
    $entries = @([IO.Directory]::GetFileSystemEntries($Root, "*", [IO.SearchOption]::AllDirectories))
    if ($entries.Count -gt 100000) {
        throw "The trusted image ACL inventory exceeded its fixed entry bound."
    }
    foreach ($entry in $entries) {
        $attributes = [IO.File]::GetAttributes($entry)
        if (($attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
            throw "A reparse point is forbidden in the trusted Python image."
        }
        Set-ExactBootstrapAcl -Path $entry -IsContainer (
            ($attributes -band [IO.FileAttributes]::Directory) -ne 0
        )
    }
    Set-ExactBootstrapAcl -Path $Root -IsContainer $true
}

function Remove-ExactBootstrapTree {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][string]$FixedRoot
    )
    $canonical = [IO.Path]::GetFullPath($Path)
    $fixed = [IO.Path]::GetFullPath($FixedRoot)
    $fixedPrefix = $fixed.TrimEnd("\") + "\"
    if ($canonical -ine $fixed -and -not $canonical.StartsWith(
        $fixedPrefix, [StringComparison]::OrdinalIgnoreCase
    )) {
        throw "A bootstrap rebuild target escaped its exact fixed root."
    }
    $attributes = [IO.File]::GetAttributes($canonical)
    if (($attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0 -or
        ($attributes -band [IO.FileAttributes]::Directory) -eq 0) {
        throw "A bootstrap rebuild target is not a plain directory."
    }
    foreach ($entry in [IO.Directory]::GetFileSystemEntries($canonical)) {
        $entryPath = [IO.Path]::GetFullPath($entry)
        if (-not $entryPath.StartsWith(
            $fixedPrefix, [StringComparison]::OrdinalIgnoreCase
        )) {
            throw "A bootstrap rebuild member escaped its exact fixed root."
        }
        $entryAttributes = [IO.File]::GetAttributes($entryPath)
        if (($entryAttributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
            throw "A reparse point is forbidden during the bootstrap rebuild."
        }
        if (($entryAttributes -band [IO.FileAttributes]::Directory) -ne 0) {
            Remove-ExactBootstrapTree -Path $entryPath -FixedRoot $fixed
        } else {
            [IO.File]::Delete($entryPath)
        }
    }
    [IO.Directory]::Delete($canonical, $false)
}

function Assert-ExactBootstrapRootInventory {
    param(
        [Parameter(Mandatory = $true)][string]$Root,
        [Parameter(Mandatory = $true)][object[]]$ExpectedEntries,
        [Parameter(Mandatory = $true)][string]$ExpectedSha256
    )
    $expected = [Collections.Generic.Dictionary[string, string]]::new(
        [StringComparer]::Ordinal
    )
    $expectedLines = [Collections.Generic.List[string]]::new()
    foreach ($record in $ExpectedEntries) {
        $name = [string]$record.name
        $kind = [string]$record.kind
        if ($name -cnotmatch '^[A-Za-z0-9_.-]+$' -or
            $kind -notin @("DIRECTORY", "IMMUTABLE_FILE") -or
            $expected.ContainsKey($name)) {
            throw "The bootstrap root allowlist is invalid."
        }
        $expected.Add($name, $kind)
        $expectedLines.Add("$kind`0$name")
    }
    $expectedLineArray = [string[]]$expectedLines
    [Array]::Sort($expectedLineArray, [StringComparer]::Ordinal)
    if ((Get-Sha256Text -Text ($expectedLineArray -join "`n")) -cne
        $ExpectedSha256) {
        throw "The bootstrap root allowlist digest is invalid."
    }
    $observed = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    foreach ($entry in [IO.Directory]::GetFileSystemEntries($Root)) {
        $name = [IO.Path]::GetFileName($entry)
        $attributes = [IO.File]::GetAttributes($entry)
        $kind = if (($attributes -band [IO.FileAttributes]::Directory) -ne 0) {
            "DIRECTORY"
        } else {
            "IMMUTABLE_FILE"
        }
        if (($attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0 -or
            -not $observed.Add($name) -or -not $expected.ContainsKey($name) -or
            $expected[$name] -cne $kind) {
            throw "The bootstrap root contains an unexpected or aliased entry."
        }
    }
    if ($observed.Count -ne $expected.Count) {
        throw "The bootstrap root entry set is incomplete."
    }
}

function Get-Sha256Text {
    param([Parameter(Mandatory = $true)][string]$Text)
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [Text.Encoding]::UTF8.GetBytes($Text)
        return ([BitConverter]::ToString($provider.ComputeHash($bytes))).Replace(
            "-", ""
        ).ToLowerInvariant()
    } finally {
        $provider.Dispose()
    }
}

# This is the last read-only preflight and occurs before any runtime,
# ProgramData bootstrap, task, or receipt mutation.  The expected manifest
# digest is supplied out-of-band from the reviewed committed source binding.
$requirementsLock = Join-Path $RepositoryRoot "requirements.lock"
$offlineImage = Open-TrustedOfflineImage -ManifestPath $trustedOfflineManifest `
    -CommittedManifestPath $committedOfflineManifest `
    -ImageRoot $trustedOfflineImageRoot `
    -ExpectedManifestSha256 $OfflineManifestSha256 `
    -RequirementsLock $requirementsLock
$offlineDocument = $offlineImage.Document
$offlineDependencyLeases = $offlineImage.Leases
$releaseSource = Open-TrustedReleaseSource -ManifestPath $ReleaseManifestPath `
    -ExpectedManifestSha256 $ReleaseManifestSha256 -Root $RepositoryRoot
$releaseSourceLeases = $releaseSource.Leases
$bootstrapApplicationRoot = [IO.Path]::GetDirectoryName($bootstrapRoot)
$bootstrapApplicationRootLease = [TrustedOfflineArtifactLease]::Open(
    $bootstrapApplicationRoot, $true, 0, ""
)
Assert-ExactBootstrapAcl -Path $bootstrapApplicationRoot -IsContainer $true
$pythonSourcePaths = @(@($releaseSource.Document.files) | Where-Object {
    [string]$_.role -ceq "application"
} | ForEach-Object {
    $releaseSource.Records[[string]$_.relative_path].Path
})
$sourceBindingPaths = @(@($releaseSource.Document.files) | Where-Object {
    [string]$_.role -ceq "research_binding"
} | ForEach-Object {
    $releaseSource.Records[[string]$_.relative_path].Path
})

foreach ($directory in @(
    $stateRoot,
    $privateRoot,
    (Join-Path $privateRoot "logs"),
    (Join-Path $stateRoot "session_market_data"),
    (Join-Path $stateRoot "session_market_data\buffers")
)) {
    if (-not (Test-Path -LiteralPath $directory -PathType Container)) {
        New-Item -ItemType Directory -Path $directory -Force | Out-Null
    }
}

# Create only empty broker-free database containers after offline trust proof.
$databasePaths = @(
    (Join-Path $stateRoot "scheduler.sqlite3"),
    (Join-Path $stateRoot "core.sqlite3"),
    (Join-Path $privateRoot "autonomy.sqlite3"),
    (Join-Path $privateRoot "phase_work.sqlite3"),
    (Join-Path $privateRoot "session_engine.sqlite3"),
    (Join-Path $privateRoot "adaptive_governance.sqlite3")
)
foreach ($databasePath in $databasePaths) {
    $database = [IO.File]::Open(
        $databasePath,
        [IO.FileMode]::OpenOrCreate,
        [IO.FileAccess]::ReadWrite,
        [IO.FileShare]::None
    )
    $database.Dispose()
}
if (-not (Test-Path -LiteralPath $manifestPath -PathType Leaf)) {
    [IO.File]::WriteAllText($manifestPath, "", [Text.UTF8Encoding]::new($false))
}

$isolatedEntrypointSource = @'
from __future__ import annotations

import sys


def _fail(message: str) -> "NoReturn":
    raise RuntimeError(message)


if len(sys.argv) < 9:
    _fail("The verified Python entry contract is incomplete.")
if not (
    sys.flags.isolated == 1
    and sys.flags.no_site == 1
    and bool(getattr(sys.flags, "safe_path", 0))
    and bool(sys.dont_write_bytecode)
    and "site" not in sys.modules
):
    _fail("The Python interpreter did not preserve the exact -I -S -B boundary.")

(
    stdlib_root,
    dll_root,
    site_packages,
    source_root,
    source_map_path,
    dependency_map_path,
    image_inventory_path,
    entry_id,
) = sys.argv[1:9]
entry_arguments = sys.argv[9:]
sys.path[:] = [stdlib_root, dll_root]

import hashlib
import importlib
import importlib.abc
import importlib.util
import json
import os
import stat
from pathlib import Path, PurePosixPath
from types import ModuleType
from typing import NoReturn


ALLOWED_ENTRIES = {
    "AUTONOMY_SERVICE": "alpaca_bot.autonomy_service",
    "DYNAMIC_COHORT_CAPTURE": "alpaca_bot.dynamic_cohort_capture",
    "LIVE_DASHBOARD": "alpaca_bot.live_dashboard",
}
if entry_id not in ALLOWED_ENTRIES:
    _fail("The requested verified Python entry is not allowlisted.")

site_root = Path(site_packages).resolve(strict=True)
dependency_document = json.loads(Path(dependency_map_path).read_text(encoding="utf-8"))
if (
    dependency_document.get("schema_version") != 2
    or dependency_document.get("map_type") != "AAB4_VERIFIED_DEPENDENCY_FILE_MAP_V2"
    or Path(str(dependency_document.get("dependency_root", ""))).resolve(strict=True)
    != site_root
):
    _fail("The protected dependency manifest header is invalid.")
image_document = json.loads(Path(image_inventory_path).read_text(encoding="utf-8"))
if (
    image_document.get("schema_version") != 2
    or image_document.get("inventory_type") != "AAB4_PROTECTED_PYTHON_IMAGE_V2"
    or Path(str(image_document.get("dependency_root", ""))).resolve(strict=True)
    != site_root
):
    _fail("The protected image inventory header is invalid.")
image_dependency_files = [
    {
        "relative_path": str(item.get("relative_path", "")),
        "size": item.get("size"),
        "sha256": str(item.get("sha256", "")),
    }
    for item in image_document.get("files", [])
    if item.get("scope") == "dependency"
]
if image_dependency_files != dependency_document.get("files"):
    _fail("The protected dependency manifests disagree.")
dependency_records: dict[str, dict[str, object]] = {}
dependency_casefold_names: set[str] = set()
dependency_lines: list[str] = []
expected_dependency_directories: set[str] = set()
for item in dependency_document.get("files", []):
    raw_relative = str(item.get("relative_path", ""))
    relative = PurePosixPath(raw_relative)
    relative_text = str(relative)
    size = item.get("size")
    digest = str(item.get("sha256", ""))
    if (
        relative.is_absolute()
        or "\\" in raw_relative
        or raw_relative != relative_text
        or not relative_text
        or relative_text in {".", ".."}
        or ".." in relative.parts
        or ":" in relative_text
        or not isinstance(size, int)
        or isinstance(size, bool)
        or size < 0
        or len(digest) != 64
        or any(character not in "0123456789abcdef" for character in digest)
        or relative_text.casefold() in dependency_casefold_names
    ):
        _fail("A protected dependency file identity is invalid.")
    dependency_records[relative_text] = item
    dependency_casefold_names.add(relative_text.casefold())
    dependency_lines.append(f"{relative_text}\0{size}\0{digest}")
    parent = relative.parent
    while str(parent) not in {"", "."}:
        expected_dependency_directories.add(str(parent))
        parent = parent.parent
if (
    len(dependency_records) != dependency_document.get("file_count")
    or hashlib.sha256("\n".join(sorted(dependency_lines)).encode("utf-8")).hexdigest()
    != dependency_document.get("aggregate_sha256")
):
    _fail("The protected dependency inventory digest is invalid.")

observed_dependency_files: set[str] = set()
observed_dependency_directories: set[str] = set()
for directory, directory_names, file_names in os.walk(site_root, followlinks=False):
    directory_path = Path(directory)
    for name in list(directory_names):
        item = directory_path / name
        metadata = item.stat(follow_symlinks=False)
        if (
            item.is_symlink()
            or item.is_junction()
            or bool(getattr(metadata, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)
            or site_root not in item.resolve(strict=True).parents
        ):
            _fail("A dependency-image link is forbidden.")
        observed_dependency_directories.add(item.relative_to(site_root).as_posix())
    for name in file_names:
        item = directory_path / name
        relative_text = item.relative_to(site_root).as_posix()
        lowered = name.lower()
        metadata = item.stat(follow_symlinks=False)
        if (
            item.is_symlink()
            or bool(getattr(metadata, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)
            or not stat.S_ISREG(metadata.st_mode)
            or metadata.st_nlink != 1
            or site_root not in item.resolve(strict=True).parents
            or lowered.endswith((".pth", ".egg-link", "._pth", ".pyc", ".pyo"))
            or lowered.startswith("__editable__")
            or lowered in {"sitecustomize.py", "usercustomize.py"}
        ):
            _fail("A forbidden dependency-image file or link exists.")
        record = dependency_records.get(relative_text)
        if record is None:
            _fail("An unlisted dependency file exists.")
        content = item.read_bytes()
        if len(content) != record["size"] or hashlib.sha256(content).hexdigest() != record["sha256"]:
            _fail("A protected dependency file changed.")
        observed_dependency_files.add(relative_text)
if (
    observed_dependency_files != set(dependency_records)
    or observed_dependency_directories != expected_dependency_directories
):
    _fail("The protected dependency file inventory changed.")
sys.path.append(str(site_root))

source_document = json.loads(Path(source_map_path).read_text(encoding="utf-8"))
if (
    source_document.get("schema_version") != 1
    or source_document.get("map_type") != "AAB4_VERIFIED_PYTHON_SOURCE_MAP_V1"
):
    _fail("The protected source-map header is invalid.")
logical_root = Path(str(source_document["logical_repository_root"])).resolve(strict=True)
mirror_root = Path(source_root).resolve(strict=True)
records = {str(item["module"]): item for item in source_document["modules"]}
expected_sources = {str(PurePosixPath(str(item["relative_path"]))) for item in records.values()}
observed_sources = {
    path.relative_to(mirror_root).as_posix()
    for path in mirror_root.rglob("*.py")
    if path.is_file() and not path.is_symlink()
}
if observed_sources != expected_sources:
    _fail("The protected application source inventory changed.")


class _VerifiedApplicationLoader(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, fullname: str, path: object = None, target: object = None):
        if fullname != "alpaca_bot" and not fullname.startswith("alpaca_bot."):
            return None
        record = records.get(fullname)
        if record is None:
            raise ModuleNotFoundError("An unlisted application module was rejected.", name=fullname)
        spec = importlib.util.spec_from_loader(
            fullname,
            self,
            origin=str(logical_root / PurePosixPath(str(record["relative_path"]))),
            is_package=bool(record["is_package"]),
        )
        if spec is None:
            _fail("A verified application module spec could not be created.")
        if bool(record["is_package"]):
            package_directory = mirror_root / PurePosixPath(str(record["relative_path"])).parent
            spec.submodule_search_locations = [str(package_directory)]
        return spec

    def create_module(self, spec):
        return None

    def exec_module(self, module: ModuleType) -> None:
        record = records[module.__name__]
        relative = PurePosixPath(str(record["relative_path"]))
        if relative.is_absolute() or ".." in relative.parts or relative.suffix != ".py":
            _fail("A verified source-map path is invalid.")
        mirror_path = (mirror_root / relative).resolve(strict=True)
        if mirror_root not in mirror_path.parents:
            _fail("A verified source-map path escaped its mirror.")
        source_bytes = mirror_path.read_bytes()
        if hashlib.sha256(source_bytes).hexdigest() != str(record["sha256"]):
            _fail("A verified application source hash changed.")
        logical_path = logical_root / relative
        module.__file__ = str(logical_path)
        code = compile(source_bytes, str(logical_path), "exec", dont_inherit=True, optimize=0)
        exec(code, module.__dict__)


sys.meta_path.insert(0, _VerifiedApplicationLoader())
entry_module = importlib.import_module(ALLOWED_ENTRIES[entry_id])
main = getattr(entry_module, "main", None)
if not callable(main):
    _fail("The verified Python entry has no callable main.")
sys.argv[:] = [ALLOWED_ENTRIES[entry_id], *entry_arguments]
raise SystemExit(main())
'@

$fixedBoundaryPaths = @(
    $stateRoot,
    $privateRoot,
    (Join-Path $privateRoot "logs"),
    (Join-Path $stateRoot "scheduler.sqlite3"),
    (Join-Path $stateRoot "core.sqlite3"),
    (Join-Path $privateRoot "autonomy.sqlite3"),
    (Join-Path $privateRoot "phase_work.sqlite3"),
    (Join-Path $privateRoot "session_engine.sqlite3"),
    (Join-Path $privateRoot "adaptive_governance.sqlite3"),
    (Join-Path $privateRoot "session_evidence"),
    (Join-Path $privateRoot "session_evidence\nightly_inbox"),
    (Join-Path $stateRoot "session_market_data"),
    (Join-Path $stateRoot "session_market_data\buffers"),
    (Join-Path $stateRoot "session_market_data\latest_health.json"),
    (Join-Path $stateRoot "production_risk"),
    (Join-Path $stateRoot "production_risk\governance"),
    (Join-Path $stateRoot "production_risk\governance\head.json"),
    (Join-Path $stateRoot "production_risk\startup_anchors"),
    (Join-Path $stateRoot "production_risk\startup_anchors\by_session"),
    (Join-Path $stateRoot "evolution\governance")
)
$databasePaths = @(
    (Join-Path $stateRoot "scheduler.sqlite3"),
    (Join-Path $stateRoot "core.sqlite3"),
    (Join-Path $privateRoot "autonomy.sqlite3"),
    (Join-Path $privateRoot "phase_work.sqlite3"),
    (Join-Path $privateRoot "session_engine.sqlite3"),
    (Join-Path $privateRoot "adaptive_governance.sqlite3")
)
foreach ($databasePath in $databasePaths) {
    foreach ($suffix in @("-wal", "-shm", "-journal")) {
        $fixedBoundaryPaths += "$databasePath$suffix"
    }
}
$sourceRoot = Join-Path $RepositoryRoot "alpaca_bot"
$researchArtifactRoot = Join-Path $RepositoryRoot "artifacts\research"
if ($pythonSourcePaths.Count -lt 1 -or $pythonSourcePaths.Count -gt 512 -or
    $sourceBindingPaths.Count -lt 1 -or $sourceBindingPaths.Count -gt 256) {
    throw "The bounded immutable source inventory is unavailable or unexpectedly large."
}
$repositoryBoundaryPaths = @(
    $RepositoryRoot,
    $envPath,
    $requirementsLock,
    $committedOfflineManifest,
    $ReleaseManifestPath,
    (Join-Path $RepositoryRoot "ops"),
    $PSScriptRoot,
    $sourceRoot,
    (Join-Path $RepositoryRoot "artifacts"),
    $researchArtifactRoot,
    (Join-Path $PSScriptRoot "Invoke-AutonomyPhase.ps1"),
    (Join-Path $PSScriptRoot "run_premarket.ps1"),
    (Join-Path $PSScriptRoot "run_session.ps1"),
    (Join-Path $PSScriptRoot "run_session_end.ps1"),
    (Join-Path $PSScriptRoot "run_nightly_autonomy.ps1"),
    (Join-Path $PSScriptRoot "run_weekly_autonomy.ps1"),
    (Join-Path $PSScriptRoot "run_watchdog.ps1"),
    (Join-Path $RepositoryRoot "alpaca_bot\autonomy_service.py"),
    (Join-Path $RepositoryRoot "alpaca_bot\autonomy_runtime.py"),
    (Join-Path $RepositoryRoot "alpaca_bot\autonomous_session.py"),
    (Join-Path $RepositoryRoot "alpaca_bot\production_session_engine.py"),
    (Join-Path $PSScriptRoot "run_dynamic_cohort_capture.ps1"),
    (Join-Path $PSScriptRoot "prepare_windows_cp312_offline_image.ps1"),
    $pythonSourcePaths,
    $sourceBindingPaths
)
$requiredBoundaryPaths = @(
    $stateRoot,
    $privateRoot,
    (Join-Path $stateRoot "scheduler.sqlite3"),
    (Join-Path $stateRoot "core.sqlite3"),
    (Join-Path $privateRoot "autonomy.sqlite3"),
    (Join-Path $privateRoot "phase_work.sqlite3"),
    (Join-Path $privateRoot "session_engine.sqlite3"),
    (Join-Path $privateRoot "adaptive_governance.sqlite3"),
    $repositoryBoundaryPaths
)
foreach ($requiredBoundaryPath in $requiredBoundaryPaths) {
    if (-not (Test-Path -LiteralPath $requiredBoundaryPath)) {
        throw "A required fixed execution-boundary target is unavailable."
    }
}
$boundaryItems = @(
    @($fixedBoundaryPaths + $repositoryBoundaryPaths) |
        Select-Object -Unique |
        Where-Object { Test-Path -LiteralPath $_ } |
        ForEach-Object { Get-Item -LiteralPath $_ -Force }
)
foreach ($item in $boundaryItems) {
    if (($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "A reparse point is forbidden on the fixed execution boundary."
    }
    Set-ExactPrivateAcl -Path $item.FullName -IsContainer $item.PSIsContainer
}
foreach ($item in $boundaryItems) {
    Assert-ExactPrivateAcl -Path $item.FullName
}

if (-not (Test-Path -LiteralPath $bootstrapSource -PathType Leaf)) {
    throw "The reviewed trusted bootstrap source is unavailable."
}
if (Test-Path -LiteralPath $bootstrapRoot) {
    if (-not (Test-Path -LiteralPath $bootstrapRoot -PathType Container)) {
        throw "The exact bootstrap root has the wrong type."
    }
    $existingBootstrapRootLease = [TrustedOfflineArtifactLease]::Open(
        $bootstrapRoot, $true, 0, ""
    )
    try {
        Assert-ExactBootstrapAcl -Path $bootstrapRoot -IsContainer $true
    } finally {
        $existingBootstrapRootLease.Dispose()
    }
    Remove-ExactBootstrapTree -Path $bootstrapRoot -FixedRoot $bootstrapRoot
}
[IO.Directory]::CreateDirectory($bootstrapRoot) | Out-Null
Set-ExactBootstrapAcl -Path $bootstrapRoot -IsContainer $true

[IO.Directory]::CreateDirectory($trustedPythonRoot) | Out-Null
[IO.Directory]::CreateDirectory($trustedSitePackages) | Out-Null
Copy-TrustedOfflineFiles -Records @($offlineDocument.runtime_files) `
    -SourceRoot $trustedOfflineRuntimeRoot -DestinationRoot $trustedPythonRoot
Copy-TrustedOfflineFiles -Records @($offlineDocument.dependency_files) `
    -SourceRoot $trustedOfflineDependencyRoot -DestinationRoot $trustedSitePackages
if (-not (Test-Path -LiteralPath $trustedPython -PathType Leaf) -or
    -not (Test-Path -LiteralPath $trustedStdlib -PathType Leaf) -or
    -not (Test-Path -LiteralPath (Join-Path $trustedPythonRoot "python312._pth") -PathType Leaf)) {
    throw "The protected exact CPython embeddable image is incomplete."
}
if (-not (Test-Path -LiteralPath (Join-Path $trustedSitePackages "tzdata") -PathType Container)) {
    throw "The staged Python image lost its required tzdata dependency."
}

[IO.Directory]::CreateDirectory($trustedPackageRoot) | Out-Null
$sourceModules = @()
foreach ($sourcePath in $pythonSourcePaths) {
    $relative = Get-RelativeChildPath -Root $RepositoryRoot -Path $sourcePath
    $relativePosix = $relative.Replace("\", "/")
    $target = Join-Path $trustedSourceRoot $relative
    Copy-TrustedReleaseFile -ReleaseSource $releaseSource `
        -RelativePath $relativePosix -Destination $target
    $moduleRelative = $relativePosix.Substring("alpaca_bot/".Length)
    $isPackage = $moduleRelative.EndsWith("/__init__.py") -or $moduleRelative -eq "__init__.py"
    if ($isPackage) {
        $moduleSuffix = $moduleRelative.Substring(0, $moduleRelative.Length - "__init__.py".Length).TrimEnd("/")
    } else {
        $moduleSuffix = $moduleRelative.Substring(0, $moduleRelative.Length - 3)
    }
    $moduleName = "alpaca_bot"
    if ($moduleSuffix) { $moduleName += "." + $moduleSuffix.Replace("/", ".") }
    $sourceModules += [ordered]@{
        module = $moduleName
        relative_path = $relativePosix
        is_package = $isPackage
        size = [int64]([IO.FileInfo]::new($target).Length)
        sha256 = (Get-FileHash -LiteralPath $target -Algorithm SHA256).Hash.ToLowerInvariant()
    }
}
$sourceModules = @($sourceModules | Sort-Object -Property module)
if (@($sourceModules | Group-Object module | Where-Object Count -ne 1).Count -ne 0) {
    throw "The protected application source map contains a duplicate module."
}
$sourceMapDocument = [ordered]@{
    schema_version = 1
    map_type = "AAB4_VERIFIED_PYTHON_SOURCE_MAP_V1"
    logical_repository_root = [IO.Path]::GetFullPath($RepositoryRoot)
    mirror_root = [IO.Path]::GetFullPath($trustedSourceRoot)
    module_count = $sourceModules.Count
    modules = @($sourceModules)
}
[IO.File]::WriteAllText(
    $trustedSourceMap,
    ($sourceMapDocument | ConvertTo-Json -Depth 6 -Compress) + "`n",
    [Text.UTF8Encoding]::new($false)
)
[IO.File]::WriteAllText(
    $trustedEntrypoint,
    $isolatedEntrypointSource.Replace("`r`n", "`n") + "`n",
    [Text.UTF8Encoding]::new($false)
)

$runtimeInventoryEntries = @($offlineDocument.runtime_files | ForEach-Object {
    [ordered]@{
        relative_path = [string]$_.relative_path
        size = [int64]$_.size
        sha256 = [string]$_.sha256
    }
})
$dependencyEntries = @($offlineDocument.dependency_files | ForEach-Object {
    [ordered]@{
        relative_path = [string]$_.relative_path
        size = [int64]$_.size
        sha256 = [string]$_.sha256
    }
})
if ($runtimeInventoryEntries.Count -ne 35 -or
    $dependencyEntries.Count -ne 5925 -or
    (Get-ManifestInventoryDigest -Entries $runtimeInventoryEntries) -cne
        [string]$offlineDocument.runtime_inventory_sha256) {
    throw "The protected runtime or dependency content inventory is invalid."
}
$dependencyContentInventorySha256 = Get-ManifestInventoryDigest -Entries $dependencyEntries
$dependencyDocument = [ordered]@{
    schema_version = 2
    map_type = "AAB4_VERIFIED_DEPENDENCY_FILE_MAP_V2"
    dependency_root = [IO.Path]::GetFullPath($trustedSitePackages)
    file_count = $dependencyEntries.Count
    aggregate_sha256 = $dependencyContentInventorySha256
    files = @($dependencyEntries)
}
[IO.File]::WriteAllText(
    $trustedDependencyEntries,
    ($dependencyDocument | ConvertTo-Json -Depth 6 -Compress) + "`n",
    [Text.UTF8Encoding]::new($false)
)

$sourceInventoryEntries = @($sourceModules | ForEach-Object {
    [ordered]@{
        relative_path = [string]$_.relative_path
        size = [int64]$_.size
        sha256 = [string]$_.sha256
    }
})
$inventoryEntries = @(
    @($runtimeInventoryEntries | ForEach-Object {
        [ordered]@{
            scope = "runtime"
            relative_path = [string]$_.relative_path
            size = [int64]$_.size
            sha256 = [string]$_.sha256
        }
    }) +
    @($dependencyEntries | ForEach-Object {
        [ordered]@{
            scope = "dependency"
            relative_path = [string]$_.relative_path
            size = [int64]$_.size
            sha256 = [string]$_.sha256
        }
    }) +
    @($sourceInventoryEntries | ForEach-Object {
        [ordered]@{
            scope = "source"
            relative_path = [string]$_.relative_path
            size = [int64]$_.size
            sha256 = [string]$_.sha256
        }
    })
)
$inventoryByKey = [Collections.Generic.Dictionary[string, object]]::new(
    [StringComparer]::Ordinal
)
foreach ($inventoryEntry in $inventoryEntries) {
    $inventoryKey = "$($inventoryEntry.scope)`0$($inventoryEntry.relative_path)"
    if ($inventoryByKey.ContainsKey($inventoryKey)) {
        throw "The protected Python image inventory contains a duplicate identity."
    }
    $inventoryByKey.Add($inventoryKey, $inventoryEntry)
}
$inventoryKeys = [string[]]@($inventoryByKey.Keys)
[Array]::Sort($inventoryKeys, [StringComparer]::Ordinal)
$inventoryEntries = @($inventoryKeys | ForEach-Object { $inventoryByKey[$_] })
if ($inventoryEntries.Count -lt 1 -or $inventoryEntries.Count -gt 100000) {
    throw "The protected Python image inventory is outside its fixed bound."
}
$inventoryLines = @($inventoryEntries | ForEach-Object {
    "$($_.scope)`0$($_.relative_path)`0$([int64]$_.size)`0$($_.sha256)"
})
$inventoryDocument = [ordered]@{
    schema_version = 2
    inventory_type = "AAB4_PROTECTED_PYTHON_IMAGE_V2"
    runtime_root = [IO.Path]::GetFullPath($trustedPythonRoot)
    dependency_root = [IO.Path]::GetFullPath($trustedSitePackages)
    source_root = [IO.Path]::GetFullPath($trustedSourceRoot)
    runtime_file_count = $runtimeInventoryEntries.Count
    runtime_inventory_sha256 = [string]$offlineDocument.runtime_inventory_sha256
    dependency_file_count = $dependencyEntries.Count
    dependency_content_inventory_sha256 = $dependencyContentInventorySha256
    source_file_count = $sourceInventoryEntries.Count
    file_count = $inventoryEntries.Count
    aggregate_sha256 = Get-Sha256Text -Text ($inventoryLines -join "`n")
    files = @($inventoryEntries)
}
[IO.File]::WriteAllText(
    $trustedImageInventory,
    ($inventoryDocument | ConvertTo-Json -Depth 6 -Compress) + "`n",
    [Text.UTF8Encoding]::new($false)
)

Copy-TrustedReleaseFile -ReleaseSource $releaseSource `
    -RelativePath "ops/autonomy/Invoke-TrustedAutonomyBootstrap.ps1" `
    -Destination $bootstrapLauncher
$nativeLauncherSource = @"
@echo off
setlocal DisableDelayedExpansion
set "COR_ENABLE_PROFILING="
set "COR_PROFILER="
set "COR_PROFILER_PATH="
set "COR_PROFILER_PATH_32="
set "COR_PROFILER_PATH_64="
set "CORECLR_ENABLE_PROFILING="
set "CORECLR_PROFILER="
set "CORECLR_PROFILER_PATH="
set "CORECLR_PROFILER_PATH_32="
set "CORECLR_PROFILER_PATH_64="
set "DOTNET_STARTUP_HOOKS="
set "COMPLUS_EnableDiagnostics="
set "COMPLUS_ProfAPI_ProfilerCompatibilitySetting="
set "COMPLUS_OnlyUseLatestCLR="
set "PSModulePath="
set "PYTHONHOME="
set "PYTHONPATH="
set "PYTHONSTARTUP="
set "PYTHONINSPECT="
set "PYTHONUSERBASE="
set "PYTHONWARNINGS="
set "PYTHONBREAKPOINT="
set "PYTHONPROFILEIMPORTTIME="
"$systemPowerShell" -NoLogo -NoProfile -NonInteractive -ExecutionPolicy RemoteSigned -File "$bootstrapLauncher" -Task "%~1" -ContractSha256 "%~2" -PayloadSha256 "%~3"
exit /b %errorlevel%
"@
[IO.File]::WriteAllText(
    $nativeLauncher,
    $nativeLauncherSource.Replace("`r`n", "`n").Replace("`n", "`r`n"),
    [Text.Encoding]::ASCII
)

Set-ExactBootstrapTreeAcl -Root $trustedPythonRoot
Set-ExactBootstrapTreeAcl -Root $trustedSourceRoot
foreach ($bootstrapFile in @(
    $nativeLauncher,
    $trustedEntrypoint,
    $trustedSourceMap,
    $trustedDependencyEntries,
    $trustedImageInventory,
    $bootstrapLauncher
)) {
    Set-ExactBootstrapAcl -Path $bootstrapFile -IsContainer $false
    Assert-ExactBootstrapAcl -Path $bootstrapFile -IsContainer $false
}

$immutableContractPaths = @(
    $requirementsLock,
    $committedOfflineManifest,
    $ReleaseManifestPath,
    (Join-Path $PSScriptRoot "Invoke-AutonomyPhase.ps1"),
    (Join-Path $PSScriptRoot "run_premarket.ps1"),
    (Join-Path $PSScriptRoot "run_session.ps1"),
    (Join-Path $PSScriptRoot "run_session_end.ps1"),
    (Join-Path $PSScriptRoot "run_nightly_autonomy.ps1"),
    (Join-Path $PSScriptRoot "run_weekly_autonomy.ps1"),
    (Join-Path $PSScriptRoot "run_watchdog.ps1"),
    (Join-Path $PSScriptRoot "run_dynamic_cohort_capture.ps1"),
    $pythonSourcePaths,
    $sourceBindingPaths
) | Select-Object -Unique
$privateDirectoryContractPaths = @(
    $RepositoryRoot,
    (Join-Path $RepositoryRoot "ops"),
    $PSScriptRoot,
    $sourceRoot,
    (Join-Path $RepositoryRoot "artifacts"),
    $researchArtifactRoot,
    $stateRoot,
    $privateRoot,
    (Join-Path $privateRoot "logs"),
    (Join-Path $stateRoot "session_market_data"),
    (Join-Path $stateRoot "session_market_data\buffers")
) | Select-Object -Unique
$mutableContractPaths = @(
    $envPath,
    $manifestPath,
    (Join-Path $stateRoot "scheduler.sqlite3"),
    (Join-Path $stateRoot "core.sqlite3"),
    (Join-Path $privateRoot "autonomy.sqlite3"),
    (Join-Path $privateRoot "phase_work.sqlite3"),
    (Join-Path $privateRoot "session_engine.sqlite3"),
    (Join-Path $privateRoot "adaptive_governance.sqlite3")
) | Select-Object -Unique
$bootstrapDirectoryContractPaths = @(
    $trustedPythonRoot,
    $trustedDllRoot,
    $trustedSitePackages,
    $trustedSourceRoot,
    $trustedPackageRoot,
    $trustedOfflineImageRoot,
    $trustedOfflineRuntimeRoot,
    $trustedOfflineDependencyRoot
) | Select-Object -Unique
$bootstrapImmutableContractPaths = @(
    $nativeLauncher,
    $trustedPython,
    $trustedStdlib,
    $trustedEntrypoint,
    $trustedSourceMap,
    $trustedDependencyEntries,
    $trustedImageInventory,
    $trustedOfflineManifest
) | Select-Object -Unique
$osImmutableContractPaths = @($systemCmd, $systemPowerShell) | Select-Object -Unique
$bootstrapRootInventoryEntries = @(
    [ordered]@{ name = "Python312V1"; kind = "DIRECTORY" },
    [ordered]@{ name = "SourceV1"; kind = "DIRECTORY" },
    [ordered]@{ name = "VerifiedPythonEntrypoint.py"; kind = "IMMUTABLE_FILE" },
    [ordered]@{ name = "dependency-entries.json"; kind = "IMMUTABLE_FILE" },
    [ordered]@{ name = "Invoke-TrustedAutonomyBootstrap.ps1"; kind = "IMMUTABLE_FILE" },
    [ordered]@{ name = "Launch-TrustedAutonomy.cmd"; kind = "IMMUTABLE_FILE" },
    [ordered]@{ name = "python-image-inventory.json"; kind = "IMMUTABLE_FILE" },
    [ordered]@{ name = "runtime-contract.json"; kind = "IMMUTABLE_FILE" },
    [ordered]@{ name = "verified-source-map.json"; kind = "IMMUTABLE_FILE" }
)
$bootstrapRootInventoryLines = [string[]]@(
    $bootstrapRootInventoryEntries | ForEach-Object {
        "$($_.kind)`0$($_.name)"
    }
)
[Array]::Sort($bootstrapRootInventoryLines, [StringComparer]::Ordinal)
$bootstrapRootInventorySha256 = Get-Sha256Text -Text (
    $bootstrapRootInventoryLines -join "`n"
)

$contractTargets = [Collections.Generic.List[object]]::new()
foreach ($path in $privateDirectoryContractPaths) {
    if (-not (Test-Path -LiteralPath $path -PathType Container)) {
        throw "A required locked private directory is unavailable."
    }
    $contractTargets.Add([ordered]@{
        kind = "PRIVATE_DIRECTORY"
        path = [IO.Path]::GetFullPath($path)
        sha256 = $null
    })
}
foreach ($path in $mutableContractPaths) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        throw "A required locked mutable file is unavailable."
    }
    $contractTargets.Add([ordered]@{
        kind = "MUTABLE_FILE"
        path = [IO.Path]::GetFullPath($path)
        sha256 = $null
    })
}
foreach ($path in $immutableContractPaths) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        throw "A required immutable launch file is unavailable."
    }
    $contractTargets.Add([ordered]@{
        kind = "IMMUTABLE_FILE"
        path = [IO.Path]::GetFullPath($path)
        sha256 = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant()
    })
}
foreach ($path in $bootstrapDirectoryContractPaths) {
    if (-not (Test-Path -LiteralPath $path -PathType Container)) {
        throw "A protected Python image directory is unavailable."
    }
    $contractTargets.Add([ordered]@{
        kind = "BOOTSTRAP_DIRECTORY"
        path = [IO.Path]::GetFullPath($path)
        sha256 = $null
    })
}
foreach ($path in $bootstrapImmutableContractPaths) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        throw "A protected Python image file is unavailable."
    }
    $contractTargets.Add([ordered]@{
        kind = "BOOTSTRAP_IMMUTABLE_FILE"
        path = [IO.Path]::GetFullPath($path)
        sha256 = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant()
    })
}
foreach ($record in $dependencyEntries) {
    $relative = Get-TrustedManifestRelativePath -Value $record.relative_path
    $path = [IO.Path]::GetFullPath((Join-Path $trustedSitePackages $relative))
    if ((Get-RelativeChildPath -Root $trustedSitePackages -Path $path).Replace(
        "\", "/"
    ) -cne $relative -or
        -not (Test-Path -LiteralPath $path -PathType Leaf) -or
        [int64]$record.size -lt 0 -or
        [string]$record.sha256 -cnotmatch '^[0-9a-f]{64}$') {
        throw "A protected dependency contract target is invalid."
    }
    $contractTargets.Add([ordered]@{
        kind = "BOOTSTRAP_DEPENDENCY_FILE"
        relative_path = $relative
        path = $path
        size = [int64]$record.size
        sha256 = [string]$record.sha256
    })
}
foreach ($path in $osImmutableContractPaths) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        throw "An OS-owned immutable launch file is unavailable."
    }
    $contractTargets.Add([ordered]@{
        kind = "OS_IMMUTABLE_FILE"
        path = [IO.Path]::GetFullPath($path)
        sha256 = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant()
    })
}
if (@($contractTargets | Where-Object {
        [string]$_.kind -ceq "BOOTSTRAP_DEPENDENCY_FILE"
    }).Count -ne $dependencyEntries.Count -or
    $contractTargets.Count -gt 8192) {
    throw "The trusted autonomy contract exceeds its fixed target bound."
}
$contractDocument = [ordered]@{
    schema_version = 2
    contract_type = "AAB4_WINDOWS_PREPYTHON_CONTRACT_V2"
    repository_root = [IO.Path]::GetFullPath($RepositoryRoot)
    state_root = [IO.Path]::GetFullPath($stateRoot)
    bootstrap_root = $bootstrapRoot
    bootstrap_root_entry_count = $bootstrapRootInventoryEntries.Count
    bootstrap_root_inventory_sha256 = $bootstrapRootInventorySha256
    bootstrap_root_entries = @($bootstrapRootInventoryEntries)
    current_user_sid = $windowsIdentity.User.Value
    mutable_buffer_root = [IO.Path]::GetFullPath(
        (Join-Path $stateRoot "session_market_data\buffers")
    )
    trusted_python_path = [IO.Path]::GetFullPath($trustedPython)
    trusted_python_sha256 = (
        Get-FileHash -LiteralPath $trustedPython -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_entrypoint_path = [IO.Path]::GetFullPath($trustedEntrypoint)
    trusted_entrypoint_sha256 = (
        Get-FileHash -LiteralPath $trustedEntrypoint -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_stdlib_root = [IO.Path]::GetFullPath($trustedStdlib)
    trusted_dll_root = [IO.Path]::GetFullPath($trustedDllRoot)
    trusted_site_packages_root = [IO.Path]::GetFullPath($trustedSitePackages)
    trusted_source_root = [IO.Path]::GetFullPath($trustedSourceRoot)
    trusted_source_map_path = [IO.Path]::GetFullPath($trustedSourceMap)
    trusted_source_map_sha256 = (
        Get-FileHash -LiteralPath $trustedSourceMap -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_dependency_entries_path = [IO.Path]::GetFullPath($trustedDependencyEntries)
    trusted_dependency_entries_sha256 = (
        Get-FileHash -LiteralPath $trustedDependencyEntries -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_image_inventory_path = [IO.Path]::GetFullPath($trustedImageInventory)
    trusted_image_inventory_sha256 = (
        Get-FileHash -LiteralPath $trustedImageInventory -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_image_file_count = $inventoryEntries.Count
    trusted_image_inventory_aggregate_sha256 = [string]$inventoryDocument.aggregate_sha256
    trusted_runtime_root = [IO.Path]::GetFullPath($trustedPythonRoot)
    trusted_runtime_file_count = $runtimeInventoryEntries.Count
    trusted_runtime_inventory_sha256 = [string]$offlineDocument.runtime_inventory_sha256
    trusted_dependency_root = [IO.Path]::GetFullPath($trustedSitePackages)
    trusted_dependency_file_count = $dependencyEntries.Count
    trusted_dependency_content_inventory_sha256 = $dependencyContentInventorySha256
    trusted_offline_committed_manifest_path = [IO.Path]::GetFullPath($committedOfflineManifest)
    trusted_offline_committed_manifest_sha256 = $OfflineManifestSha256
    trusted_offline_sealed_manifest_path = [IO.Path]::GetFullPath($trustedOfflineManifest)
    trusted_offline_sealed_manifest_sha256 = $OfflineManifestSha256
    trusted_offline_image_root = [IO.Path]::GetFullPath($trustedOfflineImageRoot)
    trusted_offline_requirements_lock_sha256 = [string]$offlineDocument.requirements_lock_sha256
    trusted_offline_python_archive_filename = [string]$offlineDocument.python_archive.filename
    trusted_offline_python_archive_size = [int64]$offlineDocument.python_archive.size
    trusted_offline_python_archive_sha256 = [string]$offlineDocument.python_archive.sha256
    trusted_offline_python_sigstore_filename = [string]$offlineDocument.python_sigstore_filename
    trusted_offline_python_sigstore_size = [int64]$offlineDocument.python_sigstore_size
    trusted_offline_python_sigstore_sha256 = [string]$offlineDocument.python_sigstore_sha256
    trusted_offline_python_sigstore_identity = [string]$offlineDocument.python_sigstore_identity
    trusted_offline_python_sigstore_issuer = [string]$offlineDocument.python_sigstore_issuer
    trusted_offline_python_sigstore_verification = [string]$offlineDocument.python_sigstore_verification
    trusted_offline_wheel_count = [int]$offlineDocument.wheel_count
    trusted_offline_wheel_inventory_sha256 = [string]$offlineDocument.wheel_inventory_sha256
    trusted_offline_runtime_root = [IO.Path]::GetFullPath($trustedOfflineRuntimeRoot)
    trusted_offline_runtime_file_count = [int]$offlineDocument.runtime_file_count
    trusted_offline_runtime_inventory_path = [IO.Path]::GetFullPath($trustedOfflineManifest)
    trusted_offline_runtime_inventory_sha256 = [string]$offlineDocument.runtime_inventory_sha256
    trusted_offline_dependency_root = [IO.Path]::GetFullPath($trustedOfflineDependencyRoot)
    trusted_offline_dependency_file_count = [int]$offlineDocument.dependency_file_count
    trusted_offline_dependency_inventory_path = [IO.Path]::GetFullPath($trustedOfflineManifest)
    trusted_offline_dependency_inventory_sha256 = [string]$offlineDocument.dependency_inventory_sha256
    trusted_release_manifest_path = $ReleaseManifestPath
    trusted_release_manifest_sha256 = $ReleaseManifestSha256
    trusted_release_file_count = [int]$releaseSource.Document.file_count
    trusted_release_inventory_sha256 = [string]$releaseSource.Document.aggregate_sha256
    python_isolated_flags = @("-I", "-S", "-B")
    allowed_entry_ids = @(
        "AUTONOMY_SERVICE", "DYNAMIC_COHORT_CAPTURE", "LIVE_DASHBOARD"
    )
    native_cmd_path = [IO.Path]::GetFullPath($systemCmd)
    native_cmd_sha256 = (
        Get-FileHash -LiteralPath $systemCmd -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    system_powershell_path = [IO.Path]::GetFullPath($systemPowerShell)
    system_powershell_sha256 = (
        Get-FileHash -LiteralPath $systemPowerShell -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    native_launcher_path = [IO.Path]::GetFullPath($nativeLauncher)
    native_launcher_sha256 = (
        Get-FileHash -LiteralPath $nativeLauncher -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    installation_manifest_path = [IO.Path]::GetFullPath($manifestPath)
    phase_wrappers = [ordered]@{
        Premarket = "ops\autonomy\run_premarket.ps1"
        Session = "ops\autonomy\run_session.ps1"
        SessionEnd = "ops\autonomy\run_session_end.ps1"
        Nightly = "ops\autonomy\run_nightly_autonomy.ps1"
        Weekly = "ops\autonomy\run_weekly_autonomy.ps1"
        Watchdog = "ops\autonomy\run_watchdog.ps1"
    }
    target_count = $contractTargets.Count
    targets = @($contractTargets)
}
$contractJson = $contractDocument | ConvertTo-Json -Depth 8 -Compress
[IO.File]::WriteAllText(
    $bootstrapContract,
    $contractJson + "`n",
    [Text.UTF8Encoding]::new($false)
)
foreach ($bootstrapFile in @($bootstrapLauncher, $bootstrapContract)) {
    Set-ExactBootstrapAcl -Path $bootstrapFile -IsContainer $false
    Assert-ExactBootstrapAcl -Path $bootstrapFile -IsContainer $false
}
Assert-ExactBootstrapAcl -Path $bootstrapRoot -IsContainer $true
Assert-ExactBootstrapRootInventory -Root $bootstrapRoot `
    -ExpectedEntries $bootstrapRootInventoryEntries `
    -ExpectedSha256 $bootstrapRootInventorySha256
$bootstrapLauncherSha256 = (
    Get-FileHash -LiteralPath $bootstrapLauncher -Algorithm SHA256
).Hash.ToLowerInvariant()
$bootstrapContractSha256 = (
    Get-FileHash -LiteralPath $bootstrapContract -Algorithm SHA256
).Hash.ToLowerInvariant()

function Invoke-TrustedInstallAction {
    param(
        [Parameter(Mandatory = $true)][string]$Action,
        [string]$PayloadSha256 = ""
    )
    $commandLine = ('""{0}" "{1}" "{2}" "{3}""' -f
        $nativeLauncher, $Action, $bootstrapContractSha256, $PayloadSha256)
    & $systemCmd /D /Q /V:OFF /C $commandLine
    if ($LASTEXITCODE -ne 0) {
        throw "The post-seal trusted installer action failed."
    }
}

# This is the first Python execution in the installer.  It occurs only after
# the native launcher, PowerShell launcher, contract, source mirror, dependency
# image, and exact Python 3.12 runtime are administrator sealed.
Invoke-TrustedInstallAction -Action "InitializeRuntime"

$taskPath = "\AlpacaAdaptivePaperV4\"
$principal = New-ScheduledTaskPrincipal -UserId $identity -LogonType S4U -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable `
    -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
    -ExecutionTimeLimit (New-TimeSpan -Hours 8) -WakeToRun `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries

function New-AutonomyTaskAction {
    param([string]$TaskName)
    $arguments = "/D /Q /V:OFF /C " +
        "`"`"$nativeLauncher`" `"$TaskName`" `"$bootstrapContractSha256`" `"`"`""
    return New-ScheduledTaskAction -Execute $systemCmd -Argument $arguments `
        -WorkingDirectory $bootstrapRoot
}

$watchdogRepeatStart = [DateTime]::Now.AddMinutes(1)
$definitions = @(
    @{
        Name = "Premarket"
        Wrapper = "run_premarket.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Daily -At ([DateTime]::Today.AddHours(7).AddMinutes(45)))
    },
    @{
        Name = "Session"
        Wrapper = "run_session.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Daily -At ([DateTime]::Today.AddHours(8).AddMinutes(31)))
    },
    @{
        Name = "SessionEnd"
        Wrapper = "run_session_end.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Daily -At ([DateTime]::Today.AddHours(15).AddMinutes(5)))
    },
    @{
        Name = "Nightly"
        Wrapper = "run_nightly_autonomy.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Daily -At ([DateTime]::Today.AddHours(18)))
    },
    @{
        Name = "Weekly"
        Wrapper = "run_weekly_autonomy.ps1"
        Triggers = @(New-ScheduledTaskTrigger -Weekly -DaysOfWeek Sunday -At ([DateTime]::Today.AddHours(18).AddMinutes(30)))
    },
    @{
        Name = "Watchdog"
        Wrapper = "run_watchdog.ps1"
        Triggers = @(
            (New-ScheduledTaskTrigger -AtStartup),
            (New-ScheduledTaskTrigger -Once -At $watchdogRepeatStart `
                -RepetitionInterval (New-TimeSpan -Minutes 5) `
                -RepetitionDuration (New-TimeSpan -Days 3650))
        )
    }
)

$taskSecuritySddl = "O:BAG:SYD:P(A;;GA;;;SY)(A;;GA;;;BA)" +
    "(A;;GRGX;;;$($windowsIdentity.User.Value))"
$taskScheduler = New-Object -ComObject "Schedule.Service"
$taskScheduler.Connect()
$taskFolder = $taskScheduler.GetFolder($taskPath)

function Assert-ExactTaskSecurity {
    param([Parameter(Mandatory = $true)][string]$TaskName)
    $registeredTask = $taskFolder.GetTask($TaskName)
    $observedSddl = [string]$registeredTask.GetSecurityDescriptor(7)
    $descriptor = [Security.AccessControl.RawSecurityDescriptor]::new($observedSddl)
    if (($descriptor.ControlFlags -band
        [Security.AccessControl.ControlFlags]::DiscretionaryAclProtected) -eq 0 -or
        $descriptor.Owner.Value -ne "S-1-5-32-544") {
        throw "A scheduled task owner or protected-DACL contract is invalid."
    }
    $expectedMasks = @{
        "S-1-5-18" = [uint32]0x10000000
        "S-1-5-32-544" = [uint32]0x10000000
        $windowsIdentity.User.Value = [uint32]0xA0000000
    }
    $aces = @($descriptor.DiscretionaryAcl)
    if ($aces.Count -ne $expectedMasks.Count) {
        throw "A scheduled task DACL contains an unexpected principal."
    }
    foreach ($ace in $aces) {
        if ($ace.AceQualifier -ne [Security.AccessControl.AceQualifier]::AccessAllowed -or
            $ace.IsInherited -or
            -not $expectedMasks.ContainsKey($ace.SecurityIdentifier.Value) -or
            [uint32]$ace.AccessMask -ne $expectedMasks[$ace.SecurityIdentifier.Value]) {
            throw "A scheduled task DACL grants mutable action authority."
        }
    }
}

foreach ($definition in $definitions) {
    $action = New-AutonomyTaskAction -TaskName $definition.Name
    Register-ScheduledTask -TaskPath $taskPath -TaskName $definition.Name `
        -Action $action -Trigger $definition.Triggers -Principal $principal `
        -Settings $settings -Description "Alpaca paper-only autonomy: $($definition.Name)" `
        -Force | Out-Null
    $taskFolder.GetTask($definition.Name).SetSecurityDescriptor($taskSecuritySddl, 0)
}

$taskNames = @("Premarket", "Session", "SessionEnd", "Nightly", "Weekly", "Watchdog")
foreach ($taskName in $taskNames) {
    $installed = Get-ScheduledTask -TaskPath $taskPath -TaskName $taskName -ErrorAction Stop
    $installedPrincipalSid = Resolve-PrincipalSid -Principal ([string]$installed.Principal.UserId)
    if ($installed.Principal.RunLevel -ne "Limited" -or
        $installed.Principal.LogonType -ne "S4U" -or
        $installedPrincipalSid -ne $windowsIdentity.User.Value) {
        throw "A registered autonomy task failed the least-privilege verification."
    }
    Assert-ExactTaskSecurity -TaskName $taskName
}
$watchdog = Get-ScheduledTask -TaskPath $taskPath -TaskName "Watchdog" -ErrorAction Stop
$watchdogTimeTriggers = @($watchdog.Triggers | Where-Object {
    $_.CimClass.CimClassName -eq "MSFT_TaskTimeTrigger"
})
if ($watchdogTimeTriggers.Count -ne 1 -or -not $watchdogTimeTriggers[0].StartBoundary) {
    throw "The watchdog repeat trigger could not be bound to installation evidence."
}
$watchdogRepeatStartBoundary = [string]$watchdogTimeTriggers[0].StartBoundary

$manifest = [ordered]@{
    schema_version = 3
    task_set_id = "AAB4_WINDOWS_AUTONOMY_V1"
    task_path = $taskPath
    task_names = $taskNames
    run_level = "LIMITED"
    logon_type = "S4U"
    multiple_instances = "IGNORE_NEW"
    principal_current_user = $true
    tasks_enabled = $true
    exact_action_trigger_settings = $true
    trusted_prepython_bootstrap = $true
    bootstrap_launcher_path = $bootstrapLauncher
    bootstrap_launcher_sha256 = $bootstrapLauncherSha256
    bootstrap_contract_path = $bootstrapContract
    bootstrap_contract_sha256 = $bootstrapContractSha256
    bootstrap_contract_target_count = $contractTargets.Count
    native_cmd_path = $systemCmd
    native_cmd_sha256 = (
        Get-FileHash -LiteralPath $systemCmd -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    system_powershell_path = $systemPowerShell
    system_powershell_sha256 = (
        Get-FileHash -LiteralPath $systemPowerShell -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    native_launcher_path = $nativeLauncher
    native_launcher_sha256 = (
        Get-FileHash -LiteralPath $nativeLauncher -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_python_path = $trustedPython
    trusted_python_sha256 = (
        Get-FileHash -LiteralPath $trustedPython -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_entrypoint_path = $trustedEntrypoint
    trusted_entrypoint_sha256 = (
        Get-FileHash -LiteralPath $trustedEntrypoint -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_source_map_path = $trustedSourceMap
    trusted_source_map_sha256 = (
        Get-FileHash -LiteralPath $trustedSourceMap -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_dependency_entries_path = $trustedDependencyEntries
    trusted_dependency_entries_sha256 = (
        Get-FileHash -LiteralPath $trustedDependencyEntries -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_image_inventory_path = $trustedImageInventory
    trusted_image_inventory_sha256 = (
        Get-FileHash -LiteralPath $trustedImageInventory -Algorithm SHA256
    ).Hash.ToLowerInvariant()
    trusted_image_file_count = $inventoryEntries.Count
    trusted_image_inventory_aggregate_sha256 = [string]$inventoryDocument.aggregate_sha256
    trusted_runtime_root = $trustedPythonRoot
    trusted_runtime_file_count = $runtimeInventoryEntries.Count
    trusted_runtime_inventory_sha256 = [string]$offlineDocument.runtime_inventory_sha256
    trusted_dependency_root = $trustedSitePackages
    trusted_dependency_file_count = $dependencyEntries.Count
    trusted_dependency_content_inventory_sha256 = $dependencyContentInventorySha256
    trusted_offline_committed_manifest_path = $committedOfflineManifest
    trusted_offline_committed_manifest_sha256 = $OfflineManifestSha256
    trusted_offline_sealed_manifest_path = $trustedOfflineManifest
    trusted_offline_sealed_manifest_sha256 = $OfflineManifestSha256
    trusted_offline_image_root = $trustedOfflineImageRoot
    trusted_offline_requirements_lock_sha256 = [string]$offlineDocument.requirements_lock_sha256
    trusted_offline_python_archive_filename = [string]$offlineDocument.python_archive.filename
    trusted_offline_python_archive_size = [int64]$offlineDocument.python_archive.size
    trusted_offline_python_archive_sha256 = [string]$offlineDocument.python_archive.sha256
    trusted_offline_python_sigstore_filename = [string]$offlineDocument.python_sigstore_filename
    trusted_offline_python_sigstore_size = [int64]$offlineDocument.python_sigstore_size
    trusted_offline_python_sigstore_sha256 = [string]$offlineDocument.python_sigstore_sha256
    trusted_offline_python_sigstore_identity = [string]$offlineDocument.python_sigstore_identity
    trusted_offline_python_sigstore_issuer = [string]$offlineDocument.python_sigstore_issuer
    trusted_offline_python_sigstore_verification = [string]$offlineDocument.python_sigstore_verification
    trusted_offline_wheel_count = [int]$offlineDocument.wheel_count
    trusted_offline_wheel_inventory_sha256 = [string]$offlineDocument.wheel_inventory_sha256
    trusted_offline_runtime_root = $trustedOfflineRuntimeRoot
    trusted_offline_runtime_file_count = [int]$offlineDocument.runtime_file_count
    trusted_offline_runtime_inventory_path = $trustedOfflineManifest
    trusted_offline_runtime_inventory_sha256 = [string]$offlineDocument.runtime_inventory_sha256
    trusted_offline_dependency_root = $trustedOfflineDependencyRoot
    trusted_offline_dependency_file_count = [int]$offlineDocument.dependency_file_count
    trusted_offline_dependency_inventory_path = $trustedOfflineManifest
    trusted_offline_dependency_inventory_sha256 = [string]$offlineDocument.dependency_inventory_sha256
    trusted_release_manifest_path = $ReleaseManifestPath
    trusted_release_manifest_sha256 = $ReleaseManifestSha256
    trusted_release_file_count = [int]$releaseSource.Document.file_count
    trusted_release_inventory_sha256 = [string]$releaseSource.Document.aggregate_sha256
    python_isolated_flags = @("-I", "-S", "-B")
    allowed_entry_ids = @(
        "AUTONOMY_SERVICE", "DYNAMIC_COHORT_CAPTURE", "LIVE_DASHBOARD"
    )
    bootstrap_root_administrator_owned = $true
    bootstrap_principal_read_execute_only = $true
    task_objects_administrator_owned = $true
    task_object_dacl_protected = $true
    task_principal_action_mutation_denied = $true
    restart_count = 3
    restart_interval_seconds = 60
    execution_time_limit_seconds = 28800
    acl_principals = @("CURRENT_USER", "SYSTEM", "ADMINISTRATORS")
    runtime_parent_acl_applied = $true
    private_state_acl_applied = $true
    private_credential_acl_applied = $true
    paper_only = $true
    live_endpoint_absent = $true
    loopback_dashboard = $true
    watchdog_repeat_start_boundary = $watchdogRepeatStartBoundary
    installed_at_utc = [DateTimeOffset]::UtcNow.ToString("o")
}
[IO.File]::WriteAllText(
    $manifestPath,
    ($manifest | ConvertTo-Json -Depth 4) + "`n",
    [Text.UTF8Encoding]::new($false)
)
$manifestSha256 = (
    Get-FileHash -LiteralPath $manifestPath -Algorithm SHA256
).Hash.ToLowerInvariant()
Invoke-TrustedInstallAction -Action "RecordInstallation" -PayloadSha256 $manifestSha256

Write-Output "The six paper-only autonomy tasks are installed. Bootstrap acknowledgement is still required."
