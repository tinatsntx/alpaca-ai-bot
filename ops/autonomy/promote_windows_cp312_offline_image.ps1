param(
    [Parameter(Mandatory = $true)][string]$AcquisitionRoot,
    [Parameter(Mandatory = $true)][string]$CommittedManifestPath,
    [Parameter(Mandatory = $true)][string]$OfflineManifestSha256,
    [string]$ScheduledPrincipalSid = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# This is the only elevated transition from an ordinary-user acquisition tree
# to the administrator-owned offline runtime image.  It intentionally has no
# download, package-manager, interpreter, virtual-environment, or child-process
# path.  All source bytes are consumed through deny-write/delete Win32 leases.
if ([Environment]::OSVersion.Platform -ne [PlatformID]::Win32NT) {
    throw "The offline image promoter is Windows-only."
}
$windowsIdentity = [Security.Principal.WindowsIdentity]::GetCurrent()
$windowsPrincipal = [Security.Principal.WindowsPrincipal]::new($windowsIdentity)
if (-not $windowsPrincipal.IsInRole(
    [Security.Principal.WindowsBuiltInRole]::Administrator
)) {
    throw "The offline image promoter requires an elevated Administrator token."
}
if ($OfflineManifestSha256 -cnotmatch '^[0-9A-Fa-f]{64}$') {
    throw "OfflineManifestSha256 must be an independently obtained SHA-256 digest."
}
$OfflineManifestSha256 = $OfflineManifestSha256.ToLowerInvariant()
if (-not $ScheduledPrincipalSid) {
    $ScheduledPrincipalSid = $windowsIdentity.User.Value
}
try {
    $scheduledSid = [Security.Principal.SecurityIdentifier]::new($ScheduledPrincipalSid)
} catch {
    throw "ScheduledPrincipalSid is not a valid Windows SID."
}
if ($scheduledSid.IsWellKnown([Security.Principal.WellKnownSidType]::WorldSid) -or
    $scheduledSid.IsWellKnown([Security.Principal.WellKnownSidType]::AuthenticatedUserSid) -or
    $scheduledSid.IsWellKnown([Security.Principal.WellKnownSidType]::BuiltinUsersSid)) {
    throw "A broad principal cannot receive offline-image access."
}

$fixedApplicationRoot = "C:\ProgramData\AlpacaAdaptivePaperV4"
$fixedOfflineRoot = Join-Path $fixedApplicationRoot "OfflineCp312V1"
$trustedManifestPath = Join-Path $fixedOfflineRoot "trusted-manifest.json"
$requirementsLockSha256 = "131a763b9dfb50e511d7ac5bc682f8d15bcf2eb93dab4a9993fe00228a023e73"
$pythonArchiveSha256 = "4acbed6dd1c744b0376e3b1cf57ce906f9dc9e95e68824584c8099a63025a3c3"
$pythonSigstoreSha256 = "8aa5b4e555fd8b73b3dfef2f04328739f52d30706655930dcdf6111603d015be"
$runtimeInventorySha256 = "33fde7ec850b34f9981a1f929ec4ed589162df5b2881e7243629ecc32331b932"
$wheelInventorySha256 = "86e9ca8b330d504ccded5b58bf270756a450eb89dc1f81766d6400eac2a3795c"

Add-Type -AssemblyName System.IO.Compression
Add-Type -AssemblyName System.IO.Compression.FileSystem
Add-Type -TypeDefinition @'
using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Win32.SafeHandles;

namespace Aab4OfflinePromotion
{
    public sealed class HeldPath : IDisposable
    {
        private const uint GenericRead = 0x80000000;
        private const uint FileListDirectory = 0x00000001;
        private const uint FileReadAttributes = 0x00000080;
        private const uint ReadControl = 0x00020000;
        private const uint FileShareRead = 0x00000001;
        private const uint OpenExisting = 3;
        private const uint FileFlagBackupSemantics = 0x02000000;
        private const uint FileFlagOpenReparsePoint = 0x00200000;
        private const uint FileAttributeDirectory = 0x00000010;
        private const uint FileAttributeReparsePoint = 0x00000400;
        private const uint OwnerSecurityInformation = 0x00000001;
        private const uint DaclSecurityInformation = 0x00000004;
        private const int SeFileObject = 1;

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

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern SafeFileHandle ReOpenFile(
            SafeFileHandle original, uint desiredAccess, uint shareMode, uint flags);

        [DllImport("advapi32.dll", SetLastError = true)]
        private static extern uint GetSecurityInfo(
            SafeFileHandle handle, int objectType, uint securityInformation,
            out IntPtr owner, out IntPtr group, out IntPtr dacl, out IntPtr sacl,
            out IntPtr securityDescriptor);

        [DllImport("advapi32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
        private static extern bool ConvertSecurityDescriptorToStringSecurityDescriptor(
            IntPtr securityDescriptor, uint requestedRevision, uint securityInformation,
            out IntPtr stringSecurityDescriptor, out uint stringLength);

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern IntPtr LocalFree(IntPtr memory);

        private readonly SafeFileHandle handle;
        private readonly bool directory;
        private readonly ByHandleFileInformation information;

        private HeldPath(
            SafeFileHandle value, bool isDirectory, ByHandleFileInformation observed)
        {
            handle = value;
            directory = isDirectory;
            information = observed;
        }

        private static string Canonical(string value)
        {
            string path = value;
            if (path.StartsWith(@"\\?\UNC\", StringComparison.OrdinalIgnoreCase))
                path = @"\\" + path.Substring(8);
            else if (path.StartsWith(@"\\?\", StringComparison.OrdinalIgnoreCase))
                path = path.Substring(4);
            path = Path.GetFullPath(path);
            string root = Path.GetPathRoot(path);
            if (!path.Equals(root, StringComparison.OrdinalIgnoreCase))
                path = path.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            return path;
        }

        private static ByHandleFileInformation Information(SafeFileHandle value)
        {
            ByHandleFileInformation result;
            if (!GetFileInformationByHandle(value, out result))
                throw new IOException("A held path identity could not be queried.");
            return result;
        }

        private SafeFileHandle Reopen()
        {
            SafeFileHandle reopened = ReOpenFile(
                handle, GenericRead, FileShareRead, 0);
            if (reopened.IsInvalid)
                throw new IOException("A held source handle could not be reopened.");
            return reopened;
        }

        public static HeldPath Open(string path, bool expectDirectory)
        {
            string expected = Canonical(path);
            uint access = (expectDirectory ? FileListDirectory : GenericRead) |
                FileReadAttributes | ReadControl;
            uint flags = FileFlagOpenReparsePoint |
                (expectDirectory ? FileFlagBackupSemantics : 0u);
            SafeFileHandle value = CreateFile(
                expected, access, FileShareRead, IntPtr.Zero, OpenExisting, flags,
                IntPtr.Zero);
            if (value.IsInvalid)
                throw new IOException("A trusted input path could not be opened once and locked.");
            try
            {
                ByHandleFileInformation observed = Information(value);
                bool isDirectory = (observed.FileAttributes & FileAttributeDirectory) != 0;
                if ((observed.FileAttributes & FileAttributeReparsePoint) != 0 ||
                    isDirectory != expectDirectory)
                    throw new IOException("A trusted input path is a reparse point or wrong type.");
                HeldPath result = new HeldPath(value, isDirectory, observed);
                if (!result.FinalPath.Equals(expected, StringComparison.OrdinalIgnoreCase))
                    throw new IOException("A trusted input path resolved to an unexpected target.");
                if (!isDirectory && observed.NumberOfLinks != 1)
                    throw new IOException("A trusted input file has more than one hard link.");
                return result;
            }
            catch
            {
                value.Dispose();
                throw;
            }
        }

        public string FinalPath
        {
            get
            {
                StringBuilder path = new StringBuilder(32768);
                uint length = GetFinalPathNameByHandle(
                    handle, path, (uint)path.Capacity, 0);
                if (length == 0 || length >= path.Capacity)
                    throw new IOException("A held path final identity could not be resolved.");
                return Canonical(path.ToString());
            }
        }

        public long Length
        {
            get
            {
                if (directory) return 0;
                ulong length = ((ulong)information.FileSizeHigh << 32) |
                    information.FileSizeLow;
                if (length > Int64.MaxValue)
                    throw new IOException("A held input file is too large.");
                return (long)length;
            }
        }

        public string SecurityDescriptorSddl
        {
            get
            {
                IntPtr owner;
                IntPtr group;
                IntPtr dacl;
                IntPtr sacl;
                IntPtr descriptor;
                uint requested = OwnerSecurityInformation | DaclSecurityInformation;
                uint error = GetSecurityInfo(
                    handle, SeFileObject, requested, out owner, out group, out dacl,
                    out sacl, out descriptor);
                if (error != 0 || descriptor == IntPtr.Zero)
                    throw new IOException("A held path security descriptor could not be queried.");
                try
                {
                    IntPtr text;
                    uint length;
                    if (!ConvertSecurityDescriptorToStringSecurityDescriptor(
                        descriptor, 1, requested, out text, out length))
                        throw new IOException("A held path security descriptor could not be rendered.");
                    try { return Marshal.PtrToStringUni(text); }
                    finally { LocalFree(text); }
                }
                finally { LocalFree(descriptor); }
            }
        }

        public Stream OpenReadStream()
        {
            if (directory) throw new InvalidOperationException("A directory has no byte stream.");
            return new FileStream(Reopen(), FileAccess.Read, 65536, false);
        }

        public byte[] ReadAllBytes(int maximumBytes)
        {
            if (Length < 0 || Length > maximumBytes)
                throw new IOException("A held file exceeds its fixed byte bound.");
            using (Stream input = OpenReadStream())
            using (MemoryStream output = new MemoryStream())
            {
                input.CopyTo(output);
                if (output.Length != Length)
                    throw new IOException("A held file changed length while being read.");
                return output.ToArray();
            }
        }

        public string Sha256()
        {
            using (Stream input = OpenReadStream())
            using (SHA256 provider = SHA256.Create())
                return BitConverter.ToString(provider.ComputeHash(input)).Replace(
                    "-", "").ToLowerInvariant();
        }

        public void CopyToNewFile(string destination)
        {
            using (Stream input = OpenReadStream())
            using (FileStream output = new FileStream(
                destination, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                input.CopyTo(output);
        }

        public void Dispose() { handle.Dispose(); }
    }
}
'@ -Language CSharp

function Get-CanonicalFullPath {
    param([Parameter(Mandatory = $true)][string]$Path)
    $full = [IO.Path]::GetFullPath($Path)
    $root = [IO.Path]::GetPathRoot($full)
    if ($full -ine $root) {
        $full = $full.TrimEnd(
            [IO.Path]::DirectorySeparatorChar,
            [IO.Path]::AltDirectorySeparatorChar
        )
    }
    return $full
}

function Assert-NoReparseAncestry {
    param([Parameter(Mandatory = $true)][string]$Path)
    $probe = Get-CanonicalFullPath -Path $Path
    while ($probe) {
        if (-not [IO.Directory]::Exists($probe) -or
            ([IO.File]::GetAttributes($probe) -band
                [IO.FileAttributes]::ReparsePoint) -ne 0) {
            throw "A trusted directory ancestry is missing or contains a reparse point."
        }
        $parent = [IO.Path]::GetDirectoryName($probe)
        if (-not $parent -or $parent -eq $probe) { break }
        $probe = $parent
    }
}

function Assert-HeldInputSecurity {
    param([Parameter(Mandatory = $true)]$Lease)
    $descriptor = [Security.AccessControl.RawSecurityDescriptor]::new(
        [string]$Lease.SecurityDescriptorSddl
    )
    if ($null -eq $descriptor.Owner -or $null -eq $descriptor.DiscretionaryAcl) {
        throw "A held input owner or DACL is unavailable."
    }
    $allowedWriters = @(
        "S-1-5-18", "S-1-5-32-544", $windowsIdentity.User.Value
    )
    if ($allowedWriters -notcontains $descriptor.Owner.Value) {
        throw "A held input has an unexpected owner."
    }
    [uint32]$writeMask = 0x500d0116
    foreach ($ace in @($descriptor.DiscretionaryAcl)) {
        if ($ace.AceQualifier -ne
            [Security.AccessControl.AceQualifier]::AccessAllowed) {
            continue
        }
        if (([uint32]$ace.AccessMask -band $writeMask) -ne 0 -and
            $allowedWriters -notcontains $ace.SecurityIdentifier.Value) {
            throw "A held input grants mutation authority to an unexpected principal."
        }
    }
}

function Open-HeldPath {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][bool]$Directory,
        [Collections.Generic.List[IDisposable]]$LeaseSet
    )
    $lease = [Aab4OfflinePromotion.HeldPath]::Open($Path, $Directory)
    try {
        Assert-HeldInputSecurity -Lease $lease
        if ($null -ne $LeaseSet) { $LeaseSet.Add($lease) }
        return $lease
    } catch {
        $lease.Dispose()
        throw
    }
}

function Get-Sha256Bytes {
    param([Parameter(Mandatory = $true)][byte[]]$Bytes)
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        return ([BitConverter]::ToString($provider.ComputeHash($Bytes))).Replace(
            "-", ""
        ).ToLowerInvariant()
    } finally { $provider.Dispose() }
}

function Get-Sha256Text {
    param([Parameter(Mandatory = $true)][string]$Text)
    return Get-Sha256Bytes -Bytes ([Text.Encoding]::UTF8.GetBytes($Text))
}

function Get-Base64UrlSha256 {
    param([Parameter(Mandatory = $true)][byte[]]$Bytes)
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        return [Convert]::ToBase64String($provider.ComputeHash($Bytes)).TrimEnd(
            "="
        ).Replace("+", "-").Replace("/", "_")
    } finally { $provider.Dispose() }
}

function Assert-ExactProperties {
    param(
        [Parameter(Mandatory = $true)]$Object,
        [Parameter(Mandatory = $true)][string[]]$Expected,
        [Parameter(Mandatory = $true)][string]$Label
    )
    if ($null -eq $Object) { throw "$Label is absent." }
    $actual = @($Object.PSObject.Properties.Name | Sort-Object -CaseSensitive)
    $wanted = @($Expected | Sort-Object -CaseSensitive)
    if (@(Compare-Object -ReferenceObject $wanted -DifferenceObject $actual `
        -CaseSensitive).Count -ne 0) {
        throw "$Label does not have its exact schema."
    }
}

function Get-NormalizedDistributionName {
    param([Parameter(Mandatory = $true)][string]$Name)
    return [regex]::Replace($Name.ToLowerInvariant(), "[-_.]+", "-")
}

function Get-TrustedRelativePath {
    param([Parameter(Mandatory = $true)]$Value)
    $relative = [string]$Value
    if (-not $relative -or $relative.Length -gt 1024 -or
        $relative.Normalize([Text.NormalizationForm]::FormC) -cne $relative -or
        $relative.Contains("\") -or $relative.StartsWith("/") -or
        $relative.EndsWith("/") -or [IO.Path]::IsPathRooted($relative) -or
        $relative -match '[:<>"|?*\x00-\x1f]') {
        throw "A relative path is not an exact safe Windows identity."
    }
    foreach ($segment in $relative.Split("/")) {
        $stem = $segment.Split(".")[0]
        if (-not $segment -or $segment -eq "." -or $segment -eq ".." -or
            $segment.EndsWith(".") -or $segment.EndsWith(" ") -or
            $stem -match '^(?i:CON|PRN|AUX|NUL|CLOCK\$|COM[1-9]|LPT[1-9])$') {
            throw "A relative path contains a non-canonical Windows segment."
        }
    }
    return $relative
}

function Get-InventoryDigest {
    param(
        [Parameter(Mandatory = $true)][object[]]$Entries,
        [switch]$IncludeWheel
    )
    $lines = [string[]]@($Entries | ForEach-Object {
        $relative = Get-TrustedRelativePath -Value $_.relative_path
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

function Get-WheelInventoryDigest {
    param([Parameter(Mandatory = $true)][object[]]$Entries)
    $lines = [string[]]@($Entries | ForEach-Object {
        "$([string]$_.distribution)`0$([string]$_.version)`0" +
            "$([string]$_.filename)`0$([int64]$_.size)`0$([string]$_.sha256)"
    })
    [Array]::Sort($lines, [StringComparer]::Ordinal)
    return Get-Sha256Text -Text ($lines -join "`n")
}

function Get-EntryIdentity {
    param([Parameter(Mandatory = $true)]$Entry)
    $raw = [string]$Entry.FullName
    $directory = $raw.EndsWith("/")
    $relative = if ($directory) { $raw.TrimEnd("/") } else { $raw }
    $relative = Get-TrustedRelativePath -Value $relative
    [uint32]$external = [uint32]([int64]$Entry.ExternalAttributes -band 0xffffffffL)
    if ((($external -shr 16) -band 0xF000) -eq 0xA000) {
        throw "An archive symbolic link is forbidden."
    }
    if ([int64]$Entry.Length -lt 0 -or [int64]$Entry.Length -gt 512MB -or
        [int64]$Entry.CompressedLength -lt 0 -or
        [int64]$Entry.CompressedLength -gt 512MB) {
        throw "An archive member exceeds its fixed byte bound."
    }
    return [pscustomobject]@{ Relative = $relative; Directory = $directory }
}

function Get-ZipEntryBytes {
    param(
        [Parameter(Mandatory = $true)]$Entry,
        [int64]$MaximumBytes = 64MB
    )
    if ([int64]$Entry.Length -gt $MaximumBytes) {
        throw "An archive metadata member exceeds its fixed byte bound."
    }
    $input = $Entry.Open()
    $output = [IO.MemoryStream]::new()
    try {
        $input.CopyTo($output)
        if ($output.Length -ne [int64]$Entry.Length) {
            throw "An archive member expanded to an unexpected byte count."
        }
        return $output.ToArray()
    } finally { $output.Dispose(); $input.Dispose() }
}

function Get-ZipEntrySha256 {
    param([Parameter(Mandatory = $true)]$Entry)
    $input = $Entry.Open()
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        return ([BitConverter]::ToString($provider.ComputeHash($input))).Replace(
            "-", ""
        ).ToLowerInvariant()
    } finally { $provider.Dispose(); $input.Dispose() }
}

function Get-WheelCompatibilityScore {
    param([Parameter(Mandatory = $true)][string]$Filename)
    if (-not $Filename.EndsWith(".whl", [StringComparison]::Ordinal)) { return -1 }
    $parts = $Filename.Substring(0, $Filename.Length - 4).Split("-")
    if ($parts.Count -lt 5) { return -1 }
    $pythonTag = $parts[$parts.Count - 3]
    $abiTag = $parts[$parts.Count - 2]
    $platformTag = $parts[$parts.Count - 1]
    if ($platformTag -ceq "win_amd64" -and $pythonTag -ceq "cp312" -and
        $abiTag -ceq "cp312") { return 400 }
    if ($platformTag -ceq "win_amd64" -and $abiTag -ceq "abi3" -and
        $pythonTag -cmatch '^cp3([0-9]+)$' -and [int]$Matches[1] -le 12) {
        return 300 + [int]$Matches[1]
    }
    if ($platformTag -ceq "any" -and $abiTag -ceq "none" -and
        $pythonTag -in @("py3", "py2.py3")) { return 200 }
    return -1
}

function Assert-ArchiveHierarchy {
    param(
        [Parameter(Mandatory = $true)]$Files,
        [Parameter(Mandatory = $true)]$Directories
    )
    foreach ($file in @($Files)) {
        $segments = $file.Split("/")
        for ($index = 1; $index -lt $segments.Count; $index += 1) {
            $parent = ($segments[0..($index - 1)] -join "/")
            if ($Files.Contains($parent)) {
                throw "An archive file is also used as a parent directory."
            }
            [void]$Directories.Add($parent)
        }
    }
}

function Read-StrictUtf8 {
    param([Parameter(Mandatory = $true)][byte[]]$Bytes)
    $encoding = [Text.UTF8Encoding]::new($false, $true)
    return $encoding.GetString($Bytes)
}

function Set-SealedAcl {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][bool]$Directory
    )
    $administrators = [Security.Principal.SecurityIdentifier]::new("S-1-5-32-544")
    $system = [Security.Principal.SecurityIdentifier]::new("S-1-5-18")
    $acl = Get-Acl -LiteralPath $Path
    $acl.SetAccessRuleProtection($true, $false)
    $acl.SetOwner($administrators)
    foreach ($rule in @($acl.GetAccessRules(
        $true, $true, [Security.Principal.SecurityIdentifier]
    ))) {
        [void]$acl.RemoveAccessRuleSpecific($rule)
    }
    $inheritance = if ($Directory) {
        [Security.AccessControl.InheritanceFlags]::ContainerInherit -bor
            [Security.AccessControl.InheritanceFlags]::ObjectInherit
    } else { [Security.AccessControl.InheritanceFlags]::None }
    foreach ($sid in @($system, $administrators)) {
        [void]$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
            $sid,
            [Security.AccessControl.FileSystemRights]::FullControl,
            $inheritance,
            [Security.AccessControl.PropagationFlags]::None,
            [Security.AccessControl.AccessControlType]::Allow
        ))
    }
    if ($scheduledSid.Value -notin @($system.Value, $administrators.Value)) {
        [void]$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
            $scheduledSid,
            [Security.AccessControl.FileSystemRights]::ReadAndExecute,
            $inheritance,
            [Security.AccessControl.PropagationFlags]::None,
            [Security.AccessControl.AccessControlType]::Allow
        ))
    }
    Set-Acl -LiteralPath $Path -AclObject $acl
}

function Assert-SealedLease {
    param(
        [Parameter(Mandatory = $true)]$Lease,
        [Parameter(Mandatory = $true)][bool]$Directory
    )
    $descriptor = [Security.AccessControl.RawSecurityDescriptor]::new(
        [string]$Lease.SecurityDescriptorSddl
    )
    if (($descriptor.ControlFlags -band
            [Security.AccessControl.ControlFlags]::DiscretionaryAclProtected) -eq 0 -or
        $descriptor.Owner.Value -cne "S-1-5-32-544" -or
        $null -eq $descriptor.DiscretionaryAcl) {
        throw "A promoted path owner or protected-DACL contract is invalid."
    }
    $expected = @{
        "S-1-5-18" = [uint32]0x001f01ff
        "S-1-5-32-544" = [uint32]0x001f01ff
    }
    if ($scheduledSid.Value -notin @("S-1-5-18", "S-1-5-32-544")) {
        $expected[$scheduledSid.Value] = [uint32]0x000200a9
    }
    $aces = @($descriptor.DiscretionaryAcl)
    if ($aces.Count -ne $expected.Count) {
        throw "A promoted path DACL contains an unexpected ACE."
    }
    $expectedFlags = if ($Directory) { [uint8]0x03 } else { [uint8]0x00 }
    foreach ($ace in $aces) {
        if ($ace.AceQualifier -ne [Security.AccessControl.AceQualifier]::AccessAllowed -or
            $ace.IsInherited -or -not $expected.ContainsKey($ace.SecurityIdentifier.Value) -or
            [uint32]$ace.AccessMask -ne $expected[$ace.SecurityIdentifier.Value] -or
            ([uint8]$ace.AceFlags -band [uint8]0x0f) -ne $expectedFlags) {
            throw "A promoted path DACL is not the exact sealed ACL."
        }
    }
}

function Ensure-StagingDirectory {
    param(
        [Parameter(Mandatory = $true)][string]$Root,
        [Parameter(Mandatory = $true)][string]$RelativeParent
    )
    $current = $Root
    if ($RelativeParent) {
        foreach ($segment in $RelativeParent.Replace("\", "/").Split("/")) {
            $current = Join-Path $current $segment
            if ([IO.File]::Exists($current)) {
                throw "A staging file collides with a required directory."
            }
            if (-not [IO.Directory]::Exists($current)) {
                [IO.Directory]::CreateDirectory($current) | Out-Null
            }
            if (([IO.File]::GetAttributes($current) -band
                [IO.FileAttributes]::ReparsePoint) -ne 0) {
                throw "A staging directory became a reparse point."
            }
        }
    }
    return $current
}

function Copy-ZipEntryToStage {
    param(
        [Parameter(Mandatory = $true)]$Entry,
        [Parameter(Mandatory = $true)][string]$StageRoot,
        [Parameter(Mandatory = $true)][string]$Relative,
        [Parameter(Mandatory = $true)][int64]$ExpectedSize,
        [Parameter(Mandatory = $true)][string]$ExpectedSha256
    )
    $Relative = Get-TrustedRelativePath -Value $Relative
    $destination = Get-CanonicalFullPath -Path (Join-Path $StageRoot $Relative)
    $prefix = (Get-CanonicalFullPath -Path $StageRoot) + "\"
    if (-not $destination.StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase)) {
        throw "An archive extraction path escaped staging."
    }
    $parentRelative = [IO.Path]::GetDirectoryName($Relative).Replace("\", "/")
    [void](Ensure-StagingDirectory -Root $StageRoot -RelativeParent $parentRelative)
    $input = $Entry.Open()
    $output = [IO.File]::Open(
        $destination, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write,
        [IO.FileShare]::None
    )
    try { $input.CopyTo($output) } finally { $output.Dispose(); $input.Dispose() }
    $lease = [Aab4OfflinePromotion.HeldPath]::Open($destination, $false)
    try {
        if ($lease.Length -ne $ExpectedSize -or $lease.Sha256() -cne $ExpectedSha256) {
            throw "An extracted archive member changed bytes."
        }
    } finally { $lease.Dispose() }
}

function Get-SafeTreeInventory {
    param([Parameter(Mandatory = $true)][string]$Root)
    $directories = [Collections.Generic.List[string]]::new()
    $files = [Collections.Generic.List[string]]::new()
    $pending = [Collections.Generic.Stack[string]]::new()
    $pending.Push((Get-CanonicalFullPath -Path $Root))
    $count = 0
    while ($pending.Count -gt 0) {
        $directory = $pending.Pop()
        $directories.Add($directory)
        foreach ($entry in [IO.Directory]::GetFileSystemEntries($directory)) {
            $count += 1
            if ($count -gt 100000) {
                throw "The promoted image exceeds its fixed filesystem bound."
            }
            $attributes = [IO.File]::GetAttributes($entry)
            if (($attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
                throw "A reparse point is forbidden in the promoted image."
            }
            if (($attributes -band [IO.FileAttributes]::Directory) -ne 0) {
                $pending.Push($entry)
            } else { $files.Add($entry) }
        }
    }
    return [pscustomobject]@{ Directories = $directories; Files = $files }
}

$leases = [Collections.Generic.List[IDisposable]]::new()
$zipArchives = [Collections.Generic.List[IDisposable]]::new()
$stagingRoot = ""
$stagingCreated = $false
$promoted = $false
try {
    $AcquisitionRoot = Get-CanonicalFullPath -Path $AcquisitionRoot
    $CommittedManifestPath = Get-CanonicalFullPath -Path $CommittedManifestPath
    if ([IO.Path]::GetFileName($CommittedManifestPath) -cne
            "windows-cp312-offline-runtime-manifest.json" -or
        [IO.Path]::GetFileName([IO.Path]::GetDirectoryName($CommittedManifestPath)) -cne
            "autonomy" -or
        [IO.Path]::GetFileName([IO.Path]::GetDirectoryName(
            [IO.Path]::GetDirectoryName($CommittedManifestPath)
        )) -cne "ops") {
        throw "CommittedManifestPath is not the repository offline trust-manifest identity."
    }
    $repositoryRoot = [IO.Path]::GetDirectoryName([IO.Path]::GetDirectoryName(
        [IO.Path]::GetDirectoryName($CommittedManifestPath)
    ))
    $requirementsLock = Join-Path $repositoryRoot "requirements.lock"
    if (-not [IO.Directory]::Exists($AcquisitionRoot) -or
        -not [IO.File]::Exists($CommittedManifestPath) -or
        -not [IO.File]::Exists($requirementsLock)) {
        throw "The offline acquisition, committed manifest, or requirements lock is absent."
    }
    Assert-NoReparseAncestry -Path $AcquisitionRoot
    Assert-NoReparseAncestry -Path ([IO.Path]::GetDirectoryName($CommittedManifestPath))
    if ($AcquisitionRoot.StartsWith(
            (Get-CanonicalFullPath -Path $fixedApplicationRoot) + "\",
            [StringComparison]::OrdinalIgnoreCase
        ) -or $fixedApplicationRoot.StartsWith(
            $AcquisitionRoot + "\", [StringComparison]::OrdinalIgnoreCase
        )) {
        throw "The acquisition and administrator-owned destination trees overlap."
    }

    $acquisitionLease = Open-HeldPath -Path $AcquisitionRoot -Directory $true `
        -LeaseSet $leases
    $manifestLease = Open-HeldPath -Path $CommittedManifestPath -Directory $false `
        -LeaseSet $leases
    $requirementsLease = Open-HeldPath -Path $requirementsLock -Directory $false `
        -LeaseSet $leases

    $manifestBytes = $manifestLease.ReadAllBytes(32MB)
    if ($manifestBytes.Length -lt 3 -or $manifestBytes[0] -ne [byte][char]'{' -or
        $manifestBytes[$manifestBytes.Length - 1] -ne 10 -or
        $manifestLease.Sha256() -cne $OfflineManifestSha256) {
        throw "The held manifest bytes do not match the independent trust anchor."
    }
    $manifestText = Read-StrictUtf8 -Bytes $manifestBytes
    $document = $manifestText | ConvertFrom-Json
    Assert-ExactProperties -Object $document -Label "Offline manifest" -Expected @(
        "schema_version", "manifest_type", "python_version", "python_tag",
        "abi_tag", "platform_tag", "requirements_lock_sha256", "python_archive",
        "python_sigstore_filename", "python_sigstore_size", "python_sigstore_sha256",
        "python_sigstore_identity", "python_sigstore_issuer", "wheel_count",
        "wheel_inventory_sha256", "runtime_file_count", "dependency_file_count",
        "runtime_inventory_sha256", "dependency_inventory_sha256", "wheels",
        "runtime_files", "dependency_files"
    )
    if ([int]$document.schema_version -ne 1 -or
        [string]$document.manifest_type -cne "AAB4_WINDOWS_CP312_OFFLINE_IMAGE_V1" -or
        [string]$document.python_version -cne "3.12.10" -or
        [string]$document.python_tag -cne "cp312" -or
        [string]$document.abi_tag -cne "cp312" -or
        [string]$document.platform_tag -cne "win_amd64") {
        throw "The offline manifest header is not exact."
    }
    Assert-ExactProperties -Object $document.python_archive -Label "Python archive record" `
        -Expected @("filename", "size", "sha256")
    if ([string]$document.python_archive.filename -cne
            "python-3.12.10-embed-amd64.zip" -or
        [int64]$document.python_archive.size -ne 11133606 -or
        [string]$document.python_archive.sha256 -cne $pythonArchiveSha256 -or
        [string]$document.python_sigstore_filename -cne
            "python-3.12.10-embed-amd64.zip.sigstore" -or
        [int64]$document.python_sigstore_size -ne 4915 -or
        [string]$document.python_sigstore_sha256 -cne $pythonSigstoreSha256 -or
        [string]$document.python_sigstore_identity -cne "thomas@python.org" -or
        [string]$document.python_sigstore_issuer -cne "https://accounts.google.com") {
        throw "The official CPython or Sigstore anchor changed."
    }

    $requirementsBytes = $requirementsLease.ReadAllBytes(1MB)
    if ($requirementsLease.Sha256() -cne $requirementsLockSha256 -or
        [string]$document.requirements_lock_sha256 -cne $requirementsLockSha256) {
        throw "The exact 31-package requirements lock changed."
    }
    $lockedRequirements = @{}
    foreach ($line in (Read-StrictUtf8 -Bytes $requirementsBytes) -split "`r?`n") {
        if (-not $line -or $line.StartsWith("#")) { continue }
        if ($line -cnotmatch '^([A-Za-z0-9_.-]+)==([^\s#]+)$') {
            throw "The requirements lock contains a non-exact record."
        }
        $normalized = Get-NormalizedDistributionName -Name $Matches[1]
        if ($lockedRequirements.ContainsKey($normalized)) {
            throw "The requirements lock contains a duplicate distribution."
        }
        $lockedRequirements[$normalized] = $Matches[2]
    }
    if ($lockedRequirements.Count -ne 31 -or
        -not $lockedRequirements.ContainsKey("tzdata")) {
        throw "The requirements lock is not the exact 31-package closure."
    }

    $wheels = @($document.wheels)
    $runtimeFiles = @($document.runtime_files)
    $dependencyFiles = @($document.dependency_files)
    if ($wheels.Count -ne 31 -or [int]$document.wheel_count -ne 31 -or
        $runtimeFiles.Count -ne 35 -or
        [int]$document.runtime_file_count -ne 35 -or
        $dependencyFiles.Count -lt 1 -or $dependencyFiles.Count -gt 100000 -or
        [int]$document.dependency_file_count -ne $dependencyFiles.Count -or
        [string]$document.runtime_inventory_sha256 -cne $runtimeInventorySha256 -or
        [string]$document.wheel_inventory_sha256 -cne $wheelInventorySha256 -or
        (Get-InventoryDigest -Entries $runtimeFiles) -cne $runtimeInventorySha256 -or
        (Get-WheelInventoryDigest -Entries $wheels) -cne $wheelInventorySha256 -or
        (Get-InventoryDigest -Entries $dependencyFiles -IncludeWheel) -cne
            [string]$document.dependency_inventory_sha256) {
        throw "An offline manifest count or inventory digest is invalid."
    }

    $wheelNames = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::Ordinal
    )
    $wheelByDistribution = @{}
    foreach ($wheel in $wheels) {
        Assert-ExactProperties -Object $wheel -Label "Wheel record" `
            -Expected @("distribution", "version", "filename", "size", "sha256")
        $filename = Get-TrustedRelativePath -Value $wheel.filename
        $distribution = Get-NormalizedDistributionName -Name ([string]$wheel.distribution)
        if ($filename.Contains("/") -or
            (Get-WheelCompatibilityScore -Filename $filename) -lt 0 -or
            [int64]$wheel.size -lt 1 -or [int64]$wheel.size -gt 1GB -or
            [string]$wheel.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            -not $wheelNames.Add($filename) -or
            $wheelByDistribution.ContainsKey($distribution) -or
            -not $lockedRequirements.ContainsKey($distribution) -or
            [string]$lockedRequirements[$distribution] -cne [string]$wheel.version) {
            throw "A wheel record is not an exact locked cp312 artifact."
        }
        $wheelByDistribution[$distribution] = $wheel
    }
    if ($wheelByDistribution.Count -ne $lockedRequirements.Count) {
        throw "The wheel records do not cover the exact requirements closure."
    }

    $runtimeExpected = [Collections.Generic.Dictionary[string, object]]::new(
        [StringComparer]::Ordinal
    )
    foreach ($record in $runtimeFiles) {
        Assert-ExactProperties -Object $record -Label "Runtime file record" `
            -Expected @("relative_path", "size", "sha256")
        $relative = Get-TrustedRelativePath -Value $record.relative_path
        if ([int64]$record.size -lt 0 -or [int64]$record.size -gt 512MB -or
            [string]$record.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            $runtimeExpected.ContainsKey($relative)) {
            throw "A runtime file record is invalid or colliding."
        }
        $runtimeExpected.Add($relative, $record)
    }
    foreach ($requiredRuntime in @(
        "python.exe", "python312.dll", "python312.zip", "python312._pth"
    )) {
        if (-not $runtimeExpected.ContainsKey($requiredRuntime)) {
            throw "The CPython embeddable runtime layout is incomplete."
        }
    }

    $dependencyExpected = [Collections.Generic.Dictionary[string, object]]::new(
        [StringComparer]::Ordinal
    )
    $dependencyTargets = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    foreach ($record in $dependencyFiles) {
        Assert-ExactProperties -Object $record -Label "Dependency file record" -Expected @(
            "relative_path", "archive_path", "install_scheme", "size", "sha256",
            "wheel_filename"
        )
        $relative = Get-TrustedRelativePath -Value $record.relative_path
        $archivePath = Get-TrustedRelativePath -Value $record.archive_path
        $wheelFilename = Get-TrustedRelativePath -Value $record.wheel_filename
        $scheme = [string]$record.install_scheme
        $lowerName = [IO.Path]::GetFileName($relative).ToLowerInvariant()
        $key = "$wheelFilename`0$archivePath"
        if ($wheelFilename.Contains("/") -or -not $wheelNames.Contains($wheelFilename) -or
            [int64]$record.size -lt 0 -or [int64]$record.size -gt 512MB -or
            [string]$record.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            $scheme -notin @("root", "purelib", "platlib") -or
            ($scheme -ceq "root" -and $archivePath -cne $relative) -or
            ($scheme -cne "root" -and
                $archivePath -cnotmatch '^[^/]+\.data/(purelib|platlib)/') -or
            -not $dependencyTargets.Add($relative) -or
            $dependencyExpected.ContainsKey($key) -or
            $relative -imatch '(^|/)__pycache__(/|$)' -or
            $lowerName.EndsWith(".pyc") -or $lowerName.EndsWith(".pyo") -or
            $lowerName.EndsWith(".pth") -or $lowerName.EndsWith(".egg-link") -or
            $lowerName.StartsWith("__editable__") -or
            $lowerName -ceq "sitecustomize.py" -or
            $lowerName -ceq "usercustomize.py") {
            throw "A dependency manifest record violates the exact install contract."
        }
        $dependencyExpected.Add($key, $record)
    }

    $artifactsRoot = Join-Path $AcquisitionRoot "artifacts"
    $wheelhouse = Join-Path $artifactsRoot "wheels"
    $untrustedRuntime = Join-Path $AcquisitionRoot "runtime"
    $untrustedDependencies = Join-Path $AcquisitionRoot "dependencies"
    $rootEntries = @([IO.Directory]::GetFileSystemEntries($AcquisitionRoot) |
        ForEach-Object { [IO.Path]::GetFileName($_) } | Sort-Object -CaseSensitive)
    if (@(Compare-Object -ReferenceObject @("artifacts", "dependencies", "runtime") `
        -DifferenceObject $rootEntries -CaseSensitive).Count -ne 0) {
        throw "The acquisition root has an unlisted top-level identity."
    }
    foreach ($directory in @(
        $artifactsRoot, $wheelhouse, $untrustedRuntime, $untrustedDependencies
    )) {
        if (-not [IO.Directory]::Exists($directory)) {
            throw "The acquisition tree is incomplete."
        }
        [void](Open-HeldPath -Path $directory -Directory $true -LeaseSet $leases)
    }
    # Never recursively enumerate the ordinary-user tree.  The two held
    # directory identities are the complete permitted artifact hierarchy.
    $artifactDirectories = @([IO.Directory]::GetDirectories(
        $artifactsRoot, "*", [IO.SearchOption]::TopDirectoryOnly
    ))
    if ($artifactDirectories.Count -ne 1 -or
        (Get-CanonicalFullPath -Path $artifactDirectories[0]) -ine
            (Get-CanonicalFullPath -Path $wheelhouse)) {
        throw "The acquisition artifact tree has an unlisted directory."
    }
    if ([IO.Directory]::GetDirectories(
        $wheelhouse, "*", [IO.SearchOption]::TopDirectoryOnly
    ).Count -ne 0) {
        throw "The acquisition wheelhouse contains an unlisted directory."
    }

    $artifactLeases = [Collections.Generic.Dictionary[string, object]]::new(
        [StringComparer]::Ordinal
    )
    $artifactRecords = @(
        [pscustomobject]@{
            Relative = "artifacts/$([string]$document.python_archive.filename)"
            Source = Join-Path $artifactsRoot ([string]$document.python_archive.filename)
            Size = [int64]$document.python_archive.size
            Sha256 = [string]$document.python_archive.sha256
        },
        [pscustomobject]@{
            Relative = "artifacts/$([string]$document.python_sigstore_filename)"
            Source = Join-Path $artifactsRoot ([string]$document.python_sigstore_filename)
            Size = [int64]$document.python_sigstore_size
            Sha256 = [string]$document.python_sigstore_sha256
        }
    )
    foreach ($wheel in $wheels) {
        $artifactRecords += [pscustomobject]@{
            Relative = "artifacts/wheels/$([string]$wheel.filename)"
            Source = Join-Path $wheelhouse ([string]$wheel.filename)
            Size = [int64]$wheel.size
            Sha256 = [string]$wheel.sha256
        }
    }
    $observedArtifactFiles = @(
        [IO.Directory]::GetFiles(
            $artifactsRoot, "*", [IO.SearchOption]::TopDirectoryOnly
        )
    ) + @(
        [IO.Directory]::GetFiles(
            $wheelhouse, "*", [IO.SearchOption]::TopDirectoryOnly
        )
    )
    if ($observedArtifactFiles.Count -ne $artifactRecords.Count) {
        throw "The acquisition artifact file count contains an unlisted or missing artifact."
    }
    $observedArtifactNames = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    foreach ($path in $observedArtifactFiles) {
        $prefix = (Get-CanonicalFullPath -Path $artifactsRoot) + "\"
        $canonical = Get-CanonicalFullPath -Path $path
        if (-not $canonical.StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase)) {
            throw "An acquisition artifact escaped its held root."
        }
        [void]$observedArtifactNames.Add(
            $canonical.Substring($prefix.Length).Replace("\", "/")
        )
    }
    foreach ($record in $artifactRecords) {
        $relativeUnderArtifacts = $record.Relative.Substring("artifacts/".Length)
        if (-not $observedArtifactNames.Contains($relativeUnderArtifacts)) {
            throw "A required acquisition artifact is absent."
        }
        $lease = Open-HeldPath -Path $record.Source -Directory $false -LeaseSet $leases
        if ($lease.Length -ne $record.Size -or $lease.Sha256() -cne $record.Sha256) {
            throw "A held acquisition artifact failed its exact size or hash."
        }
        $rootPrefix = (Get-CanonicalFullPath -Path $AcquisitionRoot) + "\"
        if (-not $lease.FinalPath.StartsWith(
            $rootPrefix, [StringComparison]::OrdinalIgnoreCase
        )) {
            throw "A held acquisition artifact resolved outside the acquisition root."
        }
        $artifactLeases.Add($record.Relative, $lease)
    }

    $sigstoreLease = $artifactLeases[
        "artifacts/$([string]$document.python_sigstore_filename)"
    ]
    $sigstoreText = Read-StrictUtf8 -Bytes $sigstoreLease.ReadAllBytes(1MB)
    if (-not $sigstoreText.Contains("thomas@python.org") -or
        -not $sigstoreText.Contains("https://accounts.google.com")) {
        throw "The fixed Sigstore bundle lost its identity or issuer anchor."
    }

    $runtimeArchiveLease = $artifactLeases[
        "artifacts/$([string]$document.python_archive.filename)"
    ]
    $runtimeStream = $runtimeArchiveLease.OpenReadStream()
    $runtimeArchive = [IO.Compression.ZipArchive]::new(
        $runtimeStream, [IO.Compression.ZipArchiveMode]::Read, $false
    )
    $zipArchives.Add($runtimeArchive)
    if ($runtimeArchive.Entries.Count -ne 35) {
        throw "The official CPython archive member count changed."
    }
    $runtimeSeen = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    $runtimePlan = @()
    [int64]$runtimeExpanded = 0
    [int64]$runtimeCompressed = 0
    foreach ($entry in $runtimeArchive.Entries) {
        $identity = Get-EntryIdentity -Entry $entry
        if ($identity.Directory -or -not $runtimeSeen.Add($identity.Relative) -or
            -not $runtimeExpected.ContainsKey($identity.Relative)) {
            throw "The CPython archive has an unlisted, directory, or colliding member."
        }
        $runtimeExpanded += [int64]$entry.Length
        $runtimeCompressed += [int64]$entry.CompressedLength
        $expected = $runtimeExpected[$identity.Relative]
        $digest = Get-ZipEntrySha256 -Entry $entry
        if ([int64]$entry.Length -ne [int64]$expected.size -or
            $digest -cne [string]$expected.sha256) {
            throw "A CPython archive member failed the committed inventory."
        }
        $runtimePlan += [pscustomobject]@{
            Entry = $entry; Relative = "runtime/$($identity.Relative)"
            Size = [int64]$expected.size; Sha256 = [string]$expected.sha256
        }
    }
    if ($runtimeSeen.Count -ne $runtimeExpected.Count -or
        $runtimeExpanded -gt 2GB -or $runtimeCompressed -gt 1GB) {
        throw "The CPython archive is incomplete or exceeds its fixed bounds."
    }
    $pthEntry = @($runtimeArchive.Entries | Where-Object {
        [string]$_.FullName -ceq "python312._pth"
    })
    if ($pthEntry.Count -ne 1 -or
        @((Read-StrictUtf8 -Bytes (Get-ZipEntryBytes -Entry $pthEntry[0])) -split
            "`r?`n" | Where-Object { $_ -match '^\s*import\s+site\s*$' }).Count -ne 0) {
        throw "The CPython isolated-path file enables site startup."
    }

    $dependencyUsed = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::Ordinal
    )
    $targetOwners = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    $dependencyPlan = @()
    $strictUtf8 = [Text.UTF8Encoding]::new($false, $true)
    foreach ($wheel in $wheels) {
        $wheelFilename = [string]$wheel.filename
        $wheelLease = $artifactLeases["artifacts/wheels/$wheelFilename"]
        $wheelStream = $wheelLease.OpenReadStream()
        $archive = [IO.Compression.ZipArchive]::new(
            $wheelStream, [IO.Compression.ZipArchiveMode]::Read, $false
        )
        $zipArchives.Add($archive)
        if ($archive.Entries.Count -lt 4 -or $archive.Entries.Count -gt 50000) {
            throw "A wheel archive entry count is outside its fixed bound."
        }
        $entries = [Collections.Generic.Dictionary[string, object]]::new(
            [StringComparer]::OrdinalIgnoreCase
        )
        $directories = [Collections.Generic.HashSet[string]]::new(
            [StringComparer]::OrdinalIgnoreCase
        )
        $allIdentities = [Collections.Generic.HashSet[string]]::new(
            [StringComparer]::OrdinalIgnoreCase
        )
        [int64]$expanded = 0
        [int64]$compressed = 0
        foreach ($entry in $archive.Entries) {
            $identity = Get-EntryIdentity -Entry $entry
            if (-not $allIdentities.Add($identity.Relative)) {
                throw "A wheel contains a duplicate or case-colliding Windows path."
            }
            $expanded += [int64]$entry.Length
            $compressed += [int64]$entry.CompressedLength
            if ($identity.Directory) { [void]$directories.Add($identity.Relative) }
            else { $entries.Add($identity.Relative, $entry) }
        }
        if ($expanded -gt 2GB -or $compressed -gt 1GB) {
            throw "A wheel exceeds its fixed total byte bound."
        }
        Assert-ArchiveHierarchy -Files $entries.Keys -Directories $directories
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
            $recordPaths.Count -ne 1) {
            throw "A wheel has an incomplete or ambiguous dist-info identity."
        }
        $distInfo = [IO.Path]::GetDirectoryName($metadataPaths[0]).Replace("\", "/")
        if ($distInfo -cne
            [IO.Path]::GetDirectoryName($wheelPaths[0]).Replace("\", "/") -or
            $distInfo -cne
            [IO.Path]::GetDirectoryName($recordPaths[0]).Replace("\", "/")) {
            throw "A wheel splits its dist-info identity."
        }
        $expectedDistInfo = [regex]::Replace(
            [string]$wheel.distribution, "[-_.]+", "_"
        ) + "-" + [string]$wheel.version + ".dist-info"
        if ($distInfo -ine $expectedDistInfo) {
            throw "A wheel dist-info directory does not match its locked identity."
        }
        $metadataText = $strictUtf8.GetString(
            (Get-ZipEntryBytes -Entry $entries[$metadataPaths[0]])
        )
        $names = @($metadataText -split "`r?`n" | ForEach-Object {
            if ($_ -cmatch '^Name:\s*(.+?)\s*$') { $Matches[1] }
        })
        $versions = @($metadataText -split "`r?`n" | ForEach-Object {
            if ($_ -cmatch '^Version:\s*(.+?)\s*$') { $Matches[1] }
        })
        if ($names.Count -ne 1 -or $versions.Count -ne 1 -or
            (Get-NormalizedDistributionName -Name $names[0]) -cne
                (Get-NormalizedDistributionName -Name ([string]$wheel.distribution)) -or
            [string]$versions[0] -cne [string]$wheel.version) {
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
        $score = Get-WheelCompatibilityScore -Filename $wheelFilename
        $expectedPure = if ($score -eq 200) { "true" } else { "false" }
        $stemParts = $wheelFilename.Substring(0, $wheelFilename.Length - 4).Split("-")
        $filenameTags = [Collections.Generic.HashSet[string]]::new(
            [StringComparer]::Ordinal
        )
        foreach ($python in $stemParts[$stemParts.Count - 3].Split(".")) {
            foreach ($abi in $stemParts[$stemParts.Count - 2].Split(".")) {
                foreach ($platform in $stemParts[$stemParts.Count - 1].Split(".")) {
                    [void]$filenameTags.Add("$python-$abi-$platform")
                }
            }
        }
        $tagSet = [Collections.Generic.HashSet[string]]::new(
            @($tags), [StringComparer]::Ordinal
        )
        if ($wheelVersions.Count -ne 1 -or $wheelVersions[0] -cne "1.0" -or
            $pureValues.Count -ne 1 -or $pureValues[0] -cne $expectedPure -or
            $tags.Count -lt 1 -or @($tags | Where-Object {
                (Get-WheelCompatibilityScore -Filename "x-0-$($_).whl") -lt 0
            }).Count -ne 0 -or $tagSet.Count -ne $filenameTags.Count -or
            @($tagSet | Where-Object { -not $filenameTags.Contains($_) }).Count -ne 0) {
            throw "Wheel WHEEL tags or install-root semantics are incompatible."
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
            $path = Get-TrustedRelativePath -Value ([string]$row.path)
            if (-not $entries.ContainsKey($path) -or -not $recorded.Add($path)) {
                throw "Wheel RECORD contains a missing, duplicate, or colliding path."
            }
            if ($path -ceq $recordPaths[0]) {
                if ([string]$row.hash -or [string]$row.size) {
                    throw "Wheel RECORD self-entry must have empty hash and size."
                }
                continue
            }
            $bytes = Get-ZipEntryBytes -Entry $entries[$path] -MaximumBytes 512MB
            if ([string]$row.hash -cne
                    ("sha256=" + (Get-Base64UrlSha256 -Bytes $bytes)) -or
                [string]$row.size -cne [string]$bytes.Length) {
                throw "Wheel RECORD content hash or size did not verify."
            }
        }

        foreach ($archivePath in @($entries.Keys | Sort-Object -CaseSensitive)) {
            $relative = $archivePath
            $scheme = "root"
            if ($relative -cmatch '^([^/]+\.data)/(purelib|platlib)/(.*)$') {
                $scheme = $Matches[2]
                $relative = Get-TrustedRelativePath -Value $Matches[3]
            } elseif ($relative -cmatch '^[^/]+\.data/(scripts|headers|data)/') {
                throw "Wheel scripts, headers, or prefix data are forbidden."
            }
            $lowerName = [IO.Path]::GetFileName($relative).ToLowerInvariant()
            if ($relative -imatch '(^|/)__pycache__(/|$)' -or
                $lowerName.EndsWith(".pyc") -or $lowerName.EndsWith(".pyo") -or
                $lowerName.EndsWith(".pth") -or $lowerName.EndsWith(".egg-link") -or
                $lowerName.StartsWith("__editable__") -or
                $lowerName -ceq "sitecustomize.py" -or
                $lowerName -ceq "usercustomize.py" -or
                -not $targetOwners.Add($relative)) {
                throw "A wheel startup hook or dependency target collision is forbidden."
            }
            $key = "$wheelFilename`0$archivePath"
            if (-not $dependencyExpected.ContainsKey($key) -or
                -not $dependencyUsed.Add($key)) {
                throw "A wheel member is absent from the committed dependency inventory."
            }
            $expected = $dependencyExpected[$key]
            $digest = Get-ZipEntrySha256 -Entry $entries[$archivePath]
            if ([string]$expected.relative_path -cne $relative -or
                [string]$expected.install_scheme -cne $scheme -or
                [int64]$expected.size -ne [int64]$entries[$archivePath].Length -or
                [string]$expected.sha256 -cne $digest) {
                throw "A wheel member does not match its committed extraction record."
            }
            $dependencyPlan += [pscustomobject]@{
                Entry = $entries[$archivePath]
                Relative = "dependencies/$relative"
                Size = [int64]$expected.size
                Sha256 = [string]$expected.sha256
            }
        }
    }
    if ($dependencyUsed.Count -ne $dependencyExpected.Count -or
        $dependencyPlan.Count -ne $dependencyFiles.Count) {
        throw "The wheel archives do not exactly cover the dependency inventory."
    }

    # All user-controlled source bytes and archive structure have been validated.
    # Destination mutation starts only after this point.
    if ([IO.Directory]::Exists($fixedOfflineRoot) -or
        [IO.File]::Exists($fixedOfflineRoot)) {
        throw "The fixed offline image already exists; refusing replacement."
    }
    Assert-NoReparseAncestry -Path "C:\ProgramData"
    if (-not [IO.Directory]::Exists($fixedApplicationRoot)) {
        [IO.Directory]::CreateDirectory($fixedApplicationRoot) | Out-Null
    }
    if (([IO.File]::GetAttributes($fixedApplicationRoot) -band
        [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "The fixed application root is a reparse point."
    }
    Set-SealedAcl -Path $fixedApplicationRoot -Directory $true
    $applicationRootLease = [Aab4OfflinePromotion.HeldPath]::Open(
        $fixedApplicationRoot, $true
    )
    try { Assert-SealedLease -Lease $applicationRootLease -Directory $true }
    finally { $applicationRootLease.Dispose() }

    $stagingRoot = Join-Path $fixedApplicationRoot (
        ".OfflineCp312V1.staging." + [Guid]::NewGuid().ToString("N")
    )
    if ([IO.Directory]::Exists($stagingRoot) -or [IO.File]::Exists($stagingRoot)) {
        throw "The fresh staging identity unexpectedly exists."
    }
    [IO.Directory]::CreateDirectory($stagingRoot) | Out-Null
    $stagingCreated = $true
    Set-SealedAcl -Path $stagingRoot -Directory $true
    foreach ($directory in @("artifacts", "artifacts/wheels", "runtime", "dependencies")) {
        [void](Ensure-StagingDirectory -Root $stagingRoot -RelativeParent $directory)
    }

    $expectedOutput = [Collections.Generic.Dictionary[string, object]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    foreach ($record in $artifactRecords) {
        $destination = Join-Path $stagingRoot $record.Relative
        [void](Ensure-StagingDirectory -Root $stagingRoot -RelativeParent (
            [IO.Path]::GetDirectoryName($record.Relative)
        ))
        $artifactLeases[$record.Relative].CopyToNewFile($destination)
        $expectedOutput.Add($record.Relative, [pscustomobject]@{
            size = $record.Size; sha256 = $record.Sha256
        })
    }
    foreach ($plan in @($runtimePlan) + @($dependencyPlan)) {
        Copy-ZipEntryToStage -Entry $plan.Entry -StageRoot $stagingRoot `
            -Relative $plan.Relative -ExpectedSize $plan.Size `
            -ExpectedSha256 $plan.Sha256
        $expectedOutput.Add($plan.Relative, [pscustomobject]@{
            size = $plan.Size; sha256 = $plan.Sha256
        })
    }
    $manifestLease.CopyToNewFile((Join-Path $stagingRoot "trusted-manifest.json"))
    $expectedOutput.Add("trusted-manifest.json", [pscustomobject]@{
        size = [int64]$manifestLease.Length; sha256 = $OfflineManifestSha256
    })

    $stageTree = Get-SafeTreeInventory -Root $stagingRoot
    if ($stageTree.Files.Count -ne $expectedOutput.Count) {
        throw "The staged image has an unlisted or missing file."
    }
    foreach ($directory in $stageTree.Directories) {
        Set-SealedAcl -Path $directory -Directory $true
    }
    foreach ($file in $stageTree.Files) {
        Set-SealedAcl -Path $file -Directory $false
    }
    foreach ($directory in $stageTree.Directories) {
        $lease = [Aab4OfflinePromotion.HeldPath]::Open($directory, $true)
        try { Assert-SealedLease -Lease $lease -Directory $true }
        finally { $lease.Dispose() }
    }
    foreach ($file in $stageTree.Files) {
        $prefix = (Get-CanonicalFullPath -Path $stagingRoot) + "\"
        $relative = (Get-CanonicalFullPath -Path $file).Substring($prefix.Length).Replace(
            "\", "/"
        )
        if (-not $expectedOutput.ContainsKey($relative)) {
            throw "The staged image contains an unlisted path."
        }
        $expected = $expectedOutput[$relative]
        $lease = [Aab4OfflinePromotion.HeldPath]::Open($file, $false)
        try {
            Assert-SealedLease -Lease $lease -Directory $false
            if ($lease.Length -ne [int64]$expected.size -or
                $lease.Sha256() -cne [string]$expected.sha256) {
                throw "The sealed staged image changed bytes."
            }
        } finally { $lease.Dispose() }
    }

    [IO.Directory]::Move($stagingRoot, $fixedOfflineRoot)
    $promoted = $true
    $stagingCreated = $false

    $finalTree = Get-SafeTreeInventory -Root $fixedOfflineRoot
    if ($finalTree.Files.Count -ne $expectedOutput.Count) {
        throw "The atomically promoted image has an unlisted or missing file."
    }
    $inventoryLines = [Collections.Generic.List[string]]::new()
    foreach ($directory in $finalTree.Directories) {
        $lease = [Aab4OfflinePromotion.HeldPath]::Open($directory, $true)
        try {
            Assert-SealedLease -Lease $lease -Directory $true
            $root = Get-CanonicalFullPath -Path $fixedOfflineRoot
            if ($lease.FinalPath -ine $root -and
                -not $lease.FinalPath.StartsWith(
                    $root + "\", [StringComparison]::OrdinalIgnoreCase
                )) {
                throw "A promoted directory escaped the fixed root."
            }
        } finally { $lease.Dispose() }
    }
    foreach ($file in $finalTree.Files) {
        $prefix = (Get-CanonicalFullPath -Path $fixedOfflineRoot) + "\"
        $lease = [Aab4OfflinePromotion.HeldPath]::Open($file, $false)
        try {
            Assert-SealedLease -Lease $lease -Directory $false
            if (-not $lease.FinalPath.StartsWith(
                $prefix, [StringComparison]::OrdinalIgnoreCase
            )) {
                throw "A promoted file escaped the fixed root."
            }
            $relative = $lease.FinalPath.Substring($prefix.Length).Replace("\", "/")
            if (-not $expectedOutput.ContainsKey($relative)) {
                throw "The promoted image contains an unlisted path."
            }
            $expected = $expectedOutput[$relative]
            $digest = $lease.Sha256()
            if ($lease.Length -ne [int64]$expected.size -or
                $digest -cne [string]$expected.sha256) {
                throw "The promoted image changed bytes after atomic publication."
            }
            $inventoryLines.Add("$relative`0$($lease.Length)`0$digest")
        } finally { $lease.Dispose() }
    }
    $inventory = $inventoryLines.ToArray()
    [Array]::Sort($inventory, [StringComparer]::Ordinal)
    Write-Output ([ordered]@{
        status = "OFFLINE_CP312_IMAGE_PROMOTED"
        offline_root = $fixedOfflineRoot
        trusted_manifest_path = $trustedManifestPath
        trusted_manifest_sha256 = $OfflineManifestSha256
        requirements_lock_sha256 = $requirementsLockSha256
        python_archive_sha256 = $pythonArchiveSha256
        python_sigstore_sha256 = $pythonSigstoreSha256
        wheel_inventory_sha256 = $wheelInventorySha256
        runtime_inventory_sha256 = $runtimeInventorySha256
        dependency_inventory_sha256 = [string]$document.dependency_inventory_sha256
        wheel_count = $wheels.Count
        runtime_file_count = $runtimeFiles.Count
        dependency_file_count = $dependencyFiles.Count
        promoted_file_count = $inventory.Count
        promoted_inventory_sha256 = Get-Sha256Text -Text ($inventory -join "`n")
        scheduled_principal_sid = $scheduledSid.Value
    } | ConvertTo-Json -Compress)
} catch {
    if ($stagingCreated -and $stagingRoot -and
        [IO.Directory]::Exists($stagingRoot) -and
        (Get-CanonicalFullPath -Path $stagingRoot).StartsWith(
            (Get-CanonicalFullPath -Path $fixedApplicationRoot) +
                "\.OfflineCp312V1.staging.",
            [StringComparison]::OrdinalIgnoreCase
        ) -and
        ([IO.File]::GetAttributes($stagingRoot) -band
            [IO.FileAttributes]::ReparsePoint) -eq 0) {
        [IO.Directory]::Delete($stagingRoot, $true)
    }
    throw
} finally {
    for ($index = $zipArchives.Count - 1; $index -ge 0; $index -= 1) {
        $zipArchives[$index].Dispose()
    }
    for ($index = $leases.Count - 1; $index -ge 0; $index -= 1) {
        $leases[$index].Dispose()
    }
}
