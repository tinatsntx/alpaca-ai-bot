param(
    [Parameter(Mandatory = $true)]
    [ValidateSet(
        "Premarket", "Session", "SessionEnd", "Nightly", "Weekly", "Watchdog",
        "InitializeRuntime", "RecordInstallation"
    )]
    [string]$Task,
    [Parameter(Mandatory = $true)]
    [ValidatePattern("^[0-9a-f]{64}$")]
    [string]$ContractSha256,
    [ValidatePattern("^$|^[0-9a-f]{64}$")]
    [string]$PayloadSha256 = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# This source file is never a scheduled-task action.  The elevated installer
# copies its exact bytes to this administrator-owned directory and seals the
# copy before registering any task.  Scheduled tasks execute only that copy.
$fixedBootstrapRoot = "C:\ProgramData\AlpacaAdaptivePaperV4\BootstrapV1"
$fixedLauncherPath = Join-Path $fixedBootstrapRoot "Invoke-TrustedAutonomyBootstrap.ps1"
$fixedContractPath = Join-Path $fixedBootstrapRoot "runtime-contract.json"
if (-not [IO.Path]::GetFullPath($PSScriptRoot).Equals(
    [IO.Path]::GetFullPath($fixedBootstrapRoot),
    [StringComparison]::OrdinalIgnoreCase
)) {
    throw "The trusted autonomy bootstrap is outside its fixed installation root."
}

$boundarySource = @'
using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.AccessControl;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text;
using Microsoft.Win32.SafeHandles;

public sealed class TrustedBoundaryLease : IDisposable
{
    private const uint FileReadData = 0x0001;
    private const uint FileReadAttributes = 0x0080;
    private const uint ReadControl = 0x00020000;
    private const uint FileFlagBackupSemantics = 0x02000000;
    private const uint FileFlagOpenReparsePoint = 0x00200000;
    private const uint OpenExisting = 3;
    private const uint FileAttributeReparsePoint = 0x00000400;
    private const uint FileTypeDisk = 0x0001;
    private const uint FileShareRead = 0x00000001;
    private const uint FileShareWrite = 0x00000002;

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
        string fileName,
        uint desiredAccess,
        uint shareMode,
        IntPtr securityAttributes,
        uint creationDisposition,
        uint flagsAndAttributes,
        IntPtr templateFile);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetFileInformationByHandle(
        SafeFileHandle handle,
        out ByHandleFileInformation information);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern uint GetFinalPathNameByHandle(
        SafeFileHandle handle,
        StringBuilder path,
        uint pathLength,
        uint flags);

    private readonly SafeFileHandle handle;
    private readonly string expectedPath;
    private readonly bool isDirectory;
    private readonly string expectedSha256;
    private readonly long expectedSize;
    private readonly uint volumeSerialNumber;
    private readonly ulong fileIndex;

    private TrustedBoundaryLease(
        SafeFileHandle value,
        string path,
        bool directory,
        string sha256,
        long size,
        ByHandleFileInformation information)
    {
        handle = value;
        expectedPath = path;
        isDirectory = directory;
        expectedSha256 = sha256 ?? "";
        expectedSize = size;
        volumeSerialNumber = information.VolumeSerialNumber;
        fileIndex = ((ulong)information.FileIndexHigh << 32) | information.FileIndexLow;
    }

    private static string CanonicalPath(string value)
    {
        string path = value;
        if (path.StartsWith(@"\\?\UNC\", StringComparison.OrdinalIgnoreCase))
            path = @"\\" + path.Substring(8);
        else if (path.StartsWith(@"\\?\", StringComparison.OrdinalIgnoreCase))
            path = path.Substring(4);
        return Path.GetFullPath(path).TrimEnd(Path.DirectorySeparatorChar);
    }

    private static string FinalPath(SafeFileHandle value)
    {
        StringBuilder buffer = new StringBuilder(512);
        uint length = GetFinalPathNameByHandle(value, buffer, (uint)buffer.Capacity, 0);
        if (length == 0) throw new IOException("A final boundary path could not be resolved.");
        if (length >= buffer.Capacity)
        {
            buffer = new StringBuilder(checked((int)length + 1));
            length = GetFinalPathNameByHandle(value, buffer, (uint)buffer.Capacity, 0);
            if (length == 0 || length >= buffer.Capacity)
                throw new IOException("A final boundary path was truncated.");
        }
        return CanonicalPath(buffer.ToString());
    }

    private static ByHandleFileInformation Information(SafeFileHandle value)
    {
        ByHandleFileInformation information;
        if (!GetFileInformationByHandle(value, out information))
            throw new IOException("Boundary identity could not be read.");
        return information;
    }

    private static string HashFromHandle(SafeFileHandle value)
    {
        using (SafeFileHandle borrowed = new SafeFileHandle(value.DangerousGetHandle(), false))
        using (FileStream stream = new FileStream(borrowed, FileAccess.Read, 65536, false))
        using (SHA256 sha = SHA256.Create())
        {
            stream.Position = 0;
            byte[] digest = sha.ComputeHash(stream);
            StringBuilder text = new StringBuilder(64);
            foreach (byte item in digest) text.Append(item.ToString("x2"));
            return text.ToString();
        }
    }

    private static void RequireBootstrapAcl(string path, bool directory, string currentSid)
    {
        FileSystemSecurity acl = directory
            ? (FileSystemSecurity)Directory.GetAccessControl(path, AccessControlSections.Access | AccessControlSections.Owner)
            : (FileSystemSecurity)File.GetAccessControl(path, AccessControlSections.Access | AccessControlSections.Owner);
        SecurityIdentifier administrators = new SecurityIdentifier("S-1-5-32-544");
        SecurityIdentifier system = new SecurityIdentifier("S-1-5-18");
        SecurityIdentifier current = new SecurityIdentifier(currentSid);
        if (!acl.AreAccessRulesProtected || !acl.GetOwner(typeof(SecurityIdentifier)).Equals(administrators))
            throw new UnauthorizedAccessException("The bootstrap owner or inheritance contract is invalid.");
        Dictionary<string, FileSystemRights> rights = new Dictionary<string, FileSystemRights>(StringComparer.OrdinalIgnoreCase);
        foreach (FileSystemAccessRule rule in acl.GetAccessRules(true, true, typeof(SecurityIdentifier)))
        {
            string sid = ((SecurityIdentifier)rule.IdentityReference).Value;
            if (rule.IsInherited || rule.AccessControlType != AccessControlType.Allow || rights.ContainsKey(sid))
                throw new UnauthorizedAccessException("The bootstrap DACL is not exact.");
            rights.Add(sid, rule.FileSystemRights);
        }
        if (rights.Count != 3 || !rights.ContainsKey(system.Value) || !rights.ContainsKey(administrators.Value) || !rights.ContainsKey(current.Value))
            throw new UnauthorizedAccessException("The bootstrap DACL principal set is invalid.");
        if ((rights[system.Value] & FileSystemRights.FullControl) != FileSystemRights.FullControl ||
            (rights[administrators.Value] & FileSystemRights.FullControl) != FileSystemRights.FullControl)
            throw new UnauthorizedAccessException("The bootstrap administrative rights are invalid.");
        FileSystemRights forbidden = FileSystemRights.Write | FileSystemRights.Delete | FileSystemRights.ChangePermissions | FileSystemRights.TakeOwnership;
        if ((rights[current.Value] & forbidden) != 0 ||
            (rights[current.Value] & FileSystemRights.ReadAndExecute) != FileSystemRights.ReadAndExecute)
            throw new UnauthorizedAccessException("The scheduled principal can mutate the bootstrap trust root.");
    }

    private static void RequirePrivateAcl(string path, bool directory, string currentSid)
    {
        FileSystemSecurity acl = directory
            ? (FileSystemSecurity)Directory.GetAccessControl(path, AccessControlSections.Access | AccessControlSections.Owner)
            : (FileSystemSecurity)File.GetAccessControl(path, AccessControlSections.Access | AccessControlSections.Owner);
        SecurityIdentifier current = new SecurityIdentifier(currentSid);
        HashSet<string> expected = new HashSet<string>(StringComparer.OrdinalIgnoreCase) {
            current.Value, "S-1-5-18", "S-1-5-32-544"
        };
        if (!acl.AreAccessRulesProtected || !acl.GetOwner(typeof(SecurityIdentifier)).Equals(current))
            throw new UnauthorizedAccessException("A private boundary owner or inheritance contract is invalid.");
        HashSet<string> observed = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (FileSystemAccessRule rule in acl.GetAccessRules(true, true, typeof(SecurityIdentifier)))
        {
            string sid = ((SecurityIdentifier)rule.IdentityReference).Value;
            if (rule.IsInherited || rule.AccessControlType != AccessControlType.Allow || !expected.Contains(sid) || !observed.Add(sid) ||
                (rule.FileSystemRights & FileSystemRights.FullControl) != FileSystemRights.FullControl)
                throw new UnauthorizedAccessException("A private boundary DACL is not exact.");
        }
        if (!observed.SetEquals(expected))
            throw new UnauthorizedAccessException("A private boundary DACL principal set is invalid.");
    }

    public static TrustedBoundaryLease Open(
        string path,
        bool directory,
        bool mutable,
        bool bootstrapAcl,
        string expectedHash,
        string currentSid)
    {
        return OpenCore(path, directory, mutable, bootstrapAcl, expectedHash, -1, currentSid, false);
    }

    public static TrustedBoundaryLease OpenBootstrapFile(
        string path, long size, string expectedHash, string currentSid)
    {
        return OpenCore(path, false, false, true, expectedHash, size, currentSid, false);
    }

    public static TrustedBoundaryLease OpenOsFile(string path, string expectedHash)
    {
        return OpenCore(path, false, false, false, expectedHash, -1, "", true);
    }

    private static TrustedBoundaryLease OpenCore(
        string path,
        bool directory,
        bool mutable,
        bool bootstrapAcl,
        string expectedHash,
        long requiredSize,
        string currentSid,
        bool osOwned)
    {
        string canonical = CanonicalPath(path);
        uint desired = FileReadAttributes | ReadControl;
        if (!directory && !String.IsNullOrEmpty(expectedHash)) desired |= FileReadData;
        uint share = FileShareRead | (mutable ? FileShareWrite : 0u);
        uint flags = FileFlagOpenReparsePoint | (directory ? FileFlagBackupSemantics : 0u);
        SafeFileHandle value = CreateFile(canonical, desired, share, IntPtr.Zero, OpenExisting, flags, IntPtr.Zero);
        if (value.IsInvalid) throw new IOException("A required boundary target could not be locked.");
        try
        {
            ByHandleFileInformation information = Information(value);
            if ((information.FileAttributes & FileAttributeReparsePoint) != 0)
                throw new IOException("A reparse point is forbidden on the trusted boundary.");
            bool observedDirectory = (information.FileAttributes & 0x10) != 0;
            if (observedDirectory != directory)
                throw new IOException("A trusted boundary target has the wrong type.");
            if (!CanonicalPath(FinalPath(value)).Equals(canonical, StringComparison.OrdinalIgnoreCase))
                throw new IOException("A trusted boundary final path escaped its expected identity.");
            if (!directory && !mutable && information.NumberOfLinks != 1)
                throw new IOException("Hard-linked immutable launch content is forbidden.");
            ulong observedSize = ((ulong)information.FileSizeHigh << 32) | information.FileSizeLow;
            if (!directory && requiredSize >= 0 && observedSize != (ulong)requiredSize)
                throw new IOException("An immutable launch target failed its exact size contract.");
            if (!osOwned)
            {
                if (bootstrapAcl) RequireBootstrapAcl(canonical, directory, currentSid);
                else RequirePrivateAcl(canonical, directory, currentSid);
            }
            if (!String.IsNullOrEmpty(expectedHash) && !HashFromHandle(value).Equals(expectedHash, StringComparison.Ordinal))
                throw new IOException("An immutable launch target failed its exact SHA-256 contract.");
            return new TrustedBoundaryLease(
                value, canonical, directory, expectedHash, requiredSize, information);
        }
        catch
        {
            value.Dispose();
            throw;
        }
    }

    public byte[] ReadAllBytes()
    {
        if (isDirectory) throw new InvalidOperationException("A directory has no document bytes.");
        using (SafeFileHandle borrowed = new SafeFileHandle(handle.DangerousGetHandle(), false))
        using (FileStream stream = new FileStream(borrowed, FileAccess.Read, 65536, false))
        using (MemoryStream output = new MemoryStream())
        {
            stream.Position = 0;
            stream.CopyTo(output);
            return output.ToArray();
        }
    }

    private void RevalidateCore(bool verifyContent)
    {
        ByHandleFileInformation information = Information(handle);
        ulong currentIndex = ((ulong)information.FileIndexHigh << 32) | information.FileIndexLow;
        if (information.VolumeSerialNumber != volumeSerialNumber || currentIndex != fileIndex ||
            (information.FileAttributes & FileAttributeReparsePoint) != 0 ||
            !FinalPath(handle).Equals(expectedPath, StringComparison.OrdinalIgnoreCase))
            throw new IOException("A locked boundary identity changed before launch.");
        ulong observedSize = ((ulong)information.FileSizeHigh << 32) | information.FileSizeLow;
        if (!isDirectory && expectedSize >= 0 && observedSize != (ulong)expectedSize)
            throw new IOException("A locked immutable target changed size before launch.");
        if (verifyContent && !String.IsNullOrEmpty(expectedSha256) && !HashFromHandle(handle).Equals(expectedSha256, StringComparison.Ordinal))
            throw new IOException("A locked immutable target changed before launch.");
    }

    public void Revalidate() { RevalidateCore(true); }

    public void RevalidateIdentityAndSize() { RevalidateCore(false); }

    public void Dispose() { handle.Dispose(); }
}
'@

Add-Type -TypeDefinition $boundarySource -Language CSharp

function Get-ExactFileSha256 {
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

function Get-ExactTextSha256 {
    param([Parameter(Mandatory = $true)][string]$Text)
    $provider = [Security.Cryptography.SHA256]::Create()
    try {
        return ([BitConverter]::ToString($provider.ComputeHash(
            [Text.Encoding]::UTF8.GetBytes($Text)
        ))).Replace("-", "").ToLowerInvariant()
    } finally {
        $provider.Dispose()
    }
}

function Get-ExactRelativeChildPath {
    param(
        [Parameter(Mandatory = $true)][string]$Root,
        [Parameter(Mandatory = $true)][string]$Path
    )
    $rootPath = [IO.Path]::GetFullPath($Root).TrimEnd("\") + "\"
    $childPath = [IO.Path]::GetFullPath($Path)
    if (-not $childPath.StartsWith($rootPath, [StringComparison]::OrdinalIgnoreCase)) {
        throw "A protected runtime member escaped its fixed root."
    }
    return $childPath.Substring($rootPath.Length).Replace("\", "/")
}

function Assert-ExactBootstrapRootInventory {
    param(
        [Parameter(Mandatory = $true)][string]$Root,
        [Parameter(Mandatory = $true)][object[]]$ContractEntries,
        [Parameter(Mandatory = $true)][string]$ContractSha256
    )
    $fixed = [Collections.Generic.Dictionary[string, string]]::new(
        [StringComparer]::Ordinal
    )
    $fixed.Add("Python312V1", "DIRECTORY")
    $fixed.Add("SourceV1", "DIRECTORY")
    $fixed.Add("VerifiedPythonEntrypoint.py", "IMMUTABLE_FILE")
    $fixed.Add("dependency-entries.json", "IMMUTABLE_FILE")
    $fixed.Add("Invoke-TrustedAutonomyBootstrap.ps1", "IMMUTABLE_FILE")
    $fixed.Add("Launch-TrustedAutonomy.cmd", "IMMUTABLE_FILE")
    $fixed.Add("python-image-inventory.json", "IMMUTABLE_FILE")
    $fixed.Add("runtime-contract.json", "IMMUTABLE_FILE")
    $fixed.Add("verified-source-map.json", "IMMUTABLE_FILE")
    if ($ContractEntries.Count -ne $fixed.Count -or
        $ContractSha256 -cnotmatch '^[0-9a-f]{64}$') {
        throw "The bootstrap root inventory header is invalid."
    }
    $contractNames = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    $contractLines = [Collections.Generic.List[string]]::new()
    foreach ($record in $ContractEntries) {
        $name = [string]$record.name
        $kind = [string]$record.kind
        if (-not $contractNames.Add($name) -or -not $fixed.ContainsKey($name) -or
            [string]$fixed[$name] -cne $kind) {
            throw "The bootstrap root contract allowlist is invalid."
        }
        $contractLines.Add("$kind`0$name")
    }
    $contractLineArray = [string[]]$contractLines
    [Array]::Sort($contractLineArray, [StringComparer]::Ordinal)
    if ((Get-ExactTextSha256 -Text ($contractLineArray -join "`n")) -cne
        $ContractSha256) {
        throw "The bootstrap root contract allowlist digest changed."
    }
    $observedNames = [Collections.Generic.HashSet[string]]::new(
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
            -not $observedNames.Add($name) -or -not $fixed.ContainsKey($name) -or
            [string]$fixed[$name] -cne $kind) {
            throw "The bootstrap root contains an unexpected or aliased entry."
        }
    }
    if ($observedNames.Count -ne $fixed.Count) {
        throw "The bootstrap root entry set is incomplete."
    }
}

$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$currentSid = $identity.User.Value
$leases = [Collections.Generic.List[IDisposable]]::new()
try {
    # The first bytes read are already administrator-owned and non-writable by
    # the scheduled principal.  These leases remain open until the child exits.
    $launcherLease = [TrustedBoundaryLease]::Open(
        $fixedLauncherPath, $false, $false, $true, "", $currentSid
    )
    $leases.Add($launcherLease)
    $contractLease = [TrustedBoundaryLease]::Open(
        $fixedContractPath, $false, $false, $true, $ContractSha256, $currentSid
    )
    $leases.Add($contractLease)
    $contractBytes = $contractLease.ReadAllBytes()
    if ($contractBytes.Length -gt 4MB) {
        throw "The trusted autonomy contract exceeded its fixed byte bound."
    }
    $contract = [Text.Encoding]::UTF8.GetString($contractBytes) | ConvertFrom-Json
    if ([int]$contract.schema_version -ne 2 -or
        [string]$contract.contract_type -cne "AAB4_WINDOWS_PREPYTHON_CONTRACT_V2" -or
        [string]$contract.current_user_sid -cne $currentSid -or
        [string]$contract.bootstrap_root -ine $fixedBootstrapRoot) {
        throw "The trusted autonomy contract header is invalid."
    }
    $targets = @($contract.targets)
    if ($targets.Count -lt 1 -or $targets.Count -gt 8192 -or
        [int]$contract.target_count -ne $targets.Count) {
        throw "The trusted autonomy target count is outside its fixed bound."
    }
    $seen = [Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    $leaseByPath = @{}
    $dependencyTargetRecords = [Collections.Generic.List[object]]::new()
    $dependencyTargetLeases = [Collections.Generic.HashSet[TrustedBoundaryLease]]::new()
    foreach ($target in $targets) {
        $path = [IO.Path]::GetFullPath([string]$target.path)
        if (-not $seen.Add($path)) {
            throw "The trusted autonomy contract contains a duplicate target."
        }
        $kind = [string]$target.kind
        if (@(
            "IMMUTABLE_FILE", "MUTABLE_FILE", "PRIVATE_DIRECTORY",
            "BOOTSTRAP_IMMUTABLE_FILE", "BOOTSTRAP_DIRECTORY",
            "BOOTSTRAP_DEPENDENCY_FILE", "OS_IMMUTABLE_FILE"
        ) -notcontains $kind) {
            throw "The trusted autonomy contract contains an unknown target kind."
        }
        $isDirectory = $kind -in @("PRIVATE_DIRECTORY", "BOOTSTRAP_DIRECTORY")
        $isMutable = $kind -in @("MUTABLE_FILE", "PRIVATE_DIRECTORY")
        $bootstrapAcl = $kind -in @(
            "BOOTSTRAP_IMMUTABLE_FILE", "BOOTSTRAP_DIRECTORY",
            "BOOTSTRAP_DEPENDENCY_FILE"
        )
        $immutable = $kind -in @(
            "IMMUTABLE_FILE", "BOOTSTRAP_IMMUTABLE_FILE",
            "BOOTSTRAP_DEPENDENCY_FILE", "OS_IMMUTABLE_FILE"
        )
        $sha256 = if ($immutable) { [string]$target.sha256 } else { "" }
        if ($immutable -and $sha256 -cnotmatch "^[0-9a-f]{64}$") {
            throw "An immutable target digest is invalid."
        }
        $lease = if ($kind -ceq "BOOTSTRAP_DEPENDENCY_FILE") {
            if ([int64]$target.size -lt 0) {
                throw "A dependency target size is invalid."
            }
            [TrustedBoundaryLease]::OpenBootstrapFile(
                $path, [int64]$target.size, $sha256, $currentSid
            )
        } elseif ($kind -eq "OS_IMMUTABLE_FILE") {
            [TrustedBoundaryLease]::OpenOsFile($path, $sha256)
        } else {
            [TrustedBoundaryLease]::Open(
                $path, $isDirectory, $isMutable, $bootstrapAcl, $sha256, $currentSid
            )
        }
        $leases.Add($lease)
        $leaseByPath[$path] = $lease
        if ($kind -ceq "BOOTSTRAP_DEPENDENCY_FILE") {
            $dependencyTargetRecords.Add($target)
            [void]$dependencyTargetLeases.Add($lease)
        }
    }
    if ($dependencyTargetRecords.Count -ne 5925 -or
        [int]$contract.trusted_dependency_file_count -ne 5925) {
        throw "The exact dependency target count changed."
    }
    if ([int]$contract.bootstrap_root_entry_count -ne 9) {
        throw "The bootstrap root inventory count changed."
    }
    Assert-ExactBootstrapRootInventory -Root $fixedBootstrapRoot `
        -ContractEntries @($contract.bootstrap_root_entries) `
        -ContractSha256 ([string]$contract.bootstrap_root_inventory_sha256)

    # Session-buffer filenames are derived from the independently verified
    # official-session checksum and therefore do not exist at installation.
    # Historical date directories are cold evidence and are never enumerated
    # on this boundary.  Inspect only today's exact New York session directory,
    # then hold its database/sidecars without delete sharing for the child.
    $bufferRoot = [IO.Path]::GetFullPath([string]$contract.mutable_buffer_root)
    if (-not $seen.Contains($bufferRoot)) {
        throw "The mutable buffer root is outside the locked contract."
    }
    $newYork = [TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
    $activeSessionDate = [TimeZoneInfo]::ConvertTime(
        [DateTimeOffset]::UtcNow,
        $newYork
    ).ToString("yyyy-MM-dd")
    $sessionDirectory = Join-Path $bufferRoot $activeSessionDate
    if ([IO.Directory]::Exists($sessionDirectory)) {
        $sessionLease = [TrustedBoundaryLease]::Open(
            $sessionDirectory, $true, $true, $false, "", $currentSid
        )
        $leases.Add($sessionLease)
        $bufferFiles = @([IO.Directory]::GetFileSystemEntries($sessionDirectory))
        if ($bufferFiles.Count -gt 64) {
            throw "The bounded active session-buffer file count was exceeded."
        }
        foreach ($bufferFile in $bufferFiles) {
            if (-not [IO.File]::Exists($bufferFile) -or
                [IO.Path]::GetFileName($bufferFile) -cnotmatch
                    "^[0-9a-f]{64}\.sqlite3(?:-(?:wal|shm|journal))?$") {
                throw "An active session-buffer entry has an invalid fixed identity."
            }
            $bufferLease = [TrustedBoundaryLease]::Open(
                $bufferFile, $false, $true, $false, "", $currentSid
            )
            $leases.Add($bufferLease)
        }
    } elseif ([IO.File]::Exists($sessionDirectory)) {
        throw "The active session-buffer parent has the wrong type."
    }

    $repositoryRoot = [IO.Path]::GetFullPath([string]$contract.repository_root)
    $stateRoot = [IO.Path]::GetFullPath([string]$contract.state_root)
    $trustedPython = [IO.Path]::GetFullPath([string]$contract.trusted_python_path)
    $trustedEntrypoint = [IO.Path]::GetFullPath([string]$contract.trusted_entrypoint_path)
    $trustedStdlib = [IO.Path]::GetFullPath([string]$contract.trusted_stdlib_root)
    $trustedDllRoot = [IO.Path]::GetFullPath([string]$contract.trusted_dll_root)
    $trustedSitePackages = [IO.Path]::GetFullPath(
        [string]$contract.trusted_site_packages_root
    )
    $trustedSourceRoot = [IO.Path]::GetFullPath([string]$contract.trusted_source_root)
    $trustedSourceMap = [IO.Path]::GetFullPath([string]$contract.trusted_source_map_path)
    $trustedDependencyEntries = [IO.Path]::GetFullPath(
        [string]$contract.trusted_dependency_entries_path
    )
    $trustedImageInventory = [IO.Path]::GetFullPath(
        [string]$contract.trusted_image_inventory_path
    )
    foreach ($protectedPath in @(
        $trustedPython, $trustedEntrypoint, $trustedStdlib, $trustedDllRoot,
        $trustedSitePackages, $trustedSourceRoot, $trustedSourceMap,
        $trustedDependencyEntries, $trustedImageInventory
    )) {
        if (-not $seen.Contains($protectedPath)) {
            throw "The protected Python import closure is outside the locked contract."
        }
    }
    if (((@($contract.python_isolated_flags)) -join "`0") -cne "-I`0-S`0-B" -or
        ((@($contract.allowed_entry_ids)) -join "`0") -cne
            "AUTONOMY_SERVICE`0DYNAMIC_COHORT_CAPTURE`0LIVE_DASHBOARD") {
        throw "The isolated Python entry contract is invalid."
    }
    foreach ($digest in @(
        [string]$contract.trusted_python_sha256,
        [string]$contract.trusted_entrypoint_sha256,
        [string]$contract.trusted_source_map_sha256,
        [string]$contract.trusted_dependency_entries_sha256,
        [string]$contract.trusted_image_inventory_sha256,
        [string]$contract.native_cmd_sha256,
        [string]$contract.system_powershell_sha256,
        [string]$contract.native_launcher_sha256
    )) {
        if ($digest -cnotmatch "^[0-9a-f]{64}$") {
            throw "A protected launch digest is invalid."
        }
    }

    $inventoryBytes = $leaseByPath[$trustedImageInventory].ReadAllBytes()
    if ($inventoryBytes.Length -lt 1 -or $inventoryBytes.Length -gt 32MB) {
        throw "The protected Python inventory exceeded its fixed byte bound."
    }
    $inventory = [Text.Encoding]::UTF8.GetString($inventoryBytes) | ConvertFrom-Json
    if ([int]$inventory.schema_version -ne 2 -or
        [string]$inventory.inventory_type -cne "AAB4_PROTECTED_PYTHON_IMAGE_V2" -or
        [IO.Path]::GetFullPath([string]$inventory.runtime_root) -ine $trustedDllRoot -or
        [IO.Path]::GetFullPath([string]$inventory.dependency_root) -ine
            $trustedSitePackages -or
        [int]$inventory.runtime_file_count -ne 35 -or
        [int]$contract.trusted_runtime_file_count -ne 35 -or
        [int]$inventory.dependency_file_count -ne 5925 -or
        [string]$inventory.runtime_inventory_sha256 -cne
            [string]$contract.trusted_runtime_inventory_sha256 -or
        [string]$inventory.dependency_content_inventory_sha256 -cne
            [string]$contract.trusted_dependency_content_inventory_sha256) {
        throw "The protected pre-Python runtime inventory header is invalid."
    }
    $runtimeRecords = @(@($inventory.files) | Where-Object {
        [string]$_.scope -ceq "runtime"
    })
    if ($runtimeRecords.Count -ne 35) {
        throw "The protected pre-Python runtime file count changed."
    }
    $runtimeNames = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    $runtimeLines = @()
    foreach ($record in $runtimeRecords) {
        $relativeInput = [string]$record.relative_path
        $relative = $relativeInput.Replace("\", "/")
        if ($relativeInput -cne $relative -or -not $relative -or
            $relative.StartsWith("/") -or
            $relative -match '(^|/)\.\.(/|$)' -or
            $relative -match '[:\x00]' -or
            [string]$record.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            [int64]$record.size -lt 0 -or -not $runtimeNames.Add($relative)) {
            throw "A protected runtime member identity is invalid."
        }
        $runtimePath = [IO.Path]::GetFullPath((Join-Path $trustedDllRoot $relative))
        if ((Get-ExactRelativeChildPath -Root $trustedDllRoot -Path $runtimePath) -cne
            $relative) {
            throw "A protected runtime member path is not canonical."
        }
        $runtimeLease = [TrustedBoundaryLease]::OpenBootstrapFile(
            $runtimePath, [int64]$record.size, [string]$record.sha256, $currentSid
        )
        $leases.Add($runtimeLease)
        $runtimeLines += "$relative`0$([int64]$record.size)`0$([string]$record.sha256)"
    }
    $observedRuntimeNames = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    $dependencyPrefix = $trustedSitePackages.TrimEnd("\") + "\"
    foreach ($runtimeFile in [IO.Directory]::GetFiles(
        $trustedDllRoot, "*", [IO.SearchOption]::AllDirectories
    )) {
        $runtimeFullPath = [IO.Path]::GetFullPath($runtimeFile)
        if ($runtimeFullPath.StartsWith(
            $dependencyPrefix, [StringComparison]::OrdinalIgnoreCase
        )) { continue }
        [void]$observedRuntimeNames.Add(
            (Get-ExactRelativeChildPath -Root $trustedDllRoot -Path $runtimeFullPath)
        )
    }
    $runtimeLineArray = [string[]]$runtimeLines
    [Array]::Sort($runtimeLineArray, [StringComparer]::Ordinal)
    if (-not $observedRuntimeNames.SetEquals($runtimeNames) -or
        (Get-ExactTextSha256 -Text ($runtimeLineArray -join "`n")) -cne
            [string]$inventory.runtime_inventory_sha256) {
        throw "The protected pre-Python runtime inventory changed."
    }

    # Every dependency file is an explicit contract target.  Each no-write,
    # no-delete lease was acquired above and remains held until the phase child
    # exits, closing the post-proof replacement seam before any Python import.
    $dependencyTargetsByRelative = [Collections.Generic.Dictionary[string, object]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    $dependencyTargetLines = [Collections.Generic.List[string]]::new()
    foreach ($target in $dependencyTargetRecords) {
        $relativeInput = [string]$target.relative_path
        $relative = $relativeInput.Replace("\", "/")
        $dependencyPath = [IO.Path]::GetFullPath((
            Join-Path $trustedSitePackages $relative
        ))
        if ($relativeInput -cne $relative -or -not $relative -or
            $relative.StartsWith("/") -or
            $relative -match '(^|/)\.\.(/|$)' -or
            $relative -match '[:\x00]' -or
            [string]$target.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            [int64]$target.size -lt 0 -or
            (Get-ExactRelativeChildPath `
                -Root $trustedSitePackages -Path $dependencyPath) -cne $relative -or
            [IO.Path]::GetFullPath([string]$target.path) -ine $dependencyPath -or
            $dependencyTargetsByRelative.ContainsKey($relative)) {
            throw "A protected dependency target identity is invalid."
        }
        $dependencyTargetsByRelative.Add($relative, $target)
        $dependencyTargetLines.Add(
            "$relative`0$([int64]$target.size)`0$([string]$target.sha256)"
        )
    }
    $dependencyRecords = @(@($inventory.files) | Where-Object {
        [string]$_.scope -ceq "dependency"
    })
    if ($dependencyRecords.Count -ne [int]$inventory.dependency_file_count) {
        throw "The protected dependency inventory count changed."
    }
    $dependencyNames = [Collections.Generic.HashSet[string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    $dependencyLines = [Collections.Generic.List[string]]::new()
    foreach ($record in $dependencyRecords) {
        $relativeInput = [string]$record.relative_path
        $relative = $relativeInput.Replace("\", "/")
        if ($relativeInput -cne $relative -or -not $relative -or
            $relative.StartsWith("/") -or
            $relative -match '(^|/)\.\.(/|$)' -or
            $relative -match '[:\x00]' -or
            [string]$record.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            [int64]$record.size -lt 0 -or -not $dependencyNames.Add($relative)) {
            throw "A protected dependency inventory identity is invalid."
        }
        $target = $dependencyTargetsByRelative[$relative]
        if ($null -eq $target -or
            [int64]$target.size -ne [int64]$record.size -or
            [string]$target.sha256 -cne [string]$record.sha256) {
            throw "A protected dependency target differs from its inventory."
        }
        $dependencyLines.Add(
            "$relative`0$([int64]$record.size)`0$([string]$record.sha256)"
        )
    }
    $dependencyTargetArray = [string[]]$dependencyTargetLines
    $dependencyLineArray = [string[]]$dependencyLines
    [Array]::Sort($dependencyTargetArray, [StringComparer]::Ordinal)
    [Array]::Sort($dependencyLineArray, [StringComparer]::Ordinal)
    $expectedDependencyDigest = [string]$inventory.dependency_content_inventory_sha256
    if (-not $dependencyNames.SetEquals($dependencyTargetsByRelative.Keys) -or
        (Get-ExactTextSha256 -Text ($dependencyTargetArray -join "`n")) -cne
            $expectedDependencyDigest -or
        (Get-ExactTextSha256 -Text ($dependencyLineArray -join "`n")) -cne
            $expectedDependencyDigest) {
        throw "The protected dependency target set or aggregate changed."
    }

    $systemPowerShell = [IO.Path]::GetFullPath([string]$contract.system_powershell_path)
    $nativeCmd = [IO.Path]::GetFullPath([string]$contract.native_cmd_path)
    $systemDirectory = [IO.Path]::GetDirectoryName($nativeCmd)
    if ([IO.Path]::GetFileName($nativeCmd) -ine "cmd.exe" -or
        [IO.Path]::GetFileName($systemPowerShell) -ine "powershell.exe" -or
        -not [IO.File]::Exists($nativeCmd) -or -not [IO.File]::Exists($systemPowerShell)) {
        throw "The OS-owned native launch boundary is invalid."
    }
    if ((Get-ExactFileSha256 -Path $nativeCmd) -cne [string]$contract.native_cmd_sha256 -or
        (Get-ExactFileSha256 -Path $systemPowerShell) -cne
            [string]$contract.system_powershell_sha256) {
        throw "An OS-owned launch image failed its exact digest contract."
    }

    $payloadArguments = @()
    if ($Task -eq "InitializeRuntime") {
        if ($PayloadSha256) { throw "The initialization action forbids a payload." }
        $entryId = "AUTONOMY_SERVICE"
        $payloadArguments = @(
            "--state-root", $stateRoot, "initialize-windows-runtime-boundary"
        )
        $wrapperPath = $null
    } elseif ($Task -eq "RecordInstallation") {
        if ($PayloadSha256 -cnotmatch "^[0-9a-f]{64}$") {
            throw "The installation receipt payload digest is required."
        }
        $manifestPath = [IO.Path]::GetFullPath([string]$contract.installation_manifest_path)
        if (-not $seen.Contains($manifestPath)) {
            throw "The installation receipt payload is outside the locked contract."
        }
        $manifestLease = [TrustedBoundaryLease]::Open(
            $manifestPath, $false, $false, $false, $PayloadSha256, $currentSid
        )
        $leases.Add($manifestLease)
        $entryId = "AUTONOMY_SERVICE"
        $payloadArguments = @(
            "--state-root", $stateRoot,
            "record-tasks-installed", "--manifest", $manifestPath
        )
        $wrapperPath = $null
    } else {
        if ($PayloadSha256) { throw "Scheduled phases forbid an installer payload." }
        $wrapperRelative = [string]$contract.phase_wrappers.$Task
        if (-not $wrapperRelative -or
            $wrapperRelative -match "(^|[\\/])\.\.([\\/]|$)" -or
            [IO.Path]::IsPathRooted($wrapperRelative)) {
            throw "The trusted phase mapping is invalid."
        }
        $wrapperPath = [IO.Path]::GetFullPath((Join-Path $repositoryRoot $wrapperRelative))
        if (-not $seen.Contains($wrapperPath)) {
            throw "The selected wrapper is not part of the locked immutable contract."
        }
    }
    foreach ($lease in $leases) {
        if ($lease -is [TrustedBoundaryLease]) {
            if ($dependencyTargetLeases.Contains($lease)) {
                $lease.RevalidateIdentityAndSize()
            } else {
                $lease.Revalidate()
            }
        }
    }

    # Do not inherit Python startup or command-resolution overrides from an
    # interactive account.  The exact application and wrapper paths are used.
    foreach ($name in @(
        "PYTHONHOME", "PYTHONPATH", "PYTHONSTARTUP", "PYTHONINSPECT",
        "PYTHONUSERBASE", "PYTHONWARNINGS", "PYTHONBREAKPOINT",
        "PYTHONPROFILEIMPORTTIME", "PATHEXT", "PSModulePath",
        "COR_ENABLE_PROFILING", "COR_PROFILER", "COR_PROFILER_PATH",
        "COR_PROFILER_PATH_32", "COR_PROFILER_PATH_64",
        "CORECLR_ENABLE_PROFILING", "CORECLR_PROFILER",
        "CORECLR_PROFILER_PATH", "CORECLR_PROFILER_PATH_32",
        "CORECLR_PROFILER_PATH_64", "DOTNET_STARTUP_HOOKS",
        "COMPLUS_EnableDiagnostics", "COMPLUS_ProfAPI_ProfilerCompatibilitySetting",
        "COMPLUS_OnlyUseLatestCLR"
    )) {
        [Environment]::SetEnvironmentVariable($name, $null, "Process")
    }
    [Environment]::SetEnvironmentVariable(
        "PATH",
        $systemDirectory,
        "Process"
    )
    $trustedEnvironment = @{
        AAB4_TRUSTED_BOUNDARY_V1 = $ContractSha256
        AAB4_TRUSTED_PYTHON = $trustedPython
        AAB4_TRUSTED_ENTRYPOINT = $trustedEntrypoint
        AAB4_TRUSTED_STDLIB = $trustedStdlib
        AAB4_TRUSTED_DLLS = $trustedDllRoot
        AAB4_TRUSTED_SITE_PACKAGES = $trustedSitePackages
        AAB4_TRUSTED_SOURCE_ROOT = $trustedSourceRoot
        AAB4_TRUSTED_SOURCE_MAP = $trustedSourceMap
        AAB4_TRUSTED_DEPENDENCY_ENTRIES = $trustedDependencyEntries
        AAB4_TRUSTED_IMAGE_INVENTORY = $trustedImageInventory
    }
    foreach ($item in $trustedEnvironment.GetEnumerator()) {
        [Environment]::SetEnvironmentVariable($item.Key, $item.Value, "Process")
    }
    Set-Location -LiteralPath $fixedBootstrapRoot
    if ($null -eq $wrapperPath) {
        & $trustedPython -I -S -B $trustedEntrypoint `
            $trustedStdlib $trustedDllRoot $trustedSitePackages $trustedSourceRoot `
            $trustedSourceMap $trustedDependencyEntries $trustedImageInventory `
            $entryId @payloadArguments
    } else {
        & $systemPowerShell -NoLogo -NoProfile -NonInteractive -ExecutionPolicy RemoteSigned `
            -File $wrapperPath
    }
    $childExit = $LASTEXITCODE
    if ($null -eq $childExit) { $childExit = 1 }
    exit $childExit
} finally {
    for ($index = $leases.Count - 1; $index -ge 0; $index--) {
        $leases[$index].Dispose()
    }
}
