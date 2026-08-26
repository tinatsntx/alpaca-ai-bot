param(
    [Parameter(Mandatory = $true)][string]$TargetScriptPath,
    [Parameter(Mandatory = $true)][string]$TargetScriptSha256,
    [string[]]$TargetArguments = @(),
    [string]$TargetArgumentsJsonBase64 = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# This generator is deliberately non-authoritative: it never opens or invokes
# the target.  Its output is an inline command for an elevated Command Prompt.
# The target digest must arrive independently (for release installation, from
# the reviewed successor release manifest).  The decoded template digest is
# emitted so the inline Stage-0 logic can also be reviewed out of band.
if ([Environment]::OSVersion.Platform -ne [PlatformID]::Win32NT) {
    throw "The Stage-0 command generator is Windows-only."
}
if ($TargetScriptSha256 -cnotmatch '^[0-9A-Fa-f]{64}$') {
    throw "TargetScriptSha256 must be an independently reviewed SHA-256 digest."
}
$TargetScriptSha256 = $TargetScriptSha256.ToLowerInvariant()
$TargetScriptPath = [IO.Path]::GetFullPath($TargetScriptPath)
if ($TargetScriptPath -cnotmatch '^[A-Za-z]:\\' -or
    [IO.Path]::GetExtension($TargetScriptPath) -cne ".ps1" -or
    $TargetScriptPath.Length -gt 1024 -or
    $TargetScriptPath.Substring(2).Contains(":")) {
    throw "TargetScriptPath must be an exact local DOS-drive-rooted .ps1 path without an ADS."
}
if ($TargetArgumentsJsonBase64) {
    if ($TargetArguments.Count -ne 0 -or
        $TargetArgumentsJsonBase64 -cnotmatch '^[A-Za-z0-9+/]+={0,2}$') {
        throw "Use exactly one Stage-0 target-argument encoding."
    }
    try {
        $decodedArgumentsJson = [Text.UTF8Encoding]::new($false, $true).GetString(
            [Convert]::FromBase64String($TargetArgumentsJsonBase64)
        )
        if ($decodedArgumentsJson.TrimStart()[0] -cne '[' -or
            $decodedArgumentsJson.TrimEnd()[-1] -cne ']') {
            throw "The decoded target arguments are not a JSON array."
        }
        $decodedArguments = $decodedArgumentsJson | ConvertFrom-Json
        $TargetArguments = @($decodedArguments | ForEach-Object { [string]$_ })
    } catch {
        throw "TargetArgumentsJsonBase64 is not a strict JSON string array."
    }
}
if ($TargetArguments.Count -gt 64) {
    throw "Stage-0 accepts at most 64 exact target arguments."
}
$argumentRecords = @()
foreach ($argument in $TargetArguments) {
    $value = [string]$argument
    if ($value.Length -gt 4096 -or $value -match '[\x00\r\n]') {
        throw "A Stage-0 target argument exceeds its exact string contract."
    }
    $argumentRecords += $value
}
if (($argumentRecords.Count % 2) -ne 0) {
    throw "Stage-0 target arguments must be exact named value pairs."
}
$parameterNames = [Collections.Generic.HashSet[string]]::new(
    [StringComparer]::OrdinalIgnoreCase
)
for ($index = 0; $index -lt $argumentRecords.Count; $index += 2) {
    if ($argumentRecords[$index] -cnotmatch '^-[A-Za-z][A-Za-z0-9_]*$' -or
        -not $parameterNames.Add($argumentRecords[$index].Substring(1))) {
        throw "A Stage-0 target parameter name is invalid or duplicated."
    }
}

$configuration = [ordered]@{
    schema_version = 1
    contract_type = "AAB4_WINDOWS_INLINE_STAGE0_V1"
    target_script_path = $TargetScriptPath
    target_script_sha256 = $TargetScriptSha256
    arguments = $argumentRecords
}
$configurationJson = $configuration | ConvertTo-Json -Depth 3 -Compress
$configurationBase64 = [Convert]::ToBase64String(
    [Text.Encoding]::UTF8.GetBytes($configurationJson)
)

# Minimal Win32 surface: one path open with no write/delete sharing, explicit
# OPEN_REPARSE_POINT, final-path and link identity, then a same-object reopen
# for byte reading while the original lease remains live.
$nativeSource = @'
using System;using System.IO;using System.Runtime.InteropServices;using System.Text;using Microsoft.Win32.SafeHandles;public static class Aab4Stage0Native{[StructLayout(LayoutKind.Sequential)]public struct Info{public uint Attr;public System.Runtime.InteropServices.ComTypes.FILETIME C;public System.Runtime.InteropServices.ComTypes.FILETIME A;public System.Runtime.InteropServices.ComTypes.FILETIME W;public uint Vol;public uint High;public uint Low;public uint Links;public uint IndexHigh;public uint IndexLow;}[DllImport("kernel32.dll",CharSet=CharSet.Unicode,SetLastError=true)]public static extern SafeFileHandle CreateFileW(string p,uint a,uint s,IntPtr q,uint c,uint f,IntPtr t);[DllImport("kernel32.dll",SetLastError=true)]public static extern bool GetFileInformationByHandle(SafeFileHandle h,out Info i);[DllImport("kernel32.dll",CharSet=CharSet.Unicode,SetLastError=true)]public static extern uint GetFinalPathNameByHandleW(SafeFileHandle h,StringBuilder b,uint n,uint f);[DllImport("kernel32.dll",SetLastError=true)]public static extern SafeFileHandle ReOpenFile(SafeFileHandle h,uint a,uint s,uint f);}
'@
$nativeBase64 = [Convert]::ToBase64String(
    [Text.Encoding]::UTF8.GetBytes($nativeSource.Trim())
)
$nativeProvider = [Security.Cryptography.SHA256]::Create()
try {
    $nativeSourceSha256 = ([BitConverter]::ToString(
        $nativeProvider.ComputeHash([Text.Encoding]::UTF8.GetBytes($nativeSource.Trim()))
    )).Replace("-", "").ToLowerInvariant()
} finally { $nativeProvider.Dispose() }
if ($nativeSourceSha256 -cne
    "2124c63479316d8794dd232075cd75d18d5c9478bd1d2369e6045cecbcb13a39") {
    throw "The pinned Stage-0 native helper source changed."
}

# Keep this source free of double quotes and percent signs so cmd.exe cannot
# reinterpret its operators while passing the single inline argument.
$stage0Lines = @'
if($ExecutionContext.SessionState.LanguageMode-cne'FullLanguage'){Write-Error 'AAB4_STAGE0_FULL_LANGUAGE_REQUIRED' -ErrorAction Continue;exit 1};
$ErrorActionPreference='Stop';
$c=[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('__CONFIG_BASE64__'))|ConvertFrom-Json;
if([int]$c.schema_version-ne 1-or[string]$c.contract_type-cne'AAB4_WINDOWS_INLINE_STAGE0_V1'-or[string]$c.target_script_sha256-cnotmatch'^[0-9a-f]{64}$'-or@($c.arguments).Count-gt 64){throw'Stage-0 configuration is invalid'};
$p=[IO.Path]::GetFullPath([string]$c.target_script_path);if($p-cnotmatch'^[A-Za-z]:\\'-or[IO.Path]::GetExtension($p)-cne'.ps1'-or$p.Length-gt 1024-or$p.Substring(2).Contains(':')){throw'Stage-0 target identity is invalid'};
$a=@($c.arguments|ForEach-Object{$v=[string]$_;if($v.Length-gt 4096-or$v-match'[\x00\r\n]'){throw'Stage-0 argument is invalid'};$v});if(($a.Count%2)-ne 0){throw'Stage-0 arguments are not named value pairs'};$pa=@{};for($ix=0;$ix-lt$a.Count;$ix+=2){if($a[$ix]-cnotmatch'^-[A-Za-z][A-Za-z0-9_]*$'){throw'Stage-0 parameter name is invalid'};$pn=$a[$ix].Substring(1);if($pa.ContainsKey($pn)){throw'Stage-0 parameter name is duplicated'};$pa[$pn]=$a[$ix+1]};
@('COR_ENABLE_PROFILING','COR_PROFILER','COR_PROFILER_PATH','COR_PROFILER_PATH_32','COR_PROFILER_PATH_64','CORECLR_ENABLE_PROFILING','CORECLR_PROFILER','CORECLR_PROFILER_PATH','CORECLR_PROFILER_PATH_32','CORECLR_PROFILER_PATH_64','DOTNET_STARTUP_HOOKS','COMPLUS_EnableDiagnostics','COMPLUS_ProfAPI_ProfilerCompatibilitySetting','COMPLUS_OnlyUseLatestCLR','PSModulePath','PYTHONHOME','PYTHONPATH','PYTHONSTARTUP','PYTHONINSPECT','PYTHONUSERBASE')|ForEach-Object{[Environment]::SetEnvironmentVariable($_,$null,'Process')};
$id=[Security.Principal.WindowsIdentity]::GetCurrent();$wp=[Security.Principal.WindowsPrincipal]::new($id);$ad=[Security.Principal.SecurityIdentifier]::new('S-1-5-32-544');$sy=[Security.Principal.SecurityIdentifier]::new('S-1-5-18');$el=$wp.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator);$ow=if($el){$ad}else{$id.User};$sd=[Environment]::SystemDirectory;$wr=[IO.Directory]::GetParent($sd).FullName;$tr=if($el){[IO.Path]::Combine($wr,'Temp')}else{[IO.Path]::Combine([Environment]::GetFolderPath('LocalApplicationData'),'Temp')};if(([IO.File]::GetAttributes($tr)-band[IO.FileAttributes]::ReparsePoint)-ne 0){throw'Stage-0 compiler scratch ancestry is invalid'};
$ds=[Security.AccessControl.DirectorySecurity]::new();$ds.SetOwner($ow);$ds.SetAccessRuleProtection($true,$false);$fl=[Security.AccessControl.FileSystemRights]::FullControl;$ih=[Security.AccessControl.InheritanceFlags]::ContainerInherit-bor[Security.AccessControl.InheritanceFlags]::ObjectInherit;$pf=[Security.AccessControl.PropagationFlags]::None;$at=[Security.AccessControl.AccessControlType]::Allow;@($sy,$ad)|ForEach-Object{[void]$ds.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($_,$fl,$ih,$pf,$at))};if(-not$el){[void]$ds.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($id.User,$fl,$ih,$pf,$at))};
$tmp=[IO.Path]::Combine($tr,'.aab4-stage0-'+[Guid]::NewGuid().ToString('N'));[void][IO.Directory]::CreateDirectory($tmp,$ds);$env:TEMP=$tmp;$env:TMP=$tmp;$h=$null;try{$nb=[Convert]::FromBase64String('__NATIVE_BASE64__');$nh=[Security.Cryptography.SHA256]::Create();try{$nd=([BitConverter]::ToString($nh.ComputeHash($nb))).Replace('-','').ToLowerInvariant()}finally{$nh.Dispose()};if($nd-cne'2124c63479316d8794dd232075cd75d18d5c9478bd1d2369e6045cecbcb13a39'){throw'Stage-0 native helper hash mismatch'};$n=[Text.UTF8Encoding]::new($false,$true).GetString($nb);Add-Type -TypeDefinition $n -Language CSharp;$h=[Aab4Stage0Native]::CreateFileW($p,[uint32]2147614848,[uint32]1,[IntPtr]::Zero,[uint32]3,[uint32]0x00200000,[IntPtr]::Zero);if($h.IsInvalid){throw'Stage-0 target could not be leased'};$i=New-Object Aab4Stage0Native+Info;if(-not[Aab4Stage0Native]::GetFileInformationByHandle($h,[ref]$i)-or($i.Attr-band 0x410)-ne 0-or$i.Links-ne 1){throw'Stage-0 target identity is invalid'};$z=[uint64]$i.Low+([uint64]$i.High-shl 32);if($z-lt 1-or$z-gt 8MB){throw'Stage-0 target size is invalid'};$b=[Text.StringBuilder]::new(32768);$l=[Aab4Stage0Native]::GetFinalPathNameByHandleW($h,$b,[uint32]$b.Capacity,[uint32]0);if($l-eq 0-or$l-ge$b.Capacity){throw'Stage-0 final path is unavailable'};$f=$b.ToString();if($f.StartsWith('\\?\UNC\',[StringComparison]::OrdinalIgnoreCase)){$f='\\'+$f.Substring(8)}elseif($f.StartsWith('\\?\',[StringComparison]::OrdinalIgnoreCase)){$f=$f.Substring(4)};$f=[IO.Path]::GetFullPath($f).TrimEnd('\');if($f-ine$p.TrimEnd('\')){throw'Stage-0 final path escaped'};$rh=[Aab4Stage0Native]::ReOpenFile($h,[uint32]2147483648,[uint32]1,[uint32]0);if($rh.IsInvalid){throw'Stage-0 held bytes could not be reopened'};$fs=[IO.FileStream]::new($rh,[IO.FileAccess]::Read,65536,$false);$ms=[IO.MemoryStream]::new();try{$fs.CopyTo($ms)}finally{$fs.Dispose()};$bb=$ms.ToArray();$ms.Dispose();if($bb.Length-ne$z){throw'Stage-0 held byte count changed'};$sh=[Security.Cryptography.SHA256]::Create();try{$dg=([BitConverter]::ToString($sh.ComputeHash($bb))).Replace('-','').ToLowerInvariant()}finally{$sh.Dispose()};if($dg-cne[string]$c.target_script_sha256){throw'Stage-0 target hash mismatch'};$tx=[Text.UTF8Encoding]::new($false,$true).GetString($bb);$tk=$null;$er=$null;$ast=[Management.Automation.Language.Parser]::ParseInput($tx,$p,[ref]$tk,[ref]$er);if($er.Count-ne 0){throw'Stage-0 target parse failed'};$sb=$ast.GetScriptBlock();&$sb @pa}finally{if($null-ne$h){$h.Dispose()};if([IO.Directory]::Exists($tmp)){[IO.Directory]::Delete($tmp,$true)}};
'@
$stage0Template = (($stage0Lines -split "`r?`n") | ForEach-Object {
    $_.Trim()
} | Where-Object { $_ }) -join ""
$stage0Template = $stage0Template.Replace("throw'", "throw '")
if ([regex]::Matches(
        $stage0Template, [regex]::Escape("__CONFIG_BASE64__")
    ).Count -ne 1 -or
    [regex]::Matches(
        $stage0Template, [regex]::Escape("__NATIVE_BASE64__")
    ).Count -ne 1) {
    throw "The inline Stage-0 template placeholder contract changed."
}
$templateProvider = [Security.Cryptography.SHA256]::Create()
try {
    $stage0TemplateSha256 = ([BitConverter]::ToString(
        $templateProvider.ComputeHash([Text.Encoding]::UTF8.GetBytes($stage0Template))
    )).Replace("-", "").ToLowerInvariant()
} finally { $templateProvider.Dispose() }
$stage0Source = $stage0Template.Replace(
    "__CONFIG_BASE64__", $configurationBase64
).Replace("__NATIVE_BASE64__", $nativeBase64)
if ($stage0Source -match '[\r\n]') {
    throw "The inline Stage-0 source is not a single exact payload."
}
$sourceProvider = [Security.Cryptography.SHA256]::Create()
try {
    $stage0SourceSha256 = ([BitConverter]::ToString(
        $sourceProvider.ComputeHash([Text.Encoding]::UTF8.GetBytes($stage0Source))
    )).Replace("-", "").ToLowerInvariant()
} finally { $sourceProvider.Dispose() }
$stage0SourceBase64 = [Convert]::ToBase64String(
    [Text.Encoding]::UTF8.GetBytes($stage0Source)
)

$systemDirectory = [Environment]::SystemDirectory
$cmdPath = Join-Path $systemDirectory "cmd.exe"
$powerShellPath = Join-Path $systemDirectory "WindowsPowerShell\v1.0\powershell.exe"
foreach ($osPath in @($cmdPath, $powerShellPath)) {
    if (-not [IO.File]::Exists($osPath) -or
        ([IO.File]::GetAttributes($osPath) -band
            [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "An OS-owned Stage-0 executable is unavailable."
    }
}
$clearNames = @(
    "COR_ENABLE_PROFILING", "COR_PROFILER", "COR_PROFILER_PATH",
    "COR_PROFILER_PATH_32", "COR_PROFILER_PATH_64", "CORECLR_ENABLE_PROFILING",
    "CORECLR_PROFILER", "CORECLR_PROFILER_PATH", "CORECLR_PROFILER_PATH_32",
    "CORECLR_PROFILER_PATH_64", "DOTNET_STARTUP_HOOKS", "COMPLUS_EnableDiagnostics",
    "COMPLUS_ProfAPI_ProfilerCompatibilitySetting", "COMPLUS_OnlyUseLatestCLR",
    "PSModulePath", "PYTHONHOME", "PYTHONPATH", "PYTHONSTARTUP", "PYTHONINSPECT",
    "PYTHONUSERBASE", "TEMP", "TMP"
)
$cmdParts = @($clearNames | ForEach-Object { "set $_=" })
$windowsRoot = [IO.Directory]::GetParent($systemDirectory).FullName
$cmdParts += "set PATH=$systemDirectory;$windowsRoot;" +
    (Join-Path $systemDirectory "WindowsPowerShell\v1.0")
$loaderLines = @'
if($ExecutionContext.SessionState.LanguageMode-cne'FullLanguage'){Write-Error 'AAB4_STAGE0_FULL_LANGUAGE_REQUIRED' -ErrorAction Continue;exit 1};
$ErrorActionPreference='Stop';
$bb=[Convert]::FromBase64String([string]$env:AAB4_STAGE0_SOURCE_BASE64);[Environment]::SetEnvironmentVariable('AAB4_STAGE0_SOURCE_BASE64',$null,'Process');
$sh=[Security.Cryptography.SHA256]::Create();try{$dg=([BitConverter]::ToString($sh.ComputeHash($bb))).Replace('-','').ToLowerInvariant()}finally{$sh.Dispose()};if($dg-cne'__SOURCE_SHA256__'){throw'Inline Stage-0 source hash mismatch'};
$tx=[Text.UTF8Encoding]::new($false,$true).GetString($bb);$sb=[ScriptBlock]::Create($tx);&$sb;
'@
$loaderTemplate = (($loaderLines -split "`r?`n") | ForEach-Object {
    $_.Trim()
} | Where-Object { $_ }) -join ""
$loaderTemplate = $loaderTemplate.Replace("throw'", "throw '")
if ([regex]::Matches(
        $loaderTemplate, [regex]::Escape("__SOURCE_SHA256__")
    ).Count -ne 1) {
    throw "The inline Stage-0 loader placeholder contract changed."
}
$loaderProvider = [Security.Cryptography.SHA256]::Create()
try {
    $loaderTemplateSha256 = ([BitConverter]::ToString(
        $loaderProvider.ComputeHash([Text.Encoding]::UTF8.GetBytes($loaderTemplate))
    )).Replace("-", "").ToLowerInvariant()
} finally { $loaderProvider.Dispose() }
$loaderSource = $loaderTemplate.Replace("__SOURCE_SHA256__", $stage0SourceSha256)
if ($loaderSource.Contains('"') -or $loaderSource.Contains('%') -or
    $loaderSource -match '[\r\n]') {
    throw "The inline Stage-0 loader is not cmd.exe inert."
}
$cmdParts += "$powerShellPath -NoLogo -NoProfile -NonInteractive " +
    "-ExecutionPolicy AllSigned -Command `"$loaderSource`""
$cmdPayload = $cmdParts -join "&"
$powerShellArguments = @(
    "-NoLogo", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "AllSigned",
    "-Command", $loaderSource
)
if ($cmdPayload.Length -gt 7500) {
    throw "The inline Stage-0 loader exceeds cmd.exe's fixed command-line bound."
}
$quotedPayload = "'" + $cmdPayload.Replace("'", "''") + "'"
$operatorCommand = "`$env:AAB4_STAGE0_SOURCE_BASE64='$stage0SourceBase64';" +
    "& '$cmdPath' '/D' '/Q' '/V:OFF' '/C' $quotedPayload;" +
    "exit `$LASTEXITCODE"
if ($operatorCommand.Length -gt 30000) {
    throw "The Stage-0 operator command exceeds its fixed PowerShell input bound."
}

Write-Output ([ordered]@{
    schema_version = 1
    contract_type = "AAB4_WINDOWS_INLINE_STAGE0_COMMAND_V1"
    command_line = $operatorCommand
    executable = $cmdPath
    argument_list = @("/D", "/Q", "/V:OFF", "/C", $cmdPayload)
    trusted_powershell_path = $powerShellPath
    powershell_argument_list = $powerShellArguments
    sanitized_environment_remove = $clearNames
    sanitized_path = "$systemDirectory;$windowsRoot;" +
        (Join-Path $systemDirectory "WindowsPowerShell\v1.0")
    source_environment_name = "AAB4_STAGE0_SOURCE_BASE64"
    source_environment_value = $stage0SourceBase64
    stage0_loader_template_sha256 = $loaderTemplateSha256
    stage0_template_sha256 = $stage0TemplateSha256
    native_source_sha256 = $nativeSourceSha256
    stage0_source_sha256 = $stage0SourceSha256
    target_script_path = $TargetScriptPath
    target_script_sha256 = $TargetScriptSha256
    target_argument_count = $argumentRecords.Count
    cmd_payload_length = $cmdPayload.Length
    command_line_length = $operatorCommand.Length
} | ConvertTo-Json -Depth 4 -Compress)
