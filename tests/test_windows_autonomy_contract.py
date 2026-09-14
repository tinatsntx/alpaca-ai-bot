from __future__ import annotations

import hashlib
import base64
import csv
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
AUTONOMY_OPS = REPOSITORY_ROOT / "ops" / "autonomy"


class WindowsAutonomyContractTests(unittest.TestCase):
    @staticmethod
    def _extract_literal_here_string(text: str, variable: str) -> str:
        marker = f"${variable} = @'\n"
        start = text.index(marker) + len(marker)
        end = text.index("\n'@", start)
        return text[start:end]

    @unittest.skipUnless(os.name == "nt", "Windows PowerShell parser is required")
    def test_windows_autonomy_scripts_parse(self) -> None:
        parser = (
            "$source=[Console]::In.ReadToEnd();$tokens=$null;$errors=$null;"
            "[void][Management.Automation.Language.Parser]::ParseInput("
            "$source,[ref]$tokens,[ref]$errors);"
            "if($errors.Count){$errors|ForEach-Object{$_.Message};exit 1}"
        )
        powershell = (
            Path(os.environ.get("SystemRoot", r"C:\Windows"))
            / "System32/WindowsPowerShell/v1.0/powershell.exe"
        )
        for name in (
            "install_windows_tasks.ps1",
            "prepare_windows_cp312_offline_image.ps1",
            "promote_windows_cp312_offline_image.ps1",
            "Invoke-TrustedAutonomyBootstrap.ps1",
            "Invoke-AutonomyPhase.ps1",
            "run_dynamic_cohort_capture.ps1",
            "run_watchdog.ps1",
            "windows_task_status.ps1",
        ):
            with self.subTest(name=name):
                completed = subprocess.run(
                    [
                        str(powershell),
                        "-NoProfile",
                        "-NonInteractive",
                        "-Command",
                        parser,
                    ],
                    input=(AUTONOMY_OPS / name).read_text(encoding="utf-8"),
                    capture_output=True,
                    text=True,
                    timeout=60,
                    check=False,
                )
                self.assertEqual(0, completed.returncode, completed.stdout)

    @unittest.skipUnless(os.name == "nt", "Windows handle and ACL behavior is required")
    def test_launcher_core_blocks_acl_tamper_reparse_and_postproof_swap(self) -> None:
        launcher = (
            AUTONOMY_OPS / "Invoke-TrustedAutonomyBootstrap.ps1"
        ).read_text(encoding="utf-8")
        marker = "$boundarySource = @'\n"
        start = launcher.index(marker) + len(marker)
        end = launcher.index("\n'@", start)
        boundary_source = launcher[start:end]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = f"""
$ErrorActionPreference = 'Stop'
$source = @'
{boundary_source}
'@
Add-Type -TypeDefinition $source -Language CSharp
$root = '{str(root)}'
$file = Join-Path $root 'immutable.py'
$childMarker = Join-Path $root 'child-started.marker'
[IO.File]::WriteAllText($file, 'reviewed-content')
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$allowed = @(
    $identity.User,
    [Security.Principal.SecurityIdentifier]::new('S-1-5-18'),
    [Security.Principal.SecurityIdentifier]::new('S-1-5-32-544')
)
$acl = [IO.File]::GetAccessControl($file)
$acl.SetAccessRuleProtection($true, $false)
$acl.SetOwner($identity.User)
foreach ($rule in @($acl.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier]))) {{
    [void]$acl.RemoveAccessRuleSpecific($rule)
}}
foreach ($sid in $allowed) {{
    [void]$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
        $sid,
        [Security.AccessControl.FileSystemRights]::FullControl,
        [Security.AccessControl.AccessControlType]::Allow
    ))
}}
[IO.File]::SetAccessControl($file, $acl)
$shaProvider = [Security.Cryptography.SHA256]::Create()
try {{
    $sha = [BitConverter]::ToString(
        $shaProvider.ComputeHash([IO.File]::ReadAllBytes($file))
    ).Replace('-', '').ToLowerInvariant()
}} finally {{ $shaProvider.Dispose() }}
$lease = [TrustedBoundaryLease]::Open($file,$false,$false,$false,$sha,$identity.User.Value)
$swapBlocked = $false
try {{ [IO.File]::WriteAllText($file, 'tampered') }} catch {{ $swapBlocked = $true }}
if (-not $swapBlocked) {{ throw 'immutable content changed after proof' }}
$lease.Revalidate()
$lease.Dispose()

$acl = [IO.File]::GetAccessControl($file)
[void]$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
    [Security.Principal.SecurityIdentifier]::new('S-1-1-0'),
    [Security.AccessControl.FileSystemRights]::FullControl,
    [Security.AccessControl.AccessControlType]::Allow
))
[IO.File]::SetAccessControl($file, $acl)
$aclRejected = $false
try {{
    $bad = [TrustedBoundaryLease]::Open($file,$false,$false,$false,$sha,$identity.User.Value)
    $bad.Dispose()
    [IO.File]::WriteAllText($childMarker, 'unexpected-child')
}} catch {{ $aclRejected = $true }}
if (-not $aclRejected -or (Test-Path -LiteralPath $childMarker)) {{
    throw 'permissive ACL reached the child seam'
}}

$target = Join-Path $root 'target.py'
$link = Join-Path $root 'linked.py'
[IO.File]::WriteAllText($target, 'reviewed-content')
$linkCreated = $false
try {{
    New-Item -ItemType SymbolicLink -Path $link -Target $target -ErrorAction Stop | Out-Null
    $linkCreated = $true
}} catch {{}}
if ($linkCreated) {{
    $linkRejected = $false
    try {{
        $bad = [TrustedBoundaryLease]::Open($link,$false,$false,$false,$sha,$identity.User.Value)
        $bad.Dispose()
        [IO.File]::WriteAllText($childMarker, 'unexpected-child')
    }} catch {{ $linkRejected = $true }}
    if (-not $linkRejected -or (Test-Path -LiteralPath $childMarker)) {{
        throw 'reparse target reached the child seam'
    }}
}}
'OK'
"""
            powershell = (
                Path(os.environ.get("SystemRoot", r"C:\Windows"))
                / "System32/WindowsPowerShell/v1.0/powershell.exe"
            )
            completed = subprocess.run(
                [
                    str(powershell),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    (
                        "$source=[Console]::In.ReadToEnd();try{Invoke-Expression $source}"
                        "catch{Write-Output $_.Exception.Message;"
                        "Write-Output $_.ScriptStackTrace;exit 1}"
                    ),
                ],
                input=script,
                capture_output=True,
                text=True,
                timeout=90,
                check=False,
            )
            self.assertEqual(
                0, completed.returncode, completed.stderr + completed.stdout
            )
            self.assertIn("OK", completed.stdout)

    @unittest.skipUnless(os.name == "nt", "Windows file-sharing behavior is required")
    def test_dependency_lease_blocks_concurrent_replacement_before_effects(
        self,
    ) -> None:
        launcher = (
            AUTONOMY_OPS / "Invoke-TrustedAutonomyBootstrap.ps1"
        ).read_text(encoding="utf-8")
        marker = "$boundarySource = @'\n"
        start = launcher.index(marker) + len(marker)
        end = launcher.index("\n'@", start)
        boundary_source = launcher[start:end]
        self.assertIn('"BOOTSTRAP_DEPENDENCY_FILE"', launcher)
        self.assertIn("[TrustedBoundaryLease]::OpenBootstrapFile(", launcher)
        self.assertLess(
            launcher.index("$dependencyTargetRecords.Add($target)"),
            launcher.index("& $trustedPython -I -S -B $trustedEntrypoint"),
        )
        self.assertLess(
            launcher.index("$leases.Add($lease)"),
            launcher.index("exit $childExit"),
        )

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            dependency = root / "dependency.py"
            replacement = root / "replacement.py"
            dependency.write_bytes(b"VALUE = 'reviewed'\n")
            replacement.write_bytes(b"VALUE = 'tampered'\n")
            digest = hashlib.sha256(dependency.read_bytes()).hexdigest()
            effects = tuple(
                root / name
                for name in (
                    "child-started.marker",
                    "client-created.marker",
                    "order-attempted.marker",
                )
            )
            powershell = (
                Path(os.environ.get("SystemRoot", r"C:\Windows"))
                / "System32/WindowsPowerShell/v1.0/powershell.exe"
            )
            escaped = {
                "dependency": str(dependency).replace("'", "''"),
                "replacement": str(replacement).replace("'", "''"),
                "powershell": str(powershell).replace("'", "''"),
                "effects": [str(path).replace("'", "''") for path in effects],
            }
            script = f"""
$ErrorActionPreference = 'Stop'
Add-Type -TypeDefinition @'
{boundary_source}
'@ -Language CSharp
$dependency = '{escaped["dependency"]}'
$replacement = '{escaped["replacement"]}'
$lease = [TrustedBoundaryLease]::OpenOsFile($dependency, '{digest}')
try {{
    $attack = @'
$mutated = $false
try {{ [IO.File]::WriteAllText('{escaped["dependency"]}', 'changed'); $mutated = $true }} catch {{}}
try {{ [IO.File]::Replace('{escaped["replacement"]}', '{escaped["dependency"]}', $null); $mutated = $true }} catch {{}}
if ($mutated) {{
    [IO.File]::WriteAllText('{escaped["effects"][0]}', 'child')
    [IO.File]::WriteAllText('{escaped["effects"][1]}', 'client')
    [IO.File]::WriteAllText('{escaped["effects"][2]}', 'order')
}}
'@
    $encoded = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($attack))
    $process = Start-Process -FilePath '{escaped["powershell"]}' `
        -ArgumentList @('-NoProfile','-NonInteractive','-EncodedCommand',$encoded) `
        -WindowStyle Hidden -PassThru
    if (-not $process.WaitForExit(30000)) {{ $process.Kill(); throw 'attacker timed out' }}
    $lease.RevalidateIdentityAndSize()
    if ([IO.File]::ReadAllText($dependency) -cne "VALUE = 'reviewed'`n") {{
        throw 'the dependency changed while its lease was held'
    }}
    foreach ($effect in @('{escaped["effects"][0]}','{escaped["effects"][1]}','{escaped["effects"][2]}')) {{
        if (Test-Path -LiteralPath $effect) {{ throw 'an effect crossed the lease boundary' }}
    }}
}} finally {{
    $lease.Dispose()
}}
[IO.File]::WriteAllText($dependency, 'released')
'OK'
"""
            completed = subprocess.run(
                [
                    str(powershell),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "Invoke-Expression ([Console]::In.ReadToEnd())",
                ],
                input=script,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(
                0, completed.returncode, completed.stderr + completed.stdout
            )
            self.assertIn("OK", completed.stdout)
            for effect in effects:
                self.assertFalse(effect.exists())

    @unittest.skipUnless(os.name == "nt", "Windows root inventory is required")
    def test_bootstrap_root_inventory_rejects_stale_artifact_before_effects(
        self,
    ) -> None:
        launcher = (
            AUTONOMY_OPS / "Invoke-TrustedAutonomyBootstrap.ps1"
        ).read_text(encoding="utf-8")
        helper_start = launcher.index("function Get-ExactTextSha256 {")
        helper_end = launcher.index("\n$identity =", helper_start)
        helpers = launcher[helper_start:helper_end]
        entries = (
            ("Python312V1", "DIRECTORY"),
            ("SourceV1", "DIRECTORY"),
            ("VerifiedPythonEntrypoint.py", "IMMUTABLE_FILE"),
            ("dependency-entries.json", "IMMUTABLE_FILE"),
            ("Invoke-TrustedAutonomyBootstrap.ps1", "IMMUTABLE_FILE"),
            ("Launch-TrustedAutonomy.cmd", "IMMUTABLE_FILE"),
            ("python-image-inventory.json", "IMMUTABLE_FILE"),
            ("runtime-contract.json", "IMMUTABLE_FILE"),
            ("verified-source-map.json", "IMMUTABLE_FILE"),
        )
        inventory_digest = hashlib.sha256(
            "\n".join(sorted(f"{kind}\0{name}" for name, kind in entries)).encode()
        ).hexdigest()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "BootstrapV1"
            root.mkdir()
            for name, kind in entries:
                path = root / name
                if kind == "DIRECTORY":
                    path.mkdir()
                else:
                    path.write_bytes(b"")
            effects = tuple(
                root.parent / name
                for name in (
                    "child-started.marker",
                    "client-created.marker",
                    "order-attempted.marker",
                )
            )
            records = ",\n".join(
                f"[pscustomobject]@{{name='{name}';kind='{kind}'}}"
                for name, kind in entries
            )
            escaped_root = str(root).replace("'", "''")
            escaped_effects = [str(path).replace("'", "''") for path in effects]
            script = f"""
$ErrorActionPreference = 'Stop'
{helpers}
$records = @(
{records}
)
Assert-ExactBootstrapRootInventory -Root '{escaped_root}' `
    -ContractEntries $records -ContractSha256 '{inventory_digest}'
[IO.File]::WriteAllText((Join-Path '{escaped_root}' 'unexpected.bin'), 'stale')
$rejected = $false
try {{
    Assert-ExactBootstrapRootInventory -Root '{escaped_root}' `
        -ContractEntries $records -ContractSha256 '{inventory_digest}'
}} catch {{ $rejected = $true }}
if (-not $rejected) {{
    [IO.File]::WriteAllText('{escaped_effects[0]}', 'child')
    [IO.File]::WriteAllText('{escaped_effects[1]}', 'client')
    [IO.File]::WriteAllText('{escaped_effects[2]}', 'order')
    throw 'a stale bootstrap artifact reached the child seam'
}}
'OK'
"""
            powershell = (
                Path(os.environ.get("SystemRoot", r"C:\Windows"))
                / "System32/WindowsPowerShell/v1.0/powershell.exe"
            )
            completed = subprocess.run(
                [
                    str(powershell),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "Invoke-Expression ([Console]::In.ReadToEnd())",
                ],
                input=script,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(
                0, completed.returncode, completed.stderr + completed.stdout
            )
            self.assertIn("OK", completed.stdout)
            for effect in effects:
                self.assertFalse(effect.exists())

    @unittest.skipUnless(os.name == "nt", "Windows offline-image handles are required")
    def test_offline_manifest_and_root_leases_block_postproof_swap(self) -> None:
        installer = (AUTONOMY_OPS / "install_windows_tasks.ps1").read_text(
            encoding="utf-8"
        )
        marker = "Add-Type -TypeDefinition @'\nusing System;\nusing System.IO;"
        start = installer.index(marker) + len("Add-Type -TypeDefinition @'\n")
        end = installer.index("\n'@ -Language CSharp", start)
        lease_source = installer[start:end]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "OfflineCp312V1"
            root.mkdir()
            manifest = root / "trusted-manifest.json"
            manifest.write_bytes(b'{"schema_version":1}\n')
            digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
            script = f"""
$ErrorActionPreference = 'Stop'
Add-Type -TypeDefinition @'
{lease_source}
'@ -Language CSharp
$root = '{str(root).replace("'", "''")}'
$manifest = Join-Path $root 'trusted-manifest.json'
$rootLease = [TrustedOfflineArtifactLease]::Open($root,$true,0,'')
$manifestLease = [TrustedOfflineArtifactLease]::Open(
    $manifest,$false,-1,'{digest}'
)
$writeBlocked = $false
try {{ [IO.File]::WriteAllText($manifest,'tampered') }} catch {{ $writeBlocked = $true }}
$swapBlocked = $false
try {{ [IO.Directory]::Move($root, "$root-swapped") }} catch {{ $swapBlocked = $true }}
$held = [Text.Encoding]::UTF8.GetString($manifestLease.ReadAllBytes(1MB))
if (-not $writeBlocked -or -not $swapBlocked -or $held -cne "{{`"schema_version`":1}}`n") {{
    throw 'offline root or manifest changed after proof'
}}
$manifestLease.Dispose()
$rootLease.Dispose()
'OK'
"""
            powershell = (
                Path(os.environ.get("SystemRoot", r"C:\Windows"))
                / "System32/WindowsPowerShell/v1.0/powershell.exe"
            )
            completed = subprocess.run(
                [
                    str(powershell),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "Invoke-Expression ([Console]::In.ReadToEnd())",
                ],
                input=script,
                capture_output=True,
                text=True,
                timeout=90,
                check=False,
            )
            self.assertEqual(0, completed.returncode, completed.stderr)
            self.assertIn("OK", completed.stdout)

    def test_committed_offline_manifest_uses_exact_ordinal_inventories(self) -> None:
        manifest_path = (
            AUTONOMY_OPS / "windows-cp312-offline-runtime-manifest.json"
        )
        manifest_bytes = manifest_path.read_bytes()
        self.assertEqual(
            "0af8c14dc96c99b430e69a99a095ae159a44dc846b424eb005918896bab1d9ce",
            hashlib.sha256(manifest_bytes).hexdigest(),
        )
        manifest = json.loads(manifest_bytes)
        self.assertEqual(
            {
                "abi_tag",
                "dependency_file_count",
                "dependency_files",
                "dependency_inventory_sha256",
                "manifest_type",
                "platform_tag",
                "python_archive",
                "python_sigstore_filename",
                "python_sigstore_identity",
                "python_sigstore_issuer",
                "python_sigstore_sha256",
                "python_sigstore_size",
                "python_sigstore_verification",
                "python_tag",
                "python_version",
                "requirements_lock_sha256",
                "runtime_file_count",
                "runtime_files",
                "runtime_inventory_sha256",
                "schema_version",
                "wheel_count",
                "wheel_inventory_sha256",
                "wheels",
            },
            set(manifest),
        )
        self.assertEqual(1, manifest["schema_version"])
        self.assertEqual(
            "AAB4_WINDOWS_CP312_OFFLINE_IMAGE_V1", manifest["manifest_type"]
        )
        self.assertEqual(
            {
                "filename": "python-3.12.10-embed-amd64.zip",
                "size": 11_133_606,
                "sha256": (
                    "4acbed6dd1c744b0376e3b1cf57ce906"
                    "f9dc9e95e68824584c8099a63025a3c3"
                ),
            },
            manifest["python_archive"],
        )
        self.assertEqual(
            "NOT_PERFORMED_PINNED_BUNDLE_ONLY",
            manifest["python_sigstore_verification"],
        )
        self.assertEqual(
            "131a763b9dfb50e511d7ac5bc682f8d15bcf2eb93dab4a9993fe00228a023e73",
            manifest["requirements_lock_sha256"],
        )

        inventory_specs = (
            (
                "wheels",
                ("distribution", "version", "filename", "size", "sha256"),
                31,
                "wheel_inventory_sha256",
                "86e9ca8b330d504ccded5b58bf270756a450eb89dc1f81766d6400eac2a3795c",
            ),
            (
                "runtime_files",
                ("relative_path", "size", "sha256"),
                35,
                "runtime_inventory_sha256",
                "33fde7ec850b34f9981a1f929ec4ed589162df5b2881e7243629ecc32331b932",
            ),
            (
                "dependency_files",
                (
                    "relative_path",
                    "size",
                    "sha256",
                    "wheel_filename",
                    "archive_path",
                    "install_scheme",
                ),
                5_925,
                "dependency_inventory_sha256",
                "f06df2fb8378c2f56ef3ac58606d4db06d9f8b2fedf71e6ae29bdebc47d87700",
            ),
        )
        for rows_key, fields, count, digest_key, expected_digest in inventory_specs:
            with self.subTest(rows_key=rows_key):
                rows = manifest[rows_key]
                self.assertEqual(count, len(rows))
                for row in rows:
                    self.assertEqual(set(fields), set(row))
                material_rows = [
                    "\0".join(str(row[field]) for field in fields) for row in rows
                ]
                ordinal_rows = sorted(
                    material_rows, key=lambda row: row.encode("utf-8")
                )
                self.assertEqual(ordinal_rows, material_rows)
                observed_digest = hashlib.sha256(
                    "\n".join(ordinal_rows).encode("utf-8")
                ).hexdigest()
                self.assertEqual(expected_digest, observed_digest)
                self.assertEqual(expected_digest, manifest[digest_key])

        self.assertEqual(31, manifest["wheel_count"])
        self.assertEqual(35, manifest["runtime_file_count"])
        self.assertEqual(5_925, manifest["dependency_file_count"])
        dependency_names = [
            str(row["relative_path"]) for row in manifest["dependency_files"]
        ]
        self.assertEqual(5_925, len(set(dependency_names)))
        self.assertEqual(5_925, len({name.casefold() for name in dependency_names}))

        if os.name == "nt":
            powershell = (
                Path(os.environ.get("SystemRoot", r"C:\Windows"))
                / "System32/WindowsPowerShell/v1.0/powershell.exe"
            )
            escaped_manifest = str(manifest_path).replace("'", "''")
            culture_script = f"""
$document = Get-Content -LiteralPath '{escaped_manifest}' -Raw | ConvertFrom-Json
$lines = [string[]]@($document.wheels | ForEach-Object {{
    [string]::Join([char]0, @(
        [string]$_.distribution, [string]$_.version, [string]$_.filename,
        [string]$_.size, [string]$_.sha256
    ))
}})
$cultureLines = [string[]]@($lines | Sort-Object -CaseSensitive)
$material = [Text.Encoding]::UTF8.GetBytes([string]::Join("`n", $cultureLines))
$provider = [Security.Cryptography.SHA256]::Create()
try {{
    [BitConverter]::ToString($provider.ComputeHash($material)).Replace('-', '').ToLowerInvariant()
}} finally {{
    $provider.Dispose()
}}
"""
            completed = subprocess.run(
                [
                    str(powershell),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    culture_script,
                ],
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(0, completed.returncode, completed.stderr)
            culture_digest = completed.stdout.strip()
            self.assertEqual(
                "2db517cc305322f5eaddeddcffde298bb3c36a4efe524a9e2b9c0f1478d8e157",
                culture_digest,
            )
            self.assertNotEqual(manifest["wheel_inventory_sha256"], culture_digest)

    @unittest.skipUnless(os.name == "nt", "Windows wheel verifier is required")
    def test_offline_wheel_fixture_and_poisoned_package_record_are_fail_closed(
        self,
    ) -> None:
        preparer = (
            AUTONOMY_OPS / "prepare_windows_cp312_offline_image.ps1"
        ).read_text(encoding="utf-8")
        helper_start = preparer.index("function Get-Sha256 {")
        helper_end = preparer.index("\n$requirements = @()", helper_start)
        helpers = preparer[helper_start:helper_end]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            valid_wheel = root / "sample_pkg-1.0.0-py2.py3-none-any.whl"
            poisoned_wheel = root / "poisoned-sample_pkg-1.0.0-py3-none-any.whl"
            self._write_test_wheel(valid_wheel, b"VALUE = 'reviewed'\n")
            self._write_test_wheel(poisoned_wheel, b"VALUE = 'poisoned'\n")
            valid_sha = hashlib.sha256(valid_wheel.read_bytes()).hexdigest()
            valid_size = valid_wheel.stat().st_size
            valid_destination = root / "valid-dependencies"
            poison_destination = root / "poison-dependencies"
            script = f"""
$ErrorActionPreference = 'Stop'
Import-Module Microsoft.PowerShell.Utility -ErrorAction Stop
$requirementsLock = '{str(REPOSITORY_ROOT / "requirements.lock").replace("'", "''")}'
{helpers}
$owners = [Collections.Generic.Dictionary[string,string]]::new(
    [StringComparer]::OrdinalIgnoreCase
)
try {{
    $validStream = Open-ExactDownloadedArtifact `
        -Path '{str(valid_wheel).replace("'", "''")}' `
        -ExpectedSize {valid_size} -ExpectedSha256 '{valid_sha}' `
        -FailureMessage 'legitimate fixture digest changed'
    $records = @(Install-VerifiedWheel `
        -WheelStream $validStream `
        -WheelFilename 'sample_pkg-1.0.0-py2.py3-none-any.whl' `
        -ExpectedDistribution 'sample-pkg' -ExpectedVersion '1.0.0' `
        -DestinationRoot '{str(valid_destination).replace("'", "''")}' `
        -TargetOwners $owners)
    $validStream.Dispose()
}} catch {{
    Write-Error ($_.Exception.Message + "`n" + $_.ScriptStackTrace)
    throw
}}
if ($records.Count -ne 5) {{ throw 'legitimate wheel fixture was not exact' }}
$poisonRejected = $false
try {{
    Assert-ExactDownloadedArtifact `
        -Path '{str(poisoned_wheel).replace("'", "''")}' `
        -ExpectedSize {valid_size} -ExpectedSha256 '{valid_sha}' `
        -FailureMessage 'official artifact digest changed'
    [IO.Directory]::CreateDirectory('{str(poison_destination).replace("'", "''")}') | Out-Null
    $poisonOwners = [Collections.Generic.Dictionary[string,string]]::new(
        [StringComparer]::OrdinalIgnoreCase
    )
    [void](Install-VerifiedWheel `
        -WheelStream $null `
        -WheelFilename 'sample_pkg-1.0.0-py2.py3-none-any.whl' `
        -ExpectedDistribution 'sample-pkg' -ExpectedVersion '1.0.0' `
        -DestinationRoot '{str(poison_destination).replace("'", "''")}' `
        -TargetOwners $poisonOwners)
}} catch {{ $poisonRejected = $_.Exception.Message -like '*official artifact digest changed*' }}
if (-not $poisonRejected -or (Test-Path -LiteralPath '{str(poison_destination).replace("'", "''")}')) {{
    throw 'poisoned package plus recomputed RECORD reached extraction'
}}
'OK'
"""
            powershell = (
                Path(os.environ.get("SystemRoot", r"C:\Windows"))
                / "System32/WindowsPowerShell/v1.0/powershell.exe"
            )
            completed = subprocess.run(
                [
                    str(powershell),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    (
                        "$source=[Console]::In.ReadToEnd();try{Invoke-Expression $source}"
                        "catch{Write-Output $_.Exception.Message;"
                        "Write-Output $_.ScriptStackTrace;exit 1}"
                    ),
                ],
                input=script,
                capture_output=True,
                text=True,
                timeout=90,
                check=False,
            )
            self.assertEqual(
                0, completed.returncode, completed.stderr + completed.stdout
            )
            self.assertIn("OK", completed.stdout)

    def test_exact_six_task_wrappers_exist_and_use_control_service(self) -> None:
        wrappers = {
            "run_premarket.ps1": "premarket",
            "run_session.ps1": "session",
            "run_session_end.ps1": "session-end",
            "run_nightly_autonomy.ps1": "nightly",
            "run_weekly_autonomy.ps1": "weekly",
            "run_watchdog.ps1": "watchdog",
        }
        for filename, phase in wrappers.items():
            with self.subTest(filename=filename):
                text = (AUTONOMY_OPS / filename).read_text(encoding="utf-8")
                self.assertIn(phase, text)
                self.assertNotIn("ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS", text)
                self.assertNotIn("https://api.alpaca.markets", text)

    def test_installer_is_idempotent_least_privilege_and_does_not_bootstrap(self) -> None:
        text = (AUTONOMY_OPS / "install_windows_tasks.ps1").read_text(encoding="utf-8")
        for task_name in (
            "Premarket",
            "Session",
            "SessionEnd",
            "Nightly",
            "Weekly",
            "Watchdog",
        ):
            self.assertIn(f'Name = "{task_name}"', text)
        self.assertIn("Register-ScheduledTask", text)
        self.assertIn("-Force", text)
        self.assertIn("-RunLevel Limited", text)
        self.assertIn("-LogonType S4U", text)
        self.assertIn("-MultipleInstances IgnoreNew", text)
        self.assertIn("-AtStartup", text)
        self.assertIn("-RestartCount 3", text)
        self.assertIn("restart_interval_seconds = 60", text)
        self.assertIn("execution_time_limit_seconds = 28800", text)
        self.assertIn('SecurityIdentifier]::new("S-1-5-18")', text)
        self.assertIn('SecurityIdentifier]::new("S-1-5-32-544")', text)
        self.assertIn("SetAccessRuleProtection($true, $false)", text)
        self.assertIn("SetOwner($windowsIdentity.User)", text)
        self.assertIn("AreAccessRulesProtected", text)
        self.assertIn("owner contract is invalid", text)
        self.assertIn("Assert-ExactPrivateAcl", text)
        self.assertIn("watchdog_repeat_start_boundary", text)
        self.assertIn("principal_current_user = $true", text)
        self.assertIn("Resolve-PrincipalSid", text)
        self.assertIn("$installedPrincipalSid", text)
        self.assertIn("exact_action_trigger_settings = $true", text)
        self.assertIn('Invoke-TrustedInstallAction -Action "RecordInstallation"', text)
        self.assertIn('Invoke-TrustedInstallAction -Action "InitializeRuntime"', text)
        self.assertIn("$requiredBoundaryPaths", text)
        self.assertIn('run_session.ps1"', text)
        self.assertNotIn(r".venv\Scripts\python.exe", text)
        self.assertNotIn("pyvenv.cfg", text)
        self.assertNotIn("$venvPython", text)
        self.assertNotIn("Copy-LockedDependencyClosure", text)
        self.assertNotIn("requirements-ci.lock", text)
        self.assertIn('Join-Path $RepositoryRoot "requirements.lock"', text)
        self.assertIn("Open-TrustedOfflineImage", text)
        self.assertIn("TrustedOfflineArtifactLease", text)
        self.assertIn("OfflineManifestSha256", text)
        self.assertIn("windows-cp312-offline-runtime-manifest.json", text)
        self.assertIn("python-3.12.10-embed-amd64.zip", text)
        self.assertIn("tzdata", text)
        self.assertIn('kind = "BOOTSTRAP_DEPENDENCY_FILE"', text)
        self.assertIn("$dependencyEntries.Count -ne 5925", text)
        self.assertIn("$contractTargets.Count -gt 8192", text)
        self.assertIn("Remove-ExactBootstrapTree -Path $bootstrapRoot", text)
        self.assertIn("$bootstrapApplicationRootLease", text)
        self.assertIn("$existingBootstrapRootLease", text)
        self.assertIn(
            "Assert-ExactBootstrapAcl -Path $bootstrapApplicationRoot", text
        )
        self.assertIn("Assert-ExactBootstrapRootInventory -Root $bootstrapRoot", text)
        self.assertIn("bootstrap_root_inventory_sha256", text)
        self.assertIn("This is the first Python execution in the installer", text)
        preflight = text.index("$offlineImage = Open-TrustedOfflineImage")
        for mutation in (
            "New-Item -ItemType Directory",
            "[IO.File]::Open(\n        $databasePath",
            "Copy-TrustedOfflineFiles -Records",
            "Register-ScheduledTask",
            'Invoke-TrustedInstallAction -Action "InitializeRuntime"',
            'Invoke-TrustedInstallAction -Action "RecordInstallation"',
        ):
            self.assertLess(preflight, text.index(mutation), mutation)
        self.assertLess(
            text.index("[IO.File]::WriteAllText(\n    $bootstrapContract"),
            text.index('Invoke-TrustedInstallAction -Action "InitializeRuntime"'),
        )
        self.assertLess(
            text.index("$requiredBoundaryPaths"),
            text.index("Register-ScheduledTask"),
        )
        self.assertLess(
            text.index("Assert-ExactBootstrapRootInventory -Root $bootstrapRoot"),
            text.index('Invoke-TrustedInstallAction -Action "InitializeRuntime"'),
        )
        self.assertNotIn("Get-ChildItem", text)
        self.assertNotIn("-Recurse", text)
        self.assertNotIn("acknowledge-bootstrap", text)
        self.assertNotIn("ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS", text)
        self.assertNotIn("Get-Content", text)
        self.assertNotIn("https://api.alpaca.markets", text)

    def test_tasks_use_only_admin_protected_prepython_launcher(self) -> None:
        installer = (AUTONOMY_OPS / "install_windows_tasks.ps1").read_text(
            encoding="utf-8"
        )
        launcher = (
            AUTONOMY_OPS / "Invoke-TrustedAutonomyBootstrap.ps1"
        ).read_text(encoding="utf-8")

        self.assertIn(
            r'C:\ProgramData\AlpacaAdaptivePaperV4\BootstrapV1', installer
        )
        self.assertIn("Set-ExactBootstrapAcl", installer)
        self.assertIn("SetOwner($administrators)", installer)
        self.assertIn("ReadAndExecute", installer)
        self.assertIn("taskSecuritySddl", installer)
        self.assertIn("SetSecurityDescriptor", installer)
        self.assertIn("Assert-ExactTaskSecurity", installer)
        self.assertIn("New-ScheduledTaskAction -Execute $systemCmd", installer)
        self.assertIn("/D /Q /V:OFF /C", installer)
        self.assertIn("$nativeLauncher", installer)
        self.assertIn("-WorkingDirectory $bootstrapRoot", installer)
        self.assertNotIn("-WorkingDirectory $RepositoryRoot", installer)

        proof_markers = (
            "CreateFile(",
            "FileFlagOpenReparsePoint",
            "GetFinalPathNameByHandle",
            "GetFileInformationByHandle",
            "NumberOfLinks != 1",
            "RequireBootstrapAcl",
            "RequirePrivateAcl",
            "HashFromHandle",
            "FileShareRead | (mutable ? FileShareWrite : 0u)",
            "A locked boundary identity changed before launch",
            "for ($index = $leases.Count - 1",
        )
        for marker in proof_markers:
            self.assertIn(marker, launcher)
        self.assertLess(
            launcher.index("foreach ($target in $targets)"),
            launcher.index("& $systemPowerShell"),
        )
        self.assertLess(
            launcher.index("foreach ($lease in $leases)"),
            launcher.index("& $systemPowerShell"),
        )
        for variable in (
            "PYTHONHOME",
            "PYTHONPATH",
            "PYTHONSTARTUP",
            "PYTHONINSPECT",
            "PATHEXT",
        ):
            self.assertIn(f'"{variable}"', launcher)
        for variable in (
            "COR_ENABLE_PROFILING",
            "CORECLR_ENABLE_PROFILING",
            "DOTNET_STARTUP_HOOKS",
            "PSModulePath",
        ):
            self.assertIn(f'set "{variable}="', installer)
        self.assertIn("OpenOsFile", launcher)
        self.assertIn("native_cmd_sha256", launcher)
        self.assertIn("system_powershell_sha256", launcher)
        self.assertIn("& $trustedPython -I -S -B $trustedEntrypoint", launcher)
        self.assertNotIn("Invoke-Expression", launcher)
        self.assertNotIn("https://api.alpaca.markets", launcher)

    def test_installer_binds_all_current_python_source_before_registration(self) -> None:
        installer = (AUTONOMY_OPS / "install_windows_tasks.ps1").read_text(
            encoding="utf-8"
        )
        self.assertIn("Open-TrustedReleaseSource", installer)
        self.assertIn("ReleaseManifestSha256", installer)
        self.assertIn("AAB4_WINDOWS_RELEASE_SOURCE_V1", installer)
        self.assertIn("Copy-TrustedReleaseFile", installer)
        self.assertIn("$item.Lease.ReadAllBytes", installer)
        self.assertNotIn("[IO.Directory]::EnumerateFiles", installer)
        self.assertNotIn("[IO.File]::Copy($sourcePath", installer)
        self.assertIn("$pythonSourcePaths.Count -gt 512", installer)
        self.assertIn("$sourceBindingPaths.Count -gt 256", installer)
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260824_r24.json",
            installer,
        )
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260908_r50.json",
            installer,
        )
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260908_r51.json",
            installer,
        )
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260908_r52.json",
            installer,
        )
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260908_r53.json",
            installer,
        )
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260908_r54.json",
            installer,
        )
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260908_r55.json",
            installer,
        )
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260909_r56.json",
            installer,
        )
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260910_r57.json",
            installer,
        )
        self.assertIn(
            "strategy_v1_runtime_v9_source_amendment_20260914_r61.json",
            installer,
        )
        self.assertIn("$r24BindingCount -ne 1", installer)
        self.assertIn("$r50BindingCount -ne 1", installer)
        self.assertIn("$r51BindingCount -ne 1", installer)
        self.assertIn("$r52BindingCount -ne 1", installer)
        self.assertIn("$r53BindingCount -ne 1", installer)
        self.assertIn("$r54BindingCount -ne 1", installer)
        self.assertIn("$r55BindingCount -ne 1", installer)
        self.assertIn("$r56BindingCount -ne 1", installer)
        self.assertIn("$r57BindingCount -ne 1", installer)
        self.assertIn("$r61BindingCount -ne 1", installer)
        self.assertIn("Get-FileHash -LiteralPath $path -Algorithm SHA256", installer)
        self.assertLess(
            installer.index("$releaseSource = Open-TrustedReleaseSource"),
            installer.index("New-Item -ItemType Directory"),
        )
        self.assertLess(
            installer.index("$contractTargets"),
            installer.index("Register-ScheduledTask"),
        )

    def test_status_is_read_only_and_uninstaller_targets_only_exact_task_set(self) -> None:
        status = (AUTONOMY_OPS / "windows_task_status.ps1").read_text(encoding="utf-8")
        installer = (AUTONOMY_OPS / "install_windows_tasks.ps1").read_text(
            encoding="utf-8"
        )
        launcher = (
            AUTONOMY_OPS / "Invoke-TrustedAutonomyBootstrap.ps1"
        ).read_text(encoding="utf-8")
        self.assertIn("autonomy_service", status)
        self.assertIn("Owner-invoked, read-only diagnostics", status)
        self.assertIn("[Environment]::SystemDirectory", status)
        self.assertIn('Join-Path $bootstrapRoot "Launch-TrustedAutonomy.cmd"', status)
        self.assertIn("/D /Q /V:OFF /C", status)
        self.assertNotIn("$env:SystemRoot", status)
        self.assertNotIn("Register-ScheduledTask", status)
        self.assertNotIn("Unregister-ScheduledTask", status)
        self.assertNotIn("Start-ScheduledTask", status)
        self.assertNotIn("Stop-ScheduledTask", status)
        self.assertNotIn("Disable-ScheduledTask", status)
        self.assertNotIn(".env", status)
        self.assertNotIn("https://api.alpaca.markets", status)
        uninstall = (AUTONOMY_OPS / "uninstall_windows_tasks.ps1").read_text(
            encoding="utf-8"
        )
        self.assertIn("explicit elevated owner lifecycle action", uninstall)
        self.assertIn("Unregister-ScheduledTask", uninstall)
        self.assertIn("prepare-tasks-uninstall", uninstall)
        self.assertIn("record-tasks-uninstalled", uninstall)
        self.assertLess(
            uninstall.index("prepare-tasks-uninstall"),
            uninstall.index("Disable-ScheduledTask"),
        )
        self.assertLess(
            uninstall.index("Unregister-ScheduledTask"),
            uninstall.index("record-tasks-uninstalled"),
        )
        self.assertIn("NOT_INSTALLED evidence was not recorded", uninstall)
        self.assertNotIn("Remove-Item", uninstall)
        self.assertNotIn("Start-ScheduledTask", uninstall)
        self.assertNotIn("Register-ScheduledTask", uninstall)
        self.assertNotIn(".env", uninstall)
        for forbidden_identity in (
            "Status",
            "Uninstall",
            "PrepareUninstall",
            "RecordUninstall",
        ):
            self.assertNotIn(f'Name = "{forbidden_identity}"', installer)
            self.assertNotIn(f'"{forbidden_identity}"', launcher[: launcher.index(")]\n    [string]$Task")])

    def test_status_reports_sanitized_exact_contract_checks(self) -> None:
        status = (AUTONOMY_OPS / "windows_task_status.ps1").read_text(
            encoding="utf-8"
        )
        for marker in (
            "exact_task_set",
            "principal_current_user",
            "Resolve-PrincipalSid",
            "identitySid",
            "action_contract_valid",
            "trigger_contract_valid",
            "settings_contract_valid",
            "unexpected_task_count",
        ):
            self.assertIn(marker, status)

    def test_watchdog_dashboard_is_loopback_only_and_hidden(self) -> None:
        text = (AUTONOMY_OPS / "run_watchdog.ps1").read_text(encoding="utf-8")
        self.assertIn("127.0.0.1", text)
        self.assertIn('"LIVE_DASHBOARD"', text)
        self.assertIn('"-I", "-S", "-B"', text)
        self.assertIn("-WindowStyle Hidden", text)
        self.assertIn("/api/health", text)
        self.assertIn("AAB4_DASHBOARD_HEALTH_V1", text)
        self.assertIn("approvals_route", text)
        self.assertIn("controls_enabled -eq $false", text)
        self.assertIn("read_only -eq $true", text)
        self.assertIn("netstat -ano -p TCP", text)
        self.assertIn("refusing to start a duplicate", text)
        self.assertNotIn('Invoke-WebRequest -Uri "http://127.0.0.1:8765/"', text)
        self.assertNotIn("0.0.0.0", text)

    def test_all_scheduled_python_launches_use_the_protected_entrypoint(self) -> None:
        phase = (AUTONOMY_OPS / "Invoke-AutonomyPhase.ps1").read_text(
            encoding="utf-8"
        )
        cohort = (AUTONOMY_OPS / "run_dynamic_cohort_capture.ps1").read_text(
            encoding="utf-8"
        )
        watchdog = (AUTONOMY_OPS / "run_watchdog.ps1").read_text(
            encoding="utf-8"
        )
        for text in (phase, cohort, watchdog):
            self.assertIn("AAB4_TRUSTED_ENTRYPOINT", text)
            self.assertIn("AAB4_TRUSTED_IMAGE_INVENTORY", text)
            self.assertIn('"-I", "-S", "-B"', text)
            self.assertNotIn(" -m alpaca_bot.", text)
            self.assertNotIn(r".venv\Scripts\python", text)
        self.assertIn('"AUTONOMY_SERVICE"', phase)
        self.assertIn('"DYNAMIC_COHORT_CAPTURE"', cohort)
        self.assertIn('"LIVE_DASHBOARD"', watchdog)

    def test_verified_entrypoint_accepts_only_exact_source_and_dependency_closure(
        self,
    ) -> None:
        installer = (AUTONOMY_OPS / "install_windows_tasks.ps1").read_text(
            encoding="utf-8"
        )
        entrypoint_source = self._extract_literal_here_string(
            installer, "isolatedEntrypointSource"
        )
        for assertion in (
            "sys.flags.isolated == 1",
            "sys.flags.no_site == 1",
            'getattr(sys.flags, "safe_path", 0)',
            "sys.dont_write_bytecode",
            '"site" not in sys.modules',
            "sys.path[:] = [stdlib_root, dll_root]",
            "sys.path.append(str(site_root))",
            "FILE_ATTRIBUTE_REPARSE_POINT",
            "item.is_junction()",
            "compile(source_bytes",
        ):
            self.assertIn(assertion, entrypoint_source)
        self.assertNotIn("SourceFileLoader", entrypoint_source)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            entrypoint = root / "VerifiedPythonEntrypoint.py"
            entrypoint.write_text(entrypoint_source + "\n", encoding="utf-8")
            logical_root = root / "logical"
            logical_root.mkdir()
            mirror_root = root / "SourceV1"
            package_root = mirror_root / "alpaca_bot"
            package_root.mkdir(parents=True)
            site_packages = root / "site-packages"
            site_packages.mkdir()
            marker = root / "child-started.marker"
            modules: list[dict[str, object]] = []
            source_by_module = {
                "alpaca_bot": "",
                "alpaca_bot.autonomy_service": self._fake_entry_source(
                    "AUTONOMY_SERVICE"
                ),
                "alpaca_bot.dynamic_cohort_capture": self._fake_entry_source(
                    "DYNAMIC_COHORT_CAPTURE"
                ),
                "alpaca_bot.live_dashboard": self._fake_entry_source(
                    "LIVE_DASHBOARD"
                ),
            }
            for module, source in source_by_module.items():
                relative = (
                    "alpaca_bot/__init__.py"
                    if module == "alpaca_bot"
                    else f"alpaca_bot/{module.rsplit('.', 1)[1]}.py"
                )
                destination = mirror_root / relative
                destination.write_text(source, encoding="utf-8")
                modules.append(
                    {
                        "module": module,
                        "relative_path": relative,
                        "is_package": module == "alpaca_bot",
                        "sha256": hashlib.sha256(
                            destination.read_bytes()
                        ).hexdigest(),
                    }
                )
            source_map = root / "verified-source-map.json"
            source_map.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "map_type": "AAB4_VERIFIED_PYTHON_SOURCE_MAP_V1",
                        "logical_repository_root": str(logical_root),
                        "mirror_root": str(mirror_root),
                        "module_count": len(modules),
                        "modules": modules,
                    }
                ),
                encoding="utf-8",
            )
            dependency_map = root / "dependency-entries.json"
            dependency_map.write_text(
                json.dumps(
                    {
                        "schema_version": 2,
                        "map_type": "AAB4_VERIFIED_DEPENDENCY_FILE_MAP_V2",
                        "dependency_root": str(site_packages.resolve()),
                        "file_count": 0,
                        "aggregate_sha256": hashlib.sha256(b"").hexdigest(),
                        "files": [],
                    }
                ),
                encoding="utf-8",
            )
            image_inventory = root / "python-image-inventory.json"
            image_inventory.write_text(
                json.dumps(
                    {
                        "schema_version": 2,
                        "inventory_type": "AAB4_PROTECTED_PYTHON_IMAGE_V2",
                        "dependency_root": str(site_packages.resolve()),
                        "files": [],
                    }
                ),
                encoding="utf-8",
            )
            stdlib_root = Path(os.__file__).resolve().parent
            dll_root = Path(sys.base_prefix) / "DLLs"
            if not dll_root.is_dir():
                dll_root = stdlib_root
            base_command = [
                sys.executable,
                "-I",
                "-S",
                "-B",
                str(entrypoint),
                str(stdlib_root),
                str(dll_root),
                str(site_packages),
                str(mirror_root),
                str(source_map),
                str(dependency_map),
                str(image_inventory),
            ]
            for entry_id, module in (
                ("AUTONOMY_SERVICE", "autonomy_service.py"),
                ("DYNAMIC_COHORT_CAPTURE", "dynamic_cohort_capture.py"),
                ("LIVE_DASHBOARD", "live_dashboard.py"),
            ):
                with self.subTest(entry_id=entry_id):
                    marker.unlink(missing_ok=True)
                    completed = subprocess.run(
                        [
                            *base_command,
                            entry_id,
                            str(logical_root / "alpaca_bot" / module),
                            str(marker),
                        ],
                        capture_output=True,
                        text=True,
                        timeout=30,
                        check=False,
                        env={**os.environ, "PYTHONPATH": str(root / "hostile")},
                    )
                    self.assertEqual(0, completed.returncode, completed.stderr)
                    self.assertEqual(entry_id, marker.read_text(encoding="utf-8"))

            marker.unlink(missing_ok=True)
            (site_packages / "evil.pth").write_text(
                f"open({str(marker)!r}, 'w').write('pth')\n", encoding="utf-8"
            )
            rejected_pth = subprocess.run(
                [*base_command, "AUTONOMY_SERVICE", "unused", str(marker)],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            self.assertNotEqual(0, rejected_pth.returncode)
            self.assertIn("forbidden dependency-image file", rejected_pth.stderr)
            self.assertFalse(marker.exists())
            (site_packages / "evil.pth").unlink()

            (package_root / "evil.py").write_text(
                f"open({str(marker)!r}, 'w').write('sibling')\n", encoding="utf-8"
            )
            rejected_sibling = subprocess.run(
                [*base_command, "AUTONOMY_SERVICE", "unused", str(marker)],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            self.assertNotEqual(0, rejected_sibling.returncode)
            self.assertIn("source inventory changed", rejected_sibling.stderr)
            self.assertFalse(marker.exists())

    @staticmethod
    def _write_test_wheel(path: Path, payload: bytes) -> None:
        dist_info = "sample_pkg-1.0.0.dist-info"
        entries = {
            "sample_pkg/__init__.py": payload,
            "sample_pkg/py.typed": b"",
            f"{dist_info}/METADATA": (
                b"Metadata-Version: 2.1\nName: sample-pkg\nVersion: 1.0.0\n\n"
                b"Body example only:\nName: hostile-description\nVersion: 999\n"
            ),
            f"{dist_info}/WHEEL": (
                b"Wheel-Version: 1.0\n"
                b"Generator: bounded-test\n"
                b"Root-Is-Purelib: true\n"
                + (
                    b"Tag: py2-none-any\nTag: py3-none-any\n"
                    if "py2.py3" in path.name
                    else b"Tag: py3-none-any\n"
                )
            ),
        }
        record_path = f"{dist_info}/RECORD"
        record_output = io.StringIO(newline="")
        writer = csv.writer(record_output, lineterminator="\n")
        for name, content in entries.items():
            digest = base64.urlsafe_b64encode(hashlib.sha256(content).digest()).decode(
                "ascii"
            ).rstrip("=")
            writer.writerow((name, f"sha256={digest}", len(content)))
        writer.writerow((record_path, "", ""))
        entries[record_path] = record_output.getvalue().encode("utf-8")
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, content in entries.items():
                archive.writestr(name, content)

    @staticmethod
    def _fake_entry_source(entry_id: str) -> str:
        return f'''from pathlib import Path
import sys

def main():
    if Path(__file__) != Path(sys.argv[1]):
        return 91
    Path(sys.argv[2]).write_text("{entry_id}", encoding="utf-8")
    return 0
'''

    @unittest.skipUnless(os.name == "nt", "Windows session-date behavior is required")
    def test_active_buffer_ignores_thirty_historical_dirs_but_rejects_current_tamper(
        self,
    ) -> None:
        launcher = (
            AUTONOMY_OPS / "Invoke-TrustedAutonomyBootstrap.ps1"
        ).read_text(encoding="utf-8")
        start = launcher.index('    $newYork = [TimeZoneInfo]::FindSystemTimeZoneById')
        end = launcher.index("\n\n    $repositoryRoot", start)
        active_buffer_block = launcher[start:end]
        self.assertNotIn("GetFileSystemEntries($bufferRoot)", active_buffer_block)
        self.assertNotIn("Count -gt 16", active_buffer_block)
        with tempfile.TemporaryDirectory() as temporary:
            root = str(Path(temporary)).replace("'", "''")
            script = f"""
$ErrorActionPreference = 'Stop'
Add-Type -TypeDefinition @'
public static class TrustedBoundaryLease {{
    public static object Open(string p, bool d, bool m, bool b, string h, string s) {{
        return new object();
    }}
}}
'@
$bufferRoot = '{root}'
$currentSid = ''
$leases = [Collections.Generic.List[object]]::new()
1..30 | ForEach-Object {{
    $historical = Join-Path $bufferRoot ('2000-01-' + $_.ToString('00'))
    [IO.Directory]::CreateDirectory($historical) | Out-Null
    [IO.File]::WriteAllText((Join-Path $historical 'evil.py'), 'ignored history')
}}
$zone = [TimeZoneInfo]::FindSystemTimeZoneById('Eastern Standard Time')
$today = [TimeZoneInfo]::ConvertTime([DateTimeOffset]::UtcNow,$zone).ToString('yyyy-MM-dd')
$active = Join-Path $bufferRoot $today
[IO.Directory]::CreateDirectory($active) | Out-Null
$valid = Join-Path $active (('a' * 64) + '.sqlite3')
[IO.File]::WriteAllText($valid, '')
{active_buffer_block}
if ($leases.Count -ne 2) {{ throw 'historical directories entered the active lease set' }}
[IO.File]::WriteAllText((Join-Path $active 'evil.py'), 'current tamper')
$rejected = $false
try {{
    $leases = [Collections.Generic.List[object]]::new()
{active_buffer_block}
}} catch {{ $rejected = $true }}
if (-not $rejected) {{ throw 'malicious current-buffer entry was accepted' }}
'OK'
"""
            powershell = (
                Path(os.environ.get("SystemRoot", r"C:\Windows"))
                / "System32/WindowsPowerShell/v1.0/powershell.exe"
            )
            completed = subprocess.run(
                [
                    str(powershell),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "Invoke-Expression ([Console]::In.ReadToEnd())",
                ],
                input=script,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(0, completed.returncode, completed.stderr)
            self.assertIn("OK", completed.stdout)

    def test_manual_start_opens_or_restores_read_only_status_monitor(self) -> None:
        text = (AUTONOMY_OPS / "start_bot_manual.ps1").read_text(
            encoding="utf-8"
        )
        monitor = (
            REPOSITORY_ROOT / "alpaca_bot" / "status_monitor.py"
        ).read_text(encoding="utf-8")

        self.assertIn(r".venv\Scripts\pythonw.exe", text)
        self.assertIn("-m alpaca_bot.status_monitor", text)
        self.assertIn("Request-StatusMonitor", text)
        self.assertIn("MONITOR_OPEN_OR_RESTORE_REQUESTED", text)
        self.assertIn("MONITOR_OPEN_OR_RESTORE_FAILED", text)
        self.assertIn("-WindowStyle Normal", text)
        self.assertNotIn("--start-minimized", text)
        self.assertLess(
            text.index("Start-ScheduledTask"),
            text.rindex("Request-StatusMonitor"),
        )
        self.assertIn(r"Local\\AlpacaPaperBotStatusV1", monitor)
        self.assertIn("_restore_existing_window()", monitor)
        self.assertNotIn(".env", text)
        self.assertNotIn("https://api.alpaca.markets", text)

    def test_phase_runner_has_bounded_log_rotation_and_no_credential_reads(self) -> None:
        text = (AUTONOMY_OPS / "Invoke-AutonomyPhase.ps1").read_text(encoding="utf-8")
        self.assertIn("Select-Object -Skip 20", text)
        self.assertIn("Remove-Item -LiteralPath", text)
        self.assertIn("$savedErrorActionPreference = $ErrorActionPreference", text)
        self.assertIn('$ErrorActionPreference = "Continue"', text)
        self.assertIn("$phaseExit = $LASTEXITCODE", text)
        self.assertIn(
            "$ErrorActionPreference = $savedErrorActionPreference",
            text,
        )
        self.assertNotIn("--evidence-file", text)
        self.assertNotIn("inbox", text.lower())
        self.assertNotIn("Get-Content", text)
        self.assertNotIn(".env", text)

    def test_research_wrappers_bind_exact_local_task_slots_before_utc_conversion(
        self,
    ) -> None:
        nightly = (AUTONOMY_OPS / "run_nightly_autonomy.ps1").read_text(
            encoding="utf-8"
        )
        weekly = (AUTONOMY_OPS / "run_weekly_autonomy.ps1").read_text(
            encoding="utf-8"
        )
        for text in (nightly, weekly):
            self.assertIn("[DateTime]::Today", text)
            self.assertIn("[TimeZoneInfo]::ConvertTimeToUtc", text)
            self.assertIn("[TimeZoneInfo]::Local", text)
            self.assertNotIn("UtcNow.UtcDateTime.Date", text)
            self.assertNotIn('T00:00:00Z', text)
        self.assertIn("AddHours(18)", nightly)
        self.assertNotIn("AddMinutes(30)", nightly)
        self.assertIn("AddHours(18).AddMinutes(30)", weekly)


if __name__ == "__main__":
    unittest.main()
