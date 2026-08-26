from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
import uuid


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
GENERATOR = (
    REPOSITORY_ROOT / "ops" / "autonomy" / "new_windows_stage0_command.ps1"
)
PROMOTER = (
    REPOSITORY_ROOT / "ops" / "autonomy" / "promote_windows_cp312_offline_image.ps1"
)

CPYTHON_312_RUNTIME_ROWS = (
    ("_asyncio.pyd", 74096, "c77de90cad749087a0c5dc5e19d78d24f6ef44e7e5ac19b8420cfc0cea62395d"),
    ("_bz2.pyd", 86896, "65f610646d10d5babea080e060d244b546ec52c54012e5e937dc72dcc2e2e7bc"),
    ("_ctypes.pyd", 127480, "0e56107a891100535f2da79d85a5ae65ff1227b4765bd108f8593ac1a1110d81"),
    ("_decimal.pyd", 262000, "aeacfead2befcc0768063a037bb64bd32109ae09cb144e5f571b04dd7965db9d"),
    ("_elementtree.pyd", 135160, "5009a9a53c03ef8387443b5cf6ce08e5c3a79727466a0b931c5bbca915bf89ca"),
    ("_hashlib.pyd", 68976, "03d233dbace599168eaffec823de6ed7beec8c2a4ebfe9b8a3d8e042a59af3ba"),
    ("_lzma.pyd", 161136, "e3deecc1f59a3b811c608861decd84de1e8df8bafd5e2b39188861318c5a38cf"),
    ("_msi.pyd", 46584, "b49332bae154ebdd8c3d5e7ddfdde336d9c47f91ba028dc67bafb2420b3dbb5c"),
    ("_multiprocessing.pyd", 37368, "2c636df7059cb0dd7e978dd735c7c5c8ddb09cf94754cf9e232296b96c5c545a"),
    ("_overlapped.pyd", 57336, "662126ff80c3a1b4cedf74074029c12ae4743e6d3b37376e39ac70aacb7d4d3c"),
    ("_queue.pyd", 33784, "48e76e0ad63f6932b4a77b5819f41c1e7595636ca8d9e824f0943a14b8bb5035"),
    ("_socket.pyd", 85496, "3efa4636cf9e350856f6927d67a4c2564bf9bd2758a00bbf17d3aece5b60016d"),
    ("_sqlite3.pyd", 126184, "64b51df2805c58b023a875e8ae3be7ac7f61ef664f32ca6c90f6315da47ef0bc"),
    ("_ssl.pyd", 179432, "0bc527d2dbc50009f43b2ed5d5982c4f63f4b647647ffa9eda612dcda80f6040"),
    ("_uuid.pyd", 27128, "acce4f281d7ffb2dec0997527faf25b1df62ad7bd3032c568ddcf65c90edc867"),
    ("_wmi.pyd", 40304, "a980f1e7a29842bd946863fc2693fbeb555a9dc0f9e1630dfed9a2fcdef3ece2"),
    ("_zoneinfo.pyd", 49656, "76f1439cda82ab6976df6ba505c4079444703f6d44d8b0259ce59c0ff4279fb4"),
    ("libcrypto-3.dll", 5231472, "ccfffddcd3defb8d899026298af9af43bc186130f8483d77e97c93233d5f27d7"),
    ("libffi-8.dll", 39696, "eff52743773eb550fcc6ce3efc37c85724502233b6b002a35496d828bd7b280a"),
    ("libssl-3.dll", 794992, "007142039f04d04e0ed607bda53de095e5bc6a8a10d26ecedde94ea7d2d7eefe"),
    ("LICENSE.txt", 36874, "e502c6b880ff58d614901495a9009c136539cd0b1e2a2abb8fc00b934c203419"),
    ("pyexpat.pyd", 205304, "d615e193d1affcdbfe504e90d3621cbdcff94bf72b79d899126534507fd6d27a"),
    ("python.cat", 574231, "5d85439736ae088d9680b391e2bca55ca7e9cc5b41a12ebe8e2f554506c7e72e"),
    ("python.exe", 104952, "4d6f5f81a4bca11191c4c7c6b43632694d0a4ce74e068619d8fdc161d469859a"),
    ("python3.dll", 70376, "fb975a606e7fbf74f64260e3f60c3490b4f74a183c0926fd6ed1ac4c52ac7b1c"),
    ("python312._pth", 80, "2820f241bc9d6810d4db21c21cca3845799367fbdf0199620fb37c86a74b945c"),
    ("python312.dll", 6945272, "9a0e3435aaa680d868150f87ab3e388ad2eebc22f87e036155c7b4eda8cd2120"),
    ("python312.zip", 3835482, "fb131c0ef7e35cc5250a74c8cd18744bf4115fb8163710711f3758d7df3d1f88"),
    ("pythonw.exe", 104304, "d72294fb338bc2fc8896d25a7395a4db466425427e1559e77185d5135a830681"),
    ("select.pyd", 33136, "d4d7181b11db0bd22a6cd5cda6f8583d1f5c77615fd0a6ca33350619d6e0438a"),
    ("sqlite3.dll", 1583608, "8daa45684bf6688fca28d956b2e8942f2fa98f656675ce68e6d61dd869848a7a"),
    ("unicodedata.pyd", 1140592, "208ee1cd3cbad0828433ca7246b05be2b1ff5569983d27d296c0b38888585488"),
    ("vcruntime140_1.dll", 49776, "6a99bc0128e0c7d6cbbf615fcc26909565e17d4ca3451b97f8987f9c6acbc6c8"),
    ("vcruntime140.dll", 120400, "052ad6a20d375957e82aa6a3c441ea548d89be0981516ca7eb306e063d5027f4"),
    ("winsound.pyd", 31736, "100e8d676777603c7258daf9b2f23ef001f09f1596d8708de359326fff72bddd"),
)


@unittest.skipUnless(os.name == "nt", "Windows Stage-0 contract")
class WindowsStage0BootstrapTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        system_root = Path(os.environ.get("SystemRoot", r"C:\Windows"))
        self.power_shell = (
            system_root
            / "System32"
            / "WindowsPowerShell"
            / "v1.0"
            / "powershell.exe"
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    @staticmethod
    def _sha256(path: Path) -> str:
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def _nested_language_mode(self, contract: dict[str, object]) -> str:
        environment = os.environ.copy()
        for name in contract["sanitized_environment_remove"]:
            environment.pop(str(name), None)
        environment["PATH"] = str(contract["sanitized_path"])
        completed = subprocess.run(
            [
                str(contract["trusted_powershell_path"]),
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$ExecutionContext.SessionState.LanguageMode",
            ],
            cwd=self.root,
            env=environment,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=15,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)
        mode = completed.stdout.strip()
        self.assertIn(mode, {"FullLanguage", "ConstrainedLanguage"})
        return mode

    def _require_nested_full_language(self, contract: dict[str, object]) -> None:
        mode = self._nested_language_mode(contract)
        if mode == "ConstrainedLanguage":
            if (
                os.environ.get("GITHUB_ACTIONS") == "true"
                and os.environ.get("RUNNER_OS") == "Windows"
            ):
                self.fail(
                    "windows-latest must provide FullLanguage for mandatory "
                    "Stage-0 valid, hash-negative, and held-race controls"
                )
            self.skipTest(
                "fresh exact System32 Windows PowerShell child reported "
                "ConstrainedLanguage; windows-latest must run the mandatory "
                "FullLanguage held-handle control"
            )

    def _generate(
        self, target: Path, digest: str, arguments: list[str]
    ) -> dict[str, object]:
        encoded_arguments = base64.b64encode(
            json.dumps(arguments, separators=(",", ":")).encode("utf-8")
        ).decode("ascii")
        completed = subprocess.run(
            [
                str(self.power_shell),
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "RemoteSigned",
                "-File",
                str(GENERATOR),
                "-TargetScriptPath",
                str(target),
                "-TargetScriptSha256",
                digest,
                "-TargetArgumentsJsonBase64",
                encoded_arguments,
            ],
            cwd=REPOSITORY_ROOT,
            check=True,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        contract = json.loads(completed.stdout)
        self.assertEqual(
            contract["contract_type"], "AAB4_WINDOWS_INLINE_STAGE0_COMMAND_V1"
        )
        self.assertLessEqual(contract["cmd_payload_length"], 7_500)
        self.assertLessEqual(contract["command_line_length"], 30_000)
        self.assertEqual(contract["target_argument_count"], len(arguments))
        self.assertTrue(
            str(contract["executable"]).lower().endswith("\\system32\\cmd.exe")
        )
        self.assertIn("AAB4_STAGE0_SOURCE_BASE64", contract["command_line"])
        self.assertIn("COR_ENABLE_PROFILING", contract["argument_list"][-1])
        self.assertIn("DOTNET_STARTUP_HOOKS", contract["argument_list"][-1])
        loader = str(contract["powershell_argument_list"][-1])
        self.assertTrue(
            loader.startswith(
                "if($ExecutionContext.SessionState.LanguageMode-cne"
                "'FullLanguage'){Write-Error "
                "'AAB4_STAGE0_FULL_LANGUAGE_REQUIRED' -ErrorAction Continue;"
                "exit 1};"
            )
        )
        self.assertEqual(
            contract["native_source_sha256"],
            "2124c63479316d8794dd232075cd75d18d5c9478bd1d2369e6045cecbcb13a39",
        )
        return contract

    def _start(self, contract: dict[str, object]) -> subprocess.Popen[str]:
        environment = os.environ.copy()
        for name in contract["sanitized_environment_remove"]:
            environment.pop(str(name), None)
        environment["PATH"] = str(contract["sanitized_path"])
        environment[str(contract["source_environment_name"])] = str(
            contract["source_environment_value"]
        )
        return subprocess.Popen(
            [
                str(contract["trusted_powershell_path"]),
                *list(contract["powershell_argument_list"]),
            ],
            cwd=self.root,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
        )

    def _run(self, contract: dict[str, object]) -> subprocess.CompletedProcess[str]:
        process = self._start(contract)
        stdout, stderr = process.communicate(timeout=30)
        return subprocess.CompletedProcess(
            process.args, process.returncode, stdout, stderr
        )

    def _run_operator_command(
        self, contract: dict[str, object]
    ) -> subprocess.CompletedProcess[str]:
        environment = os.environ.copy()
        environment["COR_ENABLE_PROFILING"] = "1"
        environment["DOTNET_STARTUP_HOOKS"] = "hostile-startup-hook.dll"
        return subprocess.run(
            [
                str(self.power_shell),
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                str(contract["command_line"]),
            ],
            cwd=self.root,
            env=environment,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=30,
            check=False,
        )

    def _run_forced_constrained_loader(
        self, contract: dict[str, object]
    ) -> subprocess.CompletedProcess[str]:
        loader_path = self.root / "forced-clm-loader.ps1"
        loader_path.write_text(
            str(contract["powershell_argument_list"][-1]),
            encoding="utf-8",
            newline="\n",
        )
        environment = os.environ.copy()
        environment["AAB4_TEST_CLM_LOADER"] = str(loader_path)
        environment[str(contract["source_environment_name"])] = "not-base64"
        return subprocess.run(
            [
                str(self.power_shell),
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$p=$env:AAB4_TEST_CLM_LOADER;"
                "$ExecutionContext.SessionState.LanguageMode="
                "'ConstrainedLanguage';& $p",
            ],
            cwd=self.root,
            env=environment,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=30,
            check=False,
        )

    def test_unc_target_is_rejected_before_command_generation(self) -> None:
        completed = subprocess.run(
            [
                str(self.power_shell),
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "RemoteSigned",
                "-File",
                str(GENERATOR),
                "-TargetScriptPath",
                r"\\aab4-invalid-host\share\target.ps1",
                "-TargetScriptSha256",
                "a" * 64,
            ],
            cwd=REPOSITORY_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=15,
            check=False,
        )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("local DOS-drive-rooted", completed.stderr)
        generator = GENERATOR.read_text(encoding="utf-8")
        self.assertGreaterEqual(generator.count("'^[A-Za-z]:\\\\'"), 2)

    def test_windows_ci_refuses_clm_capability_skip(self) -> None:
        with (
            patch.object(
                self, "_nested_language_mode", return_value="ConstrainedLanguage"
            ),
            patch.dict(
                os.environ,
                {"GITHUB_ACTIONS": "true", "RUNNER_OS": "Windows"},
                clear=False,
            ),
            self.assertRaisesRegex(AssertionError, "windows-latest"),
        ):
            self._require_nested_full_language({})

    def test_constrained_language_fails_before_decode_or_target(self) -> None:
        target = self.root / "clm-reviewed.ps1"
        trusted_marker = self.root / "clm-trusted-marker.txt"
        hostile_marker = self.root / "clm-hostile-marker.txt"
        program_data_marker = (
            Path(os.environ.get("ProgramData", r"C:\ProgramData"))
            / f".aab4-stage0-clm-{uuid.uuid4().hex}.txt"
        )
        self.assertFalse(program_data_marker.exists())
        target.write_text(
            "param([string]$Marker)\n"
            "[IO.File]::WriteAllText($Marker,'trusted')\n"
            f"[IO.File]::WriteAllText('{program_data_marker}','trusted')\n",
            encoding="utf-8",
            newline="\n",
        )
        contract = self._generate(
            target, self._sha256(target), ["-Marker", str(trusted_marker)]
        )
        target.write_text(
            f"[IO.File]::WriteAllText('{hostile_marker}','hostile')\n"
            f"[IO.File]::WriteAllText('{program_data_marker}','hostile')\n",
            encoding="utf-8",
            newline="\n",
        )

        if self._nested_language_mode(contract) == "ConstrainedLanguage":
            completed = self._run_operator_command(contract)
        else:
            completed = self._run_forced_constrained_loader(contract)

        self.assertEqual(completed.returncode, 1, completed.stderr)
        self.assertIn("AAB4_STAGE0_FULL_LANGUAGE_REQUIRED", completed.stderr)
        self.assertNotIn(
            "MethodInvocationNotSupportedInConstrainedLanguage", completed.stderr
        )
        self.assertNotIn("FromBase64String :", completed.stderr)
        self.assertNotIn("not a valid Base-64 string", completed.stderr)
        self.assertFalse(trusted_marker.exists())
        self.assertFalse(hostile_marker.exists())
        self.assertFalse(program_data_marker.exists())

    def test_replaced_reviewed_script_fails_before_any_marker(self) -> None:
        target = self.root / "reviewed.ps1"
        trusted_marker = self.root / "trusted-marker.txt"
        hostile_marker = self.root / "hostile-marker.txt"
        program_data_marker = (
            Path(os.environ.get("ProgramData", r"C:\ProgramData"))
            / f".aab4-stage0-race-{uuid.uuid4().hex}.txt"
        )
        self.assertFalse(program_data_marker.exists())
        target.write_text(
            "param([string]$Marker)\n"
            "[IO.File]::WriteAllText($Marker,'trusted')\n",
            encoding="utf-8",
            newline="\n",
        )
        contract = self._generate(
            target, self._sha256(target), ["-Marker", str(trusted_marker)]
        )
        self._require_nested_full_language(contract)

        target.write_text(
            "param([string]$Marker)\n"
            f"[IO.File]::WriteAllText('{hostile_marker}','hostile')\n"
            f"[IO.File]::WriteAllText('{program_data_marker}','hostile')\n",
            encoding="utf-8",
            newline="\n",
        )
        completed = self._run_operator_command(contract)

        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("Stage-0 target hash mismatch", completed.stderr)
        self.assertFalse(trusted_marker.exists())
        self.assertFalse(hostile_marker.exists())
        self.assertFalse(program_data_marker.exists())

    def test_valid_held_bytes_receive_exact_file_context_and_arguments(self) -> None:
        target = self.root / "valid.ps1"
        marker = self.root / "valid-marker.json"
        target.write_text(
            "param([string]$Marker,[string]$RepositoryRoot,"
            "[string]$OfflineManifestSha256,[string]$ReleaseManifestPath,"
            "[string]$ReleaseManifestSha256)\n"
            "$value=[ordered]@{root=$PSScriptRoot;path=$PSCommandPath;"
            "repository=$RepositoryRoot;offline=$OfflineManifestSha256;"
            "manifest=$ReleaseManifestPath;release=$ReleaseManifestSha256;"
            "cor=$env:COR_ENABLE_PROFILING;hook=$env:DOTNET_STARTUP_HOOKS;"
            "modules=$env:PSModulePath}\n"
            "[IO.File]::WriteAllText($Marker,($value|ConvertTo-Json -Compress))\n",
            encoding="utf-8",
            newline="\n",
        )
        release_manifest = self.root / "windows-release-source-manifest.json"
        offline_digest = "a" * 64
        release_digest = "b" * 64
        arguments = [
            "-Marker",
            str(marker),
            "-RepositoryRoot",
            str(self.root),
            "-OfflineManifestSha256",
            offline_digest,
            "-ReleaseManifestPath",
            str(release_manifest),
            "-ReleaseManifestSha256",
            release_digest,
        ]
        contract = self._generate(target, self._sha256(target), arguments)
        self._require_nested_full_language(contract)
        completed = self._run_operator_command(contract)

        self.assertEqual(completed.returncode, 0, completed.stderr)
        observed = json.loads(marker.read_text(encoding="utf-8"))
        self.assertEqual(Path(observed["root"]), self.root)
        self.assertEqual(Path(observed["path"]), target)
        self.assertEqual(Path(observed["repository"]), self.root)
        self.assertEqual(observed["offline"], offline_digest)
        self.assertEqual(Path(observed["manifest"]), release_manifest)
        self.assertEqual(observed["release"], release_digest)
        self.assertIsNone(observed["cor"])
        self.assertIsNone(observed["hook"])
        self.assertIsNone(observed["modules"])

    def test_target_cannot_be_replaced_while_held_script_is_running(self) -> None:
        target = self.root / "held.ps1"
        replacement = self.root / "replacement.ps1"
        started = self.root / "started.txt"
        completed_marker = self.root / "completed.txt"
        hostile_marker = self.root / "hostile-ran.txt"
        target.write_text(
            "param([string]$Started,[string]$Completed)\n"
            "[IO.File]::WriteAllText($Started,'started')\n"
            "Start-Sleep -Milliseconds 1800\n"
            "[IO.File]::WriteAllText($Completed,'completed')\n",
            encoding="utf-8",
            newline="\n",
        )
        replacement.write_text(
            f"[IO.File]::WriteAllText('{hostile_marker}','hostile')\n",
            encoding="utf-8",
            newline="\n",
        )
        contract = self._generate(
            target,
            self._sha256(target),
            ["-Started", str(started), "-Completed", str(completed_marker)],
        )
        self._require_nested_full_language(contract)
        process = self._start(contract)
        try:
            deadline = time.monotonic() + 20
            while not started.exists() and process.poll() is None:
                if time.monotonic() >= deadline:
                    self.fail("held script did not begin within its fixed test deadline")
                time.sleep(0.02)

            with self.assertRaises(PermissionError):
                os.replace(replacement, target)
            stdout, stderr = process.communicate(timeout=20)
            self.assertEqual(process.returncode, 0, f"{stdout}\n{stderr}")
            self.assertTrue(completed_marker.exists())
            self.assertFalse(hostile_marker.exists())
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=5)


class WindowsOfflinePromoterCanonicalDigestTests(unittest.TestCase):
    def test_exact_cpython_runtime_fixture_uses_ordinal_aggregate(self) -> None:
        self.assertEqual(len(CPYTHON_312_RUNTIME_ROWS), 35)
        lines = [
            f"{path}\0{size}\0{digest}"
            for path, size, digest in reversed(CPYTHON_312_RUNTIME_ROWS)
        ]
        aggregate = hashlib.sha256("\n".join(sorted(lines)).encode()).hexdigest()
        expected = "33fde7ec850b34f9981a1f929ec4ed589162df5b2881e7243629ecc32331b932"
        self.assertEqual(aggregate, expected)

        promoter = PROMOTER.read_text(encoding="utf-8")
        self.assertIn(f'$runtimeInventorySha256 = "{expected}"', promoter)
        self.assertGreaterEqual(
            promoter.count("[Array]::Sort($lines, [StringComparer]::Ordinal)"), 2
        )
        self.assertIn(
            '$wheelInventorySha256 = '
            '"86e9ca8b330d504ccded5b58bf270756a450eb89dc1f81766d6400eac2a3795c"',
            promoter,
        )
        self.assertNotIn("629b32ba06e069757e14d3b3e0a254a2", promoter)
        self.assertNotIn("2db517cc305322f5eaddeddcffde298bb", promoter)


if __name__ == "__main__":
    unittest.main()
