from __future__ import annotations

import copy
import hashlib
import io
import json
import os
import shutil
import subprocess
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Mapping, cast
from unittest.mock import patch

import alpaca_bot.autonomy_service as autonomy_service_module
from alpaca_bot.autonomy import (
    BOOTSTRAP_ACKNOWLEDGEMENT,
    INITIAL_CANARY_PROFILE_ID,
    LIVE_MONEY_AUTHORITY,
    POLICY_HASH,
    AutonomyState,
)
from alpaca_bot.autonomy_runtime import TrustedPhaseResult
from alpaca_bot.autonomy_service import (
    PRIVATE_ACL_MAX_ENUMERATED_ENTRIES,
    PRIVATE_ACL_PRINCIPALS,
    PRIVATE_ACL_QUERY_TIMEOUT_SECONDS,
    REQUIRED_TASK_NAMES,
    TASK_PATH,
    TASK_SET_ID,
    WINDOWS_BOOTSTRAP_LAUNCHER,
    WINDOWS_BOOTSTRAP_ROOT,
    WINDOWS_JSON_QUERY_TIMEOUT_SECONDS,
    AutonomyService,
    AutonomyServiceError,
    PrivateAclVerification,
    _verify_dynamic_cohort_capture_runtime_integrity,
    _validate_windows_task_payload,
    _watchdog_start_boundary_is_valid,
    main,
)
from alpaca_bot.percent_equity_risk import paper_standard_policy


UTC = timezone.utc
TEST_BOOTSTRAP_SHA256 = "a" * 64


def valid_windows_task_payload() -> dict[str, object]:
    system_directory = r"C:\Windows\System32"
    times = {
        "Premarket": "2026-07-21T07:45:00",
        "Session": "2026-07-21T08:31:00",
        "SessionEnd": "2026-07-21T15:05:00",
        "Nightly": "2026-07-21T18:00:00",
        "Weekly": "2026-07-19T18:30:00",
    }
    tasks: list[dict[str, object]] = []
    for name in REQUIRED_TASK_NAMES:
        if name == "Watchdog":
            triggers: list[dict[str, object]] = [
                {
                    "Type": "MSFT_TaskBootTrigger",
                    "Enabled": True,
                    "StartBoundary": "",
                    "DelaySeconds": 0,
                    "RandomDelaySeconds": 0,
                    "RepetitionIntervalSeconds": 0,
                    "RepetitionDurationSeconds": 0,
                    "StopAtDurationEnd": False,
                },
                {
                    "Type": "MSFT_TaskTimeTrigger",
                    "Enabled": True,
                    "StartBoundary": "2026-07-21T09:01:48-05:00",
                    "DelaySeconds": 0,
                    "RandomDelaySeconds": 0,
                    "RepetitionIntervalSeconds": 300,
                    "RepetitionDurationSeconds": 315360000,
                    "StopAtDurationEnd": True,
                },
            ]
        else:
            trigger = {
                "Type": (
                    "MSFT_TaskWeeklyTrigger"
                    if name == "Weekly"
                    else "MSFT_TaskDailyTrigger"
                ),
                "Enabled": True,
                "StartBoundary": times[name],
                "DaysInterval": 0 if name == "Weekly" else 1,
                "DaysOfWeek": 1 if name == "Weekly" else 0,
                "WeeksInterval": 1 if name == "Weekly" else 0,
                "DelaySeconds": 0,
                "RandomDelaySeconds": 0,
                "RepetitionIntervalSeconds": 0,
                "RepetitionDurationSeconds": 0,
                "StopAtDurationEnd": False,
            }
            triggers = [trigger]
        tasks.append(
            {
                "Name": name,
                "Path": TASK_PATH,
                "Description": f"Alpaca paper-only autonomy: {name}",
                "State": "Ready",
                "UserId": "operator",
                "UserSid": "S-1-5-21-111-222-333-1001",
                "RunLevel": "Limited",
                "LogonType": "S4U",
                "Enabled": True,
                "MultipleInstances": "IgnoreNew",
                "RestartCount": 3,
                "RestartIntervalSeconds": 60,
                "ExecutionTimeLimitSeconds": 28800,
                "StartWhenAvailable": True,
                "WakeToRun": True,
                "DisallowStartIfOnBatteries": False,
                "StopIfGoingOnBatteries": False,
                "ActionCount": 1,
                "Execute": system_directory + r"\cmd.exe",
                "Arguments": (
                    "/D /Q /V:OFF /C "
                    f'""{autonomy_service_module.WINDOWS_NATIVE_LAUNCHER}" '
                    f'"{name}" "{TEST_BOOTSTRAP_SHA256}" """'
                ),
                "WorkingDirectory": str(WINDOWS_BOOTSTRAP_ROOT),
                "TaskSecurityOwnerSid": "S-1-5-32-544",
                "TaskSecurityProtected": True,
                "TaskSecurityRules": [
                    {
                        "IdentitySid": "S-1-5-18",
                        "AceQualifier": "AccessAllowed",
                        "IsInherited": False,
                        "AccessMaskUnsigned": 0x10000000,
                    },
                    {
                        "IdentitySid": "S-1-5-32-544",
                        "AceQualifier": "AccessAllowed",
                        "IsInherited": False,
                        "AccessMaskUnsigned": 0x10000000,
                    },
                    {
                        "IdentitySid": "S-1-5-21-111-222-333-1001",
                        "AceQualifier": "AccessAllowed",
                        "IsInherited": False,
                        "AccessMaskUnsigned": 0xA0000000,
                    },
                ],
                "Triggers": triggers,
            }
        )
    return {
        "CurrentUser": r"MACHINE\operator",
        "CurrentUserSid": "S-1-5-21-111-222-333-1001",
        "Tasks": tasks,
    }


class FakeTrustedRunner:
    def __init__(self, now: datetime) -> None:
        self.now = now
        self.queued: list[TrustedPhaseResult] = []
        self.latest: dict[str, object] | None = None
        self.calls = 0

    def enqueue(self, result: TrustedPhaseResult) -> None:
        self.queued.append(result)

    def run_phase(
        self, phase: str, *, state: AutonomyState, scheduled_for_utc: datetime
    ) -> TrustedPhaseResult:
        del scheduled_for_utc
        self.calls += 1
        result = (
            self.queued.pop(0)
            if self.queued
            else TrustedPhaseResult(
                phase=phase,
                status="NO_APPLICABLE_WORK",
                reason_code="STATE_PHASE_NOT_APPLICABLE",
                observed_at_utc=self.now,
                source_state=state,
            )
        )
        self.latest = result.receipt
        return result

    def status(self) -> dict[str, object]:
        return {
            "integrity_ok": True,
            "due_job_count": 0,
            "latest_receipt": self.latest,
            "latest_receipts_by_phase": (
                {} if self.latest is None else {str(self.latest["phase"]): self.latest}
            ),
        }


class OfflineCp312ManifestPinTests(unittest.TestCase):
    def test_committed_v12_manifest_matches_the_literal_trust_anchor(self) -> None:
        path = autonomy_service_module.WINDOWS_OFFLINE_RUNTIME_MANIFEST
        expected_sha256 = (
            "0af8c14dc96c99b430e69a99a095ae159a44dc846b424eb005918896bab1d9ce"
        )

        self.assertEqual(
            path,
            Path(__file__).resolve().parents[1]
            / "ops/autonomy/windows-cp312-offline-runtime-manifest.json",
        )
        self.assertEqual(
            expected_sha256,
            autonomy_service_module.WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256,
        )
        self.assertEqual(expected_sha256, hashlib.sha256(path.read_bytes()).hexdigest())
        document = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(1, document["schema_version"])
        self.assertEqual(
            "AAB4_WINDOWS_CP312_OFFLINE_IMAGE_V1", document["manifest_type"]
        )
        self.assertEqual(31, document["wheel_count"])
        self.assertEqual(35, document["runtime_file_count"])
        self.assertEqual(5925, document["dependency_file_count"])
        self.assertEqual(
            "86e9ca8b330d504ccded5b58bf270756a450eb89dc1f81766d6400eac2a3795c",
            document["wheel_inventory_sha256"],
        )
        self.assertEqual(
            "33fde7ec850b34f9981a1f929ec4ed589162df5b2881e7243629ecc32331b932",
            document["runtime_inventory_sha256"],
        )
        self.assertEqual(
            "f06df2fb8378c2f56ef3ac58606d4db06d9f8b2fedf71e6ae29bdebc47d87700",
            document["dependency_inventory_sha256"],
        )


class AutonomyServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "runtime"
        self.offline_repository = Path(self.temporary.name) / "offline-repository"
        self.offline_manifest_path = (
            self.offline_repository
            / "ops/autonomy/windows-cp312-offline-runtime-manifest.json"
        )
        self.offline_manifest_path.parent.mkdir(parents=True)
        requirements_lock = Path(__file__).resolve().parents[1] / "requirements.lock"
        offline_requirements_lock = self.offline_repository / "requirements.lock"
        offline_requirements_lock.write_bytes(requirements_lock.read_bytes())
        self.offline_image_root = Path(self.temporary.name) / "OfflineCp312V1"
        offline_runtime_root = self.offline_image_root / "runtime"
        offline_dependency_root = self.offline_image_root / "dependencies"
        self.trusted_python_root = Path(self.temporary.name) / "BootstrapV1/Python312V1"
        self.trusted_dependency_root = self.trusted_python_root / "Lib/site-packages"
        self.trusted_source_root = Path(self.temporary.name) / "BootstrapV1/SourceV1"
        offline_wheels = [
            {
                "distribution": f"package{index}",
                "version": "1.0.0",
                "filename": f"package{index}-1.0.0-cp312-win_amd64.whl",
                "size": 1,
                "sha256": f"{index:064x}",
            }
            for index in range(1, 32)
        ]
        self.offline_wheel_inventory_sha256 = hashlib.sha256(
            "\n".join(
                sorted(
                    "\0".join(
                        (
                            str(wheel["distribution"]),
                            str(wheel["version"]),
                            str(wheel["filename"]),
                            str(wheel["size"]),
                            str(wheel["sha256"]),
                        )
                    )
                    for wheel in offline_wheels
                )
            ).encode("utf-8")
        ).hexdigest()
        offline_runtime_files = []
        for index in range(35):
            relative_path = "python.exe" if index == 0 else f"runtime{index}.bin"
            contents = f"runtime-{index}".encode("utf-8")
            destination = offline_runtime_root / relative_path
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(contents)
            offline_runtime_files.append(
                {
                    "relative_path": relative_path,
                    "size": len(contents),
                    "sha256": hashlib.sha256(contents).hexdigest(),
                }
            )
            trusted_destination = self.trusted_python_root / relative_path
            trusted_destination.parent.mkdir(parents=True, exist_ok=True)
            trusted_destination.write_bytes(contents)
        dependency_contents = b"alpaca-init"
        dependency_destination = (
            offline_dependency_root / "site-packages/alpaca/__init__.py"
        )
        dependency_destination.parent.mkdir(parents=True, exist_ok=True)
        dependency_destination.write_bytes(dependency_contents)
        trusted_dependency_destination = (
            self.trusted_dependency_root / "site-packages/alpaca/__init__.py"
        )
        trusted_dependency_destination.parent.mkdir(parents=True, exist_ok=True)
        trusted_dependency_destination.write_bytes(dependency_contents)
        offline_dependency_files = [
            {
                "relative_path": "site-packages/alpaca/__init__.py",
                "size": len(dependency_contents),
                "sha256": hashlib.sha256(dependency_contents).hexdigest(),
                "wheel_filename": "package1-1.0.0-cp312-win_amd64.whl",
                "archive_path": "alpaca/__init__.py",
                "install_scheme": "purelib",
            }
        ]
        self.offline_runtime_inventory_sha256 = hashlib.sha256(
            "\n".join(
                sorted(
                    "\0".join(
                        (
                            str(entry["relative_path"]),
                            str(entry["size"]),
                            str(entry["sha256"]),
                        )
                    )
                    for entry in offline_runtime_files
                )
            ).encode("utf-8")
        ).hexdigest()
        self.offline_dependency_inventory_sha256 = hashlib.sha256(
            "\n".join(
                sorted(
                    "\0".join(
                        (
                            str(entry["relative_path"]),
                            str(entry["size"]),
                            str(entry["sha256"]),
                            str(entry["wheel_filename"]),
                            str(entry["archive_path"]),
                            str(entry["install_scheme"]),
                        )
                    )
                    for entry in offline_dependency_files
                )
            ).encode("utf-8")
        ).hexdigest()
        self.offline_manifest = {
            "schema_version": 1,
            "manifest_type": "AAB4_WINDOWS_CP312_OFFLINE_IMAGE_V1",
            "python_version": "3.12.10",
            "python_tag": "cp312",
            "abi_tag": "cp312",
            "platform_tag": "win_amd64",
            "requirements_lock_sha256": hashlib.sha256(
                requirements_lock.read_bytes()
            ).hexdigest(),
            "python_archive": {
                "filename": "python-3.12.10-embed-amd64.zip",
                "size": 11133606,
                "sha256": "b" * 64,
            },
            "python_sigstore_sha256": "a" * 64,
            "python_sigstore_filename": "python-3.12.10-embed-amd64.zip.sigstore",
            "python_sigstore_size": 4915,
            "python_sigstore_identity": "thomas@python.org",
            "python_sigstore_issuer": "https://accounts.google.com",
            "python_sigstore_verification": "NOT_PERFORMED_PINNED_BUNDLE_ONLY",
            "wheel_count": 31,
            "wheel_inventory_sha256": self.offline_wheel_inventory_sha256,
            "runtime_file_count": 35,
            "dependency_file_count": 1,
            "runtime_inventory_sha256": self.offline_runtime_inventory_sha256,
            "dependency_inventory_sha256": self.offline_dependency_inventory_sha256,
            "wheels": offline_wheels,
            "runtime_files": offline_runtime_files,
            "dependency_files": offline_dependency_files,
        }
        self.offline_manifest_path.write_text(
            json.dumps(self.offline_manifest, sort_keys=True), encoding="utf-8"
        )
        self.offline_manifest_sha256 = hashlib.sha256(
            self.offline_manifest_path.read_bytes()
        ).hexdigest()
        self.release_manifest_path = (
            self.offline_repository
            / "ops/autonomy/windows-release-source-manifest.json"
        )
        release_roles = (
            ("ops/autonomy/Invoke-TrustedAutonomyBootstrap.ps1", "bootstrap"),
            ("ops/autonomy/Invoke-AutonomyPhase.ps1", "wrapper"),
            ("ops/autonomy/run_premarket.ps1", "wrapper"),
            ("ops/autonomy/run_session.ps1", "wrapper"),
            ("ops/autonomy/run_session_end.ps1", "wrapper"),
            ("ops/autonomy/run_nightly_autonomy.ps1", "wrapper"),
            ("ops/autonomy/run_weekly_autonomy.ps1", "wrapper"),
            ("ops/autonomy/run_watchdog.ps1", "wrapper"),
            ("ops/autonomy/run_dynamic_cohort_capture.ps1", "wrapper"),
            ("alpaca_bot/autonomy_service.py", "application"),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260824_r24.json",
                "research_binding",
            ),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260908_r50.json",
                "research_binding",
            ),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260908_r51.json",
                "research_binding",
            ),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260908_r52.json",
                "research_binding",
            ),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260908_r53.json",
                "research_binding",
            ),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260908_r54.json",
                "research_binding",
            ),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260908_r55.json",
                "research_binding",
            ),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260909_r56.json",
                "research_binding",
            ),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260910_r57.json",
                "research_binding",
            ),
            (
                "artifacts/baselines/"
                "strategy_v1_runtime_v9_source_amendment_20260914_r61.json",
                "research_binding",
            ),
        )
        release_files = []
        for index, (relative_path, role) in enumerate(release_roles):
            contents = f"release-source-{index}".encode("utf-8")
            destination = self.offline_repository / relative_path
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(contents)
            release_files.append(
                {
                    "relative_path": relative_path,
                    "role": role,
                    "size": len(contents),
                    "sha256": hashlib.sha256(contents).hexdigest(),
                }
            )
        release_manifest = {
            "schema_version": 1,
            "manifest_type": "AAB4_WINDOWS_RELEASE_SOURCE_V1",
            "file_count": len(release_files),
            "aggregate_sha256": hashlib.sha256(
                "\n".join(
                    sorted(
                        "\0".join(
                            (
                                str(entry["relative_path"]),
                                str(entry["role"]),
                                str(entry["size"]),
                                str(entry["sha256"]),
                            )
                        )
                        for entry in release_files
                    )
                ).encode("utf-8")
            ).hexdigest(),
            "files": release_files,
        }
        self.release_manifest_path.write_text(
            json.dumps(release_manifest, sort_keys=True), encoding="utf-8"
        )
        self.release_manifest_sha256 = hashlib.sha256(
            self.release_manifest_path.read_bytes()
        ).hexdigest()
        self.release_manifest = release_manifest
        self.trusted_image_inventory_path = (
            Path(self.temporary.name) / "python-image-inventory.json"
        )
        dependency_content_inventory_sha256 = hashlib.sha256(
            "\n".join(
                sorted(
                    "\0".join(
                        (
                            str(entry["relative_path"]),
                            str(entry["size"]),
                            str(entry["sha256"]),
                        )
                    )
                    for entry in offline_dependency_files
                )
            ).encode("utf-8")
        ).hexdigest()
        source_contents = b"alpaca-source"
        source_destination = self.trusted_source_root / "alpaca_bot/__init__.py"
        source_destination.parent.mkdir(parents=True, exist_ok=True)
        source_destination.write_bytes(source_contents)
        trusted_image_files = (
            [{"scope": "runtime", **entry} for entry in offline_runtime_files]
            + [
                {
                    "scope": "dependency",
                    "relative_path": str(entry["relative_path"]),
                    "size": entry["size"],
                    "sha256": str(entry["sha256"]),
                }
                for entry in offline_dependency_files
            ]
            + [
                {
                    "scope": "source",
                    "relative_path": "alpaca_bot/__init__.py",
                    "size": len(source_contents),
                    "sha256": hashlib.sha256(source_contents).hexdigest(),
                }
            ]
        )
        trusted_image_files.sort(
            key=lambda entry: (str(entry["scope"]), str(entry["relative_path"]))
        )
        trusted_image_inventory = {
            "schema_version": 2,
            "inventory_type": "AAB4_PROTECTED_PYTHON_IMAGE_V2",
            "runtime_root": str(self.trusted_python_root),
            "dependency_root": str(self.trusted_dependency_root),
            "source_root": str(self.trusted_source_root),
            "runtime_file_count": len(offline_runtime_files),
            "runtime_inventory_sha256": self.offline_runtime_inventory_sha256,
            "dependency_file_count": len(offline_dependency_files),
            "dependency_content_inventory_sha256": (
                dependency_content_inventory_sha256
            ),
            "source_file_count": 1,
            "file_count": len(trusted_image_files),
            "aggregate_sha256": hashlib.sha256(
                "\n".join(
                    "\0".join(
                        (
                            str(entry["scope"]),
                            str(entry["relative_path"]),
                            str(entry["size"]),
                            str(entry["sha256"]),
                        )
                    )
                    for entry in trusted_image_files
                ).encode("utf-8")
            ).hexdigest(),
            "files": trusted_image_files,
        }
        self.trusted_image_inventory_aggregate_sha256 = str(
            trusted_image_inventory["aggregate_sha256"]
        )
        self.trusted_image_inventory_path.write_text(
            json.dumps(trusted_image_inventory, sort_keys=True), encoding="utf-8"
        )
        self.trusted_image_inventory_sha256 = hashlib.sha256(
            self.trusted_image_inventory_path.read_bytes()
        ).hexdigest()
        self.trusted_dependency_content_inventory_sha256 = (
            dependency_content_inventory_sha256
        )
        self.sealed_offline_manifest_path = (
            self.offline_image_root / "trusted-manifest.json"
        )
        self.sealed_offline_manifest_path.parent.mkdir(parents=True, exist_ok=True)
        self.sealed_offline_manifest_path.write_bytes(
            self.offline_manifest_path.read_bytes()
        )
        offline_manifest_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_OFFLINE_RUNTIME_MANIFEST",
            self.offline_manifest_path,
        )
        offline_image_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_OFFLINE_IMAGE_ROOT",
            self.offline_image_root,
        )
        offline_manifest_sha_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256",
            self.offline_manifest_sha256,
        )
        offline_wheel_inventory_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_OFFLINE_WHEEL_INVENTORY_SHA256",
            self.offline_wheel_inventory_sha256,
        )
        trusted_image_inventory_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_TRUSTED_IMAGE_INVENTORY",
            self.trusted_image_inventory_path,
        )
        sealed_offline_manifest_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_OFFLINE_INSTALLED_MANIFEST",
            self.sealed_offline_manifest_path,
        )
        trusted_python_root_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_TRUSTED_PYTHON_ROOT",
            self.trusted_python_root,
        )
        trusted_dependency_root_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_TRUSTED_DEPENDENCY_ROOT",
            self.trusted_dependency_root,
        )
        trusted_source_root_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_TRUSTED_SOURCE_ROOT",
            self.trusted_source_root,
        )
        release_manifest_patch = patch.object(
            autonomy_service_module,
            "WINDOWS_RELEASE_SOURCE_MANIFEST",
            self.release_manifest_path,
        )
        offline_manifest_patch.start()
        offline_image_patch.start()
        offline_manifest_sha_patch.start()
        offline_wheel_inventory_patch.start()
        trusted_image_inventory_patch.start()
        sealed_offline_manifest_patch.start()
        trusted_python_root_patch.start()
        trusted_dependency_root_patch.start()
        trusted_source_root_patch.start()
        release_manifest_patch.start()
        self.addCleanup(offline_manifest_patch.stop)
        self.addCleanup(offline_image_patch.stop)
        self.addCleanup(offline_manifest_sha_patch.stop)
        self.addCleanup(offline_wheel_inventory_patch.stop)
        self.addCleanup(trusted_image_inventory_patch.stop)
        self.addCleanup(sealed_offline_manifest_patch.stop)
        self.addCleanup(trusted_python_root_patch.stop)
        self.addCleanup(trusted_dependency_root_patch.stop)
        self.addCleanup(trusted_source_root_patch.stop)
        self.addCleanup(release_manifest_patch.stop)
        self.now = datetime(2026, 7, 21, 14, 0, tzinfo=UTC)
        self.runner = FakeTrustedRunner(self.now)
        self.service = AutonomyService(
            self.root,
            now=lambda: self.now,
            phase_runner=self.runner,
            task_verifier=lambda _watchdog_start, _contract_sha: True,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, sha: (
                sha
                in {
                    TEST_BOOTSTRAP_SHA256,
                    self.offline_manifest_sha256,
                    self.trusted_image_inventory_sha256,
                }
            ),
            dynamic_capture_integrity_verifier=lambda _repository_root: {},
        )

    def installation_manifest(self) -> dict[str, object]:
        return {
            "schema_version": 3,
            "task_set_id": TASK_SET_ID,
            "task_path": TASK_PATH,
            "task_names": list(REQUIRED_TASK_NAMES),
            "run_level": "LIMITED",
            "logon_type": "S4U",
            "multiple_instances": "IGNORE_NEW",
            "principal_current_user": True,
            "tasks_enabled": True,
            "exact_action_trigger_settings": True,
            "trusted_prepython_bootstrap": True,
            "bootstrap_launcher_path": str(WINDOWS_BOOTSTRAP_LAUNCHER),
            "bootstrap_launcher_sha256": TEST_BOOTSTRAP_SHA256,
            "bootstrap_contract_path": str(
                autonomy_service_module.WINDOWS_BOOTSTRAP_CONTRACT
            ),
            "bootstrap_contract_sha256": TEST_BOOTSTRAP_SHA256,
            "bootstrap_contract_target_count": 128,
            "native_cmd_path": r"C:\Windows\System32\cmd.exe",
            "native_cmd_sha256": TEST_BOOTSTRAP_SHA256,
            "system_powershell_path": (
                r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe"
            ),
            "system_powershell_sha256": TEST_BOOTSTRAP_SHA256,
            "native_launcher_path": str(
                autonomy_service_module.WINDOWS_NATIVE_LAUNCHER
            ),
            "native_launcher_sha256": TEST_BOOTSTRAP_SHA256,
            "trusted_python_path": str(autonomy_service_module.WINDOWS_TRUSTED_PYTHON),
            "trusted_python_sha256": TEST_BOOTSTRAP_SHA256,
            "trusted_entrypoint_path": str(
                autonomy_service_module.WINDOWS_TRUSTED_ENTRYPOINT
            ),
            "trusted_entrypoint_sha256": TEST_BOOTSTRAP_SHA256,
            "trusted_source_map_path": str(
                autonomy_service_module.WINDOWS_TRUSTED_SOURCE_MAP
            ),
            "trusted_source_map_sha256": TEST_BOOTSTRAP_SHA256,
            "trusted_dependency_entries_path": str(
                autonomy_service_module.WINDOWS_TRUSTED_DEPENDENCY_ENTRIES
            ),
            "trusted_dependency_entries_sha256": TEST_BOOTSTRAP_SHA256,
            "trusted_image_inventory_path": str(
                autonomy_service_module.WINDOWS_TRUSTED_IMAGE_INVENTORY
            ),
            "trusted_image_inventory_sha256": self.trusted_image_inventory_sha256,
            "trusted_image_file_count": 37,
            "trusted_image_inventory_aggregate_sha256": (
                self.trusted_image_inventory_aggregate_sha256
            ),
            "trusted_runtime_root": str(
                autonomy_service_module.WINDOWS_TRUSTED_PYTHON_ROOT
            ),
            "trusted_runtime_file_count": 35,
            "trusted_runtime_inventory_sha256": self.offline_runtime_inventory_sha256,
            "trusted_dependency_root": str(
                autonomy_service_module.WINDOWS_TRUSTED_DEPENDENCY_ROOT
            ),
            "trusted_dependency_file_count": 1,
            "trusted_dependency_content_inventory_sha256": (
                self.trusted_dependency_content_inventory_sha256
            ),
            "trusted_offline_committed_manifest_path": str(
                autonomy_service_module.WINDOWS_OFFLINE_RUNTIME_MANIFEST
            ),
            "trusted_offline_committed_manifest_sha256": self.offline_manifest_sha256,
            "trusted_offline_sealed_manifest_path": str(
                autonomy_service_module.WINDOWS_OFFLINE_INSTALLED_MANIFEST
            ),
            "trusted_offline_sealed_manifest_sha256": self.offline_manifest_sha256,
            "trusted_release_manifest_path": str(
                autonomy_service_module.WINDOWS_RELEASE_SOURCE_MANIFEST
            ),
            "trusted_release_manifest_sha256": self.release_manifest_sha256,
            "trusted_release_file_count": self.release_manifest["file_count"],
            "trusted_release_inventory_sha256": self.release_manifest[
                "aggregate_sha256"
            ],
            "trusted_offline_image_root": str(
                autonomy_service_module.WINDOWS_OFFLINE_IMAGE_ROOT
            ),
            "trusted_offline_requirements_lock_sha256": self.offline_manifest[
                "requirements_lock_sha256"
            ],
            "trusted_offline_python_archive_filename": (
                "python-3.12.10-embed-amd64.zip"
            ),
            "trusted_offline_python_archive_size": 11133606,
            "trusted_offline_python_archive_sha256": "b" * 64,
            "trusted_offline_python_sigstore_sha256": "a" * 64,
            "trusted_offline_python_sigstore_filename": (
                "python-3.12.10-embed-amd64.zip.sigstore"
            ),
            "trusted_offline_python_sigstore_size": 4915,
            "trusted_offline_python_sigstore_identity": "thomas@python.org",
            "trusted_offline_python_sigstore_issuer": "https://accounts.google.com",
            "trusted_offline_python_sigstore_verification": (
                "NOT_PERFORMED_PINNED_BUNDLE_ONLY"
            ),
            "trusted_offline_wheel_count": 31,
            "trusted_offline_wheel_inventory_sha256": (
                self.offline_wheel_inventory_sha256
            ),
            "trusted_offline_runtime_root": str(
                Path(
                    str(autonomy_service_module.WINDOWS_OFFLINE_IMAGE_ROOT)
                    + r"\runtime"
                )
            ),
            "trusted_offline_runtime_file_count": 35,
            "trusted_offline_runtime_inventory_path": str(
                autonomy_service_module.WINDOWS_OFFLINE_INSTALLED_MANIFEST
            ),
            "trusted_offline_dependency_file_count": 1,
            "trusted_offline_dependency_inventory_path": str(
                autonomy_service_module.WINDOWS_OFFLINE_INSTALLED_MANIFEST
            ),
            "trusted_offline_runtime_inventory_sha256": (
                self.offline_runtime_inventory_sha256
            ),
            "trusted_offline_dependency_root": str(
                Path(
                    str(autonomy_service_module.WINDOWS_OFFLINE_IMAGE_ROOT)
                    + r"\dependencies"
                )
            ),
            "trusted_offline_dependency_inventory_sha256": (
                self.offline_dependency_inventory_sha256
            ),
            "python_isolated_flags": ["-I", "-S", "-B"],
            "allowed_entry_ids": [
                "AUTONOMY_SERVICE",
                "DYNAMIC_COHORT_CAPTURE",
                "LIVE_DASHBOARD",
            ],
            "bootstrap_root_administrator_owned": True,
            "bootstrap_principal_read_execute_only": True,
            "task_objects_administrator_owned": True,
            "task_object_dacl_protected": True,
            "task_principal_action_mutation_denied": True,
            "restart_count": 3,
            "restart_interval_seconds": 60,
            "execution_time_limit_seconds": 28800,
            "acl_principals": list(PRIVATE_ACL_PRINCIPALS),
            "runtime_parent_acl_applied": True,
            "private_state_acl_applied": True,
            "private_credential_acl_applied": True,
            "paper_only": True,
            "live_endpoint_absent": True,
            "loopback_dashboard": True,
            "watchdog_repeat_start_boundary": "2026-07-21T09:01:48-05:00",
            "installed_at_utc": self.now.isoformat(),
        }

    def install_and_acknowledge(self) -> None:
        self.service.record_tasks_installed(self.installation_manifest())
        self.service.acknowledge_bootstrap(
            exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
            credential_rotation_confirmed=True,
            private_credentials_present=True,
        )

    def build_dynamic_capture_integrity_fixture(
        self,
        repository_root: Path,
    ) -> tuple[str, str, str]:
        source_root = Path(__file__).resolve().parents[1]
        source_manifests = tuple(
            (
                source_root
                / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
            ).glob(autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_GLOB)
        )
        self.assertEqual(1, len(source_manifests))
        source_manifest = source_manifests[0]
        document = json.loads(source_manifest.read_text(encoding="utf-8"))
        amendment = document["source_binding_amendment"]
        for group in (
            "replacements_for_parent_source_bindings",
            "implementation_bindings",
        ):
            for row in amendment[group]:
                source = source_root / row["path"]
                destination = repository_root / row["path"]
                destination.parent.mkdir(parents=True, exist_ok=True)
                raw = source.read_bytes()
                destination.write_bytes(raw)
        parent_relative = autonomy_service_module.DYNAMIC_COHORT_PARENT_MANIFEST
        parent_source = source_root / parent_relative
        parent_destination = repository_root / parent_relative
        parent_destination.parent.mkdir(parents=True, exist_ok=True)
        parent_destination.write_bytes(parent_source.read_bytes())
        manifest_relative = source_manifest.relative_to(source_root).as_posix()
        manifest_destination = repository_root / manifest_relative
        manifest_destination.parent.mkdir(parents=True, exist_ok=True)
        raw_manifest = source_manifest.read_bytes()
        manifest_destination.write_bytes(raw_manifest)
        for pattern in (
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_GLOB,
            autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_GLOB,
        ):
            source_amendments = tuple(
                (
                    source_root
                    / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
                ).glob(pattern)
            )
            self.assertEqual(1, len(source_amendments))
            source_amendment = source_amendments[0]
            source_amendment_destination = (
                repository_root / source_amendment.relative_to(source_root)
            )
            source_amendment_destination.parent.mkdir(parents=True, exist_ok=True)
            source_amendment_destination.write_bytes(source_amendment.read_bytes())
        return (
            manifest_relative,
            hashlib.sha256(raw_manifest).hexdigest(),
            document["integrity"]["specification_sha256"],
        )

    def rewrite_dynamic_capture_source_amendment(
        self,
        repository_root: Path,
        mutate: Callable[[dict[str, object]], None],
    ) -> Path:
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        candidates = tuple(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_GLOB
            )
        )
        self.assertEqual(1, len(candidates))
        original = candidates[0]
        document = json.loads(original.read_text(encoding="utf-8"))
        mutate(document)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        document["integrity"]["content_sha256"] = content_sha256
        document["integrity"]["content_address"] = f"sha256:{content_sha256}"
        raw = (
            json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        ).encode("utf-8")
        byte_sha256 = hashlib.sha256(raw).hexdigest()
        replacement = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREFIX}"
            f"{byte_sha256}.json"
        )
        original.unlink()
        replacement.write_bytes(raw)
        return replacement

    def rewrite_dynamic_capture_source_successor(
        self,
        repository_root: Path,
        mutate: Callable[[dict[str, object]], None],
    ) -> Path:
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        candidates = tuple(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB
            )
        )
        self.assertEqual(1, len(candidates))
        original = candidates[0]
        document = json.loads(original.read_text(encoding="utf-8"))
        mutate(document)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        document["integrity"]["content_sha256"] = content_sha256
        document["integrity"]["content_address"] = f"sha256:{content_sha256}"
        raw = (
            json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        ).encode("utf-8")
        byte_sha256 = hashlib.sha256(raw).hexdigest()
        replacement = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}"
            f"{byte_sha256}.json"
        )
        original.unlink()
        replacement.write_bytes(raw)
        return replacement

    def rewrite_dynamic_capture_source_successor_r7(
        self,
        repository_root: Path,
        mutate: Callable[[dict[str, object]], None],
    ) -> Path:
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        candidates = tuple(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_GLOB
            )
        )
        self.assertEqual(1, len(candidates))
        original = candidates[0]
        document = json.loads(original.read_text(encoding="utf-8"))
        mutate(document)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        document["integrity"]["content_sha256"] = content_sha256
        document["integrity"]["content_address"] = f"sha256:{content_sha256}"
        raw = (
            json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        ).encode("utf-8")
        byte_sha256 = hashlib.sha256(raw).hexdigest()
        replacement = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREFIX}"
            f"{byte_sha256}.json"
        )
        original.unlink()
        replacement.write_bytes(raw)
        return replacement

    def rewrite_dynamic_capture_source_successor_r8(
        self,
        repository_root: Path,
        mutate: Callable[[dict[str, object]], None],
    ) -> tuple[Path, str]:
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        candidates = tuple(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_GLOB
            )
        )
        self.assertEqual(1, len(candidates))
        original = candidates[0]
        document = json.loads(original.read_text(encoding="utf-8"))
        mutate(document)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        document["integrity"]["content_sha256"] = content_sha256
        document["integrity"]["content_address"] = f"sha256:{content_sha256}"
        raw = (
            json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        ).encode("utf-8")
        byte_sha256 = hashlib.sha256(raw).hexdigest()
        replacement = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PREFIX}"
            f"{byte_sha256}.json"
        )
        original.unlink()
        replacement.write_bytes(raw)
        return replacement, content_sha256

    def rewrite_dynamic_capture_source_successor_r9(
        self,
        repository_root: Path,
        mutate: Callable[[dict[str, object]], None],
    ) -> tuple[Path, str]:
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        candidates = tuple(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_GLOB
            )
        )
        self.assertEqual(1, len(candidates))
        original = candidates[0]
        document = json.loads(original.read_text(encoding="utf-8"))
        mutate(document)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        document["integrity"]["content_sha256"] = content_sha256
        document["integrity"]["content_address"] = f"sha256:{content_sha256}"
        raw = (
            json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        ).encode("utf-8")
        byte_sha256 = hashlib.sha256(raw).hexdigest()
        replacement = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PREFIX}"
            f"{byte_sha256}.json"
        )
        original.unlink()
        replacement.write_bytes(raw)
        return replacement, content_sha256

    def rewrite_dynamic_capture_source_successor_r10(
        self,
        repository_root: Path,
        mutate: Callable[[dict[str, object]], None],
    ) -> tuple[Path, str]:
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        candidates = tuple(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_GLOB
            )
        )
        self.assertEqual(1, len(candidates))
        original = candidates[0]
        document = json.loads(original.read_text(encoding="utf-8"))
        mutate(document)
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        document["integrity"]["content_sha256"] = content_sha256
        document["integrity"]["content_address"] = f"sha256:{content_sha256}"
        raw = (
            json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        ).encode("utf-8")
        byte_sha256 = hashlib.sha256(raw).hexdigest()
        replacement = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PREFIX}"
            f"{byte_sha256}.json"
        )
        original.unlink()
        replacement.write_bytes(raw)
        return replacement, content_sha256

    def enqueue_session_startup(self) -> None:
        self.runner.enqueue(
            TrustedPhaseResult(
                phase="session",
                status="TRUSTED_TRANSITION_READY",
                reason_code="READ_ONLY_PREFLIGHT_PASSED",
                observed_at_utc=self.now,
                source_state=AutonomyState.READ_ONLY_PREFLIGHT,
                target_state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                transition_facts={
                    "read_only_preflight_passed": True,
                    "account_binding_verified": True,
                    "official_session_calendar_loaded": True,
                    "data_streams_healthy": True,
                    "reconciliation_clean": True,
                    "broker_positions_flat": True,
                    "open_orders_zero": True,
                    "unresolved_intents_zero": True,
                },
            )
        )
        self.runner.enqueue(
            TrustedPhaseResult(
                phase="session",
                status="TRUSTED_TRANSITION_READY",
                reason_code="PRESERVED_PAPER_LIFECYCLE_AND_FRESH_STATE_VERIFIED",
                observed_at_utc=self.now,
                source_state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                target_state=AutonomyState.DETERMINISTIC_CANARY_READY,
                transition_facts={
                    "paper_lifecycle_validated": True,
                    "durable_intent_proved": True,
                    "paper_host_verified": True,
                    "broker_acknowledgement_proved": True,
                    "owner_scoped_cancel_proved": True,
                    "fill_and_partial_fill_handling_proved": True,
                    "owned_entry_exit_proved": True,
                    "flat_confirmed": True,
                    "restart_reconciliation_passed": True,
                    "zero_unowned_mutations": True,
                },
            )
        )
        self.runner.enqueue(
            TrustedPhaseResult(
                phase="session",
                status="TRUSTED_SESSION_NO_TRADE",
                reason_code="SESSION_CLOSED_WITHOUT_ENTRY",
                observed_at_utc=self.now,
                source_state=AutonomyState.DETERMINISTIC_CANARY_READY,
                orders_submitted=0,
            )
        )

    def seed_active_session_worker(self) -> None:
        with self.service.scheduler._connection() as connection:
            connection.execute(
                "INSERT INTO scheduler_leases "
                "(lane,owner,invocation_token,expires_at_utc,heartbeat_at_utc) "
                "VALUES(?,?,?,?,?)",
                (
                    "executor",
                    "private-owner",
                    "private-token",
                    (self.now + timedelta(seconds=45)).isoformat(),
                    self.now.isoformat(),
                ),
            )
            connection.execute(
                "INSERT INTO scheduler_jobs "
                "(job_id,job_name,lane,scheduled_for_utc,status,started_at_utc,"
                "finished_at_utc,result_json) VALUES(?,?,?,?,?,?,?,?)",
                (
                    "job-active-session",
                    "autonomy_session_r3_deterministic_canary_ready",
                    "executor",
                    self.now.isoformat(),
                    "running",
                    self.now.isoformat(),
                    None,
                    "{}",
                ),
            )

    def test_complete_windows_task_payload_requires_every_exact_contract_field(
        self,
    ) -> None:
        payload = valid_windows_task_payload()
        self.assertTrue(
            _validate_windows_task_payload(
                payload,
                repository_root=Path(r"C:\repo"),
                system_directory=Path(r"C:\Windows\System32"),
                expected_watchdog_start_boundary="2026-07-21T09:01:48-05:00",
                expected_contract_sha256=TEST_BOOTSTRAP_SHA256,
            )
        )

        mutations = [
            (
                "wrong principal",
                lambda value: value["Tasks"][0].__setitem__(
                    "UserSid", "S-1-5-21-111-222-333-1002"
                ),
            ),
            (
                "unresolved principal",
                lambda value: value["Tasks"][0].__setitem__("UserSid", ""),
            ),
            (
                "disabled",
                lambda value: value["Tasks"][0].__setitem__("State", "Disabled"),
            ),
            (
                "additional action",
                lambda value: value["Tasks"][0].__setitem__("ActionCount", 2),
            ),
            (
                "wrong launcher arguments",
                lambda value: value["Tasks"][0].__setitem__("Arguments", "wrong"),
            ),
            (
                "PowerShell action bypasses native launcher",
                lambda value: value["Tasks"][0].__setitem__(
                    "Execute",
                    r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe",
                ),
            ),
            (
                "cmd delayed expansion is enabled",
                lambda value: value["Tasks"][0].__setitem__(
                    "Arguments",
                    str(value["Tasks"][0]["Arguments"]).replace("/V:OFF", "/V:ON"),
                ),
            ),
            (
                "cmd action uses an escaped executable",
                lambda value: value["Tasks"][0].__setitem__(
                    "Execute", r"C:\Temp\cmd.exe"
                ),
            ),
            (
                "wrong bootstrap working directory",
                lambda value: value["Tasks"][0].__setitem__(
                    "WorkingDirectory", r"C:\repo"
                ),
            ),
            (
                "task security owner drift",
                lambda value: value["Tasks"][0].__setitem__(
                    "TaskSecurityOwnerSid", value["CurrentUserSid"]
                ),
            ),
            (
                "task security inheritance enabled",
                lambda value: value["Tasks"][0].__setitem__(
                    "TaskSecurityProtected", False
                ),
            ),
            (
                "task principal can mutate action",
                lambda value: value["Tasks"][0]["TaskSecurityRules"][2].__setitem__(
                    "AccessMaskUnsigned", 0x10000000
                ),
            ),
            (
                "wrong restart",
                lambda value: value["Tasks"][0].__setitem__(
                    "RestartIntervalSeconds", 120
                ),
            ),
            (
                "wrong daily time",
                lambda value: value["Tasks"][1]["Triggers"][0].__setitem__(
                    "StartBoundary", "2026-07-21T08:32:00"
                ),
            ),
            (
                "daily trigger is not minute aligned",
                lambda value: value["Tasks"][1]["Triggers"][0].__setitem__(
                    "StartBoundary", "2026-07-21T08:31:01"
                ),
            ),
            (
                "wrong watchdog boundary",
                lambda value: value["Tasks"][5]["Triggers"][1].__setitem__(
                    "StartBoundary", "2026-07-21T09:01:49-05:00"
                ),
            ),
            (
                "wrong watchdog repetition",
                lambda value: value["Tasks"][5]["Triggers"][1].__setitem__(
                    "RepetitionIntervalSeconds", 600
                ),
            ),
            (
                "extra task",
                lambda value: value["Tasks"].append(copy.deepcopy(value["Tasks"][0])),
            ),
        ]
        for label, mutate in mutations:
            with self.subTest(label=label):
                changed = copy.deepcopy(payload)
                mutate(changed)
                self.assertFalse(
                    _validate_windows_task_payload(
                        changed,
                        repository_root=Path(r"C:\repo"),
                        system_directory=Path(r"C:\Windows\System32"),
                        expected_watchdog_start_boundary="2026-07-21T09:01:48-05:00",
                        expected_contract_sha256=TEST_BOOTSTRAP_SHA256,
                    )
                )

    def test_watchdog_boundary_accepts_scheduler_seconds_and_rejects_bad_values(
        self,
    ) -> None:
        self.assertTrue(_watchdog_start_boundary_is_valid("2026-07-21T18:26:48-05:00"))
        self.assertTrue(_watchdog_start_boundary_is_valid("2026-07-21T23:26:48Z"))
        self.assertTrue(_watchdog_start_boundary_is_valid("2026-07-21T18:26:48"))
        for value in (
            "2026-07-21",
            "2026-07-21T18:26",
            "2026-07-21T18:26:48.123-05:00",
            "not-a-boundary",
            "",
        ):
            with self.subTest(value=value):
                self.assertFalse(_watchdog_start_boundary_is_valid(value))

    def test_windows_json_query_uses_the_bounded_timeout(self) -> None:
        completed = subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout='{"Valid":true}',
            stderr="",
        )
        with (
            patch("alpaca_bot.autonomy_service.os.name", "nt"),
            patch(
                "alpaca_bot.autonomy_service.subprocess.run",
                return_value=completed,
            ) as run,
        ):
            payload = AutonomyService._run_windows_json_query("'{}' | ConvertFrom-Json")

        self.assertEqual({"Valid": True}, payload)
        self.assertEqual(60, WINDOWS_JSON_QUERY_TIMEOUT_SECONDS)
        self.assertEqual(
            WINDOWS_JSON_QUERY_TIMEOUT_SECONDS,
            run.call_args.kwargs["timeout"],
        )
        self.assertEqual(
            "Invoke-Expression ([Console]::In.ReadToEnd())",
            run.call_args.args[0][-1],
        )
        self.assertEqual(
            str(
                autonomy_service_module._windows_trusted_manifest_paths()[
                    "system_powershell_path"
                ]
            ),
            run.call_args.args[0][0],
        )
        self.assertEqual("'{}' | ConvertFrom-Json", run.call_args.kwargs["input"])

    def test_windows_json_query_fails_closed_on_process_or_json_failure(self) -> None:
        failures = (
            subprocess.TimeoutExpired(
                cmd="powershell.exe",
                timeout=WINDOWS_JSON_QUERY_TIMEOUT_SECONDS,
            ),
            subprocess.CompletedProcess(
                args=[],
                returncode=1,
                stdout='{"Valid":true}',
                stderr="query failed",
            ),
            subprocess.CompletedProcess(
                args=[],
                returncode=0,
                stdout="not-json",
                stderr="",
            ),
        )
        for failure in failures:
            with self.subTest(failure=type(failure).__name__):
                run_kwargs: dict[str, object] = (
                    {"side_effect": failure}
                    if isinstance(failure, BaseException)
                    else {"return_value": failure}
                )
                with (
                    patch("alpaca_bot.autonomy_service.os.name", "nt"),
                    patch(
                        "alpaca_bot.autonomy_service.subprocess.run",
                        **run_kwargs,
                    ) as run,
                ):
                    payload = AutonomyService._run_windows_json_query(
                        "'{}' | ConvertFrom-Json"
                    )

                self.assertIsNone(payload)
                self.assertEqual(
                    WINDOWS_JSON_QUERY_TIMEOUT_SECONDS,
                    run.call_args.kwargs["timeout"],
                )

    @unittest.skipUnless(os.name == "nt", "Windows PowerShell parser is required")
    def test_generated_windows_verifier_scripts_parse_without_querying_tasks(
        self,
    ) -> None:
        scripts: list[str] = []

        def capture(script: str, **_kwargs: object) -> tuple[None, str]:
            scripts.append(script)
            return None, "WINDOWS_QUERY_FAILED"

        with patch.object(
            AutonomyService,
            "_run_windows_json_query_with_status",
            side_effect=capture,
        ):
            self.assertFalse(
                AutonomyService._verify_windows_task_set(
                    "2026-07-21T09:01:48-05:00",
                    TEST_BOOTSTRAP_SHA256,
                )
            )
            self.assertFalse(AutonomyService._verify_windows_task_set_absent())
            self.assertFalse(self.service._verify_private_acl_contract())
        self.assertEqual(3, len(scripts))
        self.assertNotIn("private static int ScanDirectory", scripts[2])
        self.assertNotIn("EnumerateFileSystemInfos", scripts[2])
        self.assertIn("AccessControlSections.Access", scripts[2])
        self.assertIn("AccessControlSections.Owner", scripts[2])
        self.assertIn("AreAccessRulesProtected", scripts[2])
        self.assertIn("protectedTargets.Contains(target.FullPath)", scripts[2])
        self.assertIn("GetKernelObjectSecurity", scripts[2])
        self.assertIn("ReadSecurity(handle", scripts[2])
        self.assertIn("acl.GetOwner(", scripts[2])
        self.assertNotIn("Get-Acl", scripts[2])
        self.assertNotIn("Get-ChildItem", scripts[2])
        self.assertNotIn("Test-Path", scripts[2])
        self.assertNotIn("Security.Principal.NTAccount", scripts[2])
        parser_harness = """
$ErrorActionPreference = 'Stop'
$failed = $false
$scriptPaths = @((ConvertFrom-Json -InputObject $env:AAB4_TEST_PARSER_INPUTS))
foreach ($scriptPath in $scriptPaths) {
    $source = [IO.File]::ReadAllText(
        $scriptPath,
        [Text.UTF8Encoding]::new($false)
    )
    $tokens = $null
    $parseErrors = $null
    [void][Management.Automation.Language.Parser]::ParseInput(
        $source,
        [ref]$tokens,
        [ref]$parseErrors
    )
    foreach ($parseError in @($parseErrors)) {
        [Console]::Error.WriteLine(
            ('{0}: {1}' -f $scriptPath, $parseError.Message)
        )
        $failed = $true
    }
}
if ($failed) { exit 1 }
"""
        powershell = autonomy_service_module._windows_system_directory() / (
            "WindowsPowerShell/v1.0/powershell.exe"
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script_paths: list[Path] = []
            for index, script in enumerate(scripts):
                script_path = root / f"generated-{index}.ps1"
                script_path.write_text(script, encoding="utf-8")
                script_paths.append(script_path)
            parser_environment = os.environ.copy()
            parser_environment["AAB4_TEST_PARSER_INPUTS"] = json.dumps(
                [str(path) for path in script_paths]
            )
            parser_command = [
                str(powershell),
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                parser_harness,
            ]
            completed: subprocess.CompletedProcess[str] | None = None
            for attempt in range(2):
                try:
                    completed = subprocess.run(
                        parser_command,
                        capture_output=True,
                        env=parser_environment,
                        text=True,
                        # Use one bounded parser process and files instead of
                        # three stdin transports. Hosted Windows runners can
                        # still rarely stall during PowerShell 5.1 startup, so
                        # retry only that timeout once. Parser failures do not
                        # retry and remain fail-closed.
                        timeout=60,
                        check=False,
                    )
                    break
                except subprocess.TimeoutExpired:
                    if attempt == 1:
                        raise
            self.assertIsNotNone(completed)
            assert completed is not None
            self.assertEqual(0, completed.returncode, completed.stderr)

    def test_private_acl_verifier_keeps_fixed_handle_security_contract(
        self,
    ) -> None:
        scripts: list[str] = []

        def capture(script: str, **_kwargs: object) -> tuple[None, str]:
            scripts.append(script)
            return None, "WINDOWS_QUERY_FAILED"

        with patch.object(
            AutonomyService,
            "_run_windows_json_query_with_status",
            side_effect=capture,
        ):
            self.assertFalse(self.service._verify_private_acl_contract())

        self.assertEqual(1, len(scripts))
        script = scripts[0]
        self.assertNotIn("private static int ScanDirectory", script)
        self.assertNotIn("EnumerateFileSystemInfos", script)
        self.assertIn("CreateFile(", script)
        self.assertIn("handle.IsInvalid", script)
        self.assertGreaterEqual(script.count(".IsReparse"), 2)
        self.assertIn("protectedTargets.Add(Path.GetFullPath", script)
        self.assertIn("protectedTargets.Contains(target.FullPath)", script)
        self.assertIn("AreAccessRulesProtected", script)
        self.assertIn("allowed.Contains(owner.Value)", script)
        self.assertIn("AccessControlType.Allow", script)
        self.assertIn("FileSystemRights.FullControl", script)
        self.assertIn("observed.Contains(sid)", script)
        self.assertIn("AccessControlSections.Access", script)
        self.assertIn("AccessControlSections.Owner", script)
        self.assertIn("FileFlagOpenReparsePoint", script)
        self.assertIn("GetFileInformationByHandle", script)
        self.assertIn("GetFinalPathNameByHandle", script)
        self.assertIn("CanonicalFinalPath(handle)", script)
        self.assertIn("IsExpectedContainedPath", script)
        self.assertIn('value.StartsWith(@"\\\\?\\UNC\\"', script)
        self.assertIn("length >= buffer.Capacity", script)
        self.assertIn(
            "if (finalPath == null)\n        {\n            return QueryFailed;",
            script,
        )
        self.assertIn(
            "!IsExpectedContainedPath(target.FullPath, finalPath, trustedRoot))\n"
            "        {\n            return Mismatch;",
            script,
        )
        self.assertIn("PrivateAclTarget before = CaptureFromHandle", script)
        self.assertIn("PrivateAclTarget handleAfter = CaptureFromHandle", script)
        self.assertIn("ReadControl", script)
        self.assertIn("GetKernelObjectSecurity", script)
        self.assertIn("shareMode = FileShareRead | FileShareWrite;", script)
        self.assertIn("desiredAccess |= FileReadAttributes | DeleteAccess", script)
        self.assertIn("ValidateOpenHandle(", script)
        self.assertIn("errorCode == 2 || errorCode == 3", script)
        self.assertIn("errorCode = Marshal.GetLastWin32Error()", script)
        self.assertIn("if (before.IsReparse)", script)
        self.assertIn("if (state != Valid)", script)
        self.assertIn("ancestorRoots[index]", script)
        self.assertIn(
            json.dumps(str(self.service.paths.state_root))[1:-1],
            script,
        )
        self.assertNotIn("session_market_data\\\\buffers\\\\", script)
        self.assertNotIn("Parallel.For", script)
        self.assertNotIn("Get-ChildItem", script)
        self.assertNotIn("Get-Acl", script)
        self.assertNotIn("Test-Path", script)

    def test_private_acl_verifier_distinguishes_mismatch_timeout_and_failure(
        self,
    ) -> None:
        cases = (
            (
                (
                    {
                        "Status": "MISMATCH",
                        "ReasonCode": "PRIVATE_ACL_CONTRACT_MISMATCH",
                        "EnumeratedEntryCount": 140_941,
                        "AclTargetCount": 140_945,
                    },
                    "WINDOWS_QUERY_SUCCEEDED",
                ),
                "PRIVATE_ACL_CONTRACT_MISMATCH",
                140_941,
            ),
            (
                (None, "WINDOWS_QUERY_TIMEOUT"),
                "PRIVATE_ACL_QUERY_TIMEOUT",
                0,
            ),
            (
                (None, "WINDOWS_QUERY_FAILED"),
                "PRIVATE_ACL_QUERY_FAILED",
                0,
            ),
        )
        for query_result, expected_reason, expected_count in cases:
            with (
                self.subTest(reason=expected_reason),
                patch.object(
                    AutonomyService,
                    "_run_windows_json_query_with_status",
                    return_value=query_result,
                ) as query,
            ):
                result = self.service._verify_private_acl_contract()

            self.assertFalse(result)
            self.assertEqual(expected_reason, result.reason_code)
            self.assertEqual(expected_count, result.enumerated_entry_count)
            self.assertEqual(
                PRIVATE_ACL_QUERY_TIMEOUT_SECONDS,
                query.call_args.kwargs["timeout_seconds"],
            )

    def test_private_acl_inventory_is_fixed_and_critical_after_install(self) -> None:
        required, optional = self.service._private_acl_boundary_targets()
        required_paths = {path for path, _is_directory in required}
        optional_paths = {path for path, _is_directory in optional}
        critical = {
            self.root / "core.sqlite3",
            self.root / "autonomy" / "session_engine.sqlite3",
            self.root / "autonomy" / "phase_work.sqlite3",
            self.root / "autonomy" / "adaptive_governance.sqlite3",
        }
        self.assertTrue(critical.issubset(optional_paths))
        self.assertTrue(critical.isdisjoint(required_paths))
        self.assertIn(self.service.paths.task_receipt, optional_paths)
        self.assertIn(autonomy_service_module.REPOSITORY_ROOT, required_paths)
        self.assertIn(
            autonomy_service_module.REPOSITORY_ROOT
            / "ops"
            / "autonomy"
            / "run_session.ps1",
            required_paths,
        )
        self.assertIn(
            autonomy_service_module.REPOSITORY_ROOT
            / "alpaca_bot"
            / "dynamic_capture_r8_pins.py",
            required_paths,
        )
        self.assertIn(
            autonomy_service_module.REPOSITORY_ROOT
            / "alpaca_bot"
            / "dynamic_capture_r9_pins.py",
            required_paths,
        )
        self.assertIn(
            autonomy_service_module.REPOSITORY_ROOT
            / "alpaca_bot"
            / "dynamic_capture_r10_pins.py",
            required_paths,
        )
        self.assertIn(
            autonomy_service_module.REPOSITORY_ROOT
            / "alpaca_bot"
            / "dynamic_capture_r11_pins.py",
            required_paths,
        )
        self.assertNotIn(
            autonomy_service_module.REPOSITORY_ROOT
            / ".venv"
            / "Scripts"
            / "python.exe",
            required_paths,
        )

        self.service.paths.task_receipt.write_text("{}\n", encoding="utf-8")
        installed_required, installed_optional = (
            self.service._private_acl_boundary_targets()
        )
        installed_required_paths = {path for path, _is_directory in installed_required}
        installed_optional_paths = {path for path, _is_directory in installed_optional}
        self.assertTrue(critical.issubset(installed_required_paths))
        self.assertTrue(critical.isdisjoint(installed_optional_paths))

    def test_private_acl_boundary_accepts_fresh_clone_without_repository_venv(
        self,
    ) -> None:
        fresh_clone = Path(self.temporary.name) / "fresh-clone"
        shutil.copytree(
            autonomy_service_module.REPOSITORY_ROOT,
            fresh_clone,
            ignore=shutil.ignore_patterns(
                ".git", ".venv", "__pycache__", ".ruff_cache"
            ),
        )
        (fresh_clone / ".env").write_text(
            "test-only-placeholder=true\n", encoding="utf-8"
        )
        self.assertFalse((fresh_clone / ".venv").exists())

        with patch.object(autonomy_service_module, "REPOSITORY_ROOT", fresh_clone):
            required, optional = self.service._private_acl_boundary_targets()

        target_paths = {path for path, _is_directory in (*required, *optional)}
        stale_venv = fresh_clone / ".venv" / "Scripts" / "python.exe"
        self.assertIn(fresh_clone, target_paths)
        self.assertIn(fresh_clone / ".env", target_paths)
        self.assertNotIn(stale_venv, target_paths)
        self.assertFalse(
            any(path.is_relative_to(fresh_clone / ".venv") for path in target_paths)
        )

    def _run_r8_private_acl_boundary_case(
        self,
        *,
        payload: object | None,
        query_reason: str,
        should_pass: bool,
    ) -> None:
        self.install_and_acknowledge()
        r8_pins = (
            autonomy_service_module.REPOSITORY_ROOT
            / "alpaca_bot"
            / "dynamic_capture_r8_pins.py"
        )
        required, _optional = self.service._private_acl_boundary_targets()
        self.assertIn((r8_pins, False), required)
        self.service._private_acl_verifier = self.service._verify_private_acl_contract
        calls_before = self.runner.calls
        with patch.object(
            AutonomyService,
            "_run_windows_json_query_with_status",
            return_value=(payload, query_reason),
        ) as query:
            if should_pass:
                self.service.run_phase("premarket", scheduled_for_utc=self.now)
            else:
                with self.assertRaises(AutonomyServiceError):
                    self.service.run_phase("premarket", scheduled_for_utc=self.now)

        self.assertEqual(calls_before + int(should_pass), self.runner.calls)
        query.assert_called()
        script = str(query.call_args.args[0])
        encoded_r8_path = json.dumps(str(r8_pins))[1:-1]
        self.assertIn(encoded_r8_path, script)

    def test_r8_pin_acl_target_positive_control_reaches_trusted_phase(self) -> None:
        self._run_r8_private_acl_boundary_case(
            payload={
                "Status": "VALID",
                "ReasonCode": "PRIVATE_ACL_CONTRACT_VALID",
                "EnumeratedEntryCount": 0,
                "AclTargetCount": 1,
            },
            query_reason="WINDOWS_QUERY_SUCCEEDED",
            should_pass=True,
        )

    def test_missing_r8_pin_acl_target_denies_before_trusted_phase(self) -> None:
        self._run_r8_private_acl_boundary_case(
            payload={
                "Status": "QUERY_FAILED",
                "ReasonCode": "PRIVATE_ACL_QUERY_FAILED",
                "EnumeratedEntryCount": 0,
                "AclTargetCount": 0,
            },
            query_reason="WINDOWS_QUERY_SUCCEEDED",
            should_pass=False,
        )

    def test_tampered_r8_pin_acl_target_denies_before_trusted_phase(self) -> None:
        self._run_r8_private_acl_boundary_case(
            payload={
                "Status": "MISMATCH",
                "ReasonCode": "PRIVATE_ACL_CONTRACT_MISMATCH",
                "EnumeratedEntryCount": 0,
                "AclTargetCount": 1,
            },
            query_reason="WINDOWS_QUERY_SUCCEEDED",
            should_pass=False,
        )

    def test_unverifiable_r8_pin_acl_target_denies_before_trusted_phase(self) -> None:
        self._run_r8_private_acl_boundary_case(
            payload=None,
            query_reason="WINDOWS_QUERY_FAILED",
            should_pass=False,
        )

    def _run_r9_private_acl_boundary_case(
        self,
        *,
        payload: object | None,
        query_reason: str,
        should_pass: bool,
    ) -> None:
        self.install_and_acknowledge()
        r9_pins = (
            autonomy_service_module.REPOSITORY_ROOT
            / "alpaca_bot"
            / "dynamic_capture_r9_pins.py"
        )
        required, _optional = self.service._private_acl_boundary_targets()
        self.assertIn((r9_pins, False), required)
        self.service._private_acl_verifier = self.service._verify_private_acl_contract
        calls_before = self.runner.calls
        with patch.object(
            AutonomyService,
            "_run_windows_json_query_with_status",
            return_value=(payload, query_reason),
        ) as query:
            if should_pass:
                self.service.run_phase("premarket", scheduled_for_utc=self.now)
            else:
                with self.assertRaises(AutonomyServiceError):
                    self.service.run_phase("premarket", scheduled_for_utc=self.now)

        self.assertEqual(calls_before + int(should_pass), self.runner.calls)
        query.assert_called()
        script = str(query.call_args.args[0])
        encoded_r9_path = json.dumps(str(r9_pins))[1:-1]
        self.assertIn(encoded_r9_path, script)

    def test_r9_pin_acl_target_positive_control_reaches_trusted_phase(self) -> None:
        self._run_r9_private_acl_boundary_case(
            payload={
                "Status": "VALID",
                "ReasonCode": "PRIVATE_ACL_CONTRACT_VALID",
                "EnumeratedEntryCount": 0,
                "AclTargetCount": 1,
            },
            query_reason="WINDOWS_QUERY_SUCCEEDED",
            should_pass=True,
        )

    def test_missing_r9_pin_acl_target_denies_before_trusted_phase(self) -> None:
        self._run_r9_private_acl_boundary_case(
            payload={
                "Status": "QUERY_FAILED",
                "ReasonCode": "PRIVATE_ACL_QUERY_FAILED",
                "EnumeratedEntryCount": 0,
                "AclTargetCount": 0,
            },
            query_reason="WINDOWS_QUERY_SUCCEEDED",
            should_pass=False,
        )

    def test_tampered_r9_pin_acl_target_denies_before_trusted_phase(self) -> None:
        self._run_r9_private_acl_boundary_case(
            payload={
                "Status": "MISMATCH",
                "ReasonCode": "PRIVATE_ACL_CONTRACT_MISMATCH",
                "EnumeratedEntryCount": 0,
                "AclTargetCount": 1,
            },
            query_reason="WINDOWS_QUERY_SUCCEEDED",
            should_pass=False,
        )

    def test_unverifiable_r9_pin_acl_target_denies_before_trusted_phase(self) -> None:
        self._run_r9_private_acl_boundary_case(
            payload=None,
            query_reason="WINDOWS_QUERY_FAILED",
            should_pass=False,
        )

    def _run_r10_private_acl_boundary_case(
        self,
        *,
        payload: object | None,
        query_reason: str,
        should_pass: bool,
    ) -> None:
        self.install_and_acknowledge()
        r10_pins = (
            autonomy_service_module.REPOSITORY_ROOT
            / "alpaca_bot"
            / "dynamic_capture_r10_pins.py"
        )
        required, _optional = self.service._private_acl_boundary_targets()
        self.assertIn((r10_pins, False), required)
        self.service._private_acl_verifier = self.service._verify_private_acl_contract
        calls_before = self.runner.calls
        with patch.object(
            AutonomyService,
            "_run_windows_json_query_with_status",
            return_value=(payload, query_reason),
        ) as query:
            if should_pass:
                self.service.run_phase("premarket", scheduled_for_utc=self.now)
            else:
                with self.assertRaises(AutonomyServiceError):
                    self.service.run_phase("premarket", scheduled_for_utc=self.now)

        self.assertEqual(calls_before + int(should_pass), self.runner.calls)
        query.assert_called()
        script = str(query.call_args.args[0])
        encoded_r10_path = json.dumps(str(r10_pins))[1:-1]
        self.assertIn(encoded_r10_path, script)

    def test_r10_pin_acl_target_positive_control_reaches_trusted_phase(self) -> None:
        self._run_r10_private_acl_boundary_case(
            payload={
                "Status": "VALID",
                "ReasonCode": "PRIVATE_ACL_CONTRACT_VALID",
                "EnumeratedEntryCount": 0,
                "AclTargetCount": 1,
            },
            query_reason="WINDOWS_QUERY_SUCCEEDED",
            should_pass=True,
        )

    def test_missing_r10_pin_acl_target_denies_before_trusted_phase(self) -> None:
        self._run_r10_private_acl_boundary_case(
            payload={
                "Status": "QUERY_FAILED",
                "ReasonCode": "PRIVATE_ACL_QUERY_FAILED",
                "EnumeratedEntryCount": 0,
                "AclTargetCount": 0,
            },
            query_reason="WINDOWS_QUERY_SUCCEEDED",
            should_pass=False,
        )

    def test_tampered_r10_pin_acl_target_denies_before_trusted_phase(self) -> None:
        self._run_r10_private_acl_boundary_case(
            payload={
                "Status": "MISMATCH",
                "ReasonCode": "PRIVATE_ACL_CONTRACT_MISMATCH",
                "EnumeratedEntryCount": 0,
                "AclTargetCount": 1,
            },
            query_reason="WINDOWS_QUERY_SUCCEEDED",
            should_pass=False,
        )

    def test_unverifiable_r10_pin_acl_target_denies_before_trusted_phase(self) -> None:
        self._run_r10_private_acl_boundary_case(
            payload=None,
            query_reason="WINDOWS_QUERY_FAILED",
            should_pass=False,
        )

    def test_linux_host_failure_precedes_every_storage_or_phase_side_effect(
        self,
    ) -> None:
        from alpaca_bot.linux_host_contract import LinuxHostContractError

        linux_root = Path(self.temporary.name) / "linux-runtime"
        with (
            patch.object(autonomy_service_module.sys, "platform", "linux"),
            patch(
                "alpaca_bot.linux_host_contract.require_linux_runtime_contract",
                side_effect=LinuxHostContractError("simulated tamper"),
            ) as host_proof,
            patch.object(autonomy_service_module, "AutonomyController") as controller,
            patch.object(autonomy_service_module, "LocalScheduler") as scheduler,
        ):
            with self.assertRaisesRegex(
                AutonomyServiceError,
                "Linux runtime host contract",
            ):
                AutonomyService(linux_root, phase_runner=self.runner)

        host_proof.assert_called_once_with(linux_root)
        controller.assert_not_called()
        scheduler.assert_not_called()
        self.assertFalse(linux_root.exists())
        self.assertEqual(0, self.runner.calls)

    def test_linux_status_uses_linux_receipt_without_windows_queries(self) -> None:
        linux_root = Path(self.temporary.name) / "linux-valid-runtime"
        with (
            patch.object(autonomy_service_module.sys, "platform", "linux"),
            patch(
                "alpaca_bot.linux_host_contract.require_linux_runtime_contract"
            ) as host_proof,
            patch.object(
                AutonomyService,
                "_run_windows_json_query_with_status",
            ) as windows_query,
        ):
            service = AutonomyService(
                linux_root,
                now=lambda: self.now,
                phase_runner=self.runner,
                dynamic_capture_integrity_verifier=lambda _repository_root: {},
            )
            installation = service.status()["task_installation"]

        self.assertEqual("LINUX_SYSTEMD", installation["platform"])
        self.assertEqual("INSTALLED", installation["status"])
        self.assertTrue(installation["receipt_valid"])
        self.assertGreaterEqual(host_proof.call_count, 2)
        windows_query.assert_not_called()

    def test_linux_receipt_bootstrap_and_phase_need_no_windows_receipt(self) -> None:
        linux_root = Path(self.temporary.name) / "linux-bootstrap-runtime"
        runner = FakeTrustedRunner(self.now)
        with (
            patch.object(autonomy_service_module.sys, "platform", "linux"),
            patch(
                "alpaca_bot.linux_host_contract.require_linux_runtime_contract"
            ) as host_proof,
            patch.object(
                AutonomyService,
                "_run_windows_json_query_with_status",
            ) as windows_query,
        ):
            service = AutonomyService(
                linux_root,
                now=lambda: self.now,
                phase_runner=runner,
                dynamic_capture_integrity_verifier=lambda _repository_root: {},
            )
            receipt = service.acknowledge_bootstrap(
                exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
                credential_rotation_confirmed=True,
                private_credentials_present=True,
            )
            result = service.run_phase("premarket", scheduled_for_utc=self.now)

        self.assertEqual("BOOTSTRAP_ACKNOWLEDGED", receipt["status"])
        self.assertTrue(result["result"]["bootstrap_advanced"])
        self.assertEqual(1, runner.calls)
        self.assertGreaterEqual(host_proof.call_count, 3)
        windows_query.assert_not_called()
        self.assertFalse(service.paths.task_receipt.exists())

    @unittest.skipUnless(os.name == "nt", "Windows ACL behavior is required")
    @unittest.skip("Phase 12 removed descendant enumeration from entry authority")
    def test_private_acl_verifier_traverses_prelisted_nested_base_directory(
        self,
    ) -> None:
        state_root = Path(self.temporary.name) / "acl-runtime"
        repository_root = Path(self.temporary.name) / "acl-repository"
        repository_root.mkdir()
        dotenv_path = repository_root / ".env"
        dotenv_path.write_text("test-only-placeholder=true\n", encoding="utf-8")
        service = AutonomyService(
            state_root,
            now=lambda: self.now,
            phase_runner=self.runner,
            task_verifier=lambda _watchdog_start, _contract_sha: True,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            dynamic_capture_integrity_verifier=lambda _repository_root: {},
        )
        nested_directory = service.paths.autonomy_root / "nested"
        nested_directory.mkdir()
        nested_file = nested_directory / "evidence.json"
        nested_file.write_text("{}\n", encoding="utf-8")
        hardlink_file = nested_directory / "evidence-hardlink.json"
        os.link(nested_file, hardlink_file)
        unicode_file = nested_directory / "evidence-æµ‹è¯•-Ã©.json"
        unicode_file.write_text("{}\n", encoding="utf-8")
        long_name_file = nested_directory / (("long-path-" * 12) + ".json")
        long_name_file.write_text("{}\n", encoding="utf-8")
        vanishing_file = nested_directory / "atomic-temp.json"
        vanishing_file.write_text("{}\n", encoding="utf-8")
        mutable_directory = service.paths.autonomy_root / "mutable-empty"
        mutable_directory.mkdir()
        outside_persistent = state_root.parent / "acl-outside-persistent"
        outside_persistent.mkdir()
        persistent_marker = outside_persistent / "outside-marker.json"
        persistent_marker.write_text("{}\n", encoding="utf-8")
        outside_transient = state_root.parent / "acl-outside-transient"
        outside_transient.mkdir()
        outside_marker = outside_transient / "outside-marker.json"
        outside_marker.write_text("{}\n", encoding="utf-8")

        scripts: list[str] = []

        def capture(script: str, **_kwargs: object) -> tuple[None, str]:
            scripts.append(script)
            return None, "WINDOWS_QUERY_FAILED"

        with (
            patch.object(autonomy_service_module, "REPOSITORY_ROOT", repository_root),
            patch.object(
                AutonomyService,
                "_run_windows_json_query_with_status",
                side_effect=capture,
            ),
        ):
            self.assertFalse(service._verify_private_acl_contract())
        self.assertEqual(1, len(scripts))
        verifier_script = scripts[0]

        target_paths = [
            state_root,
            *sorted(state_root.rglob("*"), key=lambda path: str(path).lower()),
            dotenv_path,
        ]
        acl_paths = [
            *target_paths,
            outside_persistent,
            persistent_marker,
            outside_transient,
            outside_marker,
        ]
        paths_json = json.dumps(
            [str(path) for path in acl_paths], separators=(",", ":")
        )
        prepare_acl_script = (
            "$ErrorActionPreference='Stop';"
            f"$paths=ConvertFrom-Json '{paths_json}';"
            "$owner=[Security.Principal.WindowsIdentity]::GetCurrent().User;"
            "$allowed=@($owner.Value,'S-1-5-18','S-1-5-32-544');"
            "foreach($path in $paths){"
            "$item=Get-Item -LiteralPath $path -Force;"
            "$acl=if($item.PSIsContainer){"
            "[Security.AccessControl.DirectorySecurity]::new()}else{"
            "[Security.AccessControl.FileSecurity]::new()};"
            "$acl.SetOwner($owner);$acl.SetAccessRuleProtection($true,$false);"
            "foreach($sidText in $allowed){"
            "$sid=[Security.Principal.SecurityIdentifier]::new($sidText);"
            "$rule=if($item.PSIsContainer){"
            "[Security.AccessControl.FileSystemAccessRule]::new("
            "$sid,[Security.AccessControl.FileSystemRights]::FullControl,"
            "([Security.AccessControl.InheritanceFlags]::ContainerInherit -bor "
            "[Security.AccessControl.InheritanceFlags]::ObjectInherit),"
            "[Security.AccessControl.PropagationFlags]::None,"
            "[Security.AccessControl.AccessControlType]::Allow)}else{"
            "[Security.AccessControl.FileSystemAccessRule]::new("
            "$sid,[Security.AccessControl.FileSystemRights]::FullControl,"
            "[Security.AccessControl.AccessControlType]::Allow)};"
            "[void]$acl.AddAccessRule($rule)};"
            "if($item.PSIsContainer){"
            "[IO.Directory]::SetAccessControl($item.FullName,$acl)}else{"
            "[IO.File]::SetAccessControl($item.FullName,$acl)}}"
        )
        powershell = autonomy_service_module._windows_system_directory() / (
            "WindowsPowerShell/v1.0/powershell.exe"
        )
        prepared = subprocess.run(
            [
                str(powershell),
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                prepare_acl_script,
            ],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        self.assertEqual(0, prepared.returncode, prepared.stderr)

        reparse_mutator_source = r"""
using System;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Win32.SafeHandles;

public static class ReparseMutation
{
    private const uint GenericWrite = 0x40000000;
    private const uint FileShareRead = 0x00000001;
    private const uint FileShareWrite = 0x00000002;
    private const uint FileShareDelete = 0x00000004;
    private const uint OpenExisting = 3;
    private const uint FileFlagBackupSemantics = 0x02000000;
    private const uint FileFlagOpenReparsePoint = 0x00200000;
    private const uint FsctlSetReparsePoint = 0x000900A4;
    private const uint FsctlDeleteReparsePoint = 0x000900AC;
    private const uint IoReparseTagMountPoint = 0xA0000003;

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
    private static extern bool DeviceIoControl(
        SafeFileHandle device,
        uint controlCode,
        byte[] input,
        uint inputLength,
        IntPtr output,
        uint outputLength,
        out uint bytesReturned,
        IntPtr overlapped);

    private static int Invoke(string path, uint controlCode, byte[] input)
    {
        using (SafeFileHandle handle = CreateFile(
            path,
            GenericWrite,
            FileShareRead | FileShareWrite | FileShareDelete,
            IntPtr.Zero,
            OpenExisting,
            FileFlagBackupSemantics | FileFlagOpenReparsePoint,
            IntPtr.Zero))
        {
            if (handle.IsInvalid)
            {
                return Marshal.GetLastWin32Error();
            }
            uint returned;
            if (!DeviceIoControl(
                    handle, controlCode, input, (uint)input.Length,
                    IntPtr.Zero, 0, out returned, IntPtr.Zero))
            {
                return Marshal.GetLastWin32Error();
            }
            return 0;
        }
    }

    public static int Set(string path, string target)
    {
        string substitute = @"\??\" + target;
        byte[] substituteBytes = Encoding.Unicode.GetBytes(substitute);
        byte[] printBytes = Encoding.Unicode.GetBytes(target);
        byte[] pathBytes = new byte[
            substituteBytes.Length + 2 + printBytes.Length + 2];
        Buffer.BlockCopy(substituteBytes, 0, pathBytes, 0, substituteBytes.Length);
        Buffer.BlockCopy(
            printBytes, 0, pathBytes, substituteBytes.Length + 2,
            printBytes.Length);
        byte[] buffer = new byte[16 + pathBytes.Length];
        Buffer.BlockCopy(
            BitConverter.GetBytes(IoReparseTagMountPoint), 0, buffer, 0, 4);
        Buffer.BlockCopy(
            BitConverter.GetBytes((ushort)(8 + pathBytes.Length)),
            0, buffer, 4, 2);
        Buffer.BlockCopy(
            BitConverter.GetBytes((ushort)substituteBytes.Length),
            0, buffer, 10, 2);
        Buffer.BlockCopy(
            BitConverter.GetBytes((ushort)(substituteBytes.Length + 2)),
            0, buffer, 12, 2);
        Buffer.BlockCopy(
            BitConverter.GetBytes((ushort)printBytes.Length),
            0, buffer, 14, 2);
        Buffer.BlockCopy(pathBytes, 0, buffer, 16, pathBytes.Length);
        return Invoke(path, FsctlSetReparsePoint, buffer);
    }

    public static int Clear(string path)
    {
        byte[] buffer = new byte[8];
        Buffer.BlockCopy(
            BitConverter.GetBytes(IoReparseTagMountPoint), 0, buffer, 0, 4);
        return Invoke(path, FsctlDeleteReparsePoint, buffer);
    }
}
"""

        def mutate_reparse(
            operation: str,
            path: Path,
            target: Path | None = None,
        ) -> Mapping[str, object]:
            path_json = json.dumps(str(path)).replace("'", "''")
            target_json = json.dumps(str(target or "")).replace("'", "''")
            mutation_script = (
                "$ErrorActionPreference='Stop';$source=@'\n"
                f"{reparse_mutator_source}\n"
                "'@;Add-Type -TypeDefinition $source -Language CSharp;"
                f"$path=ConvertFrom-Json '{path_json}';"
                f"$target=ConvertFrom-Json '{target_json}';"
                f"$errorCode=[ReparseMutation]::{operation}($path"
                + (",$target);" if operation == "Set" else ");")
                + "[pscustomobject]@{Success=($errorCode -eq 0);"
                "ErrorCode=$errorCode}|ConvertTo-Json -Compress"
            )
            result = AutonomyService._run_windows_json_query(mutation_script)
            self.assertIsInstance(result, Mapping)
            assert isinstance(result, Mapping)
            return result

        def wait_for_barrier(
            signal: Path,
            process: subprocess.Popen[str],
            label: str,
        ) -> None:
            deadline = time.monotonic() + 30
            while not signal.exists() and time.monotonic() < deadline:
                if process.poll() is not None:
                    break
                time.sleep(0.01)
            if not signal.exists():
                stdout, stderr = process.communicate(timeout=5)
                raise AssertionError(
                    f"{label} did not reach barrier: {stdout!r} {stderr!r}"
                )

        count_limited_script = verifier_script.replace(
            f"::Verify($baseTargets,{PRIVATE_ACL_MAX_ENUMERATED_ENTRIES},",
            "::Verify($baseTargets,1,",
            1,
        )
        count_limited_payload = AutonomyService._run_windows_json_query(
            count_limited_script
        )
        self.assertIsInstance(count_limited_payload, Mapping)
        assert isinstance(count_limited_payload, Mapping)
        self.assertEqual("QUERY_LIMIT", count_limited_payload["Status"])
        self.assertEqual(
            "PRIVATE_ACL_QUERY_LIMIT_EXCEEDED",
            count_limited_payload["ReasonCode"],
        )

        persistent_signal = state_root.parent / "acl-persistent-ready"
        persistent_release = state_root.parent / "acl-persistent-release"
        persistent_barrier = (
            "if (String.Equals(verified.FullPath, "
            f"{json.dumps(str(mutable_directory))}, "
            "StringComparison.OrdinalIgnoreCase)) {"
            f'File.WriteAllText({json.dumps(str(persistent_signal))}, "ready");'
            f"while (!File.Exists({json.dumps(str(persistent_release))})) "
            "{ Thread.Sleep(10); }}"
        )
        persistent_script = verifier_script.replace(
            "            try\n            {\n                DirectoryInfo directory =",
            f"            {persistent_barrier}\n"
            "            try\n"
            "            {\n"
            "                DirectoryInfo directory =",
            1,
        )
        self.assertNotEqual(verifier_script, persistent_script)
        persistent_script_file = state_root.parent / "acl-persistent-verifier.ps1"
        persistent_script_file.write_text(persistent_script, encoding="utf-8")
        persistent_process = subprocess.Popen(
            [
                str(powershell),
                "-NoProfile",
                "-NonInteractive",
                "-File",
                str(persistent_script_file),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        persistent_set = False
        persistent_stdout = ""
        persistent_stderr = ""
        try:
            wait_for_barrier(
                persistent_signal, persistent_process, "persistent verifier"
            )
            persistent_result = mutate_reparse(
                "Set", mutable_directory, outside_persistent
            )
            self.assertTrue(persistent_result["Success"], persistent_result)
            persistent_set = True
            persistent_release.write_text("release\n", encoding="utf-8")
            persistent_stdout, persistent_stderr = persistent_process.communicate(
                timeout=30
            )
        finally:
            persistent_release.write_text("release\n", encoding="utf-8")
            if persistent_process.poll() is None:
                persistent_process.kill()
                persistent_process.communicate(timeout=5)
            if persistent_set:
                persistent_clear = mutate_reparse("Clear", mutable_directory)
                self.assertTrue(persistent_clear["Success"], persistent_clear)
        self.assertEqual(0, persistent_process.returncode, persistent_stderr)
        persistent_payload = json.loads(persistent_stdout)
        self.assertEqual("MISMATCH", persistent_payload["Status"])
        self.assertEqual(
            "PRIVATE_ACL_CONTRACT_MISMATCH",
            persistent_payload["ReasonCode"],
        )

        transient_set_signal = state_root.parent / "acl-transient-set-ready"
        transient_set_release = state_root.parent / "acl-transient-set-release"
        transient_clear_signal = state_root.parent / "acl-transient-clear-ready"
        transient_clear_release = state_root.parent / "acl-transient-clear-release"
        transient_set_barrier = (
            "if (String.Equals(verified.FullPath, "
            f"{json.dumps(str(mutable_directory))}, "
            "StringComparison.OrdinalIgnoreCase)) {"
            f'File.WriteAllText({json.dumps(str(transient_set_signal))}, "ready");'
            f"while (!File.Exists({json.dumps(str(transient_set_release))})) "
            "{ Thread.Sleep(10); }}"
        )
        redirected_expected = mutable_directory / outside_marker.name
        transient_clear_barrier = (
            "if (String.Equals(target.FullPath, "
            f"{json.dumps(str(redirected_expected))}, "
            "StringComparison.OrdinalIgnoreCase)) {"
            f'File.WriteAllText({json.dumps(str(transient_clear_signal))}, "ready");'
            f"while (!File.Exists({json.dumps(str(transient_clear_release))})) "
            "{ Thread.Sleep(10); }}"
        )
        transient_script = verifier_script.replace(
            "            try\n            {\n                DirectoryInfo directory =",
            f"            {transient_set_barrier}\n"
            "            try\n"
            "            {\n"
            "                DirectoryInfo directory =",
            1,
        ).replace(
            "        string finalPath = CanonicalFinalPath(handle);",
            f"        {transient_clear_barrier}\n"
            "        string finalPath = CanonicalFinalPath(handle);",
            1,
        )
        self.assertNotEqual(verifier_script, transient_script)
        transient_script_file = state_root.parent / "acl-transient-verifier.ps1"
        transient_script_file.write_text(transient_script, encoding="utf-8")
        transient_process = subprocess.Popen(
            [
                str(powershell),
                "-NoProfile",
                "-NonInteractive",
                "-File",
                str(transient_script_file),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        transient_set = False
        transient_stdout = ""
        transient_stderr = ""
        try:
            wait_for_barrier(
                transient_set_signal, transient_process, "transient set verifier"
            )
            transient_result = mutate_reparse(
                "Set", mutable_directory, outside_transient
            )
            self.assertTrue(transient_result["Success"], transient_result)
            transient_set = True
            transient_set_release.write_text("release\n", encoding="utf-8")
            wait_for_barrier(
                transient_clear_signal,
                transient_process,
                "transient clear verifier",
            )
            transient_clear = mutate_reparse("Clear", mutable_directory)
            self.assertTrue(transient_clear["Success"], transient_clear)
            transient_set = False
            transient_clear_release.write_text("release\n", encoding="utf-8")
            transient_stdout, transient_stderr = transient_process.communicate(
                timeout=30
            )
        finally:
            transient_set_release.write_text("release\n", encoding="utf-8")
            transient_clear_release.write_text("release\n", encoding="utf-8")
            if transient_process.poll() is None:
                transient_process.kill()
                transient_process.communicate(timeout=5)
            if transient_set:
                transient_cleanup = mutate_reparse("Clear", mutable_directory)
                self.assertTrue(transient_cleanup["Success"], transient_cleanup)
        self.assertEqual(0, transient_process.returncode, transient_stderr)
        transient_payload = json.loads(transient_stdout)
        self.assertEqual("MISMATCH", transient_payload["Status"])
        self.assertEqual(
            "PRIVATE_ACL_CONTRACT_MISMATCH",
            transient_payload["ReasonCode"],
        )

        vanish_signal = state_root.parent / "acl-vanish-ready"
        vanish_release = state_root.parent / "acl-vanish-release"
        vanish_barrier = (
            "if (String.Equals(child.FullName, "
            f"{json.dumps(str(vanishing_file))}, "
            "StringComparison.OrdinalIgnoreCase)) {"
            f'File.WriteAllText({json.dumps(str(vanish_signal))}, "ready");'
            f"while (!File.Exists({json.dumps(str(vanish_release))})) "
            "{ Thread.Sleep(10); }}"
        )
        vanish_script = verifier_script.replace(
            "                        PrivateAclTarget childVerified;\n"
            "                        int errorCode;",
            f"                        {vanish_barrier}\n"
            "                        PrivateAclTarget childVerified;\n"
            "                        int errorCode;",
            1,
        )
        self.assertNotEqual(verifier_script, vanish_script)
        vanish_script_file = state_root.parent / "acl-vanish-verifier.ps1"
        vanish_script_file.write_text(vanish_script, encoding="utf-8")
        vanish_process = subprocess.Popen(
            [
                str(powershell),
                "-NoProfile",
                "-NonInteractive",
                "-File",
                str(vanish_script_file),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        vanish_deadline = time.monotonic() + 20
        try:
            while not vanish_signal.exists() and time.monotonic() < vanish_deadline:
                if vanish_process.poll() is not None:
                    break
                time.sleep(0.01)
            self.assertTrue(vanish_signal.exists())
            vanishing_file.unlink()
        finally:
            vanish_release.write_text("release\n", encoding="utf-8")
        vanish_stdout, vanish_stderr = vanish_process.communicate(timeout=30)
        self.assertEqual(0, vanish_process.returncode, vanish_stderr)
        self.assertEqual("VALID", json.loads(vanish_stdout)["Status"])

        lock_signal = state_root.parent / "acl-directory-lock-ready"
        lock_release = state_root.parent / "acl-directory-lock-release"
        lock_barrier = (
            "if (String.Equals(verified.FullPath, "
            f"{json.dumps(str(nested_directory))}, "
            "StringComparison.OrdinalIgnoreCase)) {"
            f'File.WriteAllText({json.dumps(str(lock_signal))}, "ready");'
            f"while (!File.Exists({json.dumps(str(lock_release))})) "
            "{ Thread.Sleep(10); }}"
        )
        lock_script = verifier_script.replace(
            "            try\n            {\n                DirectoryInfo directory =",
            f"            {lock_barrier}\n"
            "            try\n"
            "            {\n"
            "                DirectoryInfo directory =",
            1,
        )
        self.assertNotEqual(verifier_script, lock_script)
        lock_script_file = state_root.parent / "acl-directory-lock-verifier.ps1"
        lock_script_file.write_text(lock_script, encoding="utf-8")
        lock_process = subprocess.Popen(
            [
                str(powershell),
                "-NoProfile",
                "-NonInteractive",
                "-File",
                str(lock_script_file),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        lock_deadline = time.monotonic() + 20
        moved_directory = nested_directory.with_name("nested-moved")
        outside_directory = state_root.parent / "outside-directory"
        outside_directory.mkdir()
        replacement_file = nested_directory / "replacement.json"
        original_file = nested_directory / "original.json"
        rename_blocked = False
        junction_returncode: int | None = None
        try:
            while not lock_signal.exists() and time.monotonic() < lock_deadline:
                if lock_process.poll() is not None:
                    break
                time.sleep(0.01)
            if not lock_signal.exists():
                raise AssertionError("directory-lock verifier did not reach barrier")
            try:
                nested_directory.replace(moved_directory)
            except OSError:
                rename_blocked = True
            junction_attempt = subprocess.run(
                [
                    str(powershell),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "$ErrorActionPreference='Stop';"
                    f"New-Item -ItemType Junction -Path '{nested_directory}' "
                    f"-Target '{outside_directory}' | Out-Null",
                ],
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
            )
            junction_returncode = junction_attempt.returncode
            nested_file.replace(original_file)
            replacement_file.write_text("{}\n", encoding="utf-8")
            replacement_file.replace(nested_file)
        finally:
            lock_release.write_text("release\n", encoding="utf-8")
        lock_stdout, lock_stderr = lock_process.communicate(timeout=30)
        self.assertEqual(0, lock_process.returncode, lock_stderr)
        self.assertEqual("VALID", json.loads(lock_stdout)["Status"])
        self.assertTrue(rename_blocked)
        self.assertNotEqual(0, junction_returncode)
        self.assertTrue(nested_file.exists())
        self.assertTrue(original_file.exists())

        valid_payload = AutonomyService._run_windows_json_query(verifier_script)
        self.assertIsInstance(valid_payload, Mapping)
        assert isinstance(valid_payload, Mapping)
        self.assertEqual("VALID", valid_payload["Status"])
        self.assertEqual("PRIVATE_ACL_CONTRACT_VALID", valid_payload["ReasonCode"])
        self.assertEqual(len(target_paths), valid_payload["AclTargetCount"])

        unprotect_base_script = (
            "$ErrorActionPreference='Stop';"
            f"$path='{service.paths.scheduler_database}';"
            "$acl=[IO.File]::GetAccessControl($path);"
            "$acl.SetAccessRuleProtection($false,$true);"
            "[IO.File]::SetAccessControl($path,$acl)"
        )
        unprotected = subprocess.run(
            [
                str(powershell),
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                unprotect_base_script,
            ],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        self.assertEqual(0, unprotected.returncode, unprotected.stderr)
        unprotected_payload = AutonomyService._run_windows_json_query(verifier_script)
        self.assertIsInstance(unprotected_payload, Mapping)
        assert isinstance(unprotected_payload, Mapping)
        self.assertEqual("MISMATCH", unprotected_payload["Status"])
        restore_base_script = (
            "$ErrorActionPreference='Stop';"
            f"$path='{service.paths.scheduler_database}';"
            "$acl=[IO.File]::GetAccessControl($path);"
            "$acl.SetAccessRuleProtection($true,$true);"
            "[IO.File]::SetAccessControl($path,$acl)"
        )
        restored = subprocess.run(
            [
                str(powershell),
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                restore_base_script,
            ],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        self.assertEqual(0, restored.returncode, restored.stderr)

        bad_sid = "S-1-5-32-545"
        invalidate_script = (
            "$ErrorActionPreference='Stop';"
            f"$path='{nested_file}';"
            "$acl=[IO.File]::GetAccessControl($path);"
            f"$sid=[Security.Principal.SecurityIdentifier]::new('{bad_sid}');"
            "$rule=[Security.AccessControl.FileSystemAccessRule]::new("
            "$sid,[Security.AccessControl.FileSystemRights]::Read,"
            "[Security.AccessControl.AccessControlType]::Allow);"
            "[void]$acl.AddAccessRule($rule);"
            "[IO.File]::SetAccessControl($path,$acl)"
        )
        invalidated = subprocess.run(
            [
                str(powershell),
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                invalidate_script,
            ],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        self.assertEqual(0, invalidated.returncode, invalidated.stderr)
        invalid_payload = AutonomyService._run_windows_json_query(verifier_script)
        self.assertIsInstance(invalid_payload, Mapping)
        assert isinstance(invalid_payload, Mapping)
        self.assertEqual("MISMATCH", invalid_payload["Status"])
        self.assertEqual("PRIVATE_ACL_CONTRACT_MISMATCH", invalid_payload["ReasonCode"])

    def test_fresh_status_is_honestly_not_installed_and_content_addressed(self) -> None:
        status = self.service.status()
        self.assertEqual("BOOTSTRAP_REQUIRED", status["state"])
        self.assertEqual("NOT_INSTALLED", status["autonomous_scheduler"])
        self.assertEqual("NOT_PROVEN", status["full_autonomy"]["status"])
        self.assertEqual("NO_TRADE", status["adaptive_champion"])
        self.assertEqual("SHADOW_ONLY", status["adaptive_model_authority"])
        self.assertEqual("NO_EDGE_CLAIM", status["edge_claim"])
        self.assertEqual("NO_EDGE_CLAIM", status["strategy_edge_claim"])
        self.assertEqual(LIVE_MONEY_AUTHORITY, status["live_money_authority"])
        self.assertEqual(
            "DISABLED_AUTOMATION_NOT_HEALTHY", status["paper_order_authority"]
        )
        profiles = status["execution_profiles"]
        self.assertEqual("NO_ORDER_AUTHORITY", profiles["current_authorized_profile"])
        self.assertFalse(
            profiles["initial_deterministic_canary"]["permanent_production_sizing"]
        )
        self.assertEqual(
            "HUMAN_PRE_REGISTERED_V8",
            profiles["production_paper"]["exact_values_status"],
        )
        self.assertEqual(
            "CONDITIONAL_CURRENT_RISK_SNAPSHOT_AND_DECISION",
            profiles["production_paper"]["order_authority"],
        )
        self.assertEqual("0.0010", profiles["production_paper"]["risk_per_trade_pct"])
        self.assertEqual(
            "0.02", profiles["production_paper"]["max_position_notional_pct"]
        )
        self.assertTrue(
            profiles["initial_deterministic_canary"]["risk_budget_snapshot_required"]
        )
        self.assertEqual("NONE", status["github_runtime"]["authority"])
        self.assertFalse(status["github_runtime"]["automatic_git_pull"])
        self.assertFalse(status["github_runtime"]["automatic_source_mutation"])
        self.assertFalse(status["github_runtime"]["automatic_pr_merge"])
        document = json.loads(
            self.service.paths.latest_status.read_text(encoding="utf-8")
        )
        claimed = document.pop("status_sha256")
        canonical = json.dumps(document, sort_keys=True, separators=(",", ":"))
        self.assertEqual(hashlib.sha256(canonical.encode()).hexdigest(), claimed)

    def test_status_keeps_initial_canary_separate_from_current_standard(self) -> None:
        standard = paper_standard_policy()
        self.runner.latest = TrustedPhaseResult(
            phase="session",
            status="TRUSTED_SESSION_NO_TRADE",
            reason_code="PREREGISTERED_NO_TRADE",
            observed_at_utc=self.now,
            source_state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            effective_risk_stage=standard.stage.value,
            risk_policy_sha256=standard.policy_sha256,
        ).receipt

        status = self.service.status()

        profiles = status["execution_profiles"]
        initial = profiles["initial_deterministic_canary"]
        current = profiles["production_paper"]
        self.assertEqual("PAPER_CANARY", initial["limits"]["effective_stage"])
        self.assertEqual("0.0010", initial["limits"]["risk_per_trade_pct"])
        self.assertEqual("PAPER_CANARY", current["initial_stage"])
        self.assertEqual("PAPER_STANDARD", current["current_stage"])
        self.assertEqual("PAPER_STANDARD", current["active_risk_stage"])
        self.assertEqual("0.0025", current["risk_per_trade_pct"])
        self.assertEqual("0.05", current["max_position_notional_pct"])
        self.assertEqual("0.0100", current["hard_daily_loss_pct"])
        self.assertEqual(standard.policy_sha256, current["risk_policy_sha256"])

    def test_bootstrap_requires_real_task_verification_and_exact_acknowledgement(
        self,
    ) -> None:
        with self.assertRaisesRegex(AutonomyServiceError, "installation"):
            self.service.acknowledge_bootstrap(
                exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
                credential_rotation_confirmed=True,
                private_credentials_present=True,
            )
        unverified = AutonomyService(
            Path(self.temporary.name) / "unverified",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=lambda _watchdog_start, _contract_sha: False,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, sha: (
                sha
                in {
                    TEST_BOOTSTRAP_SHA256,
                    self.offline_manifest_sha256,
                    self.trusted_image_inventory_sha256,
                }
            ),
        )
        with self.assertRaisesRegex(AutonomyServiceError, "independently"):
            unverified.record_tasks_installed(self.installation_manifest())
        self.service.record_tasks_installed(self.installation_manifest())
        with self.assertRaisesRegex(Exception, "exact"):
            self.service.acknowledge_bootstrap(
                exact_acknowledgement="ENABLE_PAPER_MAYBE",
                credential_rotation_confirmed=True,
                private_credentials_present=True,
            )
        receipt = self.service.acknowledge_bootstrap(
            exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
            credential_rotation_confirmed=True,
            private_credentials_present=True,
        )
        self.assertEqual("BOOTSTRAP_ACKNOWLEDGED", receipt["status"])
        self.assertNotIn("acknowledgement", receipt)

    def test_tampered_bootstrap_bytes_block_receipt_before_task_or_phase(self) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        runner = FakeTrustedRunner(self.now)
        service = AutonomyService(
            Path(self.temporary.name) / "tampered-bootstrap",
            now=lambda: self.now,
            phase_runner=runner,
            task_verifier=task_verifier,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, _sha: False,
        )

        with self.assertRaisesRegex(
            AutonomyServiceError, "trusted pre-Python bootstrap"
        ):
            service.record_tasks_installed(self.installation_manifest())

        self.assertEqual(0, task_queries)
        self.assertEqual(0, runner.calls)
        self.assertFalse(service.paths.task_receipt.exists())

    def test_v2_manifest_launch_chain_drift_blocks_before_task_or_phase(self) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        runner = FakeTrustedRunner(self.now)
        service = AutonomyService(
            Path(self.temporary.name) / "v2-chain-drift",
            now=lambda: self.now,
            phase_runner=runner,
            task_verifier=task_verifier,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, sha: (
                sha
                in {
                    TEST_BOOTSTRAP_SHA256,
                    self.offline_manifest_sha256,
                    self.trusted_image_inventory_sha256,
                }
            ),
        )
        mutations: tuple[tuple[str, str, object], ...] = (
            ("native cmd path", "native_cmd_path", r"C:\Temp\cmd.exe"),
            ("native launcher digest", "native_launcher_sha256", "b" * 64),
            ("trusted Python digest", "trusted_python_sha256", "b" * 64),
            ("entrypoint path", "trusted_entrypoint_path", r"C:\Temp\entry.py"),
            ("source map digest", "trusted_source_map_sha256", "b" * 64),
            (
                "dependency entry digest",
                "trusted_dependency_entries_sha256",
                "b" * 64,
            ),
            (
                "image inventory digest",
                "trusted_image_inventory_sha256",
                "b" * 64,
            ),
            ("isolated flags", "python_isolated_flags", ["-I", "-S"]),
            ("entry ids", "allowed_entry_ids", ["AUTONOMY_SERVICE"]),
            ("unbounded image inventory", "trusted_image_file_count", 100_001),
            (
                "too few bootstrap targets for the protected image",
                "bootstrap_contract_target_count",
                36,
            ),
            (
                "too many bootstrap contract targets",
                "bootstrap_contract_target_count",
                8_193,
            ),
            (
                "venv cannot substitute the protected offline image",
                "trusted_offline_image_root",
                str(autonomy_service_module.REPOSITORY_ROOT / ".venv"),
            ),
            (
                "offline wheel manifest digest",
                "trusted_offline_committed_manifest_sha256",
                "a" * 64,
            ),
            (
                "offline wheel manifest path",
                "trusted_offline_committed_manifest_path",
                r"C:\\Temp\\offline-manifest.json",
            ),
            (
                "sealed offline manifest digest",
                "trusted_offline_sealed_manifest_sha256",
                "a" * 64,
            ),
            (
                "sealed offline manifest path",
                "trusted_offline_sealed_manifest_path",
                r"C:\\Temp\\trusted-manifest.json",
            ),
            (
                "sealed image aggregate",
                "trusted_image_inventory_aggregate_sha256",
                "a" * 64,
            ),
            (
                "release source manifest path",
                "trusted_release_manifest_path",
                r"C:\\Temp\\release-source.json",
            ),
            (
                "release source manifest digest",
                "trusted_release_manifest_sha256",
                "a" * 64,
            ),
            ("release source file count", "trusted_release_file_count", 10),
            (
                "release source inventory digest",
                "trusted_release_inventory_sha256",
                "a" * 64,
            ),
            (
                "offline requirements lock digest",
                "trusted_offline_requirements_lock_sha256",
                "a" * 64,
            ),
            (
                "offline CPython archive name",
                "trusted_offline_python_archive_filename",
                "other.zip",
            ),
            (
                "offline CPython archive size",
                "trusted_offline_python_archive_size",
                1,
            ),
            (
                "offline CPython archive digest",
                "trusted_offline_python_archive_sha256",
                "a" * 64,
            ),
            (
                "offline CPython Sigstore identity",
                "trusted_offline_python_sigstore_identity",
                "other@example.com",
            ),
            (
                "offline CPython Sigstore filename",
                "trusted_offline_python_sigstore_filename",
                "other.sigstore",
            ),
            (
                "offline CPython Sigstore size",
                "trusted_offline_python_sigstore_size",
                1,
            ),
            (
                "offline CPython Sigstore verification claim",
                "trusted_offline_python_sigstore_verification",
                "VERIFIED",
            ),
            (
                "offline wheel count",
                "trusted_offline_wheel_count",
                30,
            ),
            (
                "offline wheel aggregate",
                "trusted_offline_wheel_inventory_sha256",
                "a" * 64,
            ),
            (
                "offline runtime root",
                "trusted_offline_runtime_root",
                r"C:\Temp\runtime",
            ),
            (
                "offline runtime count",
                "trusted_offline_runtime_file_count",
                2,
            ),
            (
                "offline runtime inventory digest",
                "trusted_offline_runtime_inventory_sha256",
                "a" * 64,
            ),
            (
                "offline runtime inventory path",
                "trusted_offline_runtime_inventory_path",
                r"C:\\Temp\\runtime-inventory.json",
            ),
            (
                "offline dependency inventory digest",
                "trusted_offline_dependency_inventory_sha256",
                "a" * 64,
            ),
            (
                "offline dependency count",
                "trusted_offline_dependency_file_count",
                2,
            ),
            (
                "offline dependency root",
                "trusted_offline_dependency_root",
                r"C:\Temp\dependencies",
            ),
            (
                "offline dependency inventory path",
                "trusted_offline_dependency_inventory_path",
                r"C:\\Temp\\dependency-inventory.json",
            ),
            (
                "sealed runtime root",
                "trusted_runtime_root",
                r"C:\Temp\runtime",
            ),
            ("sealed runtime count", "trusted_runtime_file_count", 34),
            (
                "sealed runtime inventory digest",
                "trusted_runtime_inventory_sha256",
                "a" * 64,
            ),
            (
                "sealed dependency root",
                "trusted_dependency_root",
                r"C:\Temp\site-packages",
            ),
            ("sealed dependency count", "trusted_dependency_file_count", 2),
            (
                "sealed dependency content inventory digest",
                "trusted_dependency_content_inventory_sha256",
                "a" * 64,
            ),
        )
        for label, field, replacement in mutations:
            with self.subTest(label=label):
                manifest = self.installation_manifest()
                manifest[field] = replacement
                with self.assertRaisesRegex(
                    AutonomyServiceError, "trusted pre-Python bootstrap|evidence failed"
                ):
                    service.record_tasks_installed(manifest)
                self.assertEqual(0, task_queries)
                self.assertEqual(0, runner.calls)
                self.assertFalse(service.paths.task_receipt.exists())

    def test_bootstrap_contract_target_bound_accepts_exact_upper_limit(self) -> None:
        manifest = self.installation_manifest()
        manifest["bootstrap_contract_target_count"] = 8_192

        result = self.service.record_tasks_installed(manifest)

        self.assertEqual("INSTALLED", result["status"])
        receipt = json.loads(
            self.service.paths.task_receipt.read_text(encoding="utf-8")
        )
        self.assertEqual(8_192, receipt["bootstrap_contract_target_count"])

    def test_rehashed_v2_receipt_launch_chain_tamper_never_requeries_task(self) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        service = AutonomyService(
            Path(self.temporary.name) / "rehashed-v2-chain-tamper",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=task_verifier,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, sha: (
                sha
                in {
                    TEST_BOOTSTRAP_SHA256,
                    self.offline_manifest_sha256,
                    self.trusted_image_inventory_sha256,
                }
            ),
        )
        service.record_tasks_installed(self.installation_manifest())
        task_queries = 0
        receipt = json.loads(service.paths.task_receipt.read_text(encoding="utf-8"))
        receipt["trusted_offline_dependency_inventory_sha256"] = "a" * 64
        material = {
            key: value for key, value in receipt.items() if key != "receipt_sha256"
        }
        receipt["receipt_sha256"] = autonomy_service_module._sha256(material)
        service.paths.task_receipt.write_text(json.dumps(receipt), encoding="utf-8")

        status = service._task_receipt_status()

        self.assertEqual("TAMPERED_FAIL_CLOSED", status["status"])
        self.assertFalse(status["receipt_valid"])
        self.assertEqual(0, task_queries)

    def test_missing_pinned_offline_manifest_blocks_before_task_query(self) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        service = AutonomyService(
            Path(self.temporary.name) / "missing-offline-manifest",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=task_verifier,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, sha: (
                sha
                in {
                    TEST_BOOTSTRAP_SHA256,
                    self.offline_manifest_sha256,
                    self.trusted_image_inventory_sha256,
                }
            ),
        )
        missing_manifest = Path(self.temporary.name) / "missing-runtime-manifest.json"
        manifest = self.installation_manifest()
        manifest["trusted_offline_committed_manifest_path"] = str(missing_manifest)
        with (
            patch.object(
                autonomy_service_module,
                "WINDOWS_OFFLINE_RUNTIME_MANIFEST",
                missing_manifest,
            ),
        ):
            with self.assertRaisesRegex(
                AutonomyServiceError, "trusted pre-Python bootstrap"
            ):
                service.record_tasks_installed(manifest)

        self.assertEqual(0, task_queries)
        self.assertFalse(service.paths.task_receipt.exists())

    def test_release_source_rejects_arbitrary_baseline_as_research_binding(
        self,
    ) -> None:
        document = json.loads(self.release_manifest_path.read_text(encoding="utf-8"))
        binding = next(
            entry for entry in document["files"] if entry["role"] == "research_binding"
        )
        arbitrary = "artifacts/baselines/arbitrary-resealed-binding.json"
        payload = (self.offline_repository / binding["relative_path"]).read_bytes()
        destination = self.offline_repository / arbitrary
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(payload)
        binding["relative_path"] = arbitrary
        document["aggregate_sha256"] = hashlib.sha256(
            "\n".join(
                sorted(
                    "\0".join(
                        (
                            str(entry["relative_path"]),
                            str(entry["role"]),
                            str(entry["size"]),
                            str(entry["sha256"]),
                        )
                    )
                    for entry in document["files"]
                )
            ).encode("utf-8")
        ).hexdigest()
        self.release_manifest_path.write_text(
            json.dumps(document, sort_keys=True), encoding="utf-8"
        )
        forged_manifest_sha256 = hashlib.sha256(
            self.release_manifest_path.read_bytes()
        ).hexdigest()
        manifest = self.installation_manifest()
        manifest["trusted_release_manifest_sha256"] = forged_manifest_sha256
        manifest["trusted_release_inventory_sha256"] = document["aggregate_sha256"]
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        service = AutonomyService(
            Path(self.temporary.name) / "arbitrary-baseline-release-binding",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=task_verifier,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, _sha: True,
        )
        with self.assertRaisesRegex(
            AutonomyServiceError, "trusted pre-Python bootstrap"
        ):
            service.record_tasks_installed(manifest)
        self.assertEqual(0, task_queries)
        self.assertFalse(service.paths.task_receipt.exists())

    def test_release_source_requires_r24_r50_r51_r52_r53_r54_r55_r56_r57_and_current_r61(
        self,
    ) -> None:
        verified, verified_sha256 = (
            autonomy_service_module._trusted_release_source_manifest(
                self.release_manifest_sha256
            )
        )
        files = cast(list[dict[str, object]], verified["files"])
        paths = {str(entry["relative_path"]) for entry in files}
        self.assertIn(
            autonomy_service_module.WINDOWS_R24_RELEASE_BINDING,
            paths,
        )
        self.assertIn(
            autonomy_service_module.WINDOWS_R50_RELEASE_BINDING,
            paths,
        )
        self.assertIn(
            autonomy_service_module.WINDOWS_R51_RELEASE_BINDING,
            paths,
        )
        self.assertIn(
            autonomy_service_module.WINDOWS_R52_RELEASE_BINDING,
            paths,
        )
        self.assertIn(
            autonomy_service_module.WINDOWS_R53_RELEASE_BINDING,
            paths,
        )
        self.assertIn(
            autonomy_service_module.WINDOWS_R54_RELEASE_BINDING,
            paths,
        )
        self.assertIn(
            autonomy_service_module.WINDOWS_R55_RELEASE_BINDING,
            paths,
        )
        self.assertIn(
            autonomy_service_module.WINDOWS_R56_RELEASE_BINDING,
            paths,
        )
        self.assertIn(
            autonomy_service_module.WINDOWS_R57_RELEASE_BINDING,
            paths,
        )
        self.assertIn(
            autonomy_service_module.WINDOWS_R61_RELEASE_BINDING,
            paths,
        )
        self.assertEqual(self.release_manifest_sha256, verified_sha256)

        original_manifest = self.release_manifest_path.read_text(encoding="utf-8")
        for removed_binding in (
            autonomy_service_module.WINDOWS_R54_RELEASE_BINDING,
            autonomy_service_module.WINDOWS_R55_RELEASE_BINDING,
            autonomy_service_module.WINDOWS_R56_RELEASE_BINDING,
            autonomy_service_module.WINDOWS_R57_RELEASE_BINDING,
            autonomy_service_module.WINDOWS_R61_RELEASE_BINDING,
        ):
            with self.subTest(removed_binding=removed_binding):
                document = json.loads(original_manifest)
                document["files"] = [
                    entry
                    for entry in document["files"]
                    if entry["relative_path"]
                    != removed_binding
                ]
                document["file_count"] = len(document["files"])
                document["aggregate_sha256"] = hashlib.sha256(
                    "\n".join(
                        sorted(
                            "\0".join(
                                (
                                    str(entry["relative_path"]),
                                    str(entry["role"]),
                                    str(entry["size"]),
                                    str(entry["sha256"]),
                                )
                            )
                            for entry in document["files"]
                        )
                    ).encode("utf-8")
                ).hexdigest()
                self.release_manifest_path.write_text(
                    json.dumps(document, sort_keys=True), encoding="utf-8"
                )
                incomplete_sha256 = hashlib.sha256(
                    self.release_manifest_path.read_bytes()
                ).hexdigest()
                with self.assertRaisesRegex(
                    AutonomyServiceError,
                    "release source manifest inventory drifted",
                ):
                    autonomy_service_module._trusted_release_source_manifest(incomplete_sha256)

    def test_pinned_offline_manifest_recomputes_extracted_inventories(self) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        for label, field in (
            ("runtime", "runtime_inventory_sha256"),
            ("dependency", "dependency_inventory_sha256"),
        ):
            with self.subTest(label=label):
                document = json.loads(
                    self.offline_manifest_path.read_text(encoding="utf-8")
                )
                document[field] = "a" * 64
                self.offline_manifest_path.write_text(
                    json.dumps(document, sort_keys=True), encoding="utf-8"
                )
                self.sealed_offline_manifest_path.write_bytes(
                    self.offline_manifest_path.read_bytes()
                )
                forged_manifest_sha256 = hashlib.sha256(
                    self.offline_manifest_path.read_bytes()
                ).hexdigest()
                manifest = self.installation_manifest()
                manifest["trusted_offline_committed_manifest_sha256"] = (
                    forged_manifest_sha256
                )
                manifest["trusted_offline_sealed_manifest_sha256"] = (
                    forged_manifest_sha256
                )
                service = AutonomyService(
                    Path(self.temporary.name) / f"forged-{label}-inventory",
                    now=lambda: self.now,
                    phase_runner=FakeTrustedRunner(self.now),
                    task_verifier=task_verifier,
                    task_absence_verifier=lambda: True,
                    private_acl_verifier=lambda: True,
                    bootstrap_integrity_verifier=lambda _path, _sha: True,
                )
                with patch.object(
                    autonomy_service_module,
                    "WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256",
                    forged_manifest_sha256,
                ):
                    with self.assertRaisesRegex(
                        AutonomyServiceError, "trusted pre-Python bootstrap"
                    ):
                        service.record_tasks_installed(manifest)
                self.assertFalse(service.paths.task_receipt.exists())
                self.assertEqual(0, task_queries)
                self.offline_manifest_path.write_text(
                    json.dumps(self.offline_manifest, sort_keys=True), encoding="utf-8"
                )
                self.sealed_offline_manifest_path.write_bytes(
                    self.offline_manifest_path.read_bytes()
                )

    def test_pinned_offline_manifest_rejects_wrong_fixed_artifact_metadata(
        self,
    ) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        mutations = (
            ("archive filename", ("python_archive", "filename"), "other.zip"),
            ("archive size", ("python_archive", "size"), 1),
            ("sigstore filename", ("python_sigstore_filename",), "other.sigstore"),
            ("sigstore size", ("python_sigstore_size",), 1),
        )
        for label, path, replacement in mutations:
            with self.subTest(label=label):
                document = json.loads(
                    self.offline_manifest_path.read_text(encoding="utf-8")
                )
                if len(path) == 2:
                    cast(dict[str, object], document[path[0]])[path[1]] = replacement
                else:
                    document[path[0]] = replacement
                self.offline_manifest_path.write_text(
                    json.dumps(document, sort_keys=True), encoding="utf-8"
                )
                self.sealed_offline_manifest_path.write_bytes(
                    self.offline_manifest_path.read_bytes()
                )
                forged_manifest_sha256 = hashlib.sha256(
                    self.offline_manifest_path.read_bytes()
                ).hexdigest()
                manifest = self.installation_manifest()
                manifest["trusted_offline_committed_manifest_sha256"] = (
                    forged_manifest_sha256
                )
                manifest["trusted_offline_sealed_manifest_sha256"] = (
                    forged_manifest_sha256
                )
                service = AutonomyService(
                    Path(self.temporary.name) / f"forged-{label}",
                    now=lambda: self.now,
                    phase_runner=FakeTrustedRunner(self.now),
                    task_verifier=task_verifier,
                    task_absence_verifier=lambda: True,
                    private_acl_verifier=lambda: True,
                    bootstrap_integrity_verifier=lambda _path, _sha: True,
                )
                with patch.object(
                    autonomy_service_module,
                    "WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256",
                    forged_manifest_sha256,
                ):
                    with self.assertRaisesRegex(
                        AutonomyServiceError, "trusted pre-Python bootstrap"
                    ):
                        service.record_tasks_installed(manifest)
                self.assertFalse(service.paths.task_receipt.exists())
                self.assertEqual(0, task_queries)
                self.offline_manifest_path.write_text(
                    json.dumps(self.offline_manifest, sort_keys=True), encoding="utf-8"
                )
                self.sealed_offline_manifest_path.write_bytes(
                    self.offline_manifest_path.read_bytes()
                )

    def test_sealed_image_inventory_cannot_claim_a_different_installed_runtime(
        self,
    ) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        document = json.loads(
            self.trusted_image_inventory_path.read_text(encoding="utf-8")
        )
        runtime_row = next(
            row for row in document["files"] if row["scope"] == "runtime"
        )
        runtime_row["sha256"] = "a" * 64
        runtime_rows = [row for row in document["files"] if row["scope"] == "runtime"]
        document["runtime_inventory_sha256"] = hashlib.sha256(
            "\n".join(
                sorted(
                    "\0".join(
                        (
                            str(row["relative_path"]),
                            str(row["size"]),
                            str(row["sha256"]),
                        )
                    )
                    for row in runtime_rows
                )
            ).encode("utf-8")
        ).hexdigest()
        document["aggregate_sha256"] = hashlib.sha256(
            "\n".join(
                "\0".join(
                    (
                        str(row["scope"]),
                        str(row["relative_path"]),
                        str(row["size"]),
                        str(row["sha256"]),
                    )
                )
                for row in document["files"]
            ).encode("utf-8")
        ).hexdigest()
        self.trusted_image_inventory_path.write_text(
            json.dumps(document, sort_keys=True), encoding="utf-8"
        )
        forged_inventory_sha256 = hashlib.sha256(
            self.trusted_image_inventory_path.read_bytes()
        ).hexdigest()
        manifest = self.installation_manifest()
        manifest["trusted_image_inventory_sha256"] = forged_inventory_sha256
        manifest["trusted_runtime_inventory_sha256"] = document[
            "runtime_inventory_sha256"
        ]
        service = AutonomyService(
            Path(self.temporary.name) / "forged-sealed-runtime-image",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=task_verifier,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, _sha: True,
        )

        with self.assertRaisesRegex(
            AutonomyServiceError, "trusted pre-Python bootstrap"
        ):
            service.record_tasks_installed(manifest)

        self.assertEqual(0, task_queries)
        self.assertFalse(service.paths.task_receipt.exists())

    def test_offline_programdata_tree_drift_blocks_before_task_query(self) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        (self.offline_image_root / "runtime/python.exe").write_bytes(b"tampered")
        service = AutonomyService(
            Path(self.temporary.name) / "tampered-offline-programdata-tree",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=task_verifier,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, _sha: True,
        )

        with self.assertRaisesRegex(
            AutonomyServiceError, "trusted pre-Python bootstrap"
        ):
            service.record_tasks_installed(self.installation_manifest())

        self.assertEqual(0, task_queries)
        self.assertFalse(service.paths.task_receipt.exists())

    def test_bootstrap_programdata_tree_drift_blocks_before_task_query(self) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        (self.trusted_python_root / "python.exe").write_bytes(b"tampered")
        service = AutonomyService(
            Path(self.temporary.name) / "tampered-bootstrap-programdata-tree",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=task_verifier,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, _sha: True,
        )

        with self.assertRaisesRegex(
            AutonomyServiceError, "trusted pre-Python bootstrap"
        ):
            service.record_tasks_installed(self.installation_manifest())

        self.assertEqual(0, task_queries)
        self.assertFalse(service.paths.task_receipt.exists())

    def test_pinned_offline_manifest_rejects_windows_path_aliases(self) -> None:
        aliases = (r"..\evil.py", "NUL.py", "package/entry.py.")
        for alias in aliases:
            with self.subTest(alias=alias):
                document = json.loads(
                    self.offline_manifest_path.read_text(encoding="utf-8")
                )
                document["dependency_files"][0]["relative_path"] = alias
                self.offline_manifest_path.write_text(
                    json.dumps(document, sort_keys=True), encoding="utf-8"
                )
                self.sealed_offline_manifest_path.write_bytes(
                    self.offline_manifest_path.read_bytes()
                )
                forged_manifest_sha256 = hashlib.sha256(
                    self.offline_manifest_path.read_bytes()
                ).hexdigest()
                manifest = self.installation_manifest()
                manifest["trusted_offline_committed_manifest_sha256"] = (
                    forged_manifest_sha256
                )
                manifest["trusted_offline_sealed_manifest_sha256"] = (
                    forged_manifest_sha256
                )
                service = AutonomyService(
                    Path(self.temporary.name) / "offline-path-alias",
                    now=lambda: self.now,
                    phase_runner=FakeTrustedRunner(self.now),
                    task_verifier=lambda _watchdog_start, _contract_sha: True,
                    task_absence_verifier=lambda: True,
                    private_acl_verifier=lambda: True,
                    bootstrap_integrity_verifier=lambda _path, _sha: True,
                )
                with patch.object(
                    autonomy_service_module,
                    "WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256",
                    forged_manifest_sha256,
                ):
                    with self.assertRaisesRegex(
                        AutonomyServiceError, "trusted pre-Python bootstrap"
                    ):
                        service.record_tasks_installed(manifest)
                self.offline_manifest_path.write_text(
                    json.dumps(self.offline_manifest, sort_keys=True), encoding="utf-8"
                )
                self.sealed_offline_manifest_path.write_bytes(
                    self.offline_manifest_path.read_bytes()
                )

    def test_release_source_role_tamper_blocks_before_task_query(self) -> None:
        task_queries = 0

        def task_verifier(_watchdog_start: str, _contract_sha: str) -> bool:
            nonlocal task_queries
            task_queries += 1
            return True

        document = json.loads(self.release_manifest_path.read_text(encoding="utf-8"))
        application = next(
            entry for entry in document["files"] if entry["role"] == "application"
        )
        application["role"] = "wrapper"
        document["aggregate_sha256"] = hashlib.sha256(
            "\n".join(
                sorted(
                    "\0".join(
                        (
                            str(entry["relative_path"]),
                            str(entry["role"]),
                            str(entry["size"]),
                            str(entry["sha256"]),
                        )
                    )
                    for entry in document["files"]
                )
            ).encode("utf-8")
        ).hexdigest()
        self.release_manifest_path.write_text(
            json.dumps(document, sort_keys=True), encoding="utf-8"
        )
        forged_manifest_sha256 = hashlib.sha256(
            self.release_manifest_path.read_bytes()
        ).hexdigest()
        manifest = self.installation_manifest()
        manifest["trusted_release_manifest_sha256"] = forged_manifest_sha256
        manifest["trusted_release_inventory_sha256"] = document["aggregate_sha256"]
        service = AutonomyService(
            Path(self.temporary.name) / "forged-release-source-role",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=task_verifier,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, _sha: True,
        )

        with self.assertRaisesRegex(
            AutonomyServiceError, "trusted pre-Python bootstrap"
        ):
            service.record_tasks_installed(manifest)

        self.assertEqual(0, task_queries)
        self.assertFalse(service.paths.task_receipt.exists())

    def test_installation_requires_acl_reproof_and_removal_requires_absence(
        self,
    ) -> None:
        acl_failed = AutonomyService(
            Path(self.temporary.name) / "acl-failed",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=lambda _watchdog_start, _contract_sha: True,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: False,
            bootstrap_integrity_verifier=lambda _path, _sha: True,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "ACL contract"):
            acl_failed.record_tasks_installed(self.installation_manifest())

        residual = AutonomyService(
            Path(self.temporary.name) / "residual",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=lambda _watchdog_start, _contract_sha: True,
            task_absence_verifier=lambda: False,
            private_acl_verifier=lambda: True,
            bootstrap_integrity_verifier=lambda _path, _sha: True,
        )
        residual.record_tasks_installed(self.installation_manifest())
        with self.assertRaisesRegex(AutonomyServiceError, "still present"):
            residual.record_tasks_uninstalled()
        receipt = json.loads(residual.paths.task_receipt.read_text(encoding="utf-8"))
        self.assertEqual("INSTALLED", receipt["status"])

    def test_premarket_applies_bootstrap_but_does_not_invent_preflight(self) -> None:
        self.install_and_acknowledge()
        result = self.service.run_phase("premarket", scheduled_for_utc=self.now)
        self.assertEqual("NO_APPLICABLE_WORK", result["result"]["status"])
        self.assertTrue(result["result"]["bootstrap_advanced"])
        self.assertEqual(
            AutonomyState.READ_ONLY_PREFLIGHT, self.service.controller.status().state
        )
        status = self.service.status()
        self.assertEqual(
            "CONTROL_PLANE_ACTIVE_FULL_AUTONOMY_NOT_PROVEN",
            status["autonomous_scheduler"],
        )
        self.assertEqual("DISABLED", status["paper_order_authority"])

    def test_premarket_capture_integrity_gate_runs_before_phase_work(self) -> None:
        observed: list[Path] = []

        def reject(repository_root: Path) -> Mapping[str, object]:
            observed.append(repository_root)
            raise AutonomyServiceError("injected capture source drift")

        self.service._dynamic_capture_integrity_verifier = reject
        with patch(
            "alpaca_bot.dynamic_cohort_capture.read_private_env"
        ) as read_private_env:
            with self.assertRaisesRegex(AutonomyServiceError, "capture source drift"):
                self.service.run_phase("premarket", scheduled_for_utc=self.now)
        read_private_env.assert_not_called()
        self.assertEqual([autonomy_service_module.REPOSITORY_ROOT], observed)
        self.assertEqual(0, self.runner.calls)

    def test_dynamic_capture_integrity_verifier_accepts_exact_bound_bytes(
        self,
    ) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-repository"
        _manifest_path, manifest_sha256, specification_sha256 = (
            self.build_dynamic_capture_integrity_fixture(repository_root)
        )
        result = _verify_dynamic_cohort_capture_runtime_integrity(repository_root)
        self.assertEqual(manifest_sha256, result["manifest_byte_sha256"])
        self.assertEqual(specification_sha256, result["specification_sha256"])
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R21_ARTIFACT_PATH,
            result["source_successor_r21_path"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R21_ARTIFACT_BYTE_SHA256,
            result["source_successor_r21_manifest_byte_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R21_ARTIFACT_CONTENT_SHA256,
            result["source_successor_r21_content_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R17_ARTIFACT_PATH,
            result["source_successor_r21_predecessor_path"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256,
            result["source_successor_r21_predecessor_manifest_byte_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256,
            result["source_successor_r21_predecessor_content_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R17_ARTIFACT_PATH,
            result["source_successor_r17_path"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256,
            result["source_successor_r17_manifest_byte_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256,
            result["source_successor_r17_content_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R16_ARTIFACT_PATH,
            result["source_successor_r17_predecessor_path"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R16_ARTIFACT_BYTE_SHA256,
            result["source_successor_r17_predecessor_manifest_byte_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R16_ARTIFACT_CONTENT_SHA256,
            result["source_successor_r17_predecessor_content_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R16_ARTIFACT_PATH,
            result["source_successor_r16_path"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R16_ARTIFACT_BYTE_SHA256,
            result["source_successor_r16_manifest_byte_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R16_ARTIFACT_CONTENT_SHA256,
            result["source_successor_r16_content_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
            result["source_successor_r16_predecessor_path"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R15_ARTIFACT_BYTE_SHA256,
            result["source_successor_r16_predecessor_manifest_byte_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R15_ARTIFACT_CONTENT_SHA256,
            result["source_successor_r16_predecessor_content_sha256"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
            result["source_successor_r15_path"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
            result["source_successor_r15_predecessor_path"],
        )
        self.assertEqual(
            autonomy_service_module.DYNAMIC_CAPTURE_R14_ARTIFACT_CONTENT_SHA256,
            result["source_successor_r15_predecessor_content_sha256"],
        )
        self.assertEqual("SHADOW_ONLY", result["authority"])
        self.assertEqual(11, result["verified_bound_file_count"])
        self.assertEqual(8, result["verified_implementation_binding_count"])
        self.assertEqual(
            "92a290ffb582efe41e3319e829a1267ffd37c8163b9b2d3e0008af4464d48f4c",
            result["source_amendment_content_sha256"],
        )
        self.assertEqual(
            "0794820647eb27f818ae3dd404336ced81917e03b90e3bf8913cb315ef7d0ea0",
            result["source_successor_content_sha256"],
        )
        self.assertEqual(
            "a445731ea2fc0d0ff3f160e13e7fafff07c66182210d5cba08511534bcd65b97",
            result["source_successor_predecessor_content_sha256"],
        )
        self.assertEqual(
            "2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3",
            result["source_successor_r7_manifest_byte_sha256"],
        )
        self.assertEqual(
            "182b2348f0041f7e7e6c70fdd74ffaae0d12829b079d1375374c09b9524d4944",
            result["source_successor_r7_content_sha256"],
        )
        self.assertEqual(
            "769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c",
            result["source_successor_r7_predecessor_manifest_byte_sha256"],
        )
        self.assertEqual(
            "0794820647eb27f818ae3dd404336ced81917e03b90e3bf8913cb315ef7d0ea0",
            result["source_successor_r7_predecessor_content_sha256"],
        )
        self.assertEqual(
            ("387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f"),
            result["source_successor_r8_manifest_byte_sha256"],
        )
        self.assertEqual(
            ("4eacaa9d92d5185754c621a801ce4288de03080ac6a88701a26e17e1ee2dacbd"),
            result["source_successor_r8_content_sha256"],
        )
        self.assertEqual(
            ("2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3"),
            result["source_successor_r8_predecessor_manifest_byte_sha256"],
        )
        self.assertEqual(
            ("182b2348f0041f7e7e6c70fdd74ffaae0d12829b079d1375374c09b9524d4944"),
            result["source_successor_r8_predecessor_content_sha256"],
        )
        self.assertEqual(
            "06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92",
            result["source_successor_r9_manifest_byte_sha256"],
        )
        self.assertEqual(
            "bdc2ebb7607750b793f620f26666d5e0cfdf87018e0516dafd68298708c309f5",
            result["source_successor_r9_content_sha256"],
        )
        self.assertEqual(
            "387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f",
            result["source_successor_r9_predecessor_manifest_byte_sha256"],
        )
        self.assertEqual(
            "4eacaa9d92d5185754c621a801ce4288de03080ac6a88701a26e17e1ee2dacbd",
            result["source_successor_r9_predecessor_content_sha256"],
        )
        self.assertEqual(
            "6199fa45413b08952ea9259b00317967f37b7a69b26df4603b1ac7107ca1baad",
            result["source_successor_r10_manifest_byte_sha256"],
        )
        self.assertEqual(
            "647bea3457c1e907c43a2e355064f6481f6baec9ede968a2b4279801b32990ed",
            result["source_successor_r10_content_sha256"],
        )
        self.assertEqual(
            "06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92",
            result["source_successor_r10_predecessor_manifest_byte_sha256"],
        )
        self.assertEqual(
            "bdc2ebb7607750b793f620f26666d5e0cfdf87018e0516dafd68298708c309f5",
            result["source_successor_r10_predecessor_content_sha256"],
        )
        self.assertFalse(result["credentials_read"])
        self.assertEqual(0, result["broker_clients_created"])
        self.assertEqual(0, result["orders_submitted"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", result["live_money"])

    def test_dynamic_capture_integrity_verifier_rejects_bound_source_drift(
        self,
    ) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-tamper"
        _manifest_path, _manifest_sha256, _specification_sha256 = (
            self.build_dynamic_capture_integrity_fixture(repository_root)
        )
        source = repository_root / "alpaca_bot" / "dynamic_cohort_capture.py"
        source.write_bytes(source.read_bytes() + b"\n# tampered\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_exactly_one_manifest(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-ambiguous"
        manifest_path, _manifest_sha256, _specification_sha256 = (
            self.build_dynamic_capture_integrity_fixture(repository_root)
        )
        original = repository_root / manifest_path
        duplicate = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX}"
            f"{'0' * 64}.json"
        )
        duplicate.write_bytes(original.read_bytes())
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_swapped_required_path(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-swapped"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = Path(__file__).resolve().parents[1] / "alpaca_bot" / "autonomy.py"
        destination = repository_root / "alpaca_bot" / "autonomy.py"
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(source.read_bytes())

        def swap_path(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = replacements[0]
            assert isinstance(row, dict)
            row["path"] = "alpaca_bot/autonomy.py"
            row["effective_length_bytes"] = destination.stat().st_size
            row["effective_sha256"] = hashlib.sha256(
                destination.read_bytes()
            ).hexdigest()

        self.rewrite_dynamic_capture_source_amendment(repository_root, swap_path)
        with self.assertRaisesRegex(AutonomyServiceError, "amendment row"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_exactly_one_source_amendment(
        self,
    ) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-amendment-ambiguous"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        original = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_GLOB
            )
        )
        duplicate = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREFIX}"
            f"{'0' * 64}.json"
        )
        duplicate.write_bytes(original.read_bytes())
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_source_amendment(
        self,
    ) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-amendment-missing"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_GLOB
            )
        ).unlink()
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_amendment_byte_tamper(
        self,
    ) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-amendment-byte-tamper"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        amendment = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_GLOB
            )
        )
        amendment.write_bytes(amendment.read_bytes() + b"\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_wrong_amendment_predecessor(
        self,
    ) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-amendment-predecessor"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def replace_predecessor(document: dict[str, object]) -> None:
            predecessor = document["immutable_predecessor"]
            assert isinstance(predecessor, dict)
            predecessor["manifest_byte_sha256"] = "0" * 64

        self.rewrite_dynamic_capture_source_amendment(
            repository_root,
            replace_predecessor,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "integrity did not verify"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_amended_source_drift(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-amended-tamper"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "alpaca_bot" / "autonomy_service.py"
        source.write_bytes(source.read_bytes() + b"\n# tampered\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_exactly_one_source_successor(
        self,
    ) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-successor-ambiguous"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        original = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB
            )
        )
        duplicate = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}"
            f"{'0' * 64}.json"
        )
        duplicate.write_bytes(original.read_bytes())
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_exactly_one_r5_predecessor(
        self,
    ) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r5-ambiguous"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        original = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB
            )
        )
        duplicate = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}"
            f"{'0' * 64}.json"
        )
        duplicate.write_bytes(original.read_bytes())
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_r5_predecessor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r5-missing"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB
            )
        ).unlink()
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r5_predecessor_byte_tamper(
        self,
    ) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r5-byte-tamper"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        predecessor = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB
            )
        )
        predecessor.write_bytes(predecessor.read_bytes() + b"\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_source_successor(self) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-successor-missing"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB
            )
        ).unlink()
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_successor_byte_tamper(self) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-successor-byte-tamper"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        successor = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB
            )
        )
        successor.write_bytes(successor.read_bytes() + b"\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_wrong_successor_predecessor(
        self,
    ) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-successor-predecessor"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def replace_predecessor(document: dict[str, object]) -> None:
            predecessor = document["immutable_predecessor"]
            assert isinstance(predecessor, dict)
            predecessor["manifest_byte_sha256"] = "0" * 64

        self.rewrite_dynamic_capture_source_successor(
            repository_root,
            replace_predecessor,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "integrity did not verify"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_successor_bound_source_drift(
        self,
    ) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-successor-source-tamper"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "pyproject.toml"
        source.write_bytes(source.read_bytes() + b"\n# tampered\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_successor_row_substitution(
        self,
    ) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-successor-row"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def substitute_row(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = replacements[0]
            assert isinstance(row, dict)
            row["path"] = "alpaca_bot/static_guard.py"

        self.rewrite_dynamic_capture_source_successor(
            repository_root,
            substitute_row,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "successor row"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_audit_mapping_reclassification(
        self,
    ) -> None:
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-successor-audit"
        )
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def reclassify_audit(document: dict[str, object]) -> None:
            mapping = document["percentage_risk_audit_mapping"]
            assert isinstance(mapping, dict)
            mapping["separate_successor_required_for_current_source_attestation"] = (
                False
            )

        self.rewrite_dynamic_capture_source_successor(
            repository_root,
            reclassify_audit,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "integrity did not verify"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_exactly_one_r7_successor(
        self,
    ) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r7-ambiguous"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        original = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_GLOB
            )
        )
        duplicate = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREFIX}"
            f"{'0' * 64}.json"
        )
        duplicate.write_bytes(original.read_bytes())
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_r7_successor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r7-missing"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_GLOB
            )
        ).unlink()
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r7_byte_tamper(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r7-byte"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        successor = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_GLOB
            )
        )
        successor.write_bytes(successor.read_bytes() + b"\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_wrong_r7_predecessor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r7-predecessor"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def replace_predecessor(document: dict[str, object]) -> None:
            predecessor = document["immutable_predecessor"]
            assert isinstance(predecessor, dict)
            predecessor["manifest_byte_sha256"] = "0" * 64

        self.rewrite_dynamic_capture_source_successor_r7(
            repository_root,
            replace_predecessor,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "integrity did not verify"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r7_bound_source_drift(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r7-source"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "alpaca_bot" / "dashboard.py"
        source.write_bytes(source.read_bytes() + b"\n# tampered\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_coordinated_r7_service_reseal(
        self,
    ) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r7-reseal"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "alpaca_bot" / "autonomy_service.py"
        source.write_bytes(source.read_bytes() + b"\n# coordinated tamper\n")
        source_raw = source.read_bytes()

        def reseal_service_row(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = next(
                item
                for item in replacements
                if isinstance(item, dict)
                and item.get("path") == "alpaca_bot/autonomy_service.py"
            )
            assert isinstance(row, dict)
            row["effective_length_bytes"] = len(source_raw)
            row["effective_sha256"] = hashlib.sha256(source_raw).hexdigest()

        self.rewrite_dynamic_capture_source_successor_r7(
            repository_root,
            reseal_service_row,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "r7.*integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r7_row_substitution(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r7-row"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def substitute_row(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = replacements[0]
            assert isinstance(row, dict)
            row["path"] = "alpaca_bot/static_guard.py"

        self.rewrite_dynamic_capture_source_successor_r7(
            repository_root,
            substitute_row,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "r7.*integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r7_authority_change(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r7-authority"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def expand_authority(document: dict[str, object]) -> None:
            authority = document["authority"]
            assert isinstance(authority, dict)
            authority["execution_authority_expanded"] = True

        self.rewrite_dynamic_capture_source_successor_r7(
            repository_root,
            expand_authority,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "integrity did not verify"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_coordinated_r6_reseal(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r6-reseal"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def alter_non_authority_claim(document: dict[str, object]) -> None:
            limitations = document["known_limitations"]
            assert isinstance(limitations, list)
            limitations.append("UNREVIEWED_COORDINATED_RESEAL")

        self.rewrite_dynamic_capture_source_successor(
            repository_root,
            alter_non_authority_claim,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "r7.*integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_exactly_one_r8_successor(
        self,
    ) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r8-ambiguous"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        original = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_GLOB
            )
        )
        duplicate = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PREFIX}"
            f"{'0' * 64}.json"
        )
        duplicate.write_bytes(original.read_bytes())
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_r8_successor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r8-missing"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_GLOB
            )
        ).unlink()
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r8_byte_tamper(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r8-byte"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        successor = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_GLOB
            )
        )
        successor.write_bytes(successor.read_bytes() + b"\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_wrong_r8_predecessor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r8-predecessor"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def replace_predecessor(document: dict[str, object]) -> None:
            predecessor = document["immutable_predecessor"]
            assert isinstance(predecessor, dict)
            predecessor["manifest_byte_sha256"] = "0" * 64

        self.rewrite_dynamic_capture_source_successor_r8(
            repository_root,
            replace_predecessor,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "r8.*integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r8_row_substitution(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r8-row"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def substitute_row(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = replacements[0]
            assert isinstance(row, dict)
            row["path"] = "alpaca_bot/static_guard.py"

        replacement, content_sha256 = self.rewrite_dynamic_capture_source_successor_r8(
            repository_root,
            substitute_row,
        )
        relative = replacement.relative_to(repository_root).as_posix()
        byte_sha256 = replacement.stem.rsplit("-", 1)[-1]
        with (
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R8_ARTIFACT_PATH",
                relative,
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R8_ARTIFACT_BYTE_SHA256",
                byte_sha256,
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R8_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
        ):
            with self.assertRaisesRegex(AutonomyServiceError, "r8.*row"):
                _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r8_prior_mismatch(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r8-prior"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def replace_prior(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = replacements[0]
            assert isinstance(row, dict)
            row["prior_sha256"] = "0" * 64

        replacement, content_sha256 = self.rewrite_dynamic_capture_source_successor_r8(
            repository_root,
            replace_prior,
        )
        relative = replacement.relative_to(repository_root).as_posix()
        byte_sha256 = replacement.stem.rsplit("-", 1)[-1]
        with (
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R8_ARTIFACT_PATH",
                relative,
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R8_ARTIFACT_BYTE_SHA256",
                byte_sha256,
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R8_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
        ):
            with self.assertRaisesRegex(AutonomyServiceError, "r8.*row"):
                _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r8_external_pin_mismatch(
        self,
    ) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r8-pin"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        original_pins = autonomy_service_module.DYNAMIC_CAPTURE_R8_REPLACEMENT_PINS
        with patch.object(
            autonomy_service_module,
            "DYNAMIC_CAPTURE_R8_REPLACEMENT_PINS",
            original_pins[1:],
        ):
            with self.assertRaisesRegex(AutonomyServiceError, "external source pins"):
                _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r8_bound_source_drift(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r8-source"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "pyproject.toml"
        source.write_bytes(source.read_bytes() + b"\n# tampered\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_coordinated_r8_reseal(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r8-reseal"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "alpaca_bot" / "autonomy_service.py"
        source.write_bytes(source.read_bytes() + b"\n# coordinated tamper\n")
        source_raw = source.read_bytes()

        def reseal_service_row(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = next(
                item
                for item in replacements
                if isinstance(item, dict)
                and item.get("path") == "alpaca_bot/autonomy_service.py"
            )
            assert isinstance(row, dict)
            row["effective_length_bytes"] = len(source_raw)
            row["effective_sha256"] = hashlib.sha256(source_raw).hexdigest()

        self.rewrite_dynamic_capture_source_successor_r8(
            repository_root,
            reseal_service_row,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "r8.*integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_exactly_one_r9_successor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r9-ambiguous"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        original = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_GLOB
            )
        )
        duplicate = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PREFIX}"
            f"{'0' * 64}.json"
        )
        duplicate.write_bytes(original.read_bytes())
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_r9_successor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r9-missing"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_GLOB
            )
        ).unlink()
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r9_byte_tamper(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r9-byte"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        successor = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_GLOB
            )
        )
        successor.write_bytes(successor.read_bytes() + b"\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_wrong_r9_predecessor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r9-predecessor"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def replace_predecessor(document: dict[str, object]) -> None:
            predecessor = document["immutable_predecessor"]
            assert isinstance(predecessor, dict)
            predecessor["manifest_byte_sha256"] = "0" * 64

        replacement, content_sha256 = self.rewrite_dynamic_capture_source_successor_r9(
            repository_root,
            replace_predecessor,
        )
        with (
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R9_ARTIFACT_PATH",
                replacement.relative_to(repository_root).as_posix(),
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256",
                replacement.stem.rsplit("-", 1)[-1],
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
            self.assertRaisesRegex(AutonomyServiceError, "r9.*integrity"),
        ):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r9_row_substitution(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r9-row"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def substitute_row(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = replacements[0]
            assert isinstance(row, dict)
            row["path"] = "alpaca_bot/static_guard.py"

        replacement, content_sha256 = self.rewrite_dynamic_capture_source_successor_r9(
            repository_root,
            substitute_row,
        )
        with (
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R9_ARTIFACT_PATH",
                replacement.relative_to(repository_root).as_posix(),
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256",
                replacement.stem.rsplit("-", 1)[-1],
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
            self.assertRaisesRegex(AutonomyServiceError, "r9.*row"),
        ):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r9_external_pin_mismatch(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r9-pin"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        with patch.object(
            autonomy_service_module,
            "DYNAMIC_CAPTURE_R9_REPLACEMENT_PINS",
            (),
        ):
            with self.assertRaisesRegex(AutonomyServiceError, "external source pins"):
                _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r9_bound_source_drift(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r9-source"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "alpaca_bot" / "autonomy_service.py"
        source.write_bytes(source.read_bytes() + b"\n# tampered\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_coordinated_r9_reseal(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r9-reseal"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "alpaca_bot" / "autonomy_service.py"
        source.write_bytes(source.read_bytes() + b"\n# coordinated tamper\n")
        source_raw = source.read_bytes()

        def reseal_service_row(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = replacements[0]
            assert isinstance(row, dict)
            row["effective_length_bytes"] = len(source_raw)
            row["effective_sha256"] = hashlib.sha256(source_raw).hexdigest()

        replacement, content_sha256 = self.rewrite_dynamic_capture_source_successor_r9(
            repository_root,
            reseal_service_row,
        )
        with (
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R9_ARTIFACT_PATH",
                replacement.relative_to(repository_root).as_posix(),
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256",
                replacement.stem.rsplit("-", 1)[-1],
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
            self.assertRaisesRegex(AutonomyServiceError, "r9.*row"),
        ):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_exactly_one_r10_successor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r10-ambiguous"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        original = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_GLOB
            )
        )
        duplicate = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PREFIX}"
            f"{'0' * 64}.json"
        )
        duplicate.write_bytes(original.read_bytes())
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_requires_r10_successor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r10-missing"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_GLOB
            )
        ).unlink()
        with self.assertRaisesRegex(AutonomyServiceError, "exactly one"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r10_byte_tamper(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r10-byte"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        directory = (
            repository_root
            / autonomy_service_module.DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY
        )
        successor = next(
            directory.glob(
                autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_GLOB
            )
        )
        successor.write_bytes(successor.read_bytes() + b"\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_wrong_r10_predecessor(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r10-predecessor"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def replace_predecessor(document: dict[str, object]) -> None:
            predecessor = document["immutable_predecessor"]
            assert isinstance(predecessor, dict)
            predecessor["manifest_byte_sha256"] = "0" * 64

        replacement, content_sha256 = self.rewrite_dynamic_capture_source_successor_r10(
            repository_root,
            replace_predecessor,
        )
        with (
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_PATH",
                replacement.relative_to(repository_root).as_posix(),
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256",
                replacement.stem.rsplit("-", 1)[-1],
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
            self.assertRaisesRegex(AutonomyServiceError, "r10.*integrity"),
        ):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r10_row_substitution(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r10-row"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def substitute_row(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = replacements[1]
            assert isinstance(row, dict)
            row["path"] = "alpaca_bot/static_guard.py"

        replacement, content_sha256 = self.rewrite_dynamic_capture_source_successor_r10(
            repository_root,
            substitute_row,
        )
        with (
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_PATH",
                replacement.relative_to(repository_root).as_posix(),
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256",
                replacement.stem.rsplit("-", 1)[-1],
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
            self.assertRaisesRegex(AutonomyServiceError, "r10.*row"),
        ):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r10_prior_mismatch(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r10-prior"
        self.build_dynamic_capture_integrity_fixture(repository_root)

        def replace_prior(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = replacements[0]
            assert isinstance(row, dict)
            row["prior_sha256"] = "0" * 64

        replacement, content_sha256 = self.rewrite_dynamic_capture_source_successor_r10(
            repository_root,
            replace_prior,
        )
        with (
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_PATH",
                replacement.relative_to(repository_root).as_posix(),
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256",
                replacement.stem.rsplit("-", 1)[-1],
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
            self.assertRaisesRegex(AutonomyServiceError, "r10.*row"),
        ):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r10_external_pin_mismatch(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r10-pin"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        with patch.object(
            autonomy_service_module,
            "DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS",
            autonomy_service_module.DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS[1:],
        ):
            with self.assertRaisesRegex(AutonomyServiceError, "external source pins"):
                _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_r10_bound_source_drift(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r10-source"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "alpaca_bot" / "dashboard.py"
        source.write_bytes(source.read_bytes() + b"\n# tampered\n")
        with self.assertRaisesRegex(AutonomyServiceError, "bound file integrity"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_dynamic_capture_integrity_rejects_coordinated_r10_reseal(self) -> None:
        repository_root = Path(self.temporary.name) / "capture-integrity-r10-reseal"
        self.build_dynamic_capture_integrity_fixture(repository_root)
        source = repository_root / "alpaca_bot" / "dashboard.py"
        source.write_bytes(source.read_bytes() + b"\n# coordinated tamper\n")
        source_raw = source.read_bytes()

        def reseal_dashboard_row(document: dict[str, object]) -> None:
            replacements = document["replacements"]
            assert isinstance(replacements, list)
            row = next(
                item
                for item in replacements
                if isinstance(item, dict)
                and item.get("path") == "alpaca_bot/dashboard.py"
            )
            assert isinstance(row, dict)
            row["effective_length_bytes"] = len(source_raw)
            row["effective_sha256"] = hashlib.sha256(source_raw).hexdigest()

        replacement, content_sha256 = self.rewrite_dynamic_capture_source_successor_r10(
            repository_root,
            reseal_dashboard_row,
        )
        with (
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_PATH",
                replacement.relative_to(repository_root).as_posix(),
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256",
                replacement.stem.rsplit("-", 1)[-1],
            ),
            patch.object(
                autonomy_service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
            self.assertRaisesRegex(AutonomyServiceError, "r10.*row"),
        ):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_session_advances_startup_and_launches_worker_in_one_invocation(
        self,
    ) -> None:
        self.install_and_acknowledge()
        self.enqueue_session_startup()
        acl_scans = 0

        def count_acl_scan() -> bool:
            nonlocal acl_scans
            acl_scans += 1
            return True

        self.service._private_acl_verifier = count_acl_scan

        result = self.service.run_phase("session", scheduled_for_utc=self.now)

        self.assertEqual(1, acl_scans)
        self.assertEqual(3, self.runner.calls)
        self.assertEqual("TRUSTED_SESSION_NO_TRADE", result["result"]["status"])
        self.assertEqual(
            AutonomyState.DETERMINISTIC_CANARY_READY,
            self.service.controller.status().state,
        )
        self.assertTrue(result["result"]["bootstrap_advanced"])
        self.assertEqual(0, result["orders_submitted"])

    def test_session_publishes_ready_status_before_entering_day_worker(self) -> None:
        self.install_and_acknowledge()
        self.enqueue_session_startup()
        original_run_phase = self.runner.run_phase
        observed: list[dict[str, object]] = []

        def inspect_before_day_worker(
            phase: str,
            *,
            state: AutonomyState,
            scheduled_for_utc: datetime,
        ) -> TrustedPhaseResult:
            if self.runner.calls == 2:
                observed.append(
                    json.loads(self.service.paths.latest_status.read_text())
                )
            return original_run_phase(
                phase,
                state=state,
                scheduled_for_utc=scheduled_for_utc,
            )

        self.runner.run_phase = inspect_before_day_worker  # type: ignore[method-assign]

        self.service.run_phase("session", scheduled_for_utc=self.now)

        self.assertEqual(1, len(observed))
        self.assertEqual("DETERMINISTIC_CANARY_READY", observed[0]["state"])
        full = observed[0]["full_autonomy"]
        self.assertIsInstance(full, dict)
        assert isinstance(full, dict)
        self.assertTrue(full["current_session_active"])
        self.assertEqual("DISABLED", observed[0]["paper_order_authority"])

    def test_watchdog_stands_down_while_fenced_session_worker_is_active(self) -> None:
        self.install_and_acknowledge()
        self.enqueue_session_startup()
        self.service.run_phase("session", scheduled_for_utc=self.now)
        calls_before_watchdog = self.runner.calls
        self.seed_active_session_worker()
        acl_scans = 0

        def count_acl_scan() -> bool:
            nonlocal acl_scans
            acl_scans += 1
            return True

        self.service._private_acl_verifier = count_acl_scan

        result = self.service.run_phase("watchdog", scheduled_for_utc=self.now)

        self.assertEqual(1, acl_scans)
        self.assertEqual(calls_before_watchdog, self.runner.calls)
        self.assertTrue(result["reused"])
        self.assertEqual("running", result["job_status"])
        self.assertEqual("SESSION_WORKER_HEALTHY", result["result"]["status"])
        self.assertEqual(0, result["orders_submitted"])
        status = self.service.status()
        running = status["full_autonomy"]
        self.assertEqual("RUNNING", running["status"])
        self.assertFalse(running["durable_lifecycle_proven"])
        self.assertTrue(running["current_session_active"])
        self.assertFalse(running["current_risk_budget_and_percentage_decision_proven"])
        self.assertEqual("DISABLED", status["paper_order_authority"])
        self.assertEqual(
            "NO_ORDER_AUTHORITY",
            status["execution_profiles"]["current_authorized_profile"],
        )
        self.assertFalse(
            status["execution_profiles"]["initial_deterministic_canary"][
                "currently_authorized"
            ]
        )

    def test_demoted_active_worker_is_recovery_pending_not_healthy(self) -> None:
        self.install_and_acknowledge()
        self.enqueue_session_startup()
        self.service.run_phase("session", scheduled_for_utc=self.now)
        self.seed_active_session_worker()
        self.service.controller.trip_safety(
            reason_code="TEST_DEMOTION",
            facts={
                "safety_failure_detected": True,
                "trusted_phase_workflow_valid": False,
            },
        )
        calls_before_watchdog = self.runner.calls

        result = self.service.run_phase("watchdog", scheduled_for_utc=self.now)

        self.assertEqual(calls_before_watchdog, self.runner.calls)
        self.assertTrue(result["reused"])
        self.assertEqual("running", result["job_status"])
        self.assertEqual("SESSION_RECOVERY_PENDING", result["result"]["status"])
        self.assertEqual(
            "SESSION_WORKER_EXIT_REQUIRED_FOR_RECOVERY",
            result["result"]["reason_code"],
        )
        self.assertTrue(result["result"]["recovery_required"])
        self.assertEqual(0, result["orders_submitted"])
        status = self.service.status()
        self.assertFalse(status["full_autonomy"]["current_session_active"])
        self.assertTrue(status["scheduler_executor_worker"]["active"])
        self.assertEqual("DISABLED", status["paper_order_authority"])

    def test_active_worker_acl_unknown_revokes_authority_without_claiming_drift(
        self,
    ) -> None:
        for index, acl_reason in enumerate(
            (
                "PRIVATE_ACL_QUERY_TIMEOUT",
                "PRIVATE_ACL_QUERY_LIMIT_EXCEEDED",
            )
        ):
            with self.subTest(acl_reason=acl_reason):
                runner = FakeTrustedRunner(self.now)
                self.runner = runner
                self.service = AutonomyService(
                    Path(self.temporary.name) / f"acl-unknown-{index}",
                    now=lambda: self.now,
                    phase_runner=runner,
                    task_verifier=lambda _watchdog_start, _contract_sha: True,
                    task_absence_verifier=lambda: True,
                    private_acl_verifier=lambda: True,
                    bootstrap_integrity_verifier=lambda _path, _sha: True,
                    dynamic_capture_integrity_verifier=lambda _repository_root: {},
                )
                self.install_and_acknowledge()
                self.enqueue_session_startup()
                self.service.run_phase("session", scheduled_for_utc=self.now)
                self.seed_active_session_worker()
                calls_before_watchdog = runner.calls
                controller_before = self.service.controller.status()
                self.service._private_acl_verifier = lambda reason=acl_reason: (
                    PrivateAclVerification(False, reason)
                )

                with self.assertRaisesRegex(AutonomyServiceError, acl_reason):
                    self.service.run_phase("watchdog", scheduled_for_utc=self.now)

                self.assertEqual(calls_before_watchdog, runner.calls)
                controller = self.service.controller.status()
                self.assertEqual(controller_before.state, controller.state)
                self.assertEqual(
                    controller_before.last_reason_code,
                    controller.last_reason_code,
                )
                self.assertEqual("DISABLED", controller.paper_order_authority)
                status = self.service.status()
                self.assertTrue(status["scheduler_executor_worker"]["active"])
                self.assertFalse(
                    str(status["paper_order_authority"]).startswith("ENABLED")
                )
                self.assertNotIn("SESSION_WORKER_HEALTHY", json.dumps(status))

    def test_watchdog_recovery_is_registered_as_a_session_worker(self) -> None:
        self.install_and_acknowledge()
        self.enqueue_session_startup()
        self.service.run_phase("session", scheduled_for_utc=self.now)

        self.service.run_phase("watchdog", scheduled_for_utc=self.now)

        recovery = next(
            row
            for row in self.service.scheduler.jobs()
            if str(row["job_name"]).startswith("autonomy_session_recovery_")
        )
        self.assertEqual("executor", recovery["lane"])

    def test_status_separates_durable_lifecycle_from_current_worker_lease(self) -> None:
        self.install_and_acknowledge()
        self.enqueue_session_startup()
        self.service.run_phase("session", scheduled_for_utc=self.now)
        self.runner.latest = TrustedPhaseResult(
            phase="session",
            status="TRUSTED_SESSION_COMPLETE",
            reason_code="OWNER_SCOPED_LIFECYCLE_COMPLETE",
            observed_at_utc=self.now,
            source_state=AutonomyState.DETERMINISTIC_CANARY_READY,
            durable_lifecycle_proven=True,
            execution_profile=INITIAL_CANARY_PROFILE_ID,
            risk_budget_snapshot_sha256="b" * 64,
            percentage_risk_decision_sha256="d" * 64,
            percentage_risk_authority=True,
        ).receipt

        idle = self.service.status()
        self.assertEqual("LIFECYCLE_PROVEN", idle["full_autonomy"]["status"])
        self.assertTrue(idle["full_autonomy"]["durable_lifecycle_proven"])
        self.assertFalse(idle["full_autonomy"]["current_session_active"])

        self.seed_active_session_worker()
        active = self.service.status()
        self.assertEqual("ACTIVE", active["full_autonomy"]["status"])
        self.assertTrue(active["full_autonomy"]["current_session_active"])
        self.assertEqual("ACTIVE", active["autonomous_scheduler"])

    def test_only_typed_trusted_result_can_advance_one_fixed_state(self) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        self.runner.enqueue(
            TrustedPhaseResult(
                phase="premarket",
                status="TRUSTED_TRANSITION_READY",
                reason_code="READ_ONLY_PREFLIGHT_PASSED",
                observed_at_utc=self.now,
                source_state=AutonomyState.READ_ONLY_PREFLIGHT,
                target_state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                transition_facts={
                    "read_only_preflight_passed": True,
                    "account_binding_verified": True,
                    "official_session_calendar_loaded": True,
                    "data_streams_healthy": True,
                    "reconciliation_clean": True,
                    "broker_positions_flat": True,
                    "open_orders_zero": True,
                    "unresolved_intents_zero": True,
                },
            )
        )
        first = self.service.run_phase("premarket", scheduled_for_utc=self.now)
        second = self.service.run_phase("premarket", scheduled_for_utc=self.now)
        self.assertFalse(first["reused"])
        self.assertFalse(second["reused"])
        self.assertEqual(3, self.runner.calls)
        self.assertEqual(
            AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            self.service.controller.status().state,
        )

    def test_external_transition_and_recovery_files_are_unconditionally_rejected(
        self,
    ) -> None:
        path = Path(self.temporary.name) / "self-attested.json"
        path.write_text('{"facts":{"all_good":true}}', encoding="utf-8")
        with self.assertRaisesRegex(AutonomyServiceError, "external transition"):
            self.service.run_phase("premarket", evidence_path=path)
        with self.assertRaisesRegex(AutonomyServiceError, "external safety"):
            self.service.trip_safety(path)
        with self.assertRaisesRegex(AutonomyServiceError, "external recovery"):
            self.service.recover(path)
        self.assertEqual(
            AutonomyState.BOOTSTRAP_REQUIRED, self.service.controller.status().state
        )

    def test_typed_failure_and_recovery_follow_fixed_controller_sequence(self) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        self.runner.enqueue(
            TrustedPhaseResult(
                phase="watchdog",
                status="BLOCKED_SAFE",
                reason_code="DATA_FRESHNESS_FAILED",
                observed_at_utc=self.now,
                source_state=AutonomyState.READ_ONLY_PREFLIGHT,
                safety_trip=True,
            )
        )
        self.service.run_phase("watchdog", scheduled_for_utc=self.now)
        self.assertEqual(
            AutonomyState.NO_NEW_ENTRIES, self.service.controller.status().state
        )
        self.runner.enqueue(
            TrustedPhaseResult(
                phase="watchdog",
                status="TRUSTED_TRANSITION_READY",
                reason_code="AUTOMATIC_RECONCILIATION_STARTED",
                observed_at_utc=self.now,
                source_state=AutonomyState.NO_NEW_ENTRIES,
                target_state=AutonomyState.RECONCILE,
                transition_facts={
                    "new_entries_disabled": True,
                    "reconciliation_started": True,
                },
            )
        )
        self.service.run_phase("watchdog", scheduled_for_utc=self.now)
        self.assertEqual(
            AutonomyState.RECONCILE, self.service.controller.status().state
        )

    def test_task_receipt_tamper_or_live_requery_failure_disables_control_plane(
        self,
    ) -> None:
        self.service.record_tasks_installed(self.installation_manifest())
        receipt = json.loads(
            self.service.paths.task_receipt.read_text(encoding="utf-8")
        )
        receipt["run_level"] = "HIGHEST"
        self.service.paths.task_receipt.write_text(
            json.dumps(receipt), encoding="utf-8"
        )
        self.assertEqual(
            "TAMPERED_FAIL_CLOSED", self.service.status()["autonomous_scheduler"]
        )

    def test_task_contract_drift_blocks_before_trusted_phase_and_trips_authority(
        self,
    ) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        calls_before_drift = self.runner.calls
        self.service._task_verifier = lambda _watchdog_start, _contract_sha: False

        with self.assertRaisesRegex(AutonomyServiceError, "task and private ACL"):
            self.service.run_phase("session", scheduled_for_utc=self.now)

        self.assertEqual(calls_before_drift, self.runner.calls)
        status = self.service.controller.status()
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, status.state)
        self.assertEqual("WINDOWS_RUNTIME_CONTRACT_FAILED", status.last_reason_code)

    def test_private_acl_timeout_blocks_invocation_without_claiming_drift(self) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        calls_before_timeout = self.runner.calls
        controller_before = self.service.controller.status()
        self.service._private_acl_verifier = lambda: PrivateAclVerification(
            False,
            "PRIVATE_ACL_QUERY_TIMEOUT",
        )

        with self.assertRaisesRegex(
            AutonomyServiceError,
            "PRIVATE_ACL_QUERY_TIMEOUT",
        ):
            self.service.run_phase("session", scheduled_for_utc=self.now)

        self.assertEqual(calls_before_timeout, self.runner.calls)
        status = self.service.controller.status()
        self.assertEqual(controller_before.state, status.state)
        self.assertEqual(controller_before.last_reason_code, status.last_reason_code)
        self.assertEqual("DISABLED", status.paper_order_authority)
        task_status = self.service.status()["task_installation"]
        self.assertFalse(task_status["private_acl_contract_valid"])
        self.assertEqual(
            "PRIVATE_ACL_QUERY_TIMEOUT",
            task_status["private_acl_reason_code"],
        )

    def test_private_acl_drift_blocks_before_trusted_phase_and_trips_authority(
        self,
    ) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        calls_before_drift = self.runner.calls
        self.service._private_acl_verifier = lambda: False

        with self.assertRaisesRegex(AutonomyServiceError, "task and private ACL"):
            self.service.run_phase("session", scheduled_for_utc=self.now)

        self.assertEqual(calls_before_drift, self.runner.calls)
        status = self.service.controller.status()
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, status.state)
        self.assertEqual(
            "WINDOWS_RUNTIME_PRIVATE_ACL_MISMATCH", status.last_reason_code
        )

    def test_active_fenced_session_worker_keeps_control_plane_observable(self) -> None:
        self.service.record_tasks_installed(self.installation_manifest())
        with self.service.scheduler._connection() as connection:
            connection.execute(
                "INSERT INTO scheduler_leases "
                "(lane,owner,invocation_token,expires_at_utc,heartbeat_at_utc) "
                "VALUES(?,?,?,?,?)",
                (
                    "executor",
                    "private-owner",
                    "private-token",
                    (self.now + timedelta(seconds=45)).isoformat(),
                    self.now.isoformat(),
                ),
            )
            connection.execute(
                "INSERT INTO scheduler_jobs "
                "(job_id,job_name,lane,scheduled_for_utc,status,started_at_utc,"
                "finished_at_utc,result_json) VALUES(?,?,?,?,?,?,?,?)",
                (
                    "job-active-session",
                    "autonomy_session_r4_deterministic_canary_ready",
                    "executor",
                    self.now.isoformat(),
                    "running",
                    self.now.isoformat(),
                    None,
                    "{}",
                ),
            )
        status = self.service.status()
        self.assertEqual(
            "CONTROL_PLANE_ACTIVE_FULL_AUTONOMY_NOT_PROVEN",
            status["autonomous_scheduler"],
        )
        self.assertEqual(
            "ACTIVE_SESSION_WORKER",
            status["scheduler_executor_worker"]["status"],
        )
        self.assertNotIn("private-owner", json.dumps(status))
        self.assertNotIn("private-token", json.dumps(status))

    def test_recording_task_removal_revokes_nonbootstrap_operation(self) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        removal = self.service.record_tasks_uninstalled()
        self.assertEqual("NOT_INSTALLED", removal["status"])
        self.assertEqual(
            AutonomyState.NO_NEW_ENTRIES, self.service.controller.status().state
        )

    def test_status_cli_outputs_sanitized_json(self) -> None:
        other = Path(self.temporary.name) / "cli-runtime"
        stream = io.StringIO()
        with redirect_stdout(stream):
            exit_code = main(["--state-root", str(other), "status"])
        self.assertEqual(0, exit_code)
        payload = json.loads(stream.getvalue())
        self.assertEqual(POLICY_HASH, payload["policy_hash"])
        self.assertNotIn(BOOTSTRAP_ACKNOWLEDGEMENT, stream.getvalue())
        self.assertFalse(payload["credentials_read"])


if __name__ == "__main__":
    unittest.main()
