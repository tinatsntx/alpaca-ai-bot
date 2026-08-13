from __future__ import annotations

import copy
import hashlib
import io
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Mapping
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
    PRIVATE_ACL_PRINCIPALS,
    REQUIRED_TASK_NAMES,
    TASK_PATH,
    TASK_SET_ID,
    TASK_WRAPPERS,
    WINDOWS_JSON_QUERY_TIMEOUT_SECONDS,
    AutonomyService,
    AutonomyServiceError,
    _verify_dynamic_cohort_capture_runtime_integrity,
    _validate_windows_task_payload,
    _watchdog_start_boundary_is_valid,
    main,
)
from alpaca_bot.percent_equity_risk import paper_standard_policy


UTC = timezone.utc


def valid_windows_task_payload() -> dict[str, object]:
    repository_root = Path(r"C:\repo")
    powershell = r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe"
    times = {
        "Premarket": "2026-07-21T07:45:00",
        "Session": "2026-07-21T08:31:00",
        "SessionEnd": "2026-07-21T15:05:00",
        "Nightly": "2026-07-21T18:00:00",
        "Weekly": "2026-07-19T18:30:00",
    }
    tasks: list[dict[str, object]] = []
    for name in REQUIRED_TASK_NAMES:
        wrapper = repository_root / "ops" / "autonomy" / TASK_WRAPPERS[name]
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
                "Execute": powershell,
                "Arguments": (
                    "-NoProfile -NonInteractive -ExecutionPolicy RemoteSigned "
                    f'-File "{wrapper}"'
                ),
                "WorkingDirectory": str(repository_root),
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
        result = self.queued.pop(0) if self.queued else TrustedPhaseResult(
            phase=phase,
            status="NO_APPLICABLE_WORK",
            reason_code="STATE_PHASE_NOT_APPLICABLE",
            observed_at_utc=self.now,
            source_state=state,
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


class AutonomyServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "runtime"
        self.now = datetime(2026, 7, 21, 14, 0, tzinfo=UTC)
        self.runner = FakeTrustedRunner(self.now)
        self.service = AutonomyService(
            self.root,
            now=lambda: self.now,
            phase_runner=self.runner,
            task_verifier=lambda _watchdog_start: True,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            dynamic_capture_integrity_verifier=lambda _repository_root: {},
        )

    def installation_manifest(self) -> dict[str, object]:
        return {
            "schema_version": 1,
            "task_set_id": TASK_SET_ID,
            "task_path": TASK_PATH,
            "task_names": list(REQUIRED_TASK_NAMES),
            "run_level": "LIMITED",
            "logon_type": "S4U",
            "multiple_instances": "IGNORE_NEW",
            "principal_current_user": True,
            "tasks_enabled": True,
            "exact_action_trigger_settings": True,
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
        material = {
            key: value for key, value in document.items() if key != "integrity"
        }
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
            json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False)
            + "\n"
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
        material = {
            key: value for key, value in document.items() if key != "integrity"
        }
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
            json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False)
            + "\n"
        ).encode("utf-8")
        byte_sha256 = hashlib.sha256(raw).hexdigest()
        replacement = original.with_name(
            f"{autonomy_service_module.DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}"
            f"{byte_sha256}.json"
        )
        original.unlink()
        replacement.write_bytes(raw)
        return replacement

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

    def test_complete_windows_task_payload_requires_every_exact_contract_field(self) -> None:
        payload = valid_windows_task_payload()
        self.assertTrue(
            _validate_windows_task_payload(
                payload,
                repository_root=Path(r"C:\repo"),
                system_root=Path(r"C:\Windows"),
                expected_watchdog_start_boundary="2026-07-21T09:01:48-05:00",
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
                "wrong wrapper",
                lambda value: value["Tasks"][0].__setitem__("Arguments", "wrong"),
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
                        system_root=Path(r"C:\Windows"),
                        expected_watchdog_start_boundary="2026-07-21T09:01:48-05:00",
                    )
                )

    def test_watchdog_boundary_accepts_scheduler_seconds_and_rejects_bad_values(
        self,
    ) -> None:
        self.assertTrue(
            _watchdog_start_boundary_is_valid("2026-07-21T18:26:48-05:00")
        )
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
            payload = AutonomyService._run_windows_json_query(
                "'{}' | ConvertFrom-Json"
            )

        self.assertEqual({"Valid": True}, payload)
        self.assertEqual(60, WINDOWS_JSON_QUERY_TIMEOUT_SECONDS)
        self.assertEqual(
            WINDOWS_JSON_QUERY_TIMEOUT_SECONDS,
            run.call_args.kwargs["timeout"],
        )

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
    def test_generated_windows_verifier_scripts_parse_without_querying_tasks(self) -> None:
        scripts: list[str] = []
        with patch.object(
            AutonomyService,
            "_run_windows_json_query",
            side_effect=lambda script: scripts.append(script),
        ):
            self.assertFalse(
                AutonomyService._verify_windows_task_set(
                    "2026-07-21T09:01:48-05:00"
                )
            )
            self.assertFalse(AutonomyService._verify_windows_task_set_absent())
            self.assertFalse(self.service._verify_private_acl_contract())
        self.assertEqual(3, len(scripts))
        self.assertIn("$baseTargets[0]", scripts[2])
        self.assertIn("[Collections.Generic.HashSet[string]]", scripts[2])
        self.assertIn("[Collections.Generic.Stack[IO.DirectoryInfo]]", scripts[2])
        self.assertIn("$directory.EnumerateFileSystemInfos()", scripts[2])
        self.assertIn("$seenPaths.Add($child.FullName)", scripts[2])
        self.assertIn("AccessControlSections]::Access", scripts[2])
        self.assertIn("AccessControlSections]::Owner", scripts[2])
        self.assertIn("AreAccessRulesProtected", scripts[2])
        self.assertIn("$ownerSid", scripts[2])
        self.assertIn("$protectedTargets", scripts[2])
        self.assertIn("$requiresProtection", scripts[2])
        self.assertIn("[IO.Directory]::GetAccessControl", scripts[2])
        self.assertIn("[IO.File]::GetAccessControl", scripts[2])
        self.assertIn(
            "$acl.GetOwner([Security.Principal.SecurityIdentifier])",
            scripts[2],
        )
        self.assertNotIn("Get-Acl", scripts[2])
        self.assertNotIn("Get-ChildItem", scripts[2])
        self.assertNotIn("Test-Path", scripts[2])
        self.assertNotIn("Security.Principal.NTAccount", scripts[2])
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
        for index, script in enumerate(scripts):
            with self.subTest(script=index):
                completed = subprocess.run(
                    [
                        str(powershell),
                        "-NoProfile",
                        "-NonInteractive",
                        "-Command",
                        parser,
                    ],
                    input=script,
                    capture_output=True,
                    text=True,
                    # Hosted Windows runners can take well over ten seconds to
                    # cold-start Windows PowerShell while the full suite is
                    # under load. Parsing remains bounded, but the timeout must
                    # cover process startup as well as ParseInput.
                    timeout=60,
                    check=False,
                )
                self.assertEqual(0, completed.returncode, completed.stdout)

    def test_private_acl_verifier_keeps_bounded_recursive_security_contract(
        self,
    ) -> None:
        scripts: list[str] = []
        with patch.object(
            AutonomyService,
            "_run_windows_json_query",
            side_effect=lambda script: scripts.append(script),
        ):
            self.assertFalse(self.service._verify_private_acl_contract())

        self.assertEqual(1, len(scripts))
        script = scripts[0]
        self.assertIn("[Collections.Generic.HashSet[string]]", script)
        self.assertIn("[Collections.Generic.Stack[IO.DirectoryInfo]]", script)
        self.assertIn("$directory.EnumerateFileSystemInfos()", script)
        self.assertIn("$seenPaths.Add($child.FullName)", script)
        self.assertIn("[IO.Directory]::Exists($path)", script)
        self.assertIn("[IO.File]::Exists($path)", script)
        self.assertGreaterEqual(script.count("FileAttributes]::ReparsePoint"), 3)
        self.assertIn("$protectedTargets.Add($item.FullName)", script)
        self.assertIn("$protectedTargets.Contains($target.FullName)", script)
        self.assertIn("AreAccessRulesProtected", script)
        self.assertIn("$allowed -notcontains $ownerSid", script)
        self.assertIn("AccessControlType]::Allow", script)
        self.assertIn("FileSystemRights]::FullControl", script)
        self.assertIn("if(-not $seen.ContainsKey($sid))", script)
        self.assertIn("AccessControlSections]::Access", script)
        self.assertIn("AccessControlSections]::Owner", script)
        self.assertNotIn("Get-ChildItem", script)
        self.assertNotIn("Get-Acl", script)
        self.assertNotIn("Test-Path", script)

    @unittest.skipUnless(os.name == "nt", "Windows ACL behavior is required")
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
            task_verifier=lambda _watchdog_start: True,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
            dynamic_capture_integrity_verifier=lambda _repository_root: {},
        )
        nested_directory = service.paths.autonomy_root / "nested"
        nested_directory.mkdir()
        nested_file = nested_directory / "evidence.json"
        nested_file.write_text("{}\n", encoding="utf-8")

        scripts: list[str] = []
        with (
            patch.object(autonomy_service_module, "REPOSITORY_ROOT", repository_root),
            patch.object(
                AutonomyService,
                "_run_windows_json_query",
                side_effect=lambda script: scripts.append(script),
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
        paths_json = json.dumps(
            [str(path) for path in target_paths], separators=(",", ":")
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
        powershell = (
            Path(os.environ.get("SystemRoot", r"C:\Windows"))
            / "System32/WindowsPowerShell/v1.0/powershell.exe"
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
        self.assertEqual(
            {"Valid": True},
            AutonomyService._run_windows_json_query(verifier_script),
        )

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
        self.assertEqual(
            {"Valid": False},
            AutonomyService._run_windows_json_query(verifier_script),
        )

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
        self.assertEqual("DISABLED_AUTOMATION_NOT_HEALTHY", status["paper_order_authority"])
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
        self.assertEqual("0.02", profiles["production_paper"]["max_position_notional_pct"])
        self.assertTrue(
            profiles["initial_deterministic_canary"][
                "risk_budget_snapshot_required"
            ]
        )
        self.assertEqual("NONE", status["github_runtime"]["authority"])
        self.assertFalse(status["github_runtime"]["automatic_git_pull"])
        self.assertFalse(status["github_runtime"]["automatic_source_mutation"])
        self.assertFalse(status["github_runtime"]["automatic_pr_merge"])
        document = json.loads(self.service.paths.latest_status.read_text(encoding="utf-8"))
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

    def test_bootstrap_requires_real_task_verification_and_exact_acknowledgement(self) -> None:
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
            task_verifier=lambda _watchdog_start: False,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: True,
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

    def test_installation_requires_acl_reproof_and_removal_requires_absence(self) -> None:
        acl_failed = AutonomyService(
            Path(self.temporary.name) / "acl-failed",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=lambda _watchdog_start: True,
            task_absence_verifier=lambda: True,
            private_acl_verifier=lambda: False,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "ACL contract"):
            acl_failed.record_tasks_installed(self.installation_manifest())

        residual = AutonomyService(
            Path(self.temporary.name) / "residual",
            now=lambda: self.now,
            phase_runner=FakeTrustedRunner(self.now),
            task_verifier=lambda _watchdog_start: True,
            task_absence_verifier=lambda: False,
            private_acl_verifier=lambda: True,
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
        self.assertEqual(AutonomyState.READ_ONLY_PREFLIGHT, self.service.controller.status().state)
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
            with self.assertRaisesRegex(
                AutonomyServiceError, "capture source drift"
            ):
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
        with self.assertRaisesRegex(
            AutonomyServiceError, "bound file integrity"
        ):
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

        self.rewrite_dynamic_capture_source_amendment(
            repository_root, swap_path
        )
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
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-amended-tamper"
        )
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
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-r5-ambiguous"
        )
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
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-r5-missing"
        )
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
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-r5-byte-tamper"
        )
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
        repository_root = (
            Path(self.temporary.name) / "capture-integrity-successor-row"
        )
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
            mapping[
                "separate_successor_required_for_current_source_attestation"
            ] = False

        self.rewrite_dynamic_capture_source_successor(
            repository_root,
            reclassify_audit,
        )
        with self.assertRaisesRegex(AutonomyServiceError, "integrity did not verify"):
            _verify_dynamic_cohort_capture_runtime_integrity(repository_root)

    def test_session_advances_startup_and_launches_worker_in_one_invocation(self) -> None:
        self.install_and_acknowledge()
        self.enqueue_session_startup()

        result = self.service.run_phase("session", scheduled_for_utc=self.now)

        self.assertEqual(3, self.runner.calls)
        self.assertEqual("TRUSTED_SESSION_NO_TRADE", result["result"]["status"])
        self.assertEqual(
            AutonomyState.DETERMINISTIC_CANARY_READY,
            self.service.controller.status().state,
        )
        self.assertTrue(result["result"]["bootstrap_advanced"])
        self.assertEqual(0, result["orders_submitted"])

    def test_watchdog_stands_down_while_fenced_session_worker_is_active(self) -> None:
        self.install_and_acknowledge()
        self.enqueue_session_startup()
        self.service.run_phase("session", scheduled_for_utc=self.now)
        calls_before_watchdog = self.runner.calls
        self.seed_active_session_worker()

        result = self.service.run_phase("watchdog", scheduled_for_utc=self.now)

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
        self.assertFalse(
            running["current_risk_budget_and_percentage_decision_proven"]
        )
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

    def test_external_transition_and_recovery_files_are_unconditionally_rejected(self) -> None:
        path = Path(self.temporary.name) / "self-attested.json"
        path.write_text('{"facts":{"all_good":true}}', encoding="utf-8")
        with self.assertRaisesRegex(AutonomyServiceError, "external transition"):
            self.service.run_phase("premarket", evidence_path=path)
        with self.assertRaisesRegex(AutonomyServiceError, "external safety"):
            self.service.trip_safety(path)
        with self.assertRaisesRegex(AutonomyServiceError, "external recovery"):
            self.service.recover(path)
        self.assertEqual(AutonomyState.BOOTSTRAP_REQUIRED, self.service.controller.status().state)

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
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, self.service.controller.status().state)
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
        self.assertEqual(AutonomyState.RECONCILE, self.service.controller.status().state)

    def test_task_receipt_tamper_or_live_requery_failure_disables_control_plane(self) -> None:
        self.service.record_tasks_installed(self.installation_manifest())
        receipt = json.loads(self.service.paths.task_receipt.read_text(encoding="utf-8"))
        receipt["run_level"] = "HIGHEST"
        self.service.paths.task_receipt.write_text(json.dumps(receipt), encoding="utf-8")
        self.assertEqual("TAMPERED_FAIL_CLOSED", self.service.status()["autonomous_scheduler"])

    def test_task_contract_drift_blocks_before_trusted_phase_and_trips_authority(self) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        calls_before_drift = self.runner.calls
        self.service._task_verifier = lambda _watchdog_start: False

        with self.assertRaisesRegex(AutonomyServiceError, "task and private ACL"):
            self.service.run_phase("session", scheduled_for_utc=self.now)

        self.assertEqual(calls_before_drift, self.runner.calls)
        status = self.service.controller.status()
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, status.state)
        self.assertEqual("WINDOWS_RUNTIME_CONTRACT_FAILED", status.last_reason_code)

    def test_private_acl_drift_blocks_before_trusted_phase_and_trips_authority(self) -> None:
        self.install_and_acknowledge()
        self.service.run_phase("premarket", scheduled_for_utc=self.now)
        calls_before_drift = self.runner.calls
        self.service._private_acl_verifier = lambda: False

        with self.assertRaisesRegex(AutonomyServiceError, "task and private ACL"):
            self.service.run_phase("session", scheduled_for_utc=self.now)

        self.assertEqual(calls_before_drift, self.runner.calls)
        status = self.service.controller.status()
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, status.state)
        self.assertEqual("WINDOWS_RUNTIME_CONTRACT_FAILED", status.last_reason_code)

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
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, self.service.controller.status().state)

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
