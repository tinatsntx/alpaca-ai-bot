from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import re
import stat
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path, PurePosixPath
from types import FunctionType
from typing import Any, Callable, cast
from unittest.mock import patch

from ops.linux_systemd import linux_systemd, run_phase
from alpaca_bot import linux_host_contract


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


def _config() -> linux_systemd.LinuxSystemdConfig:
    return linux_systemd.LinuxSystemdConfig(
        repository_root="/opt/aab4",
        state_root="/var/lib/aab4",
        service_user="aab4",
        python_path="/opt/aab4/.venv/bin/python",
        credential_file="/etc/aab4/paper.env",
    )


def _private_staging_directory() -> tempfile.TemporaryDirectory[str]:
    """Linux renderer intentionally refuses shared `/tmp` ancestry."""
    return tempfile.TemporaryDirectory(dir=Path.home() if os.name == "posix" else None)


class LinuxSystemdMigrationTests(unittest.TestCase):
    def test_ci_uses_canonical_windows_temporary_root(self) -> None:
        workflow = (REPOSITORY_ROOT / ".github" / "workflows" / "ci.yml").read_text(
            encoding="utf-8"
        )
        offline_job = workflow.split("  offline-verification:\n", maxsplit=1)[1]
        self.assertIn("- name: Prove canonical Windows temporary root", offline_job)
        self.assertIn("'~' not in str(p)", offline_job)
        self.assertIn("os.environ['RUNNER_TEMP']", offline_job)
        for step_name in (
            "Prove canonical Windows temporary root",
            "Complete offline unit and integration tests",
            "Coverage gate",
        ):
            step = offline_job.split(f"      - name: {step_name}\n", maxsplit=1)[1]
            if "      - name:" in step:
                step = step.split("      - name:", maxsplit=1)[0]
            self.assertIn("          TMPDIR: ${{ runner.temp }}\n", step)
            self.assertIn("          TEMP: ${{ runner.temp }}\n", step)
            self.assertIn("          TMP: ${{ runner.temp }}\n", step)

    def test_ci_provisions_fixed_linux_helper_directories_before_install(self) -> None:
        workflow = (REPOSITORY_ROOT / ".github" / "workflows" / "ci.yml").read_text(
            encoding="utf-8"
        )
        linux_job = workflow.split("  linux-systemd-contract:\n", maxsplit=1)[1]
        linux_job = linux_job.split("  offline-verification:\n", maxsplit=1)[0]
        provisioning = """\
      - name: Provision fixed Linux helper directories
        run: |
          for helper_directory in /usr/local/libexec /usr/local/sbin; do
            sudo test ! -L "$helper_directory"
            sudo install -d -o root -g root -m 0755 "$helper_directory"
            test "$(sudo stat -c '%u:%g:%a:%F' "$helper_directory")" = '0:0:755:directory'
          done"""
        self.assertEqual(linux_job.count(provisioning), 1)
        provisioned_at = linux_job.index(provisioning)
        for consumer in (
            "      - name: Render exact target package and verify syntax",
            '"$stage/aab4-runtime-gate.c" /usr/local/libexec/aab4-runtime-gate.c',
            '"$stage/aab4-seal-runtime.sh" /usr/local/sbin/aab4-seal-runtime',
        ):
            self.assertLess(provisioned_at + len(provisioning), linux_job.index(consumer))

    def test_ci_reproves_complete_pyvenv_ancestor_chain_before_sealing(
        self,
    ) -> None:
        workflow = (REPOSITORY_ROOT / ".github" / "workflows" / "ci.yml").read_text(
            encoding="utf-8"
        )
        trust_root_normalization = """\
      - name: Normalize fixed Linux trust root
        run: |
          sudo test -d /opt
          sudo test ! -L /opt
          sudo chown root:root /opt
          sudo chmod 0755 /opt
          test "$(sudo stat -c '%u:%g:%a:%F' /opt)" = '0:0:755:directory'"""
        source_root_creation = """\
          sudo test ! -e /opt/aab4
          sudo test ! -L /opt/aab4
          sudo install -d -o root -g root -m 0755 /opt/aab4"""
        source_root_normalization = """\
          sudo test -d /opt/aab4
          sudo test ! -L /opt/aab4
          sudo chmod 0755 /opt/aab4
          sudo test -d /opt/aab4/.venv
          sudo test ! -L /opt/aab4/.venv
          sudo test -f /opt/aab4/.venv/pyvenv.cfg
          sudo test ! -L /opt/aab4/.venv/pyvenv.cfg
          test "$(sudo stat -c '%h' /opt/aab4/.venv/pyvenv.cfg)" = '1'
          sudo chmod 0755 /opt/aab4/.venv
          sudo chmod 0644 /opt/aab4/.venv/pyvenv.cfg
          test "$(sudo stat -c '%u:%g:%a:%F' /opt/aab4)" = '0:0:755:directory'
          test "$(sudo stat -c '%u:%g:%a:%F' /opt/aab4/.venv)" = '0:0:755:directory'
          test "$(sudo stat -c '%u:%g:%a:%h:%F' /opt/aab4/.venv/pyvenv.cfg)" = '0:0:644:1:regular file'"""
        preseal_proof = """\
          for trusted_directory in / /opt /opt/aab4 /opt/aab4/.venv; do
            sudo test -d "$trusted_directory"
            sudo test ! -L "$trusted_directory"
            trusted_metadata="$(sudo stat -c '%u:%g:%a:%F' "$trusted_directory")"
            IFS=: read -r trusted_uid trusted_gid trusted_mode trusted_type <<<"$trusted_metadata"
            test "$trusted_uid" = '0'
            test "$trusted_gid" = '0'
            test "$trusted_type" = 'directory'
            test $((8#$trusted_mode & 07022)) -eq 0
          done
          test "$(sudo stat -c '%u:%g:%a:%h:%F' /opt/aab4/.venv/pyvenv.cfg)" = '0:0:644:1:regular file'
          sudo /usr/local/sbin/aab4-seal-runtime"""
        self.assertIn(trust_root_normalization, workflow)
        self.assertLess(
            workflow.index(trust_root_normalization),
            workflow.index("- name: Install pinned offline test tools"),
        )
        self.assertIn(source_root_creation, workflow)
        self.assertIn(source_root_normalization, workflow)
        self.assertIn(preseal_proof, workflow)

    def test_rendered_contract_has_exact_services_timers_and_hardening(self) -> None:
        units = linux_systemd.render_units(_config())
        self.assertEqual(
            set(units),
            {
                "aab4-watchdog.service",
                "aab4-bootstrap.service",
                "aab4-premarket.service",
                "aab4-premarket.timer",
                "aab4-session.service",
                "aab4-session.timer",
                "aab4-session-end.service",
                "aab4-session-end.timer",
                "aab4-nightly.service",
                "aab4-nightly.timer",
                "aab4-weekly.service",
                "aab4-weekly.timer",
            },
        )
        watchdog = units["aab4-watchdog.service"].decode("utf-8")
        self.assertIn("--phase watchdog --loop-seconds 300", watchdog)
        self.assertIn("User=aab4", watchdog)
        self.assertIn("UMask=0077", watchdog)
        self.assertIn("NoNewPrivileges=true", watchdog)
        self.assertIn("Restart=on-failure", watchdog)
        self.assertIn("RestartSec=60", watchdog)
        self.assertIn("StartLimitBurst=3", watchdog)
        self.assertIn("ReadOnlyPaths=/opt/aab4", watchdog)
        self.assertIn("ReadWritePaths=/var/lib/aab4", watchdog)
        self.assertIn("BindReadOnlyPaths=/etc/aab4/paper.env:/opt/aab4/.env", watchdog)
        self.assertIn(
            "UnsetEnvironment=PYTHONPATH PYTHONHOME PYTHONSTARTUP PYTHONINSPECT PYTHONWARNINGS LD_PRELOAD LD_LIBRARY_PATH LD_AUDIT LD_DEBUG GLIBC_TUNABLES GCONV_PATH LOCPATH SSLKEYLOGFILE HTTP_PROXY HTTPS_PROXY ALL_PROXY NO_PROXY http_proxy https_proxy all_proxy no_proxy ALPACA_API_BASE_URL",
            watchdog,
        )
        self.assertNotIn("EnvironmentFile=", watchdog)
        self.assertNotIn("Environment=ALPACA_API_BASE_URL=", watchdog)
        self.assertNotIn("EnvironmentFile=", watchdog)
        self.assertIn(
            "OnCalendar=Mon..Fri *-*-* 07:45:00 America/Chicago",
            units["aab4-premarket.timer"].decode("utf-8"),
        )
        self.assertIn(
            "OnCalendar=Sun *-*-* 18:30:00 America/Chicago",
            units["aab4-weekly.timer"].decode("utf-8"),
        )
        unit_section = watchdog.split("[Service]", maxsplit=1)[0]
        self.assertIn("StartLimitIntervalSec=3600", unit_section)
        self.assertIn("StartLimitBurst=3", unit_section)
        self.assertIn("ExecCondition=+/usr/local/libexec/aab4-verify-runtime", watchdog)
        self.assertIn("ExecStartPre=+/usr/local/libexec/aab4-verify-runtime", watchdog)
        self.assertIn(
            " -I -S -B /opt/aab4/ops/linux_systemd/isolated_launcher.py", watchdog
        )
        session = units["aab4-session.service"].decode("utf-8")
        self.assertIn("BindsTo=aab4-watchdog.service", session)
        bootstrap = units["aab4-bootstrap.service"].decode("utf-8")
        self.assertIn(
            "ConditionPathExists=/etc/aab4/linux-bootstrap-approved", bootstrap
        )
        self.assertNotIn("[Install]\n", bootstrap)

    def test_preflight_rejects_root_user_nonfixed_python_and_state_in_checkout(
        self,
    ) -> None:
        parser = linux_systemd.build_parser()
        with self.assertRaisesRegex(linux_systemd.LinuxSystemdError, "non-root"):
            linux_systemd.build_config(
                parser.parse_args(
                    [
                        "preflight",
                        "--repository-root",
                        "/opt/aab4",
                        "--state-root",
                        "/var/lib/aab4",
                        "--service-user",
                        "root",
                        "--python-path",
                        "/opt/aab4/.venv/bin/python",
                        "--credential-file",
                        "/etc/aab4/paper.env",
                    ]
                )
            )
        with self.assertRaisesRegex(linux_systemd.LinuxSystemdError, "outside"):
            linux_systemd.build_config(
                parser.parse_args(
                    [
                        "preflight",
                        "--repository-root",
                        "/opt/aab4",
                        "--state-root",
                        "/opt/aab4/runtime",
                        "--service-user",
                        "aab4",
                        "--python-path",
                        "/opt/aab4/.venv/bin/python",
                        "--credential-file",
                        "/etc/aab4/paper.env",
                    ]
                )
            )
        with self.assertRaisesRegex(
            linux_systemd.LinuxSystemdError, "fixed repository"
        ):
            linux_systemd.build_config(
                parser.parse_args(
                    [
                        "preflight",
                        "--repository-root",
                        "/opt/aab4",
                        "--state-root",
                        "/var/lib/aab4",
                        "--service-user",
                        "aab4",
                        "--python-path",
                        "/usr/bin/python3",
                        "--credential-file",
                        "/etc/aab4/paper.env",
                    ]
                )
            )

    def test_preflight_rejects_directive_injection_characters(self) -> None:
        parser = linux_systemd.build_parser()
        for unsafe_value in ("/opt/aab4\nUser=root", "/opt/aab4%N", "/opt/aab4 bad"):
            with self.subTest(unsafe_value=unsafe_value):
                with self.assertRaisesRegex(
                    linux_systemd.LinuxSystemdError, "unsafe|absolute"
                ):
                    linux_systemd.build_config(
                        parser.parse_args(
                            [
                                "preflight",
                                "--repository-root",
                                unsafe_value,
                                "--state-root",
                                "/var/lib/aab4",
                                "--service-user",
                                "aab4",
                                "--python-path",
                                "/opt/aab4/.venv/bin/python",
                                "--credential-file",
                                "/etc/aab4/paper.env",
                            ]
                        )
                    )

    def test_direct_config_construction_cannot_bypass_path_validation(self) -> None:
        with self.assertRaisesRegex(linux_systemd.LinuxSystemdError, "unsafe"):
            linux_systemd.LinuxSystemdConfig(
                repository_root="/opt/aab4\nUser=root",
                state_root="/var/lib/aab4",
                service_user="aab4",
                python_path="/opt/aab4/.venv/bin/python",
                credential_file="/etc/aab4/paper.env",
            )

    def test_build_config_honors_installation_file(self) -> None:
        parser = linux_systemd.build_parser()
        config = linux_systemd.build_config(
            parser.parse_args(
                [
                    "preflight",
                    "--repository-root",
                    "/opt/aab4",
                    "--state-root",
                    "/var/lib/aab4",
                    "--service-user",
                    "aab4",
                    "--python-path",
                    "/opt/aab4/.venv/bin/python",
                    "--credential-file",
                    "/etc/aab4/paper.env",
                    "--installation-file",
                    "/etc/aab4/reviewed-receipt.json",
                ]
            )
        )
        self.assertEqual("/etc/aab4/reviewed-receipt.json", config.installation_file)
        self.assertIn(
            "BindReadOnlyPaths=/etc/aab4/reviewed-receipt.json:/opt/aab4/.aab4-linux-installation.json",
            linux_systemd.render_units(config)["aab4-watchdog.service"].decode("utf-8"),
        )

    def test_render_is_idempotent_and_verify_detects_tampering(self) -> None:
        with _private_staging_directory() as directory:
            output = Path(directory)
            first = linux_systemd.render_to_directory(_config(), output)
            second = linux_systemd.render_to_directory(_config(), output)
            self.assertEqual(first, second)
            self.assertEqual(
                "VERIFIED", linux_systemd.verify_directory(_config(), output)["status"]
            )
            self.assertEqual(
                "INSTALLED_UNIT_BYTES_VERIFIED_NOT_ENABLED",
                linux_systemd.verify_installed_units(_config(), output)["status"],
            )
            (output / "aab4-session.service").write_text("tampered", encoding="utf-8")
            with self.assertRaisesRegex(linux_systemd.LinuxSystemdError, "differs"):
                linux_systemd.verify_directory(_config(), output)

    def test_verify_installed_emits_fixed_unit_reason_without_exception_text(
        self,
    ) -> None:
        with _private_staging_directory() as directory, contextlib.redirect_stdout(
            output := io.StringIO()
        ):
            exit_code = linux_systemd.main(
                [
                    "verify-installed",
                    "--repository-root",
                    "/opt/aab4",
                    "--state-root",
                    "/var/lib/aab4",
                    "--service-user",
                    "aab4",
                    "--python-path",
                    "/opt/aab4/.venv/bin/python",
                    "--credential-file",
                    "/etc/aab4/paper.env",
                    "--unit-directory",
                    directory,
                ]
            )
        self.assertEqual(2, exit_code)
        self.assertEqual(
            {
                "error_type": "LinuxSystemdError",
                "reason_code": "LINUX_SYSTEMD_INSTALLED_UNIT_CONTRACT_FAILED",
                "status": "BLOCKED_SAFELY",
            },
            json.loads(output.getvalue()),
        )

    def test_runtime_manifest_mismatches_have_distinct_fixed_reason_codes(
        self,
    ) -> None:
        expected = {
            "final runtime manifest count differs": (
                "LINUX_SYSTEMD_RUNTIME_MANIFEST_COUNT_RECHECK_FAILED"
            ),
            "final runtime manifest line differs": (
                "LINUX_SYSTEMD_RUNTIME_MANIFEST_LINE_RECHECK_FAILED"
            ),
            "final runtime target metadata differs": (
                "LINUX_SYSTEMD_RUNTIME_TARGET_METADATA_RECHECK_FAILED"
            ),
            "final runtime target hash differs": (
                "LINUX_SYSTEMD_RUNTIME_TARGET_HASH_RECHECK_FAILED"
            ),
            "final runtime manifest ordering differs": (
                "LINUX_SYSTEMD_RUNTIME_MANIFEST_ORDERING_RECHECK_FAILED"
            ),
        }
        source = (
            REPOSITORY_ROOT / "ops" / "linux_systemd" / "linux_systemd.py"
        ).read_text(encoding="utf-8")
        for message, reason_code in expected.items():
            with self.subTest(message=message):
                self.assertIn(f'"{message}":', source)
                self.assertIn(f'"{reason_code}"', source)
        self.assertEqual(len(expected), len(set(expected.values())))
        self.assertNotIn("LINUX_SYSTEMD_RUNTIME_MANIFEST_RECHECK_FAILED", source)

    def test_runtime_manifest_line_grammar_accepts_the_sealed_root_record(
        self,
    ) -> None:
        path_pattern = r"(/|/[^\x00\r\n ]+)"
        line_pattern = (
            r"([0-9a-f]{64})  ([fdl]) ([0-7]{4}) ([0-9]+) "
            r"([0-9]+) ([0-9]+) " + path_pattern
        )
        root_line = f"{'0' * 64}  d 0755 0 0 1 /"
        nonroot_line = f"{'0' * 64}  f 0644 0 0 1 /opt/aab4/file"
        self.assertIsNotNone(re.fullmatch(line_pattern, root_line))
        self.assertIsNotNone(re.fullmatch(line_pattern, nonroot_line))
        self.assertIn(path_pattern, (
            REPOSITORY_ROOT / "ops" / "linux_systemd" / "linux_systemd.py"
        ).read_text(encoding="utf-8"))

    def test_verify_installed_reason_cannot_be_spoofed_by_patched_caller(
        self,
    ) -> None:
        def forged_verifier(*args: object, **kwargs: object) -> dict[str, object]:
            del args, kwargs
            raise linux_systemd.LinuxSystemdError(
                "ALPACA_SECRET_KEY=canary installed unit set differs"
            )

        with _private_staging_directory() as directory, patch.object(
            linux_systemd, "verify_installed_units", forged_verifier
        ), contextlib.redirect_stdout(output := io.StringIO()):
            exit_code = linux_systemd.main(
                [
                    "verify-installed",
                    "--repository-root",
                    "/opt/aab4",
                    "--state-root",
                    "/var/lib/aab4",
                    "--service-user",
                    "aab4",
                    "--python-path",
                    "/opt/aab4/.venv/bin/python",
                    "--credential-file",
                    "/etc/aab4/paper.env",
                    "--unit-directory",
                    directory,
                ]
            )
        self.assertEqual(2, exit_code)
        payload = json.loads(output.getvalue())
        self.assertEqual(
            "LINUX_SYSTEMD_VERIFY_INSTALLED_UNCLASSIFIED", payload["reason_code"]
        )
        self.assertNotIn("canary", output.getvalue())

    def test_verify_installed_reason_rejects_rebound_module_global_code(
        self,
    ) -> None:
        def foreign_verifier(*args: object, **kwargs: object) -> dict[str, object]:
            del args, kwargs
            error_class = globals()["LinuxSystemdError"]
            raise error_class("installed unit set differs")

        rebound = FunctionType(foreign_verifier.__code__, linux_systemd.__dict__)
        with _private_staging_directory() as directory, patch.object(
            linux_systemd, "verify_installed_units", rebound
        ), contextlib.redirect_stdout(output := io.StringIO()):
            exit_code = linux_systemd.main(
                [
                    "verify-installed",
                    "--repository-root",
                    "/opt/aab4",
                    "--state-root",
                    "/var/lib/aab4",
                    "--service-user",
                    "aab4",
                    "--python-path",
                    "/opt/aab4/.venv/bin/python",
                    "--credential-file",
                    "/etc/aab4/paper.env",
                    "--unit-directory",
                    directory,
                ]
            )
        self.assertEqual(2, exit_code)
        self.assertEqual(
            "LINUX_SYSTEMD_VERIFY_INSTALLED_UNCLASSIFIED",
            json.loads(output.getvalue())["reason_code"],
        )

    def test_verify_installed_runtime_reason_rejects_rebound_code(self) -> None:
        def units_ok(*args: object, **kwargs: object) -> dict[str, object]:
            del args, kwargs
            return {"status": "TEST_ONLY"}

        def foreign_runtime(*args: object, **kwargs: object) -> dict[str, object]:
            del args, kwargs
            error_class = globals()["LinuxSystemdError"]
            raise error_class(
                "installed runtime seal root identity differs"
            )

        rebound = FunctionType(foreign_runtime.__code__, linux_systemd.__dict__)
        with _private_staging_directory() as directory, patch.object(
            linux_systemd, "verify_installed_units", units_ok
        ), patch.object(
            linux_systemd, "verify_runtime_seal_installation", rebound
        ), contextlib.redirect_stdout(output := io.StringIO()):
            exit_code = linux_systemd.main(
                [
                    "verify-installed",
                    "--repository-root",
                    "/opt/aab4",
                    "--state-root",
                    "/var/lib/aab4",
                    "--service-user",
                    "aab4",
                    "--python-path",
                    "/opt/aab4/.venv/bin/python",
                    "--credential-file",
                    "/etc/aab4/paper.env",
                    "--unit-directory",
                    directory,
                ]
            )
        self.assertEqual(2, exit_code)
        self.assertEqual(
            "LINUX_SYSTEMD_VERIFY_INSTALLED_UNCLASSIFIED",
            json.loads(output.getvalue())["reason_code"],
        )

    def test_verify_installed_hides_forged_exception_class_name(self) -> None:
        canary_error = type(
            "ALPACA_SECRET_KEY_canary", (linux_systemd.LinuxSystemdError,), {}
        )

        def forged_verifier(*args: object, **kwargs: object) -> dict[str, object]:
            del args, kwargs
            raise canary_error("hidden")

        with _private_staging_directory() as directory, patch.object(
            linux_systemd, "verify_installed_units", forged_verifier
        ), contextlib.redirect_stdout(output := io.StringIO()):
            exit_code = linux_systemd.main(
                [
                    "verify-installed",
                    "--repository-root",
                    "/opt/aab4",
                    "--state-root",
                    "/var/lib/aab4",
                    "--service-user",
                    "aab4",
                    "--python-path",
                    "/opt/aab4/.venv/bin/python",
                    "--credential-file",
                    "/etc/aab4/paper.env",
                    "--unit-directory",
                    directory,
                ]
            )
        self.assertEqual(2, exit_code)
        payload = json.loads(output.getvalue())
        self.assertEqual("LinuxSystemdError", payload["error_type"])
        self.assertNotIn("canary", output.getvalue())

    def test_dry_run_inventory_is_hash_only_and_excludes_runtime_and_credentials(
        self,
    ) -> None:
        inventory = linux_systemd.build_dry_run_inventory(REPOSITORY_ROOT)
        self.assertEqual("DRY_RUN_INVENTORY_ONLY", inventory["mode"])
        self.assertFalse(inventory["copy_performed"])
        self.assertFalse(inventory["service_enablement_performed"])
        self.assertFalse(inventory["credential_file_read"])
        files = cast(list[dict[str, Any]], inventory["files"])
        paths = {entry["path"] for entry in files}
        self.assertIn("ops/linux_systemd/run_phase.py", paths)
        self.assertIn("requirements-ci.lock", paths)
        self.assertIn(
            "artifacts/baselines/production_paper_runtime_v9_manifest.json", paths
        )
        self.assertIn(
            "artifacts/research/strategy_specification_v1_manifest.json", paths
        )
        self.assertTrue(
            {
                "docs/BRAIN_WIKI.md",
                "tests/test_cli.py",
                "tests/test_autonomy_runtime.py",
                "tools/repository_preflight.py",
            }.issubset(paths)
        )
        binding_dag_inputs = set(
            re.findall(
                r"tests/test_[A-Za-z0-9_]+\.py",
                (REPOSITORY_ROOT / "alpaca_bot" / "autonomy_runtime.py").read_text(
                    encoding="utf-8"
                ),
            )
        )
        self.assertTrue(binding_dag_inputs.issubset(paths))
        binding_tools = set(
            re.findall(
                r"tools/build_[A-Za-z0-9_]+\.py",
                (REPOSITORY_ROOT / "alpaca_bot" / "autonomy_runtime.py").read_text(
                    encoding="utf-8"
                ),
            )
        )
        self.assertTrue(binding_tools.issubset(paths))
        self.assertIn("docs/BRAIN_OPERATOR_RUNBOOK.md", paths)
        self.assertTrue(linux_host_contract.REQUIRED_R24_RELEASE_INPUTS.issubset(paths))
        self.assertIn(linux_host_contract.R8_SOURCE_SUCCESSOR_ARTIFACT, paths)
        self.assertIn(linux_host_contract.R9_SOURCE_SUCCESSOR_ARTIFACT, paths)
        self.assertTrue(
            set(linux_host_contract.r24_bound_paths(REPOSITORY_ROOT)).issubset(paths)
        )
        self.assertIn(linux_host_contract.R24_SOURCE_MANIFEST, paths)
        self.assertIn(linux_host_contract.WINDOWS_RELEASE_SOURCE_MANIFEST, paths)
        release_document = json.loads(
            (
                REPOSITORY_ROOT / linux_host_contract.WINDOWS_RELEASE_SOURCE_MANIFEST
            ).read_text(encoding="utf-8")
        )
        release_members = {
            row["relative_path"]
            for row in cast(list[dict[str, str]], release_document["files"])
        }
        self.assertTrue(release_members.issubset(paths))
        ordered_paths = [entry["path"] for entry in files]
        self.assertEqual(sorted(ordered_paths), ordered_paths)
        self.assertEqual(len(ordered_paths), len(paths))
        self.assertEqual(
            inventory,
            linux_host_contract._build_runtime_inventory(REPOSITORY_ROOT),
        )
        self.assertFalse(
            any(path == ".env" or path.startswith("runtime/") for path in paths)
        )
        self.assertTrue(all(len(entry["sha256"]) == 64 for entry in files))
        self.assertEqual(64, len(cast(str, inventory["manifest_sha256"])))
        receipt = linux_systemd.build_installation_receipt(_config())
        self.assertEqual("/opt/aab4", receipt["source_inventory_root"])
        self.assertEqual("/opt/aab4/.venv/bin/python", receipt["python_path"])
        self.assertEqual(
            inventory["manifest_sha256"], receipt["source_inventory_manifest_sha256"]
        )
        self.assertEqual(inventory, receipt["source_inventory"])
        self.assertTrue(
            linux_systemd._forbidden_inventory_parts(("artifacts", "runtime", "x.json"))
        )
        self.assertTrue(
            linux_systemd._forbidden_inventory_parts(
                ("artifacts", "credentials", "x.json")
            )
        )
        self.assertTrue(
            linux_systemd._forbidden_inventory_parts(
                ("artifacts", "databases", "state.json")
            )
        )
        self.assertTrue(
            linux_systemd._forbidden_inventory_parts(("artifacts", "credentials.json"))
        )
        self.assertTrue(
            linux_systemd._forbidden_inventory_parts(
                ("artifacts", "session_database.json")
            )
        )
        verified = linux_systemd.verify_dry_run_inventory(REPOSITORY_ROOT, inventory)
        self.assertEqual("INVENTORY_VERIFIED", verified["status"])
        tampered = dict(inventory)
        tampered["manifest_sha256"] = "0" * 64
        with self.assertRaisesRegex(linux_systemd.LinuxSystemdError, "differs"):
            linux_systemd.verify_dry_run_inventory(REPOSITORY_ROOT, tampered)
        missing = dict(inventory)
        missing["files"] = list(files)[1:]
        with self.assertRaisesRegex(linux_systemd.LinuxSystemdError, "differs"):
            linux_systemd.verify_dry_run_inventory(REPOSITORY_ROOT, missing)
        extra = dict(inventory)
        extra["files"] = list(files) + [
            {"path": "runtime/forbidden.json", "bytes": 0, "sha256": "0" * 64}
        ]
        with self.assertRaisesRegex(linux_systemd.LinuxSystemdError, "differs"):
            linux_systemd.verify_dry_run_inventory(REPOSITORY_ROOT, extra)
        file_tampered = dict(inventory)
        entries = list(files)
        entries[0] = {**entries[0], "sha256": "0" * 64}
        file_tampered["files"] = entries
        with self.assertRaisesRegex(linux_systemd.LinuxSystemdError, "differs"):
            linux_systemd.verify_dry_run_inventory(REPOSITORY_ROOT, file_tampered)

    def test_r24_topology_is_authenticated_and_omissions_fail_closed(self) -> None:
        manifest = json.loads(
            (REPOSITORY_ROOT / linux_host_contract.R24_SOURCE_MANIFEST).read_text(
                encoding="utf-8"
            )
        )
        bound = set(linux_host_contract.r24_bound_paths_from_document(manifest))
        self.assertTrue(linux_host_contract.REQUIRED_R24_RELEASE_INPUTS.issubset(bound))
        self.assertTrue(linux_host_contract.REQUIRED_R24_CONTENT_PINS.issubset(bound))
        self.assertTrue(
            {
                "alpaca_bot/dynamic_capture_r14_pins.py",
                "tools/build_dynamic_capture_source_successor_r14.py",
                "tests/test_dynamic_capture_r14.py",
                "tools/build_runtime_source_successor_r54.py",
                "tests/test_build_runtime_source_successor_r54.py",
                "alpaca_bot/dynamic_capture_r15_pins.py",
                "tools/build_dynamic_capture_source_successor_r15.py",
                "tests/test_dynamic_capture_r15.py",
                "tools/build_runtime_source_successor_r55.py",
                "tests/test_build_runtime_source_successor_r55.py",
                "tools/build_runtime_source_successor_r56.py",
                "tests/test_build_runtime_source_successor_r56.py",
                "alpaca_bot/dynamic_capture_r16_pins.py",
                "tools/build_dynamic_capture_source_successor_r16.py",
                "tests/test_dynamic_capture_r16.py",
                "alpaca_bot/dynamic_capture_r17_pins.py",
                "tools/build_dynamic_capture_source_successor_r17.py",
                "tests/test_dynamic_capture_r17.py",
                "alpaca_bot/dynamic_capture_r21_pins.py",
                "tools/build_dynamic_capture_source_successor_r21.py",
                "tests/test_build_dynamic_capture_source_successor_r21.py",
                "tests/test_dynamic_capture_r21.py",
                "tools/build_runtime_source_successor_r57.py",
                "tests/test_build_runtime_source_successor_r57.py",
                "tools/build_runtime_source_successor_r61.py",
                "tests/test_build_runtime_source_successor_r61.py",
                "docs/codex/MARKET_RECOVERY_20260914.md",
                "docs/codex/reports/MARKET_RECOVERY_20260914_REPORT.md",
                "tests/test_startup_revision_health.py",
                "tests/test_startup_revision_polling.py",
            }.issubset(linux_host_contract.REQUIRED_R24_RELEASE_INPUTS)
        )
        self.assertTrue(
            {
                linux_host_contract.R14_SOURCE_SUCCESSOR_ARTIFACT,
                linux_host_contract.R15_SOURCE_SUCCESSOR_ARTIFACT,
                linux_host_contract.R16_SOURCE_SUCCESSOR_ARTIFACT,
                linux_host_contract.R17_SOURCE_SUCCESSOR_ARTIFACT,
                linux_host_contract.R21_SOURCE_SUCCESSOR_ARTIFACT,
            }.issubset(linux_host_contract.REQUIRED_R24_CONTENT_PINS)
        )
        self.assertNotIn(linux_host_contract.R24_SOURCE_MANIFEST, bound)
        self.assertNotIn(linux_host_contract.WINDOWS_RELEASE_SOURCE_MANIFEST, bound)
        self.assertEqual(
            linux_host_contract.R61_SOURCE_MANIFEST,
            linux_host_contract.R24_SOURCE_MANIFEST,
        )
        self.assertEqual(linux_host_contract.R61_SCHEMA, linux_host_contract.R24_SCHEMA)
        self.assertEqual(
            linux_host_contract.R61_MANIFEST_ID,
            linux_host_contract.R24_MANIFEST_ID,
        )
        self.assertEqual(
            {
                "path": linux_host_contract.R24_PREDECESSOR_SOURCE_MANIFEST,
                "manifest_byte_sha256": (
                    linux_host_contract.R24_PREDECESSOR_MANIFEST_BYTE_SHA256
                ),
                "content_sha256": (
                    linux_host_contract.R24_PREDECESSOR_MANIFEST_CONTENT_SHA256
                ),
            },
            manifest["immutable_predecessor"],
        )
        r57_predecessor_bytes = (
            REPOSITORY_ROOT / linux_host_contract.R57_SOURCE_MANIFEST
        ).read_bytes()
        self.assertEqual(107_491, linux_host_contract.R57_MANIFEST_LENGTH_BYTES)
        self.assertEqual(
            "845cebf9dbb3661a24bfab0394a668c8ce267e0c9f46096945571e8480ae08a5",
            linux_host_contract.R57_MANIFEST_BYTE_SHA256,
        )
        self.assertEqual(
            "0ee6f5086caa3497cff0f7d93c734904f194ea78c3edaa90270c4ace94bf4a1f",
            linux_host_contract.R57_MANIFEST_CONTENT_SHA256,
        )
        self.assertEqual(
            linux_host_contract.R57_MANIFEST_LENGTH_BYTES,
            len(r57_predecessor_bytes),
        )
        self.assertEqual(
            linux_host_contract.R57_MANIFEST_BYTE_SHA256,
            hashlib.sha256(r57_predecessor_bytes).hexdigest(),
        )
        r57_predecessor_document = json.loads(r57_predecessor_bytes.decode("utf-8"))
        r57_predecessor_material = {
            key: value
            for key, value in r57_predecessor_document.items()
            if key != "integrity"
        }
        self.assertEqual(
            linux_host_contract.R57_MANIFEST_CONTENT_SHA256,
            hashlib.sha256(
                linux_host_contract._canonical_content(r57_predecessor_material)
            ).hexdigest(),
        )
        predecessor_bytes = (
            REPOSITORY_ROOT / linux_host_contract.R50_SOURCE_MANIFEST
        ).read_bytes()
        self.assertEqual(94_121, linux_host_contract.R50_MANIFEST_LENGTH_BYTES)
        self.assertEqual(
            "2bb93945f3fb34693342a0dfa65bd3ed08312b78db50fc6d32dda5c06801f5d6",
            linux_host_contract.R50_MANIFEST_BYTE_SHA256,
        )
        self.assertEqual(
            "f296484feef4953bae74be12dfb2bade47aface40498271b8937d55d1238d99a",
            linux_host_contract.R50_MANIFEST_CONTENT_SHA256,
        )
        self.assertEqual(
            linux_host_contract.R50_MANIFEST_LENGTH_BYTES,
            len(predecessor_bytes),
        )
        self.assertEqual(
            linux_host_contract.R50_MANIFEST_BYTE_SHA256,
            hashlib.sha256(predecessor_bytes).hexdigest(),
        )
        predecessor_document = json.loads(predecessor_bytes.decode("utf-8"))
        predecessor_material = {
            key: value
            for key, value in predecessor_document.items()
            if key != "integrity"
        }
        self.assertEqual(
            linux_host_contract.R50_MANIFEST_CONTENT_SHA256,
            hashlib.sha256(
                linux_host_contract._canonical_content(predecessor_material)
            ).hexdigest(),
        )

        predecessor_tampered = dict(manifest)
        predecessor_tampered["immutable_predecessor"] = {
            "path": linux_host_contract.R33_SOURCE_MANIFEST,
            "manifest_byte_sha256": "0" * 64,
            "content_sha256": "1" * 64,
        }
        predecessor_material = {
            key: value
            for key, value in predecessor_tampered.items()
            if key != "integrity"
        }
        predecessor_digest = hashlib.sha256(
            linux_host_contract._canonical_content(predecessor_material)
        ).hexdigest()
        predecessor_tampered["integrity"] = {
            **cast(dict[str, object], manifest["integrity"]),
            "content_address": f"sha256:{predecessor_digest}",
            "content_sha256": predecessor_digest,
        }
        with self.assertRaisesRegex(
            linux_host_contract.LinuxSourceClosureError,
            "predecessor differs",
        ):
            linux_host_contract.r24_bound_paths_from_document(predecessor_tampered)

        omitted = dict(manifest)
        omitted["bound_files"] = [
            row
            for row in cast(list[dict[str, object]], manifest["bound_files"])
            if row["path"] != "tools/build_runtime_source_successor_r24.py"
        ]
        omitted_material = {
            key: value for key, value in omitted.items() if key != "integrity"
        }
        omitted["integrity"] = {
            **cast(dict[str, object], manifest["integrity"]),
            "content_sha256": hashlib.sha256(
                linux_host_contract._canonical_content(omitted_material)
            ).hexdigest(),
        }
        with self.assertRaisesRegex(
            linux_host_contract.LinuxSourceClosureError,
            "integrity|release input closure",
        ):
            linux_host_contract.r24_bound_paths_from_document(omitted)

        tampered = dict(manifest)
        tampered["integrity"] = {
            **cast(dict[str, object], manifest["integrity"]),
            "content_sha256": "0" * 64,
        }
        with self.assertRaisesRegex(
            linux_host_contract.LinuxSourceClosureError,
            "integrity",
        ):
            linux_host_contract.r24_bound_paths_from_document(tampered)

        body_tampered = dict(manifest)
        body_tampered["reason"] = "coordinated body drift without a new integrity claim"
        with self.assertRaisesRegex(
            linux_host_contract.LinuxSourceClosureError,
            "integrity",
        ):
            linux_host_contract.r24_bound_paths_from_document(body_tampered)

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            member = root / "member.py"
            member.write_bytes(b"VALUE = 1\n")
            content = member.read_bytes()
            pin_document: dict[str, object] = {
                "bound_files": [
                    {
                        "path": "member.py",
                        "length_bytes": len(content),
                        "sha256": hashlib.sha256(content).hexdigest(),
                    }
                ]
            }
            with patch.object(
                linux_host_contract,
                "REQUIRED_R24_CONTENT_PINS",
                frozenset({"member.py"}),
            ):
                linux_host_contract._verify_required_r24_content_pins(
                    root, pin_document
                )
                member.write_bytes(content + b"# drift\n")
                with self.assertRaisesRegex(
                    linux_host_contract.LinuxSourceClosureError,
                    "content pin differs",
                ):
                    linux_host_contract._verify_required_r24_content_pins(
                        root, pin_document
                    )

    def test_r24_topology_rejects_unreviewed_python_additions(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            tools = root / "tools"
            tools.mkdir()
            (tools / "reviewed.py").write_text("VALUE = 1\n", encoding="utf-8")
            (tools / "sqlite3.py").write_text("VALUE = 2\n", encoding="utf-8")
            with (
                patch.object(
                    linux_host_contract,
                    "_R24_DISCOVERY_ROOTS",
                    (("tools", frozenset({".py"})),),
                ),
                patch.object(
                    linux_host_contract, "_POST_R24_SUPPLEMENTAL_FILES", frozenset()
                ),
                self.assertRaisesRegex(
                    linux_host_contract.LinuxSourceClosureError,
                    "topology differs",
                ),
            ):
                linux_host_contract._policy_topology(root, {"tools/reviewed.py"})

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            (root / "reviewed.py").write_text("VALUE = 1\n", encoding="utf-8")
            (root / "sqlite3.py").write_text("VALUE = 2\n", encoding="utf-8")
            with (
                patch.object(
                    linux_host_contract, "_ROOT_PYTHON_FILES", {"reviewed.py"}
                ),
                self.assertRaisesRegex(
                    linux_host_contract.LinuxSourceClosureError,
                    "root Python topology differs",
                ),
            ):
                linux_host_contract._root_python_topology(root)

    def test_phase_runner_emits_no_child_payload_or_error_text(self) -> None:
        summary = run_phase._sanitized_summary("watchdog", exit_code=1, timed_out=False)
        self.assertEqual("REDACTED", summary["child_output"])
        self.assertNotIn("secret", json.dumps(summary))
        self.assertNotIn("bad", json.dumps(summary))
        self.assertEqual("OUTPUT_REDACTED", summary["status"])
        timeout_summary = run_phase._sanitized_summary(
            "watchdog", exit_code=124, timed_out=True
        )
        self.assertEqual("TIMEOUT", timeout_summary["status"])

    def test_phase_runner_has_fixed_deadlines_and_discards_child_output(self) -> None:
        self.assertEqual(240, run_phase._PHASE_TIMEOUT_SECONDS["watchdog"])
        self.assertLess(run_phase._PHASE_TIMEOUT_SECONDS["watchdog"], 300)
        source = (REPOSITORY_ROOT / "ops" / "linux_systemd" / "run_phase.py").read_text(
            encoding="utf-8"
        )
        self.assertIn("stdout=subprocess.DEVNULL", source)
        self.assertIn("stderr=subprocess.DEVNULL", source)
        self.assertIn("start_new_session=True", source)
        self.assertIn("env=_CHILD_ENV", source)
        self.assertIn('expected_unit=f"aab4-{phase}.service"', source)
        self.assertEqual(
            {"PATH", "PYTHONDONTWRITEBYTECODE", "PYTHONUNBUFFERED", "PYTHONNOUSERSITE"},
            set(run_phase._CHILD_ENV),
        )

    def test_isolated_entries_check_receipt_before_any_application_import(self) -> None:
        launcher = (
            REPOSITORY_ROOT / "ops" / "linux_systemd" / "isolated_launcher.py"
        ).read_text(encoding="utf-8")
        phase = (
            REPOSITORY_ROOT / "ops" / "linux_systemd" / "isolated_phase.py"
        ).read_text(encoding="utf-8")
        self.assertIn("receipt.stat(follow_symlinks=False)", launcher)
        self.assertIn('"-I",', launcher)
        self.assertIn('"-S",', launcher)
        self.assertIn('"-B",', launcher)
        self.assertLess(
            phase.index("_verify(repository)"), phase.index("from alpaca_bot")
        )
        self.assertIn(
            '"--autonomy-phase",',
            (REPOSITORY_ROOT / "ops" / "linux_systemd" / "run_phase.py").read_text(
                encoding="utf-8"
            ),
        )
        sealer = (
            REPOSITORY_ROOT
            / "ops"
            / "linux_systemd"
            / "templates"
            / "aab4-seal-runtime.sh.in"
        ).read_text(encoding="utf-8")
        self.assertIn('test "$(/usr/bin/id -u)" -eq 0', sealer)
        self.assertIn("/usr/bin/env -i", sealer)
        self.assertIn("@OS_INTERPRETER_PATH@", sealer)
        self.assertNotIn("sysconfig.get_path", sealer)
        self.assertNotIn("target=$(readlink", sealer)
        self.assertIn("runtime.source.sha256", sealer)
        self.assertIn("runtime-seal.receipt", sealer)
        self.assertIn("runtime.elf.json", sealer)

    def test_seal_receipt_and_native_gate_bind_exact_runtime_classes(self) -> None:
        from ops.linux_systemd import runtime_seal

        fields = set(runtime_seal._RECEIPT_FIELDS)
        self.assertEqual(
            runtime_seal._RECEIPT_FIELDS, linux_host_contract._RUNTIME_SEAL_FIELDS
        )
        self.assertTrue(
            {
                "installation_receipt_sha256",
                "runtime_sealer_sha256",
                "runtime_seal_program_sha256",
                "runtime_verify_program_sha256",
                "runtime_verify_source_sha256",
                "source_manifest_sha256",
                "runtime_manifest_sha256",
                "runtime_manifest_count",
                "native_graph_sha256",
                "native_graph_count",
                "source_root",
                "venv_interpreter_path",
                "interpreter_path",
                "pyvenv_config_path",
                "stdlib_root",
                "dependency_root",
            }.issubset(fields)
        )
        native_source = linux_systemd.render_runtime_verifier(_config()).decode("utf-8")
        self.assertIn("O_NOFOLLOW", native_source)
        self.assertIn("runtime_manifest_sha256", native_source)
        self.assertIn("runtime_seal_receipt_sha256", native_source)
        self.assertIn("readlink(path", native_source)
        self.assertIn("nftw(root", native_source)
        self.assertIn("/etc/ld.so.preload", native_source)
        self.assertIn("receipt_keys[]", native_source)
        self.assertIn("same_stat", native_source)
        self.assertIn("read_regular", native_source)
        self.assertIn("runtime_verify_source_sha256", native_source)
        self.assertIn("FTW_SL", native_source)
        self.assertIn("tree_allow_links", native_source)
        self.assertNotIn("fopen(", native_source)
        self.assertNotIn("system(", native_source)
        self.assertNotIn("popen(", native_source)
        self.assertNotIn("ldd", native_source)

    def test_root_sealer_never_executes_project_or_venv_python(self) -> None:
        wrapper = linux_systemd.render_runtime_sealer(_config()).decode("utf-8")
        program = linux_systemd.render_runtime_seal_program().decode("utf-8")
        self.assertIn("/usr/bin/python3.12", wrapper)
        self.assertIn("-I -S -B", wrapper)
        self.assertNotIn("@PYTHON_PATH@", wrapper)
        self.assertNotIn('.venv/bin/python" -I', wrapper)
        self.assertIn("_TOOL_ENV", program)
        self.assertIn("/usr/bin/readelf", wrapper)
        self.assertIn("/usr/sbin/ldconfig", wrapper)
        self.assertIn("_resolve_with_links", program)
        self.assertIn("_read_trusted_link", program)
        self.assertIn("/etc/ld.so.preload", program)
        self.assertIn("_manifest_record", program)
        self.assertIn("allow_links=True", program)
        self.assertIn("tree_link_targets", program)
        self.assertNotIn("ldd", program)

    def test_installation_receipt_binds_python_path_and_bad_values_fail_closed(
        self,
    ) -> None:
        from ops.linux_systemd import runtime_seal

        receipt = linux_systemd.build_installation_receipt(_config())
        self.assertEqual("/opt/aab4/.venv/bin/python", receipt["python_path"])
        material = dict(receipt)
        claimed = material.pop("content_sha256")
        self.assertEqual(
            hashlib.sha256(
                linux_systemd._canonical_json(material).encode("ascii")
            ).hexdigest(),
            claimed,
        )
        with patch.object(runtime_seal, "Path", PurePosixPath):
            self.assertEqual(
                PurePosixPath("/opt/aab4/.venv/bin/python"),
                runtime_seal._absolute_receipt(
                    str(receipt.get("python_path")), "virtualenv interpreter"
                ),
            )
            for invalid in (
                None,
                "/opt/aab4/.venv/bin/../bin/python",
            ):
                with self.subTest(invalid=invalid):
                    try:
                        runtime_seal._absolute_receipt(
                            str(invalid), "virtualenv interpreter"
                        )
                    except runtime_seal.RuntimeSealError as error:
                        self.assertEqual(
                            "RUNTIME_SEAL_RECEIPT_PATH_INVALID",
                            runtime_seal._failure_reason_code(error),
                        )
                    else:
                        self.fail("invalid receipt python path was accepted")

    def test_runtime_sealer_failure_diagnostics_are_fixed_and_secret_safe(self) -> None:
        from ops.linux_systemd import runtime_seal

        canary = "ALPACA_" + "SECRET_KEY=must-not-escape"
        spoofed_error = runtime_seal.RuntimeSealError(
            "RUNTIME_SEAL_SOURCE_TREE_FAILED " + canary
        )
        setattr(spoofed_error, "reason_code", "RUNTIME_SEAL_SOURCE_TREE_FAILED")

        def _verify_virtualenv_link_identity(
            error: Exception = spoofed_error, **kwargs: object
        ) -> None:
            del kwargs
            raise error

        forged_stage_frame = FunctionType(
            _verify_virtualenv_link_identity.__code__,
            {"__name__": runtime_seal.__name__},
            "_verify_virtualenv_link_identity",
            _verify_virtualenv_link_identity.__defaults__,
        )

        def foreign_argument_failure(**kwargs: object) -> None:
            del kwargs
            raise runtime_seal._RuntimeSealArgumentError(canary)

        fixed_root = Path(Path.cwd().anchor) / "aab4-sealer-test"
        arguments = [
            item
            for name in (
                "installation-receipt",
                "source-manifest",
                "output-manifest",
                "output-receipt",
                "output-native-graph",
                "wrapper-path",
                "seal-program-path",
                "verify-program-path",
                "verify-source-path",
                "readelf-path",
                "ldconfig-path",
            )
            for item in (f"--{name}", str(fixed_root / name))
        ]
        for side_effect in (forged_stage_frame, foreign_argument_failure):
            with self.subTest(side_effect=side_effect.__name__):
                stdout = io.StringIO()
                stderr = io.StringIO()
                with (
                    patch.object(
                        runtime_seal,
                        "seal_runtime",
                        side_effect=side_effect,
                    ),
                    contextlib.redirect_stdout(stdout),
                    contextlib.redirect_stderr(stderr),
                ):
                    self.assertEqual(2, runtime_seal.main(arguments))
                self.assertEqual("", stdout.getvalue())
                diagnostic = stderr.getvalue()
                self.assertNotIn(canary, diagnostic)
                self.assertEqual(1, diagnostic.count("\n"))
                payload = json.loads(diagnostic)
                self.assertEqual({"event", "reason_code"}, set(payload))
                self.assertEqual("RUNTIME_SEAL_FAILED", payload["event"])
                self.assertEqual(
                    "RUNTIME_SEAL_FAILURE_UNCLASSIFIED", payload["reason_code"]
                )
                self.assertNotEqual(
                    "RUNTIME_SEAL_SOURCE_TREE_FAILED", payload["reason_code"]
                )
                self.assertIn(
                    payload["reason_code"], runtime_seal._ALLOWED_FAILURE_REASON_CODES
                )
                self.assertRegex(payload["reason_code"], r"\ARUNTIME_SEAL_[A-Z_]+\Z")
        self.assertTrue(
            {
                "RUNTIME_SEAL_INSTALLATION_RECEIPT_FAILED",
                "RUNTIME_SEAL_SOURCE_MANIFEST_FAILED",
                "RUNTIME_SEAL_SOURCE_TREE_FAILED",
                "RUNTIME_SEAL_VIRTUALENV_LINK_IDENTITY_FAILED",
                "RUNTIME_SEAL_OS_INTERPRETER_TARGET_IDENTITY_FAILED",
                "RUNTIME_SEAL_PYVENV_CONFIG_IDENTITY_FAILED",
                "RUNTIME_SEAL_SOURCE_IDENTITY_FAILED",
                "RUNTIME_SEAL_DEPENDENCY_TREE_IDENTITY_FAILED",
                "RUNTIME_SEAL_STDLIB_TREE_IDENTITY_FAILED",
                "RUNTIME_SEAL_RUNTIME_LINK_TARGET_IDENTITY_FAILED",
                "RUNTIME_SEAL_LAUNCHER_IDENTITY_FAILED",
                "RUNTIME_SEAL_OPERATING_SYSTEM_TOOL_FAILED",
                "RUNTIME_SEAL_NATIVE_CLOSURE_FAILED",
                "RUNTIME_SEAL_LOADER_INPUTS_FAILED",
                "RUNTIME_SEAL_FINALIZATION_FAILED",
            }.issubset(set(runtime_seal._FAILURE_REASON_BY_CODE.values()))
        )

        arguments[1] = canary
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            contextlib.redirect_stdout(stdout),
            contextlib.redirect_stderr(stderr),
        ):
            self.assertEqual(2, runtime_seal.main(arguments))
        self.assertEqual("", stdout.getvalue())
        diagnostic = stderr.getvalue()
        self.assertNotIn(canary, diagnostic)
        self.assertEqual(1, diagnostic.count("\n"))
        payload = json.loads(diagnostic)
        self.assertEqual(
            {
                "event": "RUNTIME_SEAL_FAILED",
                "reason_code": "RUNTIME_SEAL_CLI_PATH_INVALID",
            },
            payload,
        )
        self.assertIn(
            payload["reason_code"], runtime_seal._ALLOWED_FAILURE_REASON_CODES
        )

    def test_runtime_sealer_absolute_path_codes_are_fixed_and_secret_safe(self) -> None:
        from ops.linux_systemd import runtime_seal

        expected = {
            "RUNTIME_SEAL_CLI_PATH_INVALID",
            "RUNTIME_SEAL_SOURCE_MANIFEST_PATH_INVALID",
            "RUNTIME_SEAL_RECEIPT_PATH_INVALID",
        }
        self.assertEqual(expected, runtime_seal._ABSOLUTE_FAILURE_REASON_CODES)
        canary = "ALPACA_" + "SECRET_KEY=must-not-escape"
        contexts = (
            (runtime_seal._absolute_cli, "RUNTIME_SEAL_CLI_PATH_INVALID"),
            (
                runtime_seal._absolute_source_manifest,
                "RUNTIME_SEAL_SOURCE_MANIFEST_PATH_INVALID",
            ),
            (runtime_seal._absolute_receipt, "RUNTIME_SEAL_RECEIPT_PATH_INVALID"),
        )
        for absolute, expected_reason in contexts:
            with self.subTest(reason_code=expected_reason):
                stdout = io.StringIO()
                stderr = io.StringIO()
                try:
                    absolute(canary, "fixed test path")
                except runtime_seal.RuntimeSealError as error:
                    with (
                        contextlib.redirect_stdout(stdout),
                        contextlib.redirect_stderr(stderr),
                    ):
                        runtime_seal._emit_failure(
                            runtime_seal._failure_reason_code(error)
                        )
                else:
                    self.fail("absolute path helper accepted a relative canary")
                self.assertEqual("", stdout.getvalue())
                self.assertNotIn(canary, stderr.getvalue())
                self.assertEqual(
                    {
                        "event": "RUNTIME_SEAL_FAILED",
                        "reason_code": expected_reason,
                    },
                    json.loads(stderr.getvalue()),
                )
                self.assertIn(
                    expected_reason, runtime_seal._ALLOWED_FAILURE_REASON_CODES
                )

        try:
            runtime_seal._absolute(canary, "fixed test path")
        except runtime_seal.RuntimeSealError as error:
            reason_code = runtime_seal._failure_reason_code(error)
        else:
            self.fail("bare absolute helper accepted a relative canary")
        self.assertEqual(
            "RUNTIME_SEAL_FAILURE_UNCLASSIFIED",
            reason_code,
        )

    def test_runtime_sealer_identity_stages_are_distinct_and_secret_safe(self) -> None:
        from ops.linux_systemd import runtime_seal

        canary = "ALPACA_" + "SECRET_KEY=must-not-escape"
        root = Path(Path.cwd().anchor) / "aab4-stage-test"
        python = root / ".venv" / "bin" / "python"
        os_interpreter = root / "python3.12"

        def virtualenv_link_stage() -> None:
            with patch.object(
                runtime_seal,
                "_trusted_file_metadata",
                side_effect=runtime_seal.RuntimeSealError(canary),
            ):
                runtime_seal._verify_virtualenv_link_identity(
                    root, python, os_interpreter
                )

        def os_interpreter_target_stage() -> None:
            with (
                patch.object(Path, "resolve", return_value=os_interpreter),
                patch.object(
                    runtime_seal,
                    "_resolve_with_links",
                    side_effect=runtime_seal.RuntimeSealError(canary),
                ),
            ):
                runtime_seal._verify_os_interpreter_target_identity(
                    python, os_interpreter
                )

        def pyvenv_config_stage() -> None:
            with patch.object(
                runtime_seal,
                "_trusted_file_metadata",
                side_effect=runtime_seal.RuntimeSealError(canary),
            ):
                runtime_seal._verify_pyvenv_config_identity(root)

        def source_stage() -> None:
            with (
                patch.object(
                    runtime_seal,
                    "_require_exact_source_trees",
                    return_value=(0, {}),
                ),
                patch.object(
                    runtime_seal,
                    "_hash_file",
                    side_effect=runtime_seal.RuntimeSealError(canary),
                ),
            ):
                runtime_seal._verify_source_identity(
                    root, {root / "source.py": "0" * 64}
                )

        def dependency_stage() -> None:
            with patch.object(
                runtime_seal,
                "_iter_exact_tree",
                side_effect=runtime_seal.RuntimeSealError(canary),
            ):
                runtime_seal._dependency_runtime_tree(root)

        def stdlib_stage() -> None:
            with patch.object(
                runtime_seal,
                "_iter_exact_tree",
                side_effect=runtime_seal.RuntimeSealError(canary),
            ):
                runtime_seal._stdlib_runtime_tree(root)

        def link_target_stage() -> None:
            with patch.object(
                runtime_seal,
                "_resolve_with_links",
                side_effect=runtime_seal.RuntimeSealError(canary),
            ):
                runtime_seal._verify_runtime_link_targets((root / "link",))

        def launcher_stage() -> None:
            launchers = tuple(root / name for name in ("wrapper", "seal", "verify", "source"))
            modes = {path: frozenset({0o444}) for path in launchers}
            with patch.object(
                runtime_seal,
                "_hash_file",
                side_effect=runtime_seal.RuntimeSealError(canary),
            ):
                runtime_seal._verify_launcher_identity(
                    launchers, modes, receipt={}
                )

        def operating_system_tool_stage() -> None:
            with patch.object(
                runtime_seal,
                "_run_tool",
                side_effect=runtime_seal.RuntimeSealError(canary),
            ):
                runtime_seal._verify_static_runtime_verifier(
                    root / "verify", readelf_path=root / "readelf"
                )

        def native_stage() -> None:
            with patch.object(
                runtime_seal,
                "_ldconfig_map",
                side_effect=runtime_seal.RuntimeSealError(canary),
            ):
                runtime_seal._native_closure(
                    (),
                    readelf_path=root / "readelf",
                    ldconfig_path=root / "ldconfig",
                    sealed_search_roots=(root,),
                )

        def loader_stage() -> None:
            with patch.object(
                runtime_seal,
                "_loader_inputs",
                side_effect=runtime_seal.RuntimeSealError(canary),
            ):
                runtime_seal._verify_loader_inputs()

        def final_stage() -> None:
            runtime_seal._seal_receipt({"secret": canary})

        stages: tuple[tuple[Callable[[], None], str], ...] = (
            (
                virtualenv_link_stage,
                "RUNTIME_SEAL_VIRTUALENV_LINK_IDENTITY_FAILED",
            ),
            (
                os_interpreter_target_stage,
                "RUNTIME_SEAL_OS_INTERPRETER_TARGET_IDENTITY_FAILED",
            ),
            (
                pyvenv_config_stage,
                "RUNTIME_SEAL_PYVENV_CONFIG_IDENTITY_FAILED",
            ),
            (source_stage, "RUNTIME_SEAL_SOURCE_IDENTITY_FAILED"),
            (dependency_stage, "RUNTIME_SEAL_DEPENDENCY_TREE_IDENTITY_FAILED"),
            (stdlib_stage, "RUNTIME_SEAL_STDLIB_TREE_IDENTITY_FAILED"),
            (
                link_target_stage,
                "RUNTIME_SEAL_RUNTIME_LINK_TARGET_IDENTITY_FAILED",
            ),
            (launcher_stage, "RUNTIME_SEAL_LAUNCHER_IDENTITY_FAILED"),
            (
                operating_system_tool_stage,
                "RUNTIME_SEAL_OPERATING_SYSTEM_TOOL_FAILED",
            ),
            (native_stage, "RUNTIME_SEAL_NATIVE_CLOSURE_FAILED"),
            (loader_stage, "RUNTIME_SEAL_LOADER_INPUTS_FAILED"),
            (final_stage, "RUNTIME_SEAL_FINALIZATION_FAILED"),
        )
        for stage, expected_reason in stages:
            with self.subTest(stage=stage.__name__):
                stdout = io.StringIO()
                stderr = io.StringIO()
                try:
                    stage()
                except runtime_seal.RuntimeSealError as error:
                    with (
                        contextlib.redirect_stdout(stdout),
                        contextlib.redirect_stderr(stderr),
                    ):
                        runtime_seal._emit_failure(
                            runtime_seal._failure_reason_code(error)
                        )
                else:
                    self.fail("identity stage accepted the injected failure")
                self.assertEqual("", stdout.getvalue())
                self.assertNotIn(canary, stderr.getvalue())
                self.assertEqual(
                    {
                        "event": "RUNTIME_SEAL_FAILED",
                        "reason_code": expected_reason,
                    },
                    json.loads(stderr.getvalue()),
                )

        generic_codes = {
            runtime_seal._verify_interpreter_identity.__code__,
            runtime_seal._trusted_directory.__code__,
            runtime_seal._trusted_ancestors.__code__,
            runtime_seal._trusted_file_metadata.__code__,
            runtime_seal._hash_file.__code__,
            runtime_seal._read_trusted_link.__code__,
            runtime_seal._resolve_with_links.__code__,
            runtime_seal._iter_exact_tree.__code__,
            runtime_seal._run_tool.__code__,
            runtime_seal._is_elf.__code__,
            runtime_seal._elf_details.__code__,
            runtime_seal._ldconfig_map.__code__,
            runtime_seal._loader_inputs.__code__,
        }
        self.assertTrue(
            generic_codes.isdisjoint(runtime_seal._FAILURE_REASON_BY_CODE)
        )

    def test_runtime_sealer_parser_and_wrapper_emit_only_fixed_reason_codes(self) -> None:
        from ops.linux_systemd import runtime_seal

        canary = "--unknown=ALPACA_" + "SECRET_KEY=must-not-escape"
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            contextlib.redirect_stdout(stdout),
            contextlib.redirect_stderr(stderr),
        ):
            self.assertEqual(2, runtime_seal.main([canary]))
        self.assertEqual("", stdout.getvalue())
        self.assertNotIn(canary, stderr.getvalue())
        self.assertEqual(
            {
                "event": "RUNTIME_SEAL_FAILED",
                "reason_code": "RUNTIME_SEAL_ARGUMENTS_INVALID",
            },
            json.loads(stderr.getvalue()),
        )

        wrapper = linux_systemd.render_runtime_sealer(_config()).decode("utf-8")
        wrapper_flags = re.findall(r"^\s+(--[a-z-]+)\s+", wrapper, re.MULTILINE)
        expected_flags = {
            "--installation-receipt",
            "--source-manifest",
            "--output-manifest",
            "--output-receipt",
            "--output-native-graph",
            "--wrapper-path",
            "--seal-program-path",
            "--verify-program-path",
            "--verify-source-path",
            "--readelf-path",
            "--ldconfig-path",
        }
        self.assertEqual(expected_flags, set(wrapper_flags))
        parsed = runtime_seal.build_parser().parse_args(
            [item for flag in wrapper_flags for item in (flag, "/fixed")]
        )
        for flag in wrapper_flags:
            self.assertEqual("/fixed", getattr(parsed, flag[2:].replace("-", "_")))
        wrapper_codes = set(
            re.findall(r"fail '(RUNTIME_SEAL_WRAPPER_[A-Z_]+)'", wrapper)
        )
        self.assertEqual(
            {
                "RUNTIME_SEAL_WRAPPER_ROOT_REQUIRED",
                "RUNTIME_SEAL_WRAPPER_OS_INTERPRETER_IDENTITY_FAILED",
                "RUNTIME_SEAL_WRAPPER_PROGRAM_IDENTITY_FAILED",
                "RUNTIME_SEAL_WRAPPER_OS_INTERPRETER_METADATA_FAILED",
                "RUNTIME_SEAL_WRAPPER_PROGRAM_METADATA_FAILED",
                "RUNTIME_SEAL_WRAPPER_PROGRAM_DIGEST_FAILED",
            },
            wrapper_codes,
        )
        self.assertIn('"event\\\":\\\"RUNTIME_SEAL_FAILED', wrapper)
        self.assertIn(" >&2", wrapper)
        self.assertNotIn("|| exit 2", wrapper)

    def test_isolated_loader_replaces_ambient_paths_and_has_no_repo_insertion(
        self,
    ) -> None:
        phase = (
            REPOSITORY_ROOT / "ops" / "linux_systemd" / "isolated_phase.py"
        ).read_text(encoding="utf-8")
        self.assertIn(
            "sys.path[:] = [str(stdlib), str(dynload), str(dependency_path)]", phase
        )
        self.assertIn(".aab4-runtime-seal.receipt", phase)
        self.assertIn("_ExactSourceFinder", phase)
        self.assertNotIn("sys.path.insert", phase)
        self.assertNotIn("sys.path.append", phase)

    def test_unverified_linux_host_blocks_before_child_process_creation(self) -> None:
        with _private_staging_directory() as directory:
            root = Path(directory)
            with (
                patch.object(
                    run_phase,
                    "require_linux_runtime_contract",
                    side_effect=run_phase.LinuxHostContractError("blocked"),
                ),
                patch.object(run_phase.subprocess, "Popen") as child,
            ):
                self.assertEqual(
                    2,
                    run_phase.run_once(
                        repository_root=root,
                        state_root=root,
                        phase="watchdog",
                    ),
                )
            child.assert_not_called()

    def test_host_proof_helpers_reject_mount_cgroup_mode_and_receipt_tampering(
        self,
    ) -> None:
        mountinfo = "42 1 0:42 / /opt/aab4 ro,relatime - ext4 /dev/vda ro"
        self.assertTrue(
            linux_host_contract._mount_is_readonly_bind(
                mountinfo, PurePosixPath("/opt/aab4")
            )
        )
        self.assertFalse(
            linux_host_contract._mount_is_readonly_bind(
                mountinfo.replace("ro", "rw"), PurePosixPath("/opt/aab4")
            )
        )
        self.assertTrue(
            linux_host_contract._cgroup_has_exact_unit(
                "0::/system.slice/aab4-session.service", "aab4-session.service"
            )
        )
        self.assertFalse(
            linux_host_contract._cgroup_has_exact_unit(
                "0::/system.slice/aab4-session.service.evil", "aab4-session.service"
            )
        )
        with self.assertRaisesRegex(linux_host_contract.LinuxHostContractError, "root"):
            linux_host_contract._require_unprivileged_uid(0)
        linux_host_contract._require_only_primary_group([], 100)
        linux_host_contract._require_only_primary_group([100], 100)
        with self.assertRaisesRegex(
            linux_host_contract.LinuxHostContractError, "supplementary"
        ):
            linux_host_contract._require_only_primary_group([100, 101], 100)
        with self.assertRaisesRegex(
            linux_host_contract.LinuxHostContractError, "writable"
        ):
            linux_host_contract._reject_group_or_world_write(
                cast(
                    os.stat_result,
                    type("Metadata", (), {"st_mode": stat.S_IFREG | 0o664})(),
                ),
                "source",
            )
        receipt = {
            "schema_version": 1,
            "content_sha256": "0" * 64,
        }
        with self.assertRaisesRegex(
            linux_host_contract.LinuxHostContractError, "hash differs"
        ):
            linux_host_contract._receipt_content_sha256(receipt)
        marker_metadata = type(
            "Metadata", (), {"st_uid": 0, "st_gid": 0, "st_mode": stat.S_IFREG | 0o400}
        )()
        linux_host_contract._validate_bootstrap_marker(
            cast(os.stat_result, marker_metadata)
        )
        with self.assertRaisesRegex(
            linux_host_contract.LinuxHostContractError, "ownership"
        ):
            linux_host_contract._validate_bootstrap_marker(
                cast(
                    os.stat_result,
                    type(
                        "Metadata",
                        (),
                        {"st_uid": 0, "st_gid": 100, "st_mode": stat.S_IFREG | 0o400},
                    )(),
                )
            )
        override_paths = {
            str(path).replace("\\", "/")
            for path in linux_host_contract._effective_override_paths(
                "aab4-session-end.service"
            )
        }
        self.assertIn("/run/systemd/transient/aab4-session-end.service", override_paths)
        self.assertIn("/etc/systemd/system.control/service.d", override_paths)
        self.assertIn(
            "/usr/local/lib/systemd/system/aab4-session-end.service", override_paths
        )
        self.assertIn("/etc/systemd/system.attached/service.d", override_paths)
        self.assertIn(
            "/run/systemd/system.attached/aab4-session-.service.d", override_paths
        )
        self.assertIn("/run/systemd/system/aab4-.service.d", override_paths)
        self.assertIn("/run/systemd/system/aab4-session-.service.d", override_paths)

    def test_package_never_uses_systemctl_or_copies_private_material(self) -> None:
        text = "\n".join(
            path.read_text(encoding="utf-8")
            for path in (REPOSITORY_ROOT / "ops" / "linux_systemd").rglob("*")
            if path.is_file() and path.suffix in {".py", ".in"}
        )
        self.assertNotIn("systemctl(", text)
        self.assertNotIn("shutil.copy", text)
        self.assertNotIn("copytree", text)

    @unittest.skipUnless(
        shutil.which("systemd-analyze"), "systemd-analyze is unavailable"
    )
    def test_rendered_units_pass_systemd_syntax_verifier_when_available(self) -> None:
        with _private_staging_directory() as directory:
            output = Path(directory)
            linux_systemd.render_to_directory(_config(), output)
            result = subprocess.run(
                [
                    "systemd-analyze",
                    "verify",
                    *(str(path) for path in sorted(output.glob("*.service"))),
                    *(str(path) for path in sorted(output.glob("*.timer"))),
                ],
                check=False,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            self.assertEqual(0, result.returncode, result.stderr)


if __name__ == "__main__":
    unittest.main()
