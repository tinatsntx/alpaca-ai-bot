from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from tools.verify_release import (
    LATEST_POINTER_SCHEMA,
    OUTPUT_TAIL_LIMIT,
    SCHEMA_VERSION,
    TOOL_VERSION,
    Check,
    CheckResult,
    VerifyReleaseError,
    default_checks,
    main,
    run_battery,
    run_check,
    seal_receipt,
    write_receipt,
)


UTC = timezone.utc
T0 = datetime(2026, 8, 5, 1, 30, tzinfo=UTC)
T1 = T0 + timedelta(seconds=42)


def _fake_result(check: Check, root: Path, *, exit_code: int = 0) -> CheckResult:
    output = f"fake output for {check.check_id}".encode("utf-8")
    return CheckResult(
        check_id=check.check_id,
        argv=check.argv,
        contract=check.contract,
        timeout_seconds=check.timeout_seconds,
        status="PASSED" if exit_code == 0 else "FAILED",
        exit_code=exit_code,
        duration_seconds=0.001,
        output_sha256=hashlib.sha256(output).hexdigest(),
        output_tail=output.decode("utf-8"),
    )


def _passing(check: Check, root: Path) -> CheckResult:
    return _fake_result(check, root)


def _clock(start: datetime = T0, finish: datetime = T1):
    ticks = iter((start, finish))
    return lambda: next(ticks)


def _no_git(root: Path) -> dict[str, object]:
    return {"available": False}


def _repo_root(path: Path) -> Path:
    (path / "alpaca_bot").mkdir(parents=True)
    (path / "tests").mkdir(parents=True)
    (path / "pyproject.toml").write_text("[project]\n", encoding="utf-8")
    return path


class DefaultChecksTests(unittest.TestCase):
    def test_contract_checks_match_the_agents_md_required_commands(self) -> None:
        contract = [check for check in default_checks("python") if check.contract]
        self.assertEqual(
            [
                "unittest-discover",
                "unittest-connection-sentiment",
                "static-guard",
                "replay-determinism",
                "compileall",
                "pip-check",
            ],
            [check.check_id for check in contract],
        )
        self.assertEqual(
            [
                ("-m", "unittest", "discover", "-s", "tests", "-v"),
                (
                    "-m",
                    "unittest",
                    "test_connection.py",
                    "test_x_sentiment.py",
                    "-v",
                ),
                ("-m", "alpaca_bot.static_guard"),
                (
                    "-m",
                    "alpaca_bot.cli",
                    "replay",
                    "--fixture",
                    "tests/fixtures/replay_session.json",
                    "--verify-determinism",
                ),
                ("-m", "compileall", "-q", "alpaca_bot", "tests"),
                ("-m", "pip", "check"),
            ],
            [check.argv[1:] for check in contract],
        )

    def test_extended_checks_are_present_and_read_only(self) -> None:
        checks = default_checks("python")
        extended = {check.check_id: check for check in checks if not check.contract}
        self.assertEqual(
            {
                "repository-preflight",
                "lock-consistency",
                "ruff",
                "pyright",
                "offline-test-runner",
                "coverage-gate",
                "git-diff-check",
            },
            set(extended),
        )
        self.assertEqual(
            (("AAB4_CI_OFFLINE", "true"),),
            extended["offline-test-runner"].env_extra,
        )
        git_checks = [check for check in checks if check.argv[0] == "git"]
        self.assertTrue(git_checks)
        for check in git_checks:
            self.assertEqual(("diff", "--check"), check.argv[1:])
        for check in checks:
            self.assertNotIn(
                check.argv[1] if check.argv[0] == "git" else "",
                ("push", "pull", "merge", "commit", "checkout", "reset"),
            )

    def test_check_ids_are_unique(self) -> None:
        ids = [check.check_id for check in default_checks("python")]
        self.assertEqual(len(ids), len(set(ids)))

    def test_default_check_budgets_are_exact_and_per_check(self) -> None:
        checks = default_checks("python")
        self.assertEqual(
            {
                "compileall": 600,
                "coverage-gate": 3600,
                "git-diff-check": 120,
                "lock-consistency": 300,
                "offline-test-runner": 2700,
                "pip-check": 600,
                "pyright": 1800,
                "replay-determinism": 900,
                "repository-preflight": 900,
                "ruff": 900,
                "static-guard": 900,
                "unittest-connection-sentiment": 600,
                "unittest-discover": 3600,
            },
            {check.check_id: check.timeout_seconds for check in checks},
        )
        for check in checks:
            self.assertNotIn("--timeout-seconds", check.argv)


class BatteryTests(unittest.TestCase):
    def test_all_pass_battery_seals_and_persists_a_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            checks = default_checks("python")[:3]
            payload = run_battery(
                checks,
                root,
                runner=_passing,
                clock=_clock(),
                git_probe=_no_git,
            )
            self.assertEqual(SCHEMA_VERSION, payload["schema_version"])
            self.assertEqual(2, TOOL_VERSION)
            self.assertEqual(TOOL_VERSION, payload["tool_version"])
            self.assertEqual("PASSED", payload["overall_status"])
            self.assertEqual({"total": 3, "passed": 3, "failed": 0}, payload["counts"])
            self.assertNotIn("content_sha256", payload)

            receipt = seal_receipt(payload)
            path, reused = write_receipt(receipt, root / "verification")
            self.assertFalse(reused)
            raw = path.read_bytes()
            core = {
                key: value for key, value in receipt.items() if key != "content_sha256"
            }
            expected = hashlib.sha256(
                (json.dumps(core, sort_keys=True, separators=(",", ":")) + "\n").encode(
                    "utf-8"
                )
            ).hexdigest()
            self.assertEqual(expected, receipt["content_sha256"])
            self.assertIn(receipt["content_sha256"][:12], path.name)
            loaded = json.loads(raw.decode("utf-8"))
            self.assertEqual("NONE", loaded["authority"]["network"])
            self.assertEqual(0, loaded["authority"]["broker_clients"])
            self.assertEqual(0, loaded["authority"]["orders_submitted"])
            self.assertEqual("NONE", loaded["authority"]["git_mutations"])

            pointer = json.loads(
                (path.parent / "latest.json").read_text(encoding="utf-8")
            )
            self.assertEqual(LATEST_POINTER_SCHEMA, pointer["schema_version"])
            self.assertEqual(path.name, pointer["receipt_file"])
            self.assertEqual(receipt["content_sha256"], pointer["content_sha256"])

    def test_single_failure_fails_the_battery(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            checks = default_checks("python")[:2]

            def runner(check: Check, root: Path) -> CheckResult:
                return _fake_result(
                    check, root, exit_code=0 if check is checks[0] else 1
                )

            payload = run_battery(
                checks,
                Path(directory),
                runner=runner,
                clock=_clock(),
                git_probe=_no_git,
            )
            self.assertEqual("FAILED", payload["overall_status"])
            self.assertEqual({"total": 2, "passed": 1, "failed": 1}, payload["counts"])

    def test_receipt_is_immutable_at_its_content_address(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target_dir = Path(directory)
            receipt = seal_receipt(
                run_battery(
                    default_checks("python")[:1],
                    target_dir,
                    runner=_passing,
                    clock=_clock(),
                    git_probe=_no_git,
                )
            )
            path, reused = write_receipt(receipt, target_dir)
            self.assertFalse(reused)
            again, reused = write_receipt(receipt, target_dir)
            self.assertTrue(reused)
            self.assertEqual(path, again)

            path.write_bytes(b'{"tampered": true}\n')
            with self.assertRaisesRegex(VerifyReleaseError, "conflict"):
                write_receipt(receipt, target_dir)

    def test_unsealed_receipt_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(VerifyReleaseError, "sealed"):
                write_receipt({"schema_version": SCHEMA_VERSION}, Path(directory))


class RealRunnerTests(unittest.TestCase):
    def test_real_subprocess_success_records_exact_output_hash(self) -> None:
        check = Check(
            "smoke",
            (sys.executable, "-c", "import sys; sys.stdout.buffer.write(b'ok')"),
            contract=False,
            timeout_seconds=60,
        )
        result = run_check(check, Path.cwd())
        self.assertEqual("PASSED", result.status)
        self.assertEqual(0, result.exit_code)
        self.assertEqual(hashlib.sha256(b"ok").hexdigest(), result.output_sha256)

    def test_real_subprocess_failure_and_timeout_and_launch_error(self) -> None:
        root = Path.cwd()
        failing = Check(
            "failing",
            (sys.executable, "-c", "import sys; sys.exit(3)"),
            contract=False,
            timeout_seconds=60,
        )
        self.assertEqual("FAILED", run_check(failing, root).status)

        slow = Check(
            "slow",
            (sys.executable, "-c", "import time; time.sleep(30)"),
            contract=False,
            timeout_seconds=1,
        )
        timed_out = run_check(slow, root)
        self.assertEqual("TIMEOUT", timed_out.status)
        self.assertIsNone(timed_out.exit_code)

        missing = Check(
            "missing",
            ("definitely-not-a-real-aab4-binary",),
            contract=False,
            timeout_seconds=60,
        )
        launched = run_check(missing, root)
        self.assertEqual("LAUNCH_ERROR", launched.status)
        self.assertIsNone(launched.exit_code)


class MainTests(unittest.TestCase):
    def test_list_and_selection_validation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory))
            self.assertEqual(0, main(["--root", str(root), "--list"]))
            self.assertEqual(
                0, main(["--root", str(root), "--only", "pip-check", "--list"])
            )
            self.assertEqual(2, main(["--root", str(root), "--only", "nope"]))
            self.assertEqual(
                2,
                main(
                    [
                        "--root",
                        str(root),
                        "--skip",
                        ",".join(check.check_id for check in default_checks("python")),
                    ],
                ),
            )

    def test_refuses_a_non_repository_root(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(2, main(["--root", directory, "--list"]))

    def test_main_runs_selection_and_writes_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory))
            output = root / "out"
            exit_code = main(
                [
                    "--root",
                    str(root),
                    "--only",
                    "pip-check,compileall",
                    "--output-dir",
                    str(output),
                ],
                runner=_passing,
                clock=_clock(),
                git_probe=_no_git,
            )
            self.assertEqual(0, exit_code)
            receipts = list(output.glob("verify-release-*.json"))
            self.assertEqual(1, len(receipts))
            payload = json.loads(receipts[0].read_text(encoding="utf-8"))
            self.assertEqual("PASSED", payload["overall_status"])
            self.assertEqual(
                ["compileall", "pip-check"],
                [check["check_id"] for check in payload["checks"]],
            )

    def test_main_returns_one_on_failure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory))

            def runner(check: Check, check_root: Path) -> CheckResult:
                return _fake_result(check, check_root, exit_code=1)

            exit_code = main(
                [
                    "--root",
                    str(root),
                    "--only",
                    "pip-check",
                    "--output-dir",
                    str(root / "out"),
                ],
                runner=runner,
                clock=_clock(),
                git_probe=_no_git,
            )
            self.assertEqual(1, exit_code)

    def test_nonpassing_checks_emit_bounded_tails_and_preserve_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory))
            output = root / "out"
            failed_tail = "discarded-prefix-" + "x" * OUTPUT_TAIL_LIMIT
            timeout_tail = "bounded timeout evidence"

            def runner(check: Check, check_root: Path) -> CheckResult:
                status, tail = (
                    ("FAILED", failed_tail)
                    if check.check_id == "compileall"
                    else ("TIMEOUT", timeout_tail)
                )
                return CheckResult(
                    check_id=check.check_id,
                    argv=check.argv,
                    contract=check.contract,
                    timeout_seconds=check.timeout_seconds,
                    status=status,
                    exit_code=1 if status == "FAILED" else None,
                    duration_seconds=1.25,
                    output_sha256=hashlib.sha256(tail.encode("utf-8")).hexdigest(),
                    output_tail=tail,
                )

            progress = io.StringIO()
            with redirect_stdout(progress):
                exit_code = main(
                    [
                        "--root",
                        str(root),
                        "--only",
                        "compileall,pip-check",
                        "--output-dir",
                        str(output),
                    ],
                    runner=runner,
                    clock=_clock(),
                    git_probe=_no_git,
                )
            self.assertEqual(1, exit_code)
            rendered = progress.getvalue()
            self.assertIn("OUTPUT_TAIL_BEGIN FAILED compileall", rendered)
            self.assertIn("OUTPUT_TAIL_END FAILED compileall", rendered)
            self.assertIn("OUTPUT_TAIL_BEGIN TIMEOUT pip-check", rendered)
            self.assertIn("OUTPUT_TAIL_END TIMEOUT pip-check", rendered)
            self.assertNotIn("discarded-prefix-", rendered)
            self.assertIn("x" * OUTPUT_TAIL_LIMIT, rendered)
            self.assertIn(timeout_tail, rendered)

            receipts = list(output.glob("verify-release-*.json"))
            self.assertEqual(1, len(receipts))
            payload = json.loads(receipts[0].read_text(encoding="utf-8"))
            rows = {row["check_id"]: row for row in payload["checks"]}
            self.assertEqual(failed_tail, rows["compileall"]["output_tail"])
            self.assertEqual(timeout_tail, rows["pip-check"]["output_tail"])
            self.assertEqual(
                hashlib.sha256(failed_tail.encode("utf-8")).hexdigest(),
                rows["compileall"]["output_sha256"],
            )

    def test_json_mode_keeps_failure_tail_on_stderr(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _repo_root(Path(directory))
            stdout = io.StringIO()
            stderr = io.StringIO()
            with redirect_stdout(stdout), redirect_stderr(stderr):
                exit_code = main(
                    [
                        "--root",
                        str(root),
                        "--only",
                        "pip-check",
                        "--output-dir",
                        str(root / "out"),
                        "--json",
                    ],
                    runner=lambda check, check_root: _fake_result(
                        check,
                        check_root,
                        exit_code=1,
                    ),
                    clock=_clock(),
                    git_probe=_no_git,
                )
            self.assertEqual(1, exit_code)
            summary = json.loads(stdout.getvalue())
            self.assertEqual("FAILED", summary["overall_status"])
            self.assertNotIn("OUTPUT_TAIL_BEGIN", stdout.getvalue())
            self.assertIn("OUTPUT_TAIL_BEGIN FAILED pip-check", stderr.getvalue())
            self.assertIn("fake output for pip-check", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
