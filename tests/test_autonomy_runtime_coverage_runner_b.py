from __future__ import annotations

import subprocess
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from alpaca_bot import autonomy_runtime as ar


class FixedInvokerOutcomeCoverageTests(unittest.TestCase):
    """Offline coverage for bounded CLI outcome handling."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="runtime-cov-b-")
        self.root = Path(self.tmp.name) / "repo"
        self.state = Path(self.tmp.name) / "state"
        self.root.mkdir()
        self.state.mkdir()
        self.invoker = ar.FixedCliWorkflowInvoker(
            repository_root=self.root, state_root=self.state
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def invoke(self, workflow: str, args: tuple[str, ...] = ()) -> ar.WorkflowInvocation:
        with patch.object(ar, "load_production_runtime_v9_binding"), patch.object(
            ar.subprocess, "run", return_value=subprocess.CompletedProcess(
                [], 0, b'{"status":"ok"}', b""
            )
        ):
            return self.invoker.invoke(workflow, args)

    def test_rejects_bad_workflow_and_arguments(self) -> None:
        with patch.object(ar, "load_production_runtime_v9_binding"):
            for workflow in ("unknown", "", "live-trade"):
                with self.subTest(workflow=workflow), self.assertRaisesRegex(
                    ar.TrustedRuntimeError, "allowlist"
                ):
                    self.invoker.invoke(workflow, ())
            with self.assertRaisesRegex(ar.TrustedRuntimeError, "arguments"):
                self.invoker.invoke("nightly", ("\x00",))
            with self.assertRaisesRegex(ar.TrustedRuntimeError, "arguments"):
                self.invoker.invoke("nightly", ("x" * (ar.MAX_WORKFLOW_ARGUMENT_CHARS + 1),))
            with self.assertRaisesRegex(ar.TrustedRuntimeError, "arguments"):
                self.invoker.invoke("nightly", tuple("x" for _ in range(ar.MAX_WORKFLOW_ARGUMENTS + 1)))
            with self.assertRaisesRegex(ar.TrustedRuntimeError, "does not accept"):
                self.invoker.invoke("swing-run", ("unexpected",))

    def test_capture_history_argument_contract_and_timeout(self) -> None:
        args = ("--date", "2026-08-01", "--symbol", "SPY", "--feed", "iex", "--scenario", "base", "--seed", "17", "--deadline-seconds", "300")
        with patch.object(ar, "load_production_runtime_v9_binding"), patch.object(
            ar.subprocess, "run", side_effect=subprocess.TimeoutExpired([], 300, output=b"x", stderr=b"e")
        ):
            result = self.invoker.invoke("capture-history", args)
        self.assertEqual("FAILED_SAFE", result.payload["status"])
        self.assertEqual("CAPTURE_DEADLINE_EXHAUSTED", result.payload["reason_code"])
        with patch.object(ar, "load_production_runtime_v9_binding"), self.assertRaisesRegex(
            ar.TrustedRuntimeError, "fixed GET-only"
        ):
            self.invoker.invoke("capture-history", (*args[:-1], "301"))

    def test_output_bounds_and_json_validation(self) -> None:
        cases = (b"", b"not-json", b"[]", b"x" * (ar.MAX_WORKFLOW_OUTPUT_BYTES + 1))
        for output in cases:
            with self.subTest(size=len(output)):
                with patch.object(ar, "load_production_runtime_v9_binding"), patch.object(
                    ar.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, output, b"")
                ), self.assertRaises(ar.TrustedRuntimeError):
                    self.invoker.invoke("paper-preflight", ())

    def test_success_and_nonzero_exit_are_returned(self) -> None:
        for code, body, err in ((0, b'{"status":"ok"}', b""), (2, b'{"status":"failed"}', b"diagnostic")):
            with self.subTest(code=code), patch.object(ar, "load_production_runtime_v9_binding"), patch.object(
                ar.subprocess, "run", return_value=subprocess.CompletedProcess([], code, body, err)
            ):
                result = self.invoker.invoke("paper-preflight", ())
            self.assertEqual(code, result.return_code)
            self.assertEqual(body, (b'{"status":"ok"}' if code == 0 else b'{"status":"failed"}'))

    def test_diagnostic_sanitization_bounds_and_redaction(self) -> None:
        safe = json.dumps({
            "status": "completed", "provider_calls": 0,
            "message": ar._WORKFLOW_DIAGNOSTIC_SAFE_MESSAGE,
        }, sort_keys=True, separators=(",", ":")).encode()
        excerpt, changed = ar._sanitized_workflow_stdout_excerpt(safe)
        self.assertFalse(changed)
        self.assertIn("completed", excerpt)
        for raw in (b"", b"not-json", b"[]", b"x" * (ar.MAX_WORKFLOW_OUTPUT_BYTES + 1)):
            excerpt, changed = ar._sanitized_workflow_stdout_excerpt(raw)
            self.assertTrue(changed or not raw)
            self.assertIn("MACHINE_OUTPUT", excerpt)
        raw = json.dumps({"status": "evil", "message": "secret", "provider_calls": 9}).encode()
        excerpt, changed = ar._sanitized_workflow_stdout_excerpt(raw)
        self.assertTrue(changed)
        self.assertIn("UNCLASSIFIED_WORKER_STATUS", excerpt)
        diagnostic = ar._workflow_subprocess_diagnostic(
            outcome="EXITED", process_exit_code=2, stdout=raw, stderr=b"secret"
        )
        self.assertTrue(diagnostic.stderr_truncated_or_redacted)
        self.assertEqual(2, diagnostic.process_exit_code)
        self.assertFalse(diagnostic.to_mapping()["secret_values_included"])

    def test_forked_runner_rejects_wrong_command_and_bad_lifecycle(self) -> None:
        with self.assertRaisesRegex(ar.TrustedRuntimeError, "command differs"):
            ar._run_render_research_forked(
                ["python", "-m", "alpaca_bot.cli", "nightly"],
                repository_root=self.root, timeout_seconds=1, child_lifecycle=object(),
            )
        with patch.object(ar.signal, "SIGKILL", 9, create=True), patch.object(
            ar.os, "WNOHANG", 1, create=True
        ), patch.object(ar.os, "fork", return_value=123, create=True), patch.object(
            ar.os, "kill"
        ) as kill, patch.object(ar.os, "waitpid", return_value=(123, 0)):
            with self.assertRaisesRegex(ar.TrustedRuntimeError, "lifecycle differs"):
                ar._run_render_research_forked(
                    ["python", "-m", "alpaca_bot.research_worker", "nightly"],
                    repository_root=self.root, timeout_seconds=1, child_lifecycle=object(),
                )
            kill.assert_called_once()


if __name__ == "__main__":
    unittest.main()
