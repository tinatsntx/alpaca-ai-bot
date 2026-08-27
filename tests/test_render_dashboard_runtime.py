"""Tests for the optional in-process Render dashboard supervisor."""

from __future__ import annotations

import hashlib
import json
import threading
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import alpaca_bot.render_dashboard as render_dashboard
from alpaca_bot.brain_operator import seal_operator_document
from alpaca_bot.dashboard import DashboardState, build_server
from alpaca_bot.draft_approvals import EXPECTED_AUTHORITY
from tools.render_operator_dashboard import LocalDraftStore, RemoteDashboardClient


class _FakeServer:
    server_address: tuple[str, int] = ("127.0.0.1", 8765)

    def __init__(self) -> None:
        self.released = threading.Event()
        self.closed = False

    def serve_forever(self, *, poll_interval: float) -> None:
        del poll_interval
        self.released.wait(2)

    def shutdown(self) -> None:
        self.released.set()

    def server_close(self) -> None:
        self.closed = True
        self.released.set()


class RenderDashboardSupervisorTests(unittest.TestCase):
    def test_real_remote_queue_exports_exact_bytes_to_local_companion(self) -> None:
        diff = """\
diff --git a/docs/OPERATIONS_RUNBOOK.md b/docs/OPERATIONS_RUNBOOK.md
index 1111111..2222222 100644
--- a/docs/OPERATIONS_RUNBOOK.md
+++ b/docs/OPERATIONS_RUNBOOK.md
@@ -1 +1 @@
-old
+new
"""
        document = seal_operator_document(
            {
                "schema_version": "framework-change-draft-v1",
                "draft_id": "draft-render-integration",
                "created_at_utc": "2026-08-26T17:00:00Z",
                "summary": "Verify the Render dashboard handoff",
                "diff": diff,
                "tests_run_transcript": [
                    {
                        "command": "python -m unittest tests.test_render_dashboard_runtime -v",
                        "exit_code": 0,
                        "output_sha256": hashlib.sha256(b"passed").hexdigest(),
                        "output_tail": "passed",
                    }
                ],
                "amendment_prep": {
                    "proposed_revision": "r24",
                    "predecessor_manifest_sha256": "1" * 64,
                    "candidate_manifest_sha256": "2" * 64,
                    "authority_changes_declared": True,
                },
                "authority": dict(EXPECTED_AUTHORITY),
            }
        )
        raw = (json.dumps(document, sort_keys=True) + "\n").encode("utf-8")
        digest = hashlib.sha256(raw).hexdigest()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            remote_state = root / "remote"
            drafts = remote_state / "brain" / "drafts"
            drafts.mkdir(parents=True)
            (drafts / f"{digest}.json").write_bytes(raw)

            def ephemeral_builder(state: Any, **kwargs: Any):
                kwargs["port"] = 0
                return build_server(state, **kwargs)

            server, _auth, _csrf = render_dashboard._build_read_only_server(
                DashboardState({"schema_version": 1}),
                state_root=remote_state,
                builder=ephemeral_builder,
            )
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                client = RemoteDashboardClient(
                    f"http://127.0.0.1:{server.server_port}"
                )
                local_state = root / "local"
                result = LocalDraftStore(local_state).sync(client, client.status())
                self.assertEqual(1, result.synced, result)
                self.assertEqual(
                    raw,
                    (local_state / "brain" / "drafts" / f"{digest}.json").read_bytes(),
                )
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)

    def test_start_passes_every_mutation_capability_as_false(self) -> None:
        server = _FakeServer()
        captured: dict[str, object] = {}

        def builder(
            state: Any,
            *,
            host: str,
            port: int,
            allow_controls: bool,
            approvals: Any,
            allow_draft_application: bool,
            allow_kill_switch: bool,
            draft_exporter: Any,
        ) -> tuple[Any, str, str]:
            captured.update(
                {
                    "state": state,
                    "host": host,
                    "port": port,
                    "allow_controls": allow_controls,
                    "approvals": approvals,
                    "allow_draft_application": allow_draft_application,
                    "allow_kill_switch": allow_kill_switch,
                    "draft_exporter": draft_exporter,
                }
            )
            return server, "auth-redacted", "csrf-redacted"

        with tempfile.TemporaryDirectory() as temporary:
            state = Mock()
            with patch.object(render_dashboard, "build_live_state", return_value=state):
                supervisor = render_dashboard.RenderDashboardSupervisor(
                    state_root=Path(temporary),
                    server_builder=builder,
                    event_sink=Mock(),
                )
                self.assertTrue(supervisor.start())
                self.assertEqual("SERVING", supervisor.status)
                self.assertEqual("127.0.0.1", captured["host"])
                self.assertEqual(8765, captured["port"])
                self.assertFalse(captured["allow_controls"])
                self.assertFalse(captured["allow_draft_application"])
                self.assertFalse(captured["allow_kill_switch"])
                self.assertTrue(callable(captured["draft_exporter"]))
                self.assertTrue(supervisor.stop())
                self.assertEqual("STOPPED", supervisor.status)
        self.assertTrue(server.closed)

    def test_start_failure_is_dashboard_only(self) -> None:
        events: list[tuple[str, dict[str, object]]] = []

        def event_sink(event: str, **fields: object) -> None:
            events.append((event, fields))

        def builder(*_args: object, **_kwargs: object) -> tuple[Any, str, str]:
            raise RuntimeError("private detail must not be emitted")

        with tempfile.TemporaryDirectory() as temporary:
            with patch.object(render_dashboard, "build_live_state", return_value=Mock()):
                supervisor = render_dashboard.RenderDashboardSupervisor(
                    state_root=Path(temporary),
                    server_builder=builder,
                    event_sink=event_sink,
                )
                self.assertFalse(supervisor.start())
                self.assertEqual("DEGRADED", supervisor.status)
                self.assertIsNone(supervisor.server)
        self.assertEqual(1, len(events))
        event, fields = events[0]
        self.assertEqual("AAB4_RENDER_DASHBOARD_DEGRADED", event)
        self.assertEqual("START_FAILED", fields["reason_code"])
        self.assertEqual("RuntimeError", fields["error_type"])
        self.assertNotIn("private detail", str(fields))

    def test_unexpected_binding_is_rejected_before_serving(self) -> None:
        server = _FakeServer()
        server.server_address = ("0.0.0.0", 8765)
        builder = Mock(return_value=(server, "auth", "csrf"))
        with tempfile.TemporaryDirectory() as temporary:
            with patch.object(render_dashboard, "build_live_state", return_value=Mock()):
                supervisor = render_dashboard.RenderDashboardSupervisor(
                    state_root=Path(temporary),
                    server_builder=builder,
                    event_sink=Mock(),
                )
                self.assertFalse(supervisor.start())
                self.assertEqual("DEGRADED", supervisor.status)
        self.assertTrue(server.closed)
        builder.assert_called_once()


if __name__ == "__main__":
    unittest.main()
