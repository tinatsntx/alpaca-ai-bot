from __future__ import annotations

import hashlib
import http.server
import json
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
import urllib.parse
import urllib.request
from contextlib import closing
from unittest.mock import patch

from alpaca_bot.brain_operator import seal_operator_document
from alpaca_bot.draft_approvals import EXPECTED_AUTHORITY, load_draft
from tools.render_operator_dashboard import (
    MAX_POST_BYTES,
    COMPANION_PROTOCOL,
    LocalDraftStore,
    RemoteDashboardClient,
    RemoteEndpointMissing,
    RenderOperatorDashboard,
    _canonical_json,
    _credential_free_environment,
    _extract_draft_selectors,
    _git_environment,
)


ROUTINE_DIFF = """\
diff --git a/docs/OPERATIONS_RUNBOOK.md b/docs/OPERATIONS_RUNBOOK.md
index 1111111..2222222 100644
--- a/docs/OPERATIONS_RUNBOOK.md
+++ b/docs/OPERATIONS_RUNBOOK.md
@@ -1,1 +1,1 @@
-old
+new
"""


def _draft_bytes() -> bytes:
    payload = seal_operator_document(
        {
            "schema_version": "framework-change-draft-v1",
            "draft_id": "draft-render-test",
            "created_at_utc": "2026-08-26T15:00:00Z",
            "summary": "Render operator companion test draft",
            "diff": ROUTINE_DIFF,
            "tests_run_transcript": [
                {
                    "command": "python -m unittest discover -s tests -v",
                    "exit_code": 0,
                    "output_sha256": hashlib.sha256(b"passed").hexdigest(),
                    "output_tail": "passed",
                }
            ],
            "amendment_prep": {
                "proposed_revision": "r14",
                "predecessor_manifest_sha256": "1" * 64,
                "candidate_manifest_sha256": "2" * 64,
                "authority_changes_declared": True,
            },
            "authority": dict(EXPECTED_AUTHORITY),
        }
    )
    return _canonical_json(payload)


class _FakeRemote:
    raw = _draft_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    index_enabled = True
    query_enabled = False
    status_payload: dict[str, object] = {
        "schema_version": 1,
        "operator_view": {"safety": {"status": "PAPER_ONLY"}},
        "drafts": [{"draft_id": "draft-render-test", "file": f"{digest}.json"}],
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            return

        def _json(self, status: int, payload: object) -> None:
            body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            path, _, query = self.path.partition("?")
            if path == "/api/status":
                self._json(200, _FakeRemote.status_payload)
                return
            if path == "/api/health":
                self._json(200, {"protocol": "AAB4_DASHBOARD_HEALTH_V1", "status": "ok"})
                return
            if path in {"/api/drafts", "/api/drafts/"}:
                if _FakeRemote.index_enabled:
                    self._json(
                        200,
                        {
                            "schema_version": "AAB4_DASHBOARD_DRAFT_QUEUE_V1",
                            "drafts": [
                                {
                                    "draft_id": "draft-render-test",
                                    "file": f"{_FakeRemote.digest}.json",
                                }
                            ],
                        },
                    )
                else:
                    self._json(404, {"error": "not_found"})
                return
            if path == f"/api/drafts/{_FakeRemote.digest}":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(_FakeRemote.raw)))
                self.end_headers()
                self.wfile.write(_FakeRemote.raw)
                return
            if path == "/api/draft" and _FakeRemote.query_enabled:
                if urllib.parse.parse_qs(query).get("id") == ["draft-render-test"]:
                    self._json(
                        200,
                        {
                            "draft_id": "draft-render-test",
                            "file_sha256": _FakeRemote.digest,
                            "document": json.loads(_FakeRemote.raw),
                        },
                    )
                    return
            self._json(404, {"error": "not_found"})


class RenderOperatorDashboardTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "checkout"
        self.root.mkdir()
        self.state = Path(self.temp.name) / "runtime"
        _FakeRemote.index_enabled = True
        _FakeRemote.query_enabled = False
        self.remote_server = http.server.ThreadingHTTPServer(
            ("127.0.0.1", 0), _FakeRemote.Handler
        )
        self.remote_thread = threading.Thread(
            target=self.remote_server.serve_forever, daemon=True
        )
        self.remote_thread.start()
        self.client = RemoteDashboardClient(
            f"http://127.0.0.1:{self.remote_server.server_port}"
        )

    def tearDown(self) -> None:
        self.remote_server.shutdown()
        self.remote_server.server_close()
        self.remote_thread.join(timeout=5)
        self.temp.cleanup()

    def test_client_rejects_non_loopback_or_embedded_credentials(self) -> None:
        with self.assertRaises(ValueError):
            RemoteDashboardClient("https://example.test")
        with self.assertRaises(ValueError):
            RemoteDashboardClient(
                "".join(("http://user", ":password@", "127.0.0.1:18765"))
            )

    def test_selectors_prefer_content_addressed_file_and_reject_paths(self) -> None:
        selectors = _extract_draft_selectors(
            {
                "drafts": [
                    {
                        "draft_id": "draft-render-test",
                        "file": f"{_FakeRemote.digest}.json",
                    },
                    {"file": "C:\\secret\\draft.json"},
                ]
            }
        )
        self.assertEqual((_FakeRemote.digest, "draft-render-test"), selectors)

    def test_sync_preserves_exact_wire_bytes_and_revalidates_local_contract(self) -> None:
        store = LocalDraftStore(self.state)
        status = self.client.status()
        status["drafts"] = []
        result = store.sync(self.client, status)
        self.assertEqual(1, result.synced)
        self.assertEqual("AVAILABLE", result.endpoint_status)
        target = self.state / "brain" / "drafts" / f"{_FakeRemote.digest}.json"
        self.assertEqual(_FakeRemote.raw, target.read_bytes())
        self.assertEqual("draft-render-test", load_draft(target).draft_id)

    def test_missing_remote_draft_endpoint_is_explicit_and_nonfatal(self) -> None:
        _FakeRemote.index_enabled = False
        _FakeRemote.query_enabled = False
        status = dict(_FakeRemote.status_payload)
        status["drafts"] = []
        store = LocalDraftStore(self.state)
        result = store.sync(self.client, status)
        self.assertEqual("NOT_PRESENT", result.endpoint_status)
        self.assertEqual(0, result.synced)
        with self.assertRaises(RemoteEndpointMissing):
            self.client.draft_index()

    def test_local_companion_mirrors_pages_and_requires_exact_approve_word(self) -> None:
        companion = RenderOperatorDashboard(
            self.root,
            self.state,
            remote_client=self.client,
            port=0,
            checkout_checker=lambda _root: True,
        )
        thread = threading.Thread(target=companion.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{companion.server.server_port}"
        try:
            with urllib.request.urlopen(base + "/", timeout=3) as response:
                self.assertEqual(200, response.status)
                page = response.read().decode()
            self.assertIn("Alpaca Adaptive V4", page)

            with urllib.request.urlopen(base + "/api/health", timeout=3) as response:
                health = json.loads(response.read())
            self.assertEqual(COMPANION_PROTOCOL, health["protocol"])
            self.assertTrue(health["loopback_only"])
            self.assertFalse(health["kill_switch_enabled"])
            self.assertEqual(0, health["broker_clients"])

            with urllib.request.urlopen(base + "/approvals", timeout=3) as response:
                approvals = response.read().decode()
            self.assertIn("draft-render-test", approvals)
            self.assertIn("type <code>approve</code>", approvals)
            self.assertIn(
                "/api/draft?id=draft-render-test",
                approvals,
            )
            self.assertIn("Review complete verified draft JSON", approvals)

            foreign_get = urllib.request.Request(
                base + "/approvals", headers={"Host": "rebound.example"}
            )
            with self.assertRaises(urllib.error.HTTPError) as rejected_get:
                urllib.request.urlopen(foreign_get, timeout=3)
            self.assertEqual(403, rejected_get.exception.code)
            rejected_get.exception.close()

            def post(
                confirm: str,
                *,
                host: str | None = None,
                origin: str | None = None,
                padding_size: int = 0,
            ):
                fields = {
                    "csrf": companion.csrf_token,
                    "draft_id": "draft-render-test",
                    "confirm": confirm,
                }
                if padding_size:
                    fields["padding"] = "x" * padding_size
                request = urllib.request.Request(
                    base + "/api/draft-approvals",
                    data=urllib.parse.urlencode(fields).encode(),
                    headers={
                        "Content-Type": "application/x-www-form-urlencoded",
                        "Origin": base if origin is None else origin,
                        **({"Host": host} if host is not None else {}),
                    },
                    method="POST",
                )
                opener = urllib.request.build_opener(
                    urllib.request.HTTPRedirectHandler()
                    if confirm == "approve"
                    else _NoRedirect()
                )
                try:
                    return opener.open(request, timeout=3)
                except urllib.error.HTTPError as exc:
                    return exc

            with closing(post("sure")) as result:
                self.assertEqual(303, result.code)
                self.assertIn("error=confirm", result.headers["Location"])
            rejection_padding = MAX_POST_BYTES - 1024
            with closing(
                post(
                    "approve",
                    host="localhost.example",
                    padding_size=rejection_padding,
                )
            ) as result:
                self.assertEqual(403, result.code)
                self.assertEqual({"error": "host_rejected"}, json.loads(result.read()))
            with closing(
                post(
                    "approve",
                    origin="https://rebound.example",
                    padding_size=rejection_padding,
                )
            ) as result:
                self.assertEqual(403, result.code)
                self.assertEqual({"error": "origin_rejected"}, json.loads(result.read()))
            with patch(
                "tools.render_operator_dashboard._git_head", return_value="a" * 40
            ):
                with closing(post("approve")) as result:
                    self.assertIn(result.status, {200, 303})
            decision = (
                self.state
                / "brain"
                / "approvals"
                / "owner-decisions"
                / f"{_FakeRemote.digest}.json"
            )
            receipt = json.loads(decision.read_text(encoding="ascii"))
            self.assertEqual("APPROVED_FOR_EXTERNAL_VALIDATION", receipt["decision"])
            self.assertFalse(receipt["authority"]["auto_apply"])
            self.assertFalse(receipt["authority"]["source_modified"])
        finally:
            companion.close()
            thread.join(timeout=5)

    def test_credential_free_environment_drops_provider_material(self) -> None:
        old = dict(__import__("os").environ)
        try:
            __import__("os").environ["ALPACA_API_KEY"] = "secret-value"
            __import__("os").environ["GIT_CONFIG_COUNT"] = "7"
            env = _credential_free_environment()
        finally:
            __import__("os").environ.clear()
            __import__("os").environ.update(old)
        self.assertNotIn("ALPACA_API_KEY", env)
        self.assertEqual("7", env["GIT_CONFIG_COUNT"])
        scoped = _git_environment(self.root)
        self.assertEqual("1", scoped["GIT_CONFIG_COUNT"])
        self.assertEqual("safe.directory", scoped["GIT_CONFIG_KEY_0"])
        self.assertEqual(str(self.root.resolve()), scoped["GIT_CONFIG_VALUE_0"])

    def test_windows_launcher_is_forward_only_and_pins_render_oregon(self) -> None:
        script = (
            Path(__file__).resolve().parents[1]
            / "ops"
            / "render_dashboard"
            / "open_render_dashboard.ps1"
        ).read_text(encoding="utf-8")
        self.assertIn("SHA256:KkZPgnApmttFYSkdJsCi7B01sgZPMI6kY53MDbbanGM", script)
        self.assertIn("AAAAC3NzaC1lZDI1NTE5AAAAIFON8eay2FgHDBIVOLxWn/AWnsDJhCVvlY1igWEFoLD2", script)
        self.assertIn('"-N", "-T"', script)
        self.assertIn('"-F", "NUL"', script)
        self.assertIn('"ExitOnForwardFailure=yes"', script)
        self.assertIn('"StrictHostKeyChecking=yes"', script)
        self.assertIn('"HostKeyAlgorithms=ssh-ed25519"', script)
        self.assertIn("srv-da7fcr2d0e5s73edq0p0", script)
        self.assertIn(
            '"-L", ("{0}:{1}:{0}:8765" -f $LocalHost, $TunnelPort)',
            script,
        )
        self.assertNotIn("StrictHostKeyChecking=no", script)
        self.assertNotIn("Invoke-Expression", script)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


if __name__ == "__main__":
    unittest.main()
