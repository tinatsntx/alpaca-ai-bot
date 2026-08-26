from __future__ import annotations

import hashlib
import http.client
import io
import json
import os
from contextlib import closing
from http import HTTPStatus
from pathlib import Path
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

from alpaca_bot.brain_operator import seal_operator_document
from alpaca_bot.dashboard import DashboardState, build_server, render_approvals_page
from alpaca_bot.draft_approvals import (
    EXPECTED_AUTHORITY,
    DraftApprovalBackend,
    QueueEntry,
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


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)


def _stage(state_root: Path, summary: str = "Clarify the weekly review checklist") -> Path:
    payload = seal_operator_document(
        {
            "schema_version": "framework-change-draft-v1",
            "draft_id": "draft-20260805-beta",
            "created_at_utc": "2026-08-05T16:00:00Z",
            "summary": summary,
            "diff": ROUTINE_DIFF,
            "tests_run_transcript": [
                {
                    "command": "python -m unittest discover -s tests -v",
                    "exit_code": 0,
                    "output_sha256": hashlib.sha256(b"tests passed").hexdigest(),
                    "output_tail": "tests passed",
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
    raw = (json.dumps(payload, sort_keys=True) + "\n").encode()
    directory = state_root / "brain" / "drafts"
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{hashlib.sha256(raw).hexdigest()}.json"
    target.write_bytes(raw)
    return target


class _FakeProcess:
    def __init__(self, exit_code: int = 0) -> None:
        self._exit_code = exit_code
        self.stdout = io.BytesIO(b"draft applied\n")

    def wait(self) -> int:
        return self._exit_code


class _Server:
    def __init__(self, backend: DraftApprovalBackend | None, allow_controls: bool) -> None:
        self.state = DashboardState({"schema_version": 1})
        self.server, self.auth, self.csrf = build_server(
            self.state,
            port=0,
            allow_controls=allow_controls,
            approvals=backend,
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def get(self, path: str) -> tuple[int, str]:
        with urllib.request.urlopen(self.base + path, timeout=2) as response:
            return response.status, response.read().decode("utf-8")

    def post(
        self, fields: dict[str, str], *, headers: dict[str, str] | None = None
    ) -> urllib.error.HTTPError | urllib.response.addinfourl:
        request = urllib.request.Request(
            self.base + "/api/draft-approvals",
            data=urllib.parse.urlencode(fields).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded", **(headers or {})},
            method="POST",
        )
        try:
            return _OPENER.open(request, timeout=2)
        except urllib.error.HTTPError as exc:
            return exc


class ApprovalsRouteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "repo"
        self.root.mkdir()
        self.state_root = Path(self.temp.name) / "runtime"
        _stage(self.state_root)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_health_is_lightweight_versioned_and_read_only(self) -> None:
        calls = 0

        def load() -> dict[str, object]:
            nonlocal calls
            calls += 1
            return {"sequence": calls}

        state = DashboardState(snapshot={"sequence": 0}, snapshot_loader=load)
        server, _, _ = build_server(
            state,
            port=0,
            allow_controls=False,
            approvals=self._backend(),
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{server.server_port}/api/health",
                timeout=2,
            ) as response:
                payload = json.loads(response.read())
                status = response.status
            self.assertEqual(200, status)
            self.assertEqual(
                {
                    "approvals_route": True,
                    "controls_enabled": False,
                    "protocol": "AAB4_DASHBOARD_HEALTH_V1",
                    "read_only": True,
                    "status": "ok",
                },
                payload,
            )
            self.assertEqual(0, calls)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    @unittest.skipUnless(os.name == "nt", "Windows exclusive bind contract")
    def test_dashboard_port_cannot_be_shared_by_two_processes(self) -> None:
        first, _, _ = build_server(DashboardState({}), port=0)
        try:
            with self.assertRaises(OSError):
                build_server(DashboardState({}), port=first.server_port)
        finally:
            first.server_close()

    def _backend(self, exit_code: int = 0) -> DraftApprovalBackend:
        return DraftApprovalBackend(
            self.root,
            self.state_root,
            starter=lambda argv, **kwargs: _FakeProcess(exit_code),
        )

    def test_queue_page_lists_drafts_with_escaped_content_and_csrf(self) -> None:
        _stage(self.state_root, summary="x <script>alert(1)</script>")
        server = _Server(self._backend(), allow_controls=True)
        try:
            status, body = server.get("/approvals")
        finally:
            server.close()
        self.assertEqual(200, status)
        self.assertIn("draft-20260805-beta", body)
        self.assertIn("ROUTINE", body)
        self.assertIn("&lt;script&gt;", body)
        self.assertNotIn("<script>alert", body)
        self.assertIn("name='csrf'", body)
        self.assertIn(server.csrf if hasattr(server, "csrf") else "", body)

    def test_queue_page_without_backend_is_explicitly_unavailable(self) -> None:
        server = _Server(None, allow_controls=True)
        try:
            status, body = server.get("/approvals")
        finally:
            server.close()
        self.assertEqual(200, status)
        self.assertIn("backend is unavailable", body)

    def test_renderer_explains_invalid_critical_read_only_and_empty_states(self) -> None:
        entries = (
            QueueEntry(
                draft_id=None,
                file="invalid.json",
                verdict="ROUTINE",
                requires_reseal=False,
                file_count=0,
                safety_critical_files=(),
                summary="Rejected draft",
                error="invalid authority",
            ),
            QueueEntry(
                draft_id="draft-critical",
                file="critical.json",
                verdict="SAFETY_CRITICAL",
                requires_reseal=True,
                file_count=1,
                safety_critical_files=("alpaca_bot/strategy.py",),
                summary="Safety-critical proposal",
                error=None,
            ),
        )
        body = render_approvals_page(
            {"schema_version": 1},
            queue=entries,
            jobs=(),
            csrf_token="unused",
            controls_enabled=False,
            error="busy",
        ).decode("utf-8")
        self.assertIn("INVALID: invalid authority", body)
        self.assertIn("SAFETY_CRITICAL", body)
        self.assertIn("critical paths: alpaca_bot/strategy.py", body)
        self.assertIn("approvals unavailable in this read-only view", body)
        self.assertIn("Another approval is already running", body)

        empty = render_approvals_page(
            {"schema_version": 1},
            queue=(),
            jobs=(),
            csrf_token="unused",
            controls_enabled=False,
            error=None,
        ).decode("utf-8")
        self.assertIn("No pending framework drafts", empty)

    def test_post_is_forbidden_in_read_only_mode(self) -> None:
        server = _Server(self._backend(), allow_controls=False)
        try:
            with closing(
                server.post(
                    {
                        "csrf": server.csrf,
                        "draft_id": "draft-20260805-beta",
                        "confirm": "apply",
                    }
                )
            ) as result:
                self.assertEqual(403, result.code)
                self.assertIn("read_only", result.read().decode("utf-8"))
        finally:
            server.close()

    def test_post_rejects_a_bad_csrf_token(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            with closing(
                server.post(
                    {
                        "csrf": "forged",
                        "draft_id": "draft-20260805-beta",
                        "confirm": "apply",
                    }
                )
            ) as result:
                self.assertEqual(303, result.code)
                self.assertEqual("/approvals?error=forbidden", result.headers["Location"])
        finally:
            server.close()

    def test_post_requires_the_exact_confirmation_word(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            with closing(
                server.post(
                    {
                        "csrf": server.csrf,
                        "draft_id": "draft-20260805-beta",
                        "confirm": "sure",
                    }
                )
            ) as result:
                self.assertEqual(303, result.code)
                self.assertEqual("/approvals?error=confirm", result.headers["Location"])
        finally:
            server.close()

    def test_post_rejects_a_foreign_host_header(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            handler = object.__new__(server.server.RequestHandlerClass)
            handler.headers = {"Host": "evil.example"}
            responses: list[tuple[HTTPStatus, dict[str, str]]] = []
            handler._send_json = lambda status, payload: responses.append(  # type: ignore[method-assign]
                (status, payload)
            )
            handler._handle_draft_approval()
        finally:
            server.close()
        self.assertEqual(
            [(HTTPStatus.FORBIDDEN, {"error": "host_rejected"})], responses
        )

    def test_post_rejects_non_form_bodies(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            for _ in range(50):
                request = urllib.request.Request(
                    server.base + "/api/draft-approvals",
                    data=b"{}",
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                try:
                    result = _OPENER.open(request, timeout=2)
                except urllib.error.HTTPError as exc:
                    result = exc
                with closing(result):
                    self.assertEqual(415, result.code)
                    self.assertEqual(
                        {"error": "content_type"}, json.loads(result.read())
                    )
        finally:
            server.close()

    def test_post_rejects_an_incomplete_bounded_body(self) -> None:
        server = _Server(self._backend(), allow_controls=True)

        class _Connection:
            timeout: float | None = None

            def gettimeout(self) -> float | None:
                return self.timeout

            def settimeout(self, value: float | None) -> None:
                self.timeout = value

        try:
            handler = object.__new__(  # type: ignore[arg-type]
                server.server.RequestHandlerClass
            )
            handler.headers = {
                "Host": f"127.0.0.1:{server.server.server_port}",
                "Content-Length": "2",
                "Content-Type": "application/json",
            }
            handler.connection = _Connection()
            handler.rfile = io.BytesIO(b"{")
            responses: list[tuple[HTTPStatus, dict[str, str]]] = []
            handler._send_json = lambda status, payload: responses.append(  # type: ignore[method-assign]
                (status, payload)
            )
            handler._handle_draft_approval()
        finally:
            server.close()
        self.assertEqual(
            [(HTTPStatus.BAD_REQUEST, {"error": "body_incomplete"})], responses
        )

    def test_post_rejects_a_form_media_type_prefix_collision(self) -> None:
        backend = self._backend()
        server = _Server(backend, allow_controls=True)
        try:
            with closing(
                server.post(
                    {
                        "csrf": server.csrf,
                        "draft_id": "draft-20260805-beta",
                        "confirm": "apply",
                    },
                    headers={
                        "Content-Type": "application/x-www-form-urlencodedevil"
                    },
                )
            ) as result:
                self.assertEqual(415, result.code)
                self.assertEqual(
                    {"error": "content_type"}, json.loads(result.read())
                )
            self.assertEqual((), tuple(backend.list_jobs()))
        finally:
            server.close()

    def test_post_accepts_case_insensitive_parameterized_form_media_type(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            with closing(
                server.post(
                    {
                        "csrf": server.csrf,
                        "draft_id": "draft-20260805-beta",
                        "confirm": "apply",
                    },
                    headers={
                        "Content-Type": (
                            "Application/X-WWW-Form-Urlencoded; Charset=UTF-8"
                        )
                    },
                )
            ) as result:
                self.assertEqual(303, result.code)
                self.assertTrue(
                    result.headers["Location"].startswith("/approvals/job?id=")
                )
        finally:
            server.close()

    def test_post_rejects_a_noninteger_content_length(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        connection = http.client.HTTPConnection(
            "127.0.0.1", server.server.server_port, timeout=2
        )
        try:
            connection.putrequest("POST", "/api/draft-approvals")
            connection.putheader("Host", f"127.0.0.1:{server.server.server_port}")
            connection.putheader("Content-Type", "application/x-www-form-urlencoded")
            connection.putheader("Content-Length", "nope")
            connection.endheaders()
            response = connection.getresponse()
            body = response.read().decode("utf-8")
        finally:
            connection.close()
            server.close()
        self.assertEqual(413, response.status)
        self.assertIn("body_size", body)

    def test_valid_post_starts_a_tracked_job_and_the_job_page_settles(self) -> None:
        server = _Server(self._backend(exit_code=0), allow_controls=True)
        try:
            with closing(
                server.post(
                    {
                        "csrf": server.csrf,
                        "draft_id": "draft-20260805-beta",
                        "confirm": "apply",
                    }
                )
            ) as result:
                self.assertEqual(303, result.code)
                location = result.headers["Location"]
                self.assertTrue(location.startswith("/approvals/job?id="))
            deadline = time.monotonic() + 5
            body = ""
            while time.monotonic() < deadline:
                status, body = server.get(location)
                if "PASSED" in body:
                    break
                time.sleep(0.05)
            self.assertEqual(200, status)
            self.assertIn("PASSED", body)
            self.assertIn("draft-20260805-beta", body)
            _, queue_body = server.get("/approvals")
            self.assertIn("PASSED", queue_body)
        finally:
            server.close()

    def test_unknown_job_page_is_explicit(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            status, body = server.get("/approvals/job?id=" + "0" * 16)
        finally:
            server.close()
        self.assertEqual(200, status)
        self.assertIn("Unknown or invalid approval job", body)


if __name__ == "__main__":
    unittest.main()
