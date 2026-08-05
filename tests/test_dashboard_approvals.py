from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

from alpaca_bot.dashboard import DashboardState, build_server
from alpaca_bot.draft_approvals import EXPECTED_AUTHORITY, DraftApprovalBackend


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
    payload = {
        "schema_version": "framework-change-draft-v1",
        "draft_id": "draft-20260805-beta",
        "summary": summary,
        "diff": ROUTINE_DIFF,
        "tests_run_transcript": [
            {"command": "python -m unittest discover -s tests -v", "exit_code": 0}
        ],
        "amendment_prep": {"proposed_revision": "r14"},
        "authority": dict(EXPECTED_AUTHORITY),
    }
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

    def test_post_is_forbidden_in_read_only_mode(self) -> None:
        server = _Server(self._backend(), allow_controls=False)
        try:
            result = server.post(
                {"csrf": server.csrf, "draft_id": "draft-20260805-beta", "confirm": "apply"}
            )
        finally:
            server.close()
        self.assertEqual(403, result.code)
        self.assertIn("read_only", result.read().decode("utf-8"))

    def test_post_rejects_a_bad_csrf_token(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            result = server.post(
                {"csrf": "forged", "draft_id": "draft-20260805-beta", "confirm": "apply"}
            )
        finally:
            server.close()
        self.assertEqual(303, result.code)
        self.assertEqual("/approvals?error=forbidden", result.headers["Location"])

    def test_post_requires_the_exact_confirmation_word(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            result = server.post(
                {"csrf": server.csrf, "draft_id": "draft-20260805-beta", "confirm": "sure"}
            )
        finally:
            server.close()
        self.assertEqual(303, result.code)
        self.assertEqual("/approvals?error=confirm", result.headers["Location"])

    def test_post_rejects_a_foreign_host_header(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            result = server.post(
                {"csrf": server.csrf, "draft_id": "draft-20260805-beta", "confirm": "apply"},
                headers={"Host": "evil.example"},
            )
        finally:
            server.close()
        self.assertEqual(403, result.code)
        self.assertIn("host_rejected", result.read().decode("utf-8"))

    def test_post_rejects_non_form_bodies(self) -> None:
        server = _Server(self._backend(), allow_controls=True)
        try:
            request = urllib.request.Request(
                server.base + "/api/draft-approvals",
                data=b"{}",
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                result: urllib.error.HTTPError | object = _OPENER.open(request, timeout=2)
            except urllib.error.HTTPError as exc:
                result = exc
        finally:
            server.close()
        self.assertEqual(415, result.code)

    def test_valid_post_starts_a_tracked_job_and_the_job_page_settles(self) -> None:
        server = _Server(self._backend(exit_code=0), allow_controls=True)
        try:
            result = server.post(
                {"csrf": server.csrf, "draft_id": "draft-20260805-beta", "confirm": "apply"}
            )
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
