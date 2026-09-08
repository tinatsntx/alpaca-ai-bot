"""Offline boundary tests; fixtures prove mechanics, never provider readiness."""

from __future__ import annotations

import asyncio
from contextlib import redirect_stdout
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

from alpaca_bot import dynamic_cohort_capture as capture
from alpaca_bot import render_cohort_capture as render
from alpaca_bot import render_host_contract as host
from alpaca_bot.dynamic_market_data_adapter import DynamicJsonResponse
from tests.test_dynamic_cohort_capture import CUTOFF, SESSION_DATE, evidence


class FakeSocket:
    def __init__(self, messages):
        self.recv = AsyncMock(side_effect=[json.dumps(value) for value in messages])
        self.send = AsyncMock()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


def projection():
    def metadata(mode, uid, gid):
        return Mock(st_mode=mode, st_uid=uid, st_gid=gid, st_nlink=1)

    return {
        "repository_link_metadata": metadata(stat.S_IFLNK | 0o777, 0, 0),
        "repository_link_target": str(host.RENDER_SECRET_PATH),
        "secret_root_metadata": metadata(stat.S_IFDIR | 0o3777, 0, 1000),
        "secret_link_metadata": metadata(stat.S_IFLNK | 0o777, 0, 1000),
        "secret_link_target": "..data/paper.env",
        "data_link_metadata": metadata(stat.S_IFLNK | 0o777, 0, 1000),
        "data_link_target": "..2026_09_08_generation",
        "data_directory_metadata": metadata(stat.S_IFDIR | 0o2755, 0, 1000),
        "target_metadata": metadata(stat.S_IFREG | 0o640, 0, 1000),
        "resolved_layout_exact": True,
        "readable": True,
    }


class Phase13CollectorTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.now = CUTOFF - timedelta(minutes=30)

    def run_capture(self, loader=None):
        return capture._run_capture_attempt(
            credentials_loader=loader or (lambda: ("fixture-key", "fixture-secret")),
            session_date=SESSION_DATE, state_root=self.root, clock=lambda: self.now,
        )

    def receipt(self):
        return capture.load_capture_attempt_status(self.root, SESSION_DATE)

    def assert_secret_free(self):
        for path in self.root.rglob("*.json"):
            raw = path.read_text()
            for secret in ("fixture-key", "fixture-secret", "HOSTILE_PROVIDER_PAYLOAD"):
                self.assertNotIn(secret, raw)
        receipt = self.receipt()
        self.assertEqual("SHADOW_ONLY", receipt["authority"])
        self.assertEqual("NO_EDGE_CLAIM", receipt["edge_claim"])
        if "execution_authority" in receipt:
            for key in ("broker_clients_created", "orders_submitted", "orders_canceled",
                        "orders_replaced", "position_mutations"):
                self.assertEqual(0, receipt["execution_authority"][key])

    def test_missing_receipt_is_not_attempted(self):
        self.assertEqual("NOT_ATTEMPTED", self.receipt()["status"])
        self.assertEqual([], list(self.root.iterdir()))

    def test_credentials_failure_claim_is_terminal_and_original_artifacts_immutable(self):
        loader = Mock(side_effect=ValueError("HOSTILE_PROVIDER_PAYLOAD fixture-secret"))
        first = self.run_capture(loader)
        receipt = self.receipt()
        self.assertEqual(("CAPTURE_FAILED", "credentials"), (receipt["status"], receipt["stage"]))
        snapshot = {path: path.read_bytes() for path in self.root.rglob("*.json")}
        second = self.run_capture(loader)
        self.assertEqual(first.artifact_sha256, second.artifact_sha256)
        loader.assert_called_once()
        self.assertEqual("REUSED_TERMINAL_FAILURE", self.receipt()["status"])
        for path, raw in snapshot.items():
            self.assertEqual(raw, path.read_bytes())
        self.assert_secret_free()

    def test_started_claim_blocks_concurrent_or_crashed_retry(self):
        def loading():
            self.assertEqual("RUNNING", self.receipt()["status"])
            with self.assertRaises(FileExistsError):
                self.run_capture(Mock(side_effect=AssertionError("must not retry")))
            raise OSError("fixture-secret")
        self.run_capture(loading)
        self.assertEqual("CAPTURE_FAILED", self.receipt()["status"])

    def test_all_allowlisted_stages_are_sanitized(self):
        for stage in capture.CAPTURE_STAGES:
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as temporary:
                self.root = Path(temporary)
                with patch.object(capture, "_run_provider_capture_async", new=AsyncMock(
                    side_effect=capture._CaptureStageError(stage)
                )):
                    self.run_capture()
                self.assertEqual(stage, self.receipt()["stage"])
                self.assertEqual("CAPTURE_FAILED", self.receipt()["status"])
                self.assert_secret_free()

    def test_unexpected_exception_never_uses_message_for_classification(self):
        with patch.object(capture, "_run_provider_capture_async", new=AsyncMock(
            side_effect=RuntimeError("credential HOSTILE_PROVIDER_PAYLOAD fixture-secret")
        )):
            self.run_capture()
        self.assertEqual("unexpected", self.receipt()["stage"])
        self.assert_secret_free()

    def test_actual_calendar_fetch_failure_is_failure_not_holiday(self):
        with patch.object(capture.AlpacaDynamicMarketDataRest, "fetch",
                          side_effect=OSError("HOSTILE_PROVIDER_PAYLOAD")), \
             patch("websockets.connect") as connect:
            self.run_capture()
        connect.assert_not_called()
        self.assertEqual(("CAPTURE_FAILED", "calendar"),
                         (self.receipt()["status"], self.receipt()["stage"]))
        self.assert_secret_free()

    def test_verified_empty_calendar_is_safe_non_session_skip(self):
        with patch.object(capture.AlpacaDynamicMarketDataRest, "fetch",
                          side_effect=lambda request: DynamicJsonResponse([], request.url)), \
             patch("websockets.connect") as connect:
            result = self.run_capture()
        connect.assert_not_called()
        self.assertEqual("HOLIDAY_SKIPPED", self.receipt()["status"])
        self.assertTrue(result.document["official_calendar"]["calendar_sha256"])
        self.assert_secret_free()

    def test_actual_connection_authentication_and_subscription_failures(self):
        valid_calendar = [{"date": SESSION_DATE.isoformat(), "open": "09:30", "close": "16:00"}]
        connected = [{"T": "success", "msg": "connected"}]
        authenticated = [{"T": "success", "msg": "authenticated"}]
        error = [{"T": "error", "msg": "HOSTILE_PROVIDER_PAYLOAD fixture-secret"}]
        for stage, messages in (
            ("connection", [error]),
            ("authentication", [connected, error]),
            ("subscription", [connected, authenticated, error]),
        ):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as temporary:
                self.root = Path(temporary)
                socket = FakeSocket(messages)
                with patch.object(capture.AlpacaDynamicMarketDataRest, "fetch",
                                  side_effect=lambda request: DynamicJsonResponse(valid_calendar, request.url)), \
                     patch("websockets.connect", return_value=socket) as connect:
                    self.run_capture()
                self.assertEqual(stage, self.receipt()["stage"])
                self.assertEqual("wss://stream.data.alpaca.markets/v2/iex", connect.call_args.args[0])
                self.assert_secret_free()

    def test_late_cutoff_never_opens_transport(self):
        self.now = CUTOFF
        with patch.object(capture, "AlpacaDynamicMarketDataRest") as rest, \
             patch("websockets.connect") as connect:
            self.run_capture()
        rest.assert_not_called()
        connect.assert_not_called()
        self.assertEqual("cutoff", self.receipt()["stage"])

    def test_late_subscription_cannot_extend_handoff_window(self):
        socket = FakeSocket([
            [{"T": "success", "msg": "connected"}],
            [{"T": "success", "msg": "authenticated"}],
            [{"T": "subscription", **{
                channel: list(capture.FROZEN_COHORT)
                for channel in capture.ACKNOWLEDGED_STREAM_CHANNELS
            }}],
        ])
        calendar = [{"date": SESSION_DATE.isoformat(), "open": "09:30", "close": "16:00"}]
        with patch.object(capture.AlpacaDynamicMarketDataRest, "fetch",
                          side_effect=lambda request: DynamicJsonResponse(calendar, request.url)), \
             patch("websockets.connect", return_value=socket), \
             self.assertRaises(capture._CaptureStageError) as error:
            asyncio.run(capture._run_provider_capture_async(
                api_key="paper-test-key", secret_key="paper-test-secret",
                session_date=SESSION_DATE, state_root=self.root,
                clock=Mock(side_effect=[self.now, self.now, CUTOFF - timedelta(minutes=2)]),
            ))
        self.assertEqual("handoff", error.exception.stage)

    def test_incomplete_backfill_is_explicit_backfill_failure(self):
        async def run():
            pending = asyncio.create_task(asyncio.sleep(60))
            with self.assertRaises(capture._CaptureStageError) as error:
                await capture._receive_until(
                    Mock(), cutoff_at_utc=CUTOFF, backfill_task=pending,
                    collector=Mock(), clock=lambda: CUTOFF,
                )
            self.assertEqual("backfill", error.exception.stage)
        asyncio.run(run())

    def test_success_and_valid_empty_shortlist_are_distinct(self):
        for empty in (False, True):
            with self.subTest(empty=empty), tempfile.TemporaryDirectory() as temporary:
                self.root = Path(temporary)
                item = evidence()
                if empty:
                    item = replace(item, backfill=replace(item.backfill, rows=tuple(
                        replace(row, prior_iex_daily_close=Decimal("104")) for row in item.backfill.rows
                    )))
                document = capture.freeze_cohort_capture(item, persisted_at_utc=CUTOFF)
                async def frozen(**kwargs):
                    return capture.publish_cohort_capture(document, self.root)
                with patch.object(capture, "_run_provider_capture_async", side_effect=frozen):
                    self.run_capture()
                self.assertEqual("CAPTURE_EMPTY" if empty else "CAPTURE_SUCCEEDED", self.receipt()["status"])
                self.assert_secret_free()

    def test_persistence_failure_is_terminal_without_retry(self):
        with patch.object(capture, "publish_cohort_capture", side_effect=OSError("fixture-secret")), \
             self.assertRaises(capture._CaptureStageError):
            self.run_capture(Mock(side_effect=ValueError("fixture-key")))
        self.assertEqual("persistence", self.receipt()["stage"])
        loader = Mock()
        with self.assertRaises(capture.DynamicCohortCaptureError):
            self.run_capture(loader)
        loader.assert_not_called()
        self.assert_secret_free()

    def test_attempt_tamper_and_linked_paths_reject(self):
        self.run_capture(Mock(side_effect=OSError("failure")))
        outcome = next(self.root.rglob("outcome.json"))
        document = json.loads(outcome.read_text())
        document["status"] = "CAPTURE_SUCCEEDED"
        outcome.write_text(json.dumps(document))
        with self.assertRaises(capture.DynamicCohortCaptureError):
            self.receipt()
        with patch.object(Path, "is_symlink", return_value=True), \
             self.assertRaises(capture.DynamicCohortCaptureError):
            self.run_capture()

    def test_frozen_artifact_before_outcome_does_not_allow_duplicate_to_reclassify(self):
        path = capture._attempt_root(self.root, SESSION_DATE)
        capture._write_attempt(path / "started.json", capture._attempt_document(
            SESSION_DATE, "RUNNING", "credentials", self.now,
        ))
        capture.publish_cohort_capture(capture.build_blocked_capture(
            session_date=SESSION_DATE, observed_at_utc=self.now,
            reason_code="CAUSAL_COHORT_CAPTURE_FAILED",
        ), self.root)
        with self.assertRaisesRegex(capture.DynamicCohortCaptureError, "receipt is pending"):
            self.run_capture()
        self.assertFalse((path / "outcome.json").exists())

    def test_interrupted_finalizer_preserves_revision_and_never_retries(self):
        path = capture._attempt_root(self.root, SESSION_DATE)
        capture._write_attempt(path / "started.json", capture._attempt_document(
            SESSION_DATE, "RUNNING", "credentials", self.now, source_revision="a" * 40,
        ))
        receipt = capture.finalize_interrupted_capture_attempt(
            self.root, SESSION_DATE, observed_at_utc=CUTOFF,
            reason_code="CAPTURE_DEADLINE_EXCEEDED",
        )
        self.assertEqual("CAPTURE_FAILED", receipt["status"])
        self.assertEqual("CAPTURE_DEADLINE_EXCEEDED", receipt["failure_code"])
        self.assertEqual("a" * 40, receipt["source_revision"])
        self.assertIsNone(receipt["capture_artifact_sha256"])
        original = (path / "outcome.json").read_bytes()
        capture.finalize_interrupted_capture_attempt(
            self.root, SESSION_DATE, observed_at_utc=CUTOFF + timedelta(minutes=1),
            reason_code="CAPTURE_PROCESS_INTERRUPTED",
        )
        self.assertEqual(original, (path / "outcome.json").read_bytes())
        loader = Mock()
        with self.assertRaises(capture.DynamicCohortCaptureError):
            self.run_capture(loader)
        loader.assert_not_called()
        self.assertEqual("REUSED_TERMINAL_FAILURE", self.receipt()["status"])
        self.assertEqual("CAPTURE_DEADLINE_EXCEEDED", self.receipt()["failure_code"])
        self.assertEqual("a" * 40, self.receipt()["source_revision"])

    def test_finalizer_before_claim_remains_not_attempted_without_receipt(self):
        receipt = capture.finalize_interrupted_capture_attempt(
            self.root, SESSION_DATE, observed_at_utc=CUTOFF,
            reason_code="CAPTURE_PROCESS_INTERRUPTED",
        )
        self.assertEqual("NOT_ATTEMPTED", receipt["status"])
        self.assertEqual("UNKNOWN", receipt["source_revision"])
        self.assertIsNone(receipt["failure_code"])
        self.assertFalse(list(self.root.rglob("frozen.json")))
        self.assertFalse(capture._attempt_root(self.root, SESSION_DATE).exists())

    def test_reused_failure_must_match_original_immutable_outcome(self):
        capture._write_attempt(
            capture._attempt_root(self.root, SESSION_DATE) / "started.json",
            capture._attempt_document(SESSION_DATE, "RUNNING", "credentials", self.now),
        )
        capture.finalize_interrupted_capture_attempt(
            self.root, SESSION_DATE, observed_at_utc=CUTOFF,
            reason_code="CAPTURE_DEADLINE_EXCEEDED",
        )
        with self.assertRaises(capture.DynamicCohortCaptureError):
            self.run_capture()
        self.assertEqual("REUSED_TERMINAL_FAILURE", self.receipt()["status"])
        reused = capture._attempt_root(self.root, SESSION_DATE) / "reused-terminal-failure.json"
        substituted = capture._attempt_document(
            SESSION_DATE, "REUSED_TERMINAL_FAILURE", "credentials", CUTOFF,
        )
        reused.write_text(json.dumps(substituted))
        with self.assertRaisesRegex(capture.DynamicCohortCaptureError, "differs from original"):
            self.receipt()

    def test_finalizer_preserves_completed_artifact_and_rejects_arbitrary_reason(self):
        result = capture.publish_cohort_capture(capture.freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF,
        ), self.root)
        original = result.artifact_path.read_bytes()
        receipt = capture.finalize_interrupted_capture_attempt(
            self.root, SESSION_DATE, observed_at_utc=CUTOFF,
            reason_code="CAPTURE_PROCESS_INTERRUPTED",
        )
        self.assertEqual("CAPTURE_SUCCEEDED", receipt["status"])
        self.assertEqual(original, result.artifact_path.read_bytes())
        self.assertEqual(result.artifact_sha256, receipt["capture_artifact_sha256"])
        with self.assertRaises(capture.DynamicCohortCaptureError):
            capture.finalize_interrupted_capture_attempt(
                self.root, SESSION_DATE, observed_at_utc=CUTOFF,
                reason_code="HOSTILE_PROVIDER_PAYLOAD",
            )

    def test_revision_bound_to_new_attempt_but_not_relabelled_on_reuse(self):
        with patch.object(capture, "_run_provider_capture_async", new=AsyncMock(
            side_effect=capture._CaptureStageError("calendar")
        )):
            capture._run_capture_attempt(
                credentials_loader=lambda: ("fixture-key", "fixture-secret"),
                state_root=self.root, session_date=SESSION_DATE,
                clock=lambda: self.now, source_revision="a" * 40,
            )
        capture._run_capture_attempt(
            credentials_loader=Mock(side_effect=AssertionError("no retry")),
            state_root=self.root, session_date=SESSION_DATE,
            clock=lambda: self.now, source_revision="b" * 40,
        )
        self.assertEqual("a" * 40, self.receipt()["source_revision"])

    def test_legacy_artifact_never_stamped_with_current_source_revision(self):
        capture.publish_cohort_capture(capture.freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF,
        ), self.root)
        capture._run_capture_attempt(
            credentials_loader=Mock(side_effect=AssertionError("no retry")),
            state_root=self.root, session_date=SESSION_DATE,
            clock=lambda: self.now, source_revision="b" * 40,
        )
        self.assertEqual("UNKNOWN", self.receipt()["source_revision"])

    def test_receipt_cannot_claim_success_for_an_incomplete_artifact(self):
        first = self.run_capture(Mock(side_effect=OSError("failure")))
        path = capture._attempt_root(self.root, SESSION_DATE) / "outcome.json"
        tampered = capture._attempt_document(
            SESSION_DATE, "CAPTURE_SUCCEEDED", "persistence", self.now, first.artifact_sha256,
        )
        path.write_text(json.dumps(tampered))
        with self.assertRaisesRegex(capture.DynamicCohortCaptureError, "outcome differs"):
            self.receipt()

    def test_windows_file_credentials_still_reject_links_and_ignore_environment(self):
        secret = self.root / "private.env"
        secret.write_text("AAB4_CREDENTIALS_ROTATED=true\nALPACA_API_KEY=fixture-key\nALPACA_SECRET_KEY=fixture-secret\n")
        with patch.dict(os.environ, {"ALPACA_API_KEY": "ambient", "ALPACA_SECRET_KEY": "ambient"}):
            self.assertEqual(("fixture-key", "fixture-secret"), capture.require_rotated_market_data_credentials(secret))
        with patch.object(Path, "is_symlink", return_value=True), \
             self.assertRaises(capture.DynamicCohortCaptureError):
            capture.require_rotated_market_data_credentials(secret)

    def test_render_valid_rotating_projection_passes_only_two_credentials(self):
        layout = projection()
        def contract(*args):
            host._validate_render_secret_projection(**layout)
            return {"render_git_commit": "a" * 40}
        secret = self.root / "paper.env"
        secret.write_text("AAB4_CREDENTIALS_ROTATED=true\nALPACA_API_KEY=fixture-key\nALPACA_SECRET_KEY=fixture-secret\nUNRELATED_SECRET=not-forwarded\n")
        # Inject Linux-consistent descriptor metadata. Windows fstat ctime may
        # differ from lstat creation time; production rejects Windows at host proof.
        metadata = secret.lstat()
        with patch.object(render, "require_render_runtime_contract", side_effect=contract) as proof, \
             patch.object(render, "_require_secret_boundary", side_effect=contract), \
             patch.object(render, "RENDER_SECRET_PATH", secret), \
             patch.object(render.os, "fstat", return_value=metadata), \
             patch.object(render, "_run_capture_attempt", side_effect=lambda **kwargs: kwargs["credentials_loader"]()) as run:
            credentials = render.run_render_provider_capture(session_date=SESSION_DATE)
        self.assertEqual(("fixture-key", "fixture-secret"), credentials)
        proof.assert_called_once_with(host.RENDER_STATE_ROOT)
        self.assertEqual(host.RENDER_STATE_ROOT, run.call_args.kwargs["state_root"])
        self.assertEqual("a" * 40, run.call_args.kwargs["source_revision"])
        self.assertNotIn("UNRELATED_SECRET", repr(run.call_args))

    def test_render_malicious_projection_rejects_before_credential_read(self):
        for field, value in (("data_link_target", "../escape"),
                             ("secret_link_target", "wrong.env"),
                             ("resolved_layout_exact", False),
                             ("readable", False)):
            with self.subTest(field=field):
                layout = projection()
                layout[field] = value
                with patch.object(render, "require_render_runtime_contract",
                                  side_effect=lambda *args: host._validate_render_secret_projection(**layout)), \
                     patch.object(render, "_render_market_data_credentials") as read, \
                     self.assertRaises(host.RenderHostContractError):
                    render.run_render_provider_capture(session_date=SESSION_DATE)
                read.assert_not_called()

    def test_render_rotated_projection_change_during_read_is_rejected(self):
        secret = self.root / "paper.env"
        secret.write_text("AAB4_CREDENTIALS_ROTATED=true\nALPACA_API_KEY=fixture-key\nALPACA_SECRET_KEY=fixture-secret\n")
        metadata = secret.lstat()
        calls = 0
        def boundary(*args):
            nonlocal calls
            calls += 1
            if calls == 2:
                secret.write_text("changed-generation")
        with patch.object(render, "_require_secret_boundary", side_effect=boundary), \
             patch.object(render, "RENDER_SECRET_PATH", secret), \
             patch.object(render.os, "fstat", return_value=metadata), \
             self.assertRaises(host.RenderHostContractError):
            render._render_market_data_credentials()
        self.assertEqual(2, calls)

    def test_render_descriptor_swap_before_and_during_read_is_rejected(self):
        secret = self.root / "paper.env"
        secret.write_text("AAB4_CREDENTIALS_ROTATED=true\nALPACA_API_KEY=fixture-key\nALPACA_SECRET_KEY=fixture-secret\n")
        metadata = secret.lstat()
        changed = Mock(**{
            name: getattr(metadata, name) for name in (
                "st_dev", "st_ino", "st_mode", "st_uid", "st_gid", "st_nlink",
                "st_size", "st_mtime_ns", "st_ctime_ns",
            )
        })
        changed.st_ino += 1
        for observed in ([changed], [metadata, changed]):
            with self.subTest(phase="open" if len(observed) == 1 else "read"), \
                 patch.object(render, "_require_secret_boundary"), \
                 patch.object(render, "RENDER_SECRET_PATH", secret), \
                 patch.object(render.os, "fstat", side_effect=observed), \
                 self.assertRaises(host.RenderHostContractError):
                render._render_market_data_credentials()

    def test_render_oversized_credential_rejected_before_provider_work(self):
        secret = self.root / "paper.env"
        secret.write_text("AAB4_CREDENTIALS_ROTATED=true\nALPACA_API_KEY=" + "a" * 4097 + "\nALPACA_SECRET_KEY=fixture-secret\n")
        metadata = secret.lstat()
        with patch.object(render, "_require_secret_boundary"), \
             patch.object(render, "RENDER_SECRET_PATH", secret), \
             patch.object(render.os, "fstat", return_value=metadata), \
             self.assertRaisesRegex(host.RenderHostContractError, "credential bounds"):
            render._render_market_data_credentials()

    def test_render_invalid_source_proof_rejects_before_credentials_or_capture(self):
        with patch.object(render, "require_render_runtime_contract", return_value={"render_git_commit": "UNKNOWN"}), \
             patch.object(render, "_run_capture_attempt") as run, \
             self.assertRaisesRegex(host.RenderHostContractError, "source revision"):
            render.run_render_provider_capture(session_date=SESSION_DATE)
        run.assert_not_called()

    def test_render_secret_override_and_unconfirmed_rotation_fail_closed(self):
        for text in (
            "AAB4_CREDENTIALS_ROTATED=false\nALPACA_API_KEY=fixture-key\nALPACA_SECRET_KEY=fixture-secret\n",
            "AAB4_CREDENTIALS_ROTATED=true\nALPACA_API_BASE_URL=ignored\nALPACA_API_KEY=fixture-key\nALPACA_SECRET_KEY=fixture-secret\n",
        ):
            with self.subTest(text=text):
                secret = self.root / "paper.env"
                secret.write_text(text)
                metadata = secret.lstat()
                with patch.object(render, "_require_secret_boundary"), \
                     patch.object(render, "RENDER_SECRET_PATH", secret), \
                     patch.object(render.os, "fstat", return_value=metadata), \
                     self.assertRaises((host.RenderHostContractError, capture.DynamicCohortCaptureError)):
                    render._render_market_data_credentials()

    def test_render_cli_has_no_path_override_and_failed_capture_nonzero(self):
        with redirect_stdout(io.StringIO()), patch.object(render, "run_render_provider_capture"), \
             patch.object(render, "load_capture_attempt_status", return_value={"status": "CAPTURE_FAILED"}):
            self.assertEqual(3, render.main(["--session-date", SESSION_DATE.isoformat()]))
        with patch.object(render, "run_render_provider_capture", side_effect=host.RenderHostContractError("fixture-secret")), \
             redirect_stdout(io.StringIO()) as output:
            self.assertEqual(3, render.main(["--session-date", SESSION_DATE.isoformat()]))
        self.assertNotIn("fixture-secret", output.getvalue())
        self.assertEqual("credentials", json.loads(output.getvalue())["stage"])

    def test_render_cli_prefers_recorded_failure_and_sanitizes_unavailable_receipt(self):
        recorded = {
            "status": "REUSED_TERMINAL_FAILURE", "stage": "cutoff",
            "failure_code": "CAPTURE_DEADLINE_EXCEEDED", "source_revision": "a" * 40,
        }
        for response in (recorded, OSError("fixture-secret")):
            with self.subTest(receipt_available=isinstance(response, dict)), \
                 patch.object(render, "run_render_provider_capture", side_effect=capture._CaptureStageError("cutoff")), \
                 patch.object(render, "load_capture_attempt_status", **(
                     {"return_value": response} if isinstance(response, dict) else {"side_effect": response}
                 )), redirect_stdout(io.StringIO()) as output:
                self.assertEqual(3, render.main(["--session-date", SESSION_DATE.isoformat()]))
            emitted = json.loads(output.getvalue())
            self.assertEqual("cutoff", emitted["stage"])
            self.assertNotIn("fixture-secret", output.getvalue())
            if isinstance(response, dict):
                self.assertEqual(recorded, emitted)

    def test_render_fallback_diagnostics_have_allowlisted_codes_without_claiming_receipts(self):
        failures = [
            (host.RenderHostContractError("fixture-secret"), "credentials"),
            (RuntimeError("fixture-secret"), "unexpected"),
            *((capture._CaptureStageError(stage), stage) for stage in capture.CAPTURE_STAGES),
        ]
        for failure, stage in failures:
            with self.subTest(stage=stage, error=type(failure).__name__), \
                 patch.object(render, "run_render_provider_capture", side_effect=failure), \
                 patch.object(render, "load_capture_attempt_status", side_effect=OSError("fixture-secret")), \
                 redirect_stdout(io.StringIO()) as output:
                self.assertEqual(3, render.main(["--session-date", SESSION_DATE.isoformat()]))
            emitted = json.loads(output.getvalue())
            self.assertEqual("dynamic-cohort-capture-diagnostic-v1", emitted["schema_version"])
            self.assertEqual(stage, emitted["stage"])
            self.assertEqual(f"CAPTURE_{stage.upper()}_FAILED", emitted["failure_code"])
            self.assertIn(emitted["failure_code"], capture._ATTEMPT_FAILURE_CODES)
            self.assertIs(False, emitted["receipt_persisted"])
            self.assertNotIn("fixture-secret", output.getvalue())

    def test_render_host_validation_failure_never_creates_capture_attempt(self):
        with patch.object(render, "require_render_runtime_contract", side_effect=host.RenderHostContractError("fixture-secret")), \
             patch.object(render, "RENDER_STATE_ROOT", self.root), \
             patch.object(render, "_render_market_data_credentials") as credentials, \
             redirect_stdout(io.StringIO()) as output:
            self.assertEqual(3, render.main(["--session-date", SESSION_DATE.isoformat()]))
        credentials.assert_not_called()
        self.assertEqual("NOT_ATTEMPTED", capture.load_capture_attempt_status(self.root, SESSION_DATE)["status"])
        self.assertIs(False, json.loads(output.getvalue())["receipt_persisted"])

    def test_render_cli_rejects_arbitrary_state_path(self):
        from contextlib import redirect_stderr
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as stopped:
            render.main(["--session-date", SESSION_DATE.isoformat(), "--state-root", str(self.root)])
        self.assertEqual(2, stopped.exception.code)


if __name__ == "__main__":
    unittest.main()
