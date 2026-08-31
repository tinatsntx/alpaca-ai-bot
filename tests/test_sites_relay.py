from __future__ import annotations

from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from alpaca_bot.brain_operator import seal_operator_document
from alpaca_bot.draft_approvals import EXPECTED_AUTHORITY
from alpaca_bot.sites_relay import (
    RELAY_SCHEMA,
    SITES_RELAY_ENDPOINT,
    STATUS_SCHEMA,
    SitesRelayClient,
    SitesRelayError,
    SitesRelaySupervisor,
    build_status_document,
)
from alpaca_bot.render_worker import PhaseProcess, ScheduledPhase


T0 = datetime(2026, 8, 27, 14, 30, tzinfo=UTC)
TOKEN = "A" * 64
BYPASS_TOKEN = "B" * 64


class _State:
    def __init__(self, payload: dict[str, object]) -> None:
        self.payload = payload

    def sanitized(self) -> dict[str, object]:
        return self.payload


def _operator_payload() -> dict[str, object]:
    return {
        "dashboard_refresh": {
            "status": "LIVE_LOCAL_SNAPSHOT",
            "observed_at_utc": "2026-08-27T14:30:00Z",
            "error_type": None,
        },
        "operator_view": {
            "safety": {"status": "READY", "orders_submitted": 1},
            "market": {
                "feed": "IEX",
                "feed_status": "AUTHORITATIVE",
                "stream_status": "CONNECTED",
                "freshness_status": "FRESH",
            },
            "scheduler": {"status": "AVAILABLE", "job_count": 6},
            "autonomy": {
                "state": "ACTIVE",
                "control_plane": "ACTIVE",
                "paper_order_authority": "BOUNDED_PAPER_ONLY",
                "session_display": "SCANNING — 3 symbols remaining",
            },
            "reconciliation": {
                "status": "FLAT",
                "owned_open_orders": 0,
                "owned_positions": 0,
            },
        }
    }


def _draft_payload() -> dict[str, object]:
    material: dict[str, object] = {
        "schema_version": "framework-change-draft-v1",
        "draft_id": "draft-20260827-relay",
        "created_at_utc": "2026-08-27T05:00:00Z",
        "summary": "Review one shadow-only research improvement",
        "diff": (
            "diff --git a/docs/OPERATIONS_RUNBOOK.md b/docs/OPERATIONS_RUNBOOK.md\n"
            "index 1111111..2222222 100644\n"
            "--- a/docs/OPERATIONS_RUNBOOK.md\n"
            "+++ b/docs/OPERATIONS_RUNBOOK.md\n"
            "@@ -1 +1 @@\n-old\n+new\n"
        ),
        "tests_run_transcript": [
            {
                "command": "python -m unittest discover -s tests -v",
                "exit_code": 0,
                "output_sha256": hashlib.sha256(b"tests passed").hexdigest(),
                "output_tail": "tests passed",
            }
        ],
        "amendment_prep": {
            "proposed_revision": "r25",
            "predecessor_manifest_sha256": "1" * 64,
            "candidate_manifest_sha256": "2" * 64,
            "authority_changes_declared": True,
        },
        "authority": dict(EXPECTED_AUTHORITY),
    }
    return seal_operator_document(material)


class StatusProjectionTests(unittest.TestCase):
    def test_status_contract_is_exactly_paper_only_and_detailed(self) -> None:
        with patch(
            "alpaca_bot.sites_relay.build_live_state",
            return_value=_State(_operator_payload()),
        ):
            document = build_status_document(
                Path("unused"),
                now=T0,
                runtime_evidence={"active_phase": "session", "watchdog_active": False},
            )

        self.assertEqual(STATUS_SCHEMA, document["schema_version"])
        self.assertTrue(document["worker_active"])
        self.assertTrue(document["current_session_active"])
        self.assertEqual("BOUNDED_PAPER_ONLY", document["paper_order_authority"])
        self.assertIsNone(document["orders_submitted"])
        self.assertEqual("NOT_VERIFIED", document["orders_evidence"]["status"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", document["live_money"])
        self.assertIn("scheduler", document["operator_view"])
        self.assertNotIn("orders_submitted", document["operator_view"]["safety"])
        self.assertEqual(
            "NOT VERIFIED FOR CURRENT SESSION",
            document["last_reconciliation"],
        )
        self.assertLessEqual(len(json.dumps(document).encode()), 96 * 1024)

    def test_status_projection_removes_sensitive_keys_and_values(self) -> None:
        payload = _operator_payload()
        operator = payload["operator_view"]
        assert isinstance(operator, dict)
        operator["research"] = {
            "api_key": "must-not-leave",
            "access_token": "also-must-not-leave",
            "private_key": "private-must-not-leave",
            "source": "https://" + "name:" + "password@" + "example.test/path",
            "detail": "Bear" + "er " + "never-send-this-long-value",
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            encoded = json.dumps(build_status_document(Path("unused"), now=T0))
        self.assertNotIn("api_key", encoded)
        self.assertNotIn("must-not-leave", encoded)
        self.assertNotIn("access_token", encoded)
        self.assertNotIn("private_key", encoded)
        self.assertNotIn("password@example", encoded)
        self.assertNotIn("never-send", encoded)

    def test_static_or_unknown_order_count_is_not_reported_as_today(self) -> None:
        payload = _operator_payload()
        operator = payload["operator_view"]
        assert isinstance(operator, dict)
        safety = operator["safety"]
        assert isinstance(safety, dict)
        safety["orders_submitted"] = None
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=T0)
        self.assertIsNone(document["orders_submitted"])
        self.assertEqual("NOT_VERIFIED", document["orders_evidence"]["status"])

    def test_today_hash_verified_session_receipt_can_report_order_count(self) -> None:
        payload = _operator_payload()
        receipt = {
            "phase": "session",
            "observed_at_utc": "2026-08-27T14:29:00Z",
            "orders_submitted": 1,
        }
        receipt["receipt_sha256"] = hashlib.sha256(
            json.dumps(
                receipt,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            ).encode()
        ).hexdigest()
        payload["autonomy"] = {
            "phase_work": {
                "integrity_ok": True,
                "latest_receipts_by_phase": {
                    "session": receipt
                },
            }
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=T0)
        self.assertEqual(1, document["orders_submitted"])
        self.assertEqual(
            "TRUSTED_TODAY_SESSION_RECEIPT",
            document["orders_evidence"]["status"],
        )

    def test_degraded_local_refresh_cannot_be_relabelled_green(self) -> None:
        payload = _operator_payload()
        refresh = payload["dashboard_refresh"]
        assert isinstance(refresh, dict)
        refresh["status"] = "DEGRADED_LAST_COMPLETE_SNAPSHOT"
        refresh["error_type"] = "OSError"
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=T0)
        self.assertNotEqual("GREEN", document["overall_status"])
        self.assertFalse(document["current_session_active"])

    def test_running_session_uses_live_phase_evidence_not_old_receipt_text(self) -> None:
        payload = _operator_payload()
        operator = payload["operator_view"]
        assert isinstance(operator, dict)
        autonomy = operator["autonomy"]
        assert isinstance(autonomy, dict)
        autonomy["session_display"] = "NOT_RUN"
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(
                Path("unused"), now=T0, runtime_evidence={"active_phase": "session"}
            )
        self.assertTrue(document["current_session_active"])
        self.assertIn("SESSION ACTIVE", document["session_phase"])

    def test_watchdog_owned_session_requires_published_active_lease_proof(self) -> None:
        payload = _operator_payload()
        payload["autonomy"] = {
            "full_autonomy": {"current_session_active": True}
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state",
            return_value=_State(payload),
        ):
            document = build_status_document(
                Path("unused"),
                now=T0,
                runtime_evidence={"active_phase": None, "watchdog_active": True},
            )

        self.assertTrue(document["current_session_active"])
        self.assertEqual(
            "SESSION ACTIVE — watchdog recovery process running",
            document["session_phase"],
        )
        self.assertEqual("BOUNDED_PAPER_ONLY", document["paper_order_authority"])

    def test_watchdog_process_alone_cannot_claim_an_active_session(self) -> None:
        with patch(
            "alpaca_bot.sites_relay.build_live_state",
            return_value=_State(_operator_payload()),
        ):
            document = build_status_document(
                Path("unused"),
                now=T0,
                runtime_evidence={"active_phase": None, "watchdog_active": True},
            )

        self.assertFalse(document["current_session_active"])

    def test_stale_running_nightly_job_is_not_relabelled_as_completed(self) -> None:
        payload = _operator_payload()
        operator = payload["operator_view"]
        assert isinstance(operator, dict)
        operator["scheduler"] = {
            "jobs": [
                {
                    "job_name": "autonomy_nightly_r2_active",
                    "status": "RUNNING",
                    "scheduled_for_utc": "2026-08-26T23:00:00Z",
                    "started_at_utc": "2026-08-26T23:01:00Z",
                    "finished_at_utc": None,
                }
            ]
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=T0)
        overnight = document["overnight_workflow"]
        self.assertEqual("INTERRUPTED_STALE", overnight["status"])
        self.assertFalse(overnight["workflow_completed"])
        self.assertEqual("STALE_RUNNING_NIGHTLY_JOB", overnight["reason_code"])

    def test_completed_nightly_job_is_explicitly_eligible_for_empty_queue_claim(self) -> None:
        payload = _operator_payload()
        operator = payload["operator_view"]
        assert isinstance(operator, dict)
        operator["scheduler"] = {
            "jobs": [
                {
                    "job_name": "autonomy_nightly_r2_active",
                    "status": "COMPLETED",
                    "scheduled_for_utc": "2026-08-26T23:00:00Z",
                    "started_at_utc": "2026-08-26T23:01:00Z",
                    "finished_at_utc": "2026-08-26T23:08:00Z",
                    "reason_code": "NIGHTLY_WORK_COMPLETED",
                }
            ]
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=T0)
        overnight = document["overnight_workflow"]
        self.assertEqual("COMPLETED", overnight["status"])
        self.assertTrue(overnight["workflow_completed"])

    def test_active_nightly_process_overrides_stale_scheduler_text(self) -> None:
        with patch(
            "alpaca_bot.sites_relay.build_live_state",
            return_value=_State(_operator_payload()),
        ):
            document = build_status_document(
                Path("unused"),
                now=T0,
                runtime_evidence={"active_phase": "nightly"},
            )
        overnight = document["overnight_workflow"]
        self.assertEqual("RUNNING", overnight["status"])
        self.assertFalse(overnight["workflow_completed"])


class ClientTests(unittest.TestCase):
    def test_client_builds_exact_envelope_and_accepts_duplicate(self) -> None:
        calls: list[tuple[bytes, str, str, float]] = []

        def transport(
            body: bytes,
            token: str,
            bypass_token: str,
            timeout: float,
        ) -> tuple[int, bytes]:
            calls.append((body, token, bypass_token, timeout))
            envelope = json.loads(body)
            response = {
                "content_sha256": envelope["content_sha256"],
                "disposition": "duplicate",
            }
            return 200, json.dumps(response).encode()

        content = json.dumps({"schema_version": STATUS_SCHEMA}, sort_keys=True)
        digest = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=transport).post(
            kind="status",
            observed_at="2026-08-27T14:30:00Z",
            content_json=content,
        )
        envelope = json.loads(calls[0][0])
        self.assertEqual(
            {
                "schema_version",
                "kind",
                "observed_at",
                "content_sha256",
                "content_json",
            },
            set(envelope),
        )
        self.assertEqual(RELAY_SCHEMA, envelope["schema_version"])
        self.assertEqual(hashlib.sha256(content.encode()).hexdigest(), digest)
        self.assertEqual(TOKEN, calls[0][1])
        self.assertEqual(BYPASS_TOKEN, calls[0][2])
        self.assertEqual(
            "https://alpaca-operator-dashboard.tinatsntx.chatgpt.site/api/relay",
            SITES_RELAY_ENDPOINT,
        )

    def test_invalid_token_fails_without_transport(self) -> None:
        with self.assertRaises(SitesRelayError):
            SitesRelayClient("short", BYPASS_TOKEN)
        with self.assertRaises(SitesRelayError):
            SitesRelayClient(TOKEN, "short")

    def test_malformed_or_wrong_acknowledgement_fails_closed(self) -> None:
        content = json.dumps({"schema_version": STATUS_SCHEMA}, sort_keys=True)
        for response in (
            b"not-json",
            b'{"content_sha256":"wrong","disposition":"inserted"}',
            b'{"content_sha256":"' + hashlib.sha256(content.encode()).hexdigest().encode() + b'","disposition":"unknown"}',
        ):
            with self.subTest(response=response):
                client = SitesRelayClient(
                    TOKEN,
                    BYPASS_TOKEN,
                    transport=lambda *_args, response=response: (201, response),
                )
                with self.assertRaises(SitesRelayError):
                    client.post(
                        kind="status",
                        observed_at="2026-08-27T14:30:00Z",
                        content_json=content,
                    )


class SupervisorTests(unittest.TestCase):
    def test_missing_token_disables_without_starting_thread(self) -> None:
        events: list[tuple[str, dict[str, object]]] = []
        relay = SitesRelaySupervisor(
            state_root=Path("unused"),
            event_sink=lambda event, **fields: events.append((event, fields)),
            token=None,
            bypass_token=None,
        )
        with patch.dict("os.environ", {}, clear=True):
            self.assertFalse(relay.start())
        self.assertIsNone(relay.thread)
        self.assertEqual("AAB4_SITES_RELAY_DISABLED", events[0][0])

    def test_valid_draft_raw_bytes_are_relayed_without_mutation(self) -> None:
        calls: list[dict[str, object]] = []

        def transport(
            body: bytes, _token: str, _bypass_token: str, _timeout: float
        ) -> tuple[int, bytes]:
            envelope = json.loads(body)
            calls.append(envelope)
            response = {
                "content_sha256": envelope["content_sha256"],
                "disposition": "inserted",
            }
            return 201, json.dumps(response).encode()

        with tempfile.TemporaryDirectory() as directory:
            state_root = Path(directory)
            raw = (json.dumps(_draft_payload(), sort_keys=True) + "\n").encode()
            drafts = state_root / "brain" / "drafts"
            drafts.mkdir(parents=True)
            path = drafts / f"{hashlib.sha256(raw).hexdigest()}.json"
            path.write_bytes(raw)
            relay = SitesRelaySupervisor(
                state_root=state_root,
                event_sink=lambda *_args, **_kwargs: None,
                token=TOKEN,
                bypass_token=BYPASS_TOKEN,
                transport=transport,
            )
            relay._client = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=transport)
            with patch(
                "alpaca_bot.sites_relay.build_live_state",
                return_value=_State(_operator_payload()),
            ):
                status_ok, drafts_sent = relay.relay_once(now=T0)

        self.assertTrue(status_ok)
        self.assertEqual(1, drafts_sent)
        draft_envelope = next(item for item in calls if item["kind"] == "draft")
        self.assertEqual(raw.decode(), draft_envelope["content_json"])
        self.assertEqual(hashlib.sha256(raw).hexdigest(), draft_envelope["content_sha256"])

    def test_status_projection_failure_does_not_block_valid_draft(self) -> None:
        calls: list[dict[str, object]] = []

        def transport(
            body: bytes, _token: str, _bypass_token: str, _timeout: float
        ) -> tuple[int, bytes]:
            envelope = json.loads(body)
            calls.append(envelope)
            return 201, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "disposition": "inserted",
                }
            ).encode()

        with tempfile.TemporaryDirectory() as directory:
            state_root = Path(directory)
            raw = (json.dumps(_draft_payload(), sort_keys=True) + "\n").encode()
            drafts = state_root / "brain" / "drafts"
            drafts.mkdir(parents=True)
            (drafts / f"{hashlib.sha256(raw).hexdigest()}.json").write_bytes(raw)
            relay = SitesRelaySupervisor(
                state_root=state_root,
                event_sink=lambda *_args, **_kwargs: None,
                token=TOKEN,
                bypass_token=BYPASS_TOKEN,
                transport=transport,
            )
            relay._client = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=transport)
            with patch(
                "alpaca_bot.sites_relay.build_status_document",
                side_effect=SitesRelayError("unknown order count"),
            ):
                status_ok, drafts_sent = relay.relay_once(now=T0)
        self.assertFalse(status_ok)
        self.assertEqual(1, drafts_sent)
        self.assertEqual(["draft"], [call["kind"] for call in calls])

    def test_credential_shaped_draft_is_not_transmitted(self) -> None:
        calls: list[dict[str, object]] = []

        def transport(
            body: bytes, _token: str, _bypass_token: str, _timeout: float
        ) -> tuple[int, bytes]:
            envelope = json.loads(body)
            calls.append(envelope)
            return 201, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "disposition": "inserted",
                }
            ).encode()

        payload = _draft_payload()
        payload["diff"] = (
            str(payload["diff"])
            + "\n+Authori"
            + "zation: Bear"
            + "er abcdefghijklmnopqrstuvwxyz\n"
        )
        payload.pop("integrity")
        payload = seal_operator_document(payload)
        with tempfile.TemporaryDirectory() as directory:
            state_root = Path(directory)
            raw = (json.dumps(payload, sort_keys=True) + "\n").encode()
            drafts = state_root / "brain" / "drafts"
            drafts.mkdir(parents=True)
            (drafts / f"{hashlib.sha256(raw).hexdigest()}.json").write_bytes(raw)
            relay = SitesRelaySupervisor(
                state_root=state_root,
                token=TOKEN,
                bypass_token=BYPASS_TOKEN,
                transport=transport,
            )
            relay._client = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=transport)
            with patch(
                "alpaca_bot.sites_relay.build_live_state",
                return_value=_State(_operator_payload()),
            ):
                status_ok, drafts_sent = relay.relay_once(now=T0)
        self.assertTrue(status_ok)
        self.assertEqual(0, drafts_sent)
        self.assertEqual(["status"], [call["kind"] for call in calls])

    def test_transport_failure_is_dashboard_only_and_never_leaks_token(self) -> None:
        events: list[tuple[str, dict[str, object]]] = []

        def transport(
            _body: bytes, _token: str, _bypass_token: str, _timeout: float
        ) -> tuple[int, bytes]:
            raise OSError(TOKEN)

        relay = SitesRelaySupervisor(
            state_root=Path("unused"),
            event_sink=lambda event, **fields: events.append((event, fields)),
            token=TOKEN,
            bypass_token=BYPASS_TOKEN,
            transport=transport,
        )
        relay._client = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=transport)
        relay._stop = threading.Event()
        with patch(
            "alpaca_bot.sites_relay.build_live_state",
            return_value=_State(_operator_payload()),
        ), patch.object(relay._stop, "wait", return_value=False):
            status_ok, drafts_sent = relay.relay_once(now=T0)
        self.assertFalse(status_ok)
        self.assertEqual(0, drafts_sent)
        self.assertNotIn(TOKEN, json.dumps(events))
        self.assertTrue(all(fields["trading_session_affected"] is False for _, fields in events))

    def test_transient_response_retries_but_permanent_rejection_does_not(self) -> None:
        content = json.dumps({"schema_version": STATUS_SCHEMA})
        responses = [503, 429, 201]
        calls = 0

        def transient(
            body: bytes, _token: str, _bypass_token: str, _timeout: float
        ) -> tuple[int, bytes]:
            nonlocal calls
            calls += 1
            status = responses.pop(0)
            envelope = json.loads(body)
            return status, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "disposition": "inserted",
                }
            ).encode()

        relay = SitesRelaySupervisor(
            token=TOKEN, bypass_token=BYPASS_TOKEN, transport=transient
        )
        relay._client = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=transient)
        with patch.object(relay._stop, "wait", return_value=False):
            self.assertTrue(
                relay._post_with_retry(
                    kind="status",
                    observed_at="2026-08-27T14:30:00Z",
                    content_json=content,
                )
            )
        self.assertEqual(3, calls)

        permanent_calls = 0

        def permanent(
            _body: bytes, _token: str, _bypass_token: str, _timeout: float
        ) -> tuple[int, bytes]:
            nonlocal permanent_calls
            permanent_calls += 1
            return 400, b'{}'

        relay._client = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=permanent)
        self.assertFalse(
            relay._post_with_retry(
                kind="status",
                observed_at="2026-08-27T14:30:00Z",
                content_json=content,
            )
        )
        self.assertEqual(1, permanent_calls)

    def test_acknowledged_draft_is_not_reposted_in_same_process(self) -> None:
        calls: list[dict[str, object]] = []

        def transport(
            body: bytes, _token: str, _bypass_token: str, _timeout: float
        ) -> tuple[int, bytes]:
            envelope = json.loads(body)
            calls.append(envelope)
            return 201, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "disposition": "inserted",
                }
            ).encode()

        with tempfile.TemporaryDirectory() as directory:
            state_root = Path(directory)
            raw = (json.dumps(_draft_payload(), sort_keys=True) + "\n").encode()
            drafts = state_root / "brain" / "drafts"
            drafts.mkdir(parents=True)
            (drafts / f"{hashlib.sha256(raw).hexdigest()}.json").write_bytes(raw)
            relay = SitesRelaySupervisor(
                state_root=state_root,
                token=TOKEN,
                bypass_token=BYPASS_TOKEN,
                transport=transport,
            )
            relay._client = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=transport)
            with patch(
                "alpaca_bot.sites_relay.build_live_state",
                return_value=_State(_operator_payload()),
            ):
                relay.relay_once(now=T0)
                relay.relay_once(now=T0)
        self.assertEqual(2, sum(item["kind"] == "status" for item in calls))
        self.assertEqual(1, sum(item["kind"] == "draft" for item in calls))


class WorkerIsolationTests(unittest.TestCase):
    def test_phase_child_never_inherits_sites_relay_token(self) -> None:
        process = Mock(returncode=0)
        process.poll.return_value = 0
        item = ScheduledPhase("watchdog", T0)
        with patch.dict(
            os.environ,
            {
                "AAB4_SITES_RELAY_TOKEN": TOKEN,
                "AAB4_SITES_BYPASS_TOKEN": BYPASS_TOKEN,
            },
        ), patch(
            "alpaca_bot.render_worker.subprocess.Popen", return_value=process
        ) as popen:
            self.assertEqual(0, PhaseProcess().run(item, threading.Event()))
        child_environment = popen.call_args.kwargs["env"]
        self.assertNotIn("AAB4_SITES_RELAY_TOKEN", child_environment)
        self.assertNotIn("AAB4_SITES_BYPASS_TOKEN", child_environment)


if __name__ == "__main__":
    unittest.main()
