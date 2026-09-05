from __future__ import annotations

from io import BytesIO
from datetime import UTC, datetime, timedelta
import base64
import hashlib
import hmac
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import MagicMock, Mock, patch
from urllib.error import HTTPError

import alpaca_bot.sites_relay as sites_relay_module
from alpaca_bot import autonomy_runtime
from alpaca_bot.autonomy import AutonomyState
from alpaca_bot.brain_operator import seal_operator_document
from alpaca_bot.draft_approvals import EXPECTED_AUTHORITY
from alpaca_bot.sites_relay import (
    RELAY_SCHEMA,
    SITES_RELAY_ENDPOINT,
    STATUS_SCHEMA,
    SitesRelayClient,
    SitesRelayError,
    SitesRelayResponseError,
    SitesRelaySupervisor,
    build_status_document,
)
from alpaca_bot.render_worker import PhaseProcess, ScheduledPhase


T0 = datetime(2026, 8, 27, 14, 30, tzinfo=UTC)
NIGHT_T0 = datetime(2026, 8, 27, 0, 30, tzinfo=UTC)
NIGHT_STALE_T0 = datetime(2026, 8, 27, 7, 30, tzinfo=UTC)
TOKEN = "A" * 64
BYPASS_TOKEN = "B" * 64


def signing_key_fixture() -> str:
    """Build deterministic 256-bit URL-safe test material at runtime."""

    return base64.urlsafe_b64encode(bytes(range(32))).rstrip(b"=").decode("ascii")


SIGNING_KEY = signing_key_fixture()


class _State:
    def __init__(self, payload: dict[str, object]) -> None:
        self.payload = payload

    def sanitized(self) -> dict[str, object]:
        return self.payload


def _trusted_session_receipt(
    *,
    status: str = "TRUSTED_SESSION_NO_TRADE",
    reason_code: str = "NO_QUALIFYING_BREAKOUT",
    orders_submitted: int | None = None,
    workflow: str | None = None,
) -> dict[str, object]:
    """Build the exact receipt shape emitted by the trusted phase runtime."""

    return autonomy_runtime.TrustedPhaseResult(
        phase="session",
        status=status,
        reason_code=reason_code,
        observed_at_utc=T0 - timedelta(minutes=1),
        source_state=AutonomyState.NO_NEW_ENTRIES,
        orders_submitted=orders_submitted,
        workflow=workflow,
    ).receipt


def _reseal_receipt(receipt: dict[str, object]) -> dict[str, object]:
    material = dict(receipt)
    material.pop("receipt_sha256", None)
    return {**material, "receipt_sha256": autonomy_runtime._sha256(material)}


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
        },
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


def _nightly_job(*, result: object = None) -> dict[str, object]:
    job: dict[str, object] = {
        "job_name": "autonomy_nightly_r2_active",
        "status": "completed",
        "scheduled_for_utc": "2026-08-27T00:00:00Z",
        "started_at_utc": "2026-08-27T00:01:00Z",
        "finished_at_utc": "2026-08-27T00:08:00Z",
    }
    if result is not None:
        job["result"] = result
    return job


def _trusted_scheduler_payload(result: object = None) -> dict[str, object]:
    payload = _operator_payload()
    payload["scheduler"] = {
        "status": "AVAILABLE",
        "jobs": [_nightly_job(result=result)],
    }
    return payload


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
        self.assertFalse(document["worker_active"])
        self.assertEqual("INACTIVE", document["worker_lease"]["status"])
        self.assertTrue(document["current_session_active"])
        self.assertEqual("BOUNDED_PAPER_ONLY", document["paper_order_authority"])
        self.assertIsNone(document["orders_submitted"])
        self.assertEqual("NOT_VERIFIED", document["orders_evidence"]["status"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", document["live_money"])
        self.assertEqual(
            "AWAITING_OPERATOR_RECEIPT", document["cloud_operator"]["status"]
        )
        self.assertEqual("NOT_REPORTED", document["cloud_operator"]["model_run_status"])
        self.assertFalse(document["cloud_operator"]["model_ran"])
        self.assertEqual(
            "UNVERIFIED", document["autonomy_progression"]["verification_status"]
        )
        strategy_lab = document["strategy_lab"]
        self.assertTrue(strategy_lab["report_only"])
        self.assertEqual("NO_TRADE", strategy_lab["rollback_target"])
        authority = strategy_lab["authority"]
        self.assertEqual("NONE", authority["git_write"])
        self.assertEqual("NONE", authority["orders"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])
        self.assertIn("scheduler", document["operator_view"])
        self.assertNotIn("orders_submitted", document["operator_view"]["safety"])
        self.assertEqual(
            "NOT VERIFIED FOR CURRENT SESSION",
            document["last_reconciliation"],
        )
        self.assertLessEqual(len(json.dumps(document).encode()), 96 * 1024)

    def test_worker_active_requires_fresh_lease_and_scheduler_heartbeat(self) -> None:
        payload = _operator_payload()
        payload["autonomy"] = {
            "scheduler_heartbeat": {
                "fresh": True,
                "observed_at_utc": "2026-08-27T14:29:30Z",
            },
            "scheduler_executor_worker": {
                "status": "ACTIVE_SESSION_WORKER",
                "active": True,
                "heartbeat_at_utc": "2026-08-27T14:29:45Z",
                "expires_at_utc": "2026-08-27T14:31:00Z",
            },
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=T0)

        self.assertTrue(document["worker_active"])
        self.assertEqual("FRESH", document["worker_lease"]["status"])

        raw_autonomy = payload["autonomy"]
        assert isinstance(raw_autonomy, dict)
        worker = raw_autonomy["scheduler_executor_worker"]
        assert isinstance(worker, dict)
        worker["expires_at_utc"] = "2026-08-27T14:29:59Z"
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            stale = build_status_document(Path("unused"), now=T0)
        self.assertFalse(stale["worker_active"])
        self.assertEqual("STALE_OR_INVALID", stale["worker_lease"]["status"])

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
            "identifier_assignment": "broker[order][id]=BO123",
            "quoted_identifier_assignment": 'account["id"]=ABC123',
            "whitespace_secret": "apiKey sk-test",
            "newline_identifier": "Account ID\nNEWLINE-ABC",
            "windows_path": r"C:\Users\operator\runtime.json",
            "unc_path": r"\\server\share\runtime.json",
            "posix_path": "/var/lib/aab4/autonomy.sqlite3",
            "custom_posix_path": "/custom/runtime/operator.json",
            "labelled_posix_path": "cwd:/home/operator/runtime.json",
            "labelled_unc_path": "cwd://server/share/runtime.json",
            "file_uri": "file:///tmp/operator-result.json",
            "repo_relative": "alpaca_bot/sites_relay.py",
            "api_route": "/api/operator/claim",
            "git_null": "/dev/null",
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
        self.assertNotIn("BO123", encoded)
        self.assertNotIn("ABC123", encoded)
        self.assertNotIn("sk-test", encoded)
        self.assertNotIn("NEWLINE-ABC", encoded)
        self.assertNotIn("C:\\\\Users", encoded)
        self.assertNotIn("server\\\\share", encoded)
        self.assertNotIn("/var/lib", encoded)
        self.assertNotIn("/custom/runtime", encoded)
        self.assertNotIn("cwd:/home", encoded)
        self.assertNotIn("cwd://server", encoded)
        self.assertNotIn("file:///", encoded)
        self.assertIn("alpaca_bot/sites_relay.py", encoded)
        self.assertIn("/api/operator/claim", encoded)
        self.assertNotIn("/dev/null", encoded)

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
        receipt = _trusted_session_receipt(
            status="TRUSTED_SESSION_COMPLETE",
            reason_code="SESSION_COMPLETE",
            orders_submitted=1,
        )
        payload["autonomy"] = {
            "phase_work": {
                "integrity_ok": True,
                "latest_receipts_by_phase": {"session": receipt},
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

    def test_terminal_receipt_projects_without_order_count_or_reconciliation(self) -> None:
        payload = _operator_payload()
        receipt = _trusted_session_receipt(workflow="session-café")
        with tempfile.TemporaryDirectory() as directory:
            store = autonomy_runtime.PhaseWorkStore(Path(directory) / "phase_work.sqlite3")
            store.append_receipt(receipt)
            payload["autonomy"] = {"phase_work": store.status()}
            with patch(
                "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
            ):
                document = build_status_document(Path("unused"), now=T0)

        self.assertIsNone(document["orders_submitted"])
        self.assertEqual("NOT_VERIFIED", document["orders_evidence"]["status"])
        self.assertEqual(
            {
                "status": "TRUSTED_TODAY_SESSION_RECEIPT",
                "terminal_status": "TRUSTED_SESSION_NO_TRADE",
                "terminal_reason": "NO_QUALIFYING_BREAKOUT",
                "observed_at_utc": "2026-08-27T14:29:00Z",
                "receipt_sha256": receipt["receipt_sha256"],
            },
            document["today_session_receipt"],
        )
        self.assertEqual(
            "SESSION COMPLETE — NO TRADE (HASH-VERIFIED) — NO_QUALIFYING_BREAKOUT",
            document["session_phase"],
        )
        self.assertEqual("NOT VERIFIED FOR CURRENT SESSION", document["last_reconciliation"])

    def test_active_session_overrides_trusted_terminal_receipt_display(self) -> None:
        payload = _operator_payload()
        receipt = _trusted_session_receipt(
            status="TRUSTED_SESSION_COMPLETE", reason_code="SESSION_COMPLETE"
        )
        payload["autonomy"] = {
            "phase_work": {
                "integrity_ok": True,
                "latest_receipts_by_phase": {"session": receipt},
            }
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(
                Path("unused"),
                now=T0,
                runtime_evidence={"active_phase": "session"},
            )

        self.assertEqual(
            "TRUSTED_TODAY_SESSION_RECEIPT",
            document["today_session_receipt"]["status"],
        )
        self.assertEqual("SESSION ACTIVE — phase process running", document["session_phase"])
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            watchdog_document = build_status_document(
                Path("unused"),
                now=T0,
                runtime_evidence={"watchdog_active": True},
            )
        self.assertEqual(
            "SESSION COMPLETE (HASH-VERIFIED) — SESSION_COMPLETE",
            watchdog_document["session_phase"],
        )
        raw_autonomy = payload["autonomy"]
        assert isinstance(raw_autonomy, dict)
        raw_autonomy["full_autonomy"] = {"current_session_active": True}
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            watchdog_owned_document = build_status_document(
                Path("unused"),
                now=T0,
                runtime_evidence={"watchdog_active": True},
            )
        self.assertEqual(
            "SESSION ACTIVE — watchdog recovery process running",
            watchdog_owned_document["session_phase"],
        )

    def test_terminal_receipt_projection_fails_closed_for_invalid_evidence(self) -> None:
        cases = {
            "prior_day": ({"observed_at_utc": "2026-08-26T14:29:00Z"}, None),
            "future": ({"observed_at_utc": "2026-08-27T14:31:00Z"}, None),
            "wrong_phase": ({"phase": "watchdog"}, None),
            "lowercase_status": ({"status": "trusted_session_complete"}, None),
            "missing_schema": ({}, "schema_version"),
            "wrong_schema": ({"schema_version": 2}, None),
            "wrong_producer": ({"producer_id": "UNTRUSTED"}, None),
            "wrong_policy": ({"policy_hash": "0" * 64}, None),
            "wrong_strategy": ({"strategy_id": "OTHER"}, None),
            "wrong_authority": ({"github_runtime_authority": "WRITE"}, None),
            "bad_hash": ({}, None),
            "integrity": ({}, None),
        }
        for name, (update, remove) in cases.items():
            with self.subTest(name=name):
                payload = _operator_payload()
                receipt = _trusted_session_receipt(
                    status="TRUSTED_SESSION_COMPLETE", reason_code="SESSION_COMPLETE"
                )
                receipt.update(update)
                if remove is not None:
                    receipt.pop(remove)
                receipt = _reseal_receipt(receipt)
                if name == "bad_hash":
                    receipt["receipt_sha256"] = "0" * 64
                payload["autonomy"] = {
                    "phase_work": {
                        "integrity_ok": name != "integrity",
                        "latest_receipts_by_phase": {"session": receipt},
                    }
                }
                with patch(
                    "alpaca_bot.sites_relay.build_live_state",
                    return_value=_State(payload),
                ):
                    document = build_status_document(Path("unused"), now=T0)
                self.assertEqual("NOT_VERIFIED", document["today_session_receipt"]["status"])
                self.assertIsNone(document["today_session_receipt"]["terminal_status"])
                self.assertEqual(
                    "SCANNING — 3 symbols remaining", document["session_phase"]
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

    def test_running_session_uses_live_phase_evidence_not_old_receipt_text(
        self,
    ) -> None:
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
        payload["autonomy"] = {"full_autonomy": {"current_session_active": True}}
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
                    "scheduled_for_utc": "2026-08-27T00:00:00Z",
                    "started_at_utc": "2026-08-27T00:01:00Z",
                    "finished_at_utc": None,
                }
            ]
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=NIGHT_STALE_T0)
        overnight = document["overnight_workflow"]
        self.assertEqual("INTERRUPTED_STALE", overnight["status"])
        self.assertFalse(overnight["workflow_completed"])
        self.assertEqual("STALE_RUNNING_NIGHTLY_JOB", overnight["reason_code"])

    def test_completed_nightly_job_is_explicitly_eligible_for_empty_queue_claim(
        self,
    ) -> None:
        payload = _operator_payload()
        operator = payload["operator_view"]
        assert isinstance(operator, dict)
        operator["scheduler"] = {
            "jobs": [
                {
                    "job_name": "autonomy_nightly_r2_active",
                    "status": "COMPLETED",
                    "scheduled_for_utc": "2026-08-27T00:00:00Z",
                    "started_at_utc": "2026-08-27T00:01:00Z",
                    "finished_at_utc": "2026-08-27T00:08:00Z",
                    "reason_code": "NIGHTLY_WORK_COMPLETED",
                }
            ]
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=NIGHT_T0)
        overnight = document["overnight_workflow"]
        self.assertEqual("COMPLETED", overnight["status"])
        self.assertTrue(overnight["workflow_completed"])
        self.assertEqual("NOT_REPORTED", document["research_outcome"]["status"])

    def test_nightly_due_evidence_is_blocked_inputs_not_completed_research(
        self,
    ) -> None:
        payload = _trusted_scheduler_payload(
            {
                "status": "DUE_WORK_PERSISTED",
                "reason_code": "FOUR_SYMBOL_CAPTURE_INCOMPLETE",
                "research_fixture_count": 4,
            }
        )
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=NIGHT_T0)

        self.assertEqual("COMPLETED", document["nightly_scheduler"]["status"])
        outcome = document["research_outcome"]
        self.assertEqual("BLOCKED_INPUTS", outcome["status"])
        self.assertEqual("FOUR_SYMBOL_CAPTURE_INCOMPLETE", outcome["reason_code"])
        self.assertEqual(4, outcome["fixture_count"])

    def test_input_like_reason_cannot_relabel_nominal_completion_as_blocked_inputs(
        self,
    ) -> None:
        payload = _trusted_scheduler_payload(
            {
                "status": "TRUSTED_WORKFLOW_COMPLETED",
                "reason_code": "INPUTS_UNAVAILABLE",
            }
        )
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=NIGHT_T0)

        outcome = document["research_outcome"]
        self.assertEqual("FAILED_SAFE", outcome["status"])
        self.assertEqual("INPUTS_UNAVAILABLE", outcome["reason_code"])

    def test_verified_nightly_no_candidate_partition_is_explicit(self) -> None:
        payload = _trusted_scheduler_payload(
            {
                "status": "NO_ELIGIBLE_CANDIDATES_NO_MODEL_MUTATION",
                "labels_finalized": 0,
                "fixture_count": 4,
                "no_candidate_session_count": 3,
                "rejected_fixture_count": 1,
                "fixture_partition_complete": True,
            }
        )
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=NIGHT_T0)

        outcome = document["research_outcome"]
        self.assertEqual("NO_ELIGIBLE_CANDIDATES", outcome["status"])
        self.assertEqual(0, outcome["labels_finalized"])
        self.assertEqual("VERIFIED_FIXTURE_PARTITION", outcome["evidence_scope"])

    def test_verified_nightly_labels_preserve_counts_without_claiming_model_run(
        self,
    ) -> None:
        payload = _trusted_scheduler_payload(
            {
                "status": "MATURE_MARKET_LABELS_FINALIZED_NO_MODEL_MUTATION",
                "labels_finalized": 2,
                "fixture_count": 4,
                "no_candidate_session_count": 1,
                "rejected_fixture_count": 1,
                "fixture_partition_complete": True,
            }
        )
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=NIGHT_T0)

        outcome = document["research_outcome"]
        self.assertEqual("LABELS_FINALIZED", outcome["status"])
        self.assertEqual(2, outcome["labels_finalized"])
        self.assertEqual(4, outcome["fixture_count"])
        self.assertFalse(document["cloud_operator"]["model_ran"])

    def test_malformed_completed_nightly_result_fails_safe(self) -> None:
        payload = _trusted_scheduler_payload(result=[])
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=NIGHT_T0)

        self.assertEqual("COMPLETED", document["nightly_scheduler"]["status"])
        self.assertEqual("FAILED_SAFE", document["research_outcome"]["status"])
        self.assertEqual(
            "NIGHTLY_RESEARCH_RESULT_MALFORMED",
            document["research_outcome"]["reason_code"],
        )

    def test_active_nightly_process_overrides_stale_scheduler_text(self) -> None:
        payload = _operator_payload()
        operator = payload["operator_view"]
        assert isinstance(operator, dict)
        operator["scheduler"] = {
            "status": "AVAILABLE",
            "jobs": [_nightly_job()],
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state",
            return_value=_State(payload),
        ):
            document = build_status_document(
                Path("unused"),
                now=NIGHT_T0,
                runtime_evidence={"active_phase": "nightly"},
            )
        overnight = document["overnight_workflow"]
        self.assertEqual("RUNNING", overnight["status"])
        self.assertFalse(overnight["workflow_completed"])


class SchedulerProjectionUnitTests(unittest.TestCase):
    """Offline branch coverage for the dashboard-only scheduler projection."""

    def test_scheduler_snapshot_rejects_missing_malformed_and_irrelevant_jobs(
        self,
    ) -> None:
        cases = (
            ({}, {}, "FAILED_SAFE", "NIGHTLY_SCHEDULER_SNAPSHOT_UNAVAILABLE"),
            (
                {"scheduler": {"status": "AVAILABLE"}},
                {},
                "NOT_REPORTED",
                "NO_NIGHTLY_SCHEDULER_JOB_REPORTED",
            ),
            (
                {"scheduler": {"status": "AVAILABLE", "jobs": "not-a-list"}},
                {},
                "FAILED_SAFE",
                "NIGHTLY_SCHEDULER_JOBS_MALFORMED",
            ),
            (
                {
                    "scheduler": {
                        "status": "AVAILABLE",
                        "jobs": [{"job_name": "watchdog"}],
                    }
                },
                {},
                "NOT_REPORTED",
                "CURRENT_CHICAGO_NIGHTLY_JOB_NOT_REPORTED",
            ),
        )
        for payload, operator, status, reason in cases:
            with self.subTest(reason=reason):
                projection, job = sites_relay_module._nightly_scheduler_projection(
                    payload, operator, now=NIGHT_T0, active_phase=None
                )
                self.assertEqual(status, projection["status"])
                self.assertEqual(reason, projection["reason_code"])
                self.assertIsNone(job)

    def test_scheduler_uses_latest_nightly_record_and_projects_running_states(
        self,
    ) -> None:
        older = _nightly_job()
        older["scheduled_for_utc"] = "2026-08-26T00:00:00Z"
        active = _nightly_job()
        active["status"] = "RUNNING"
        active["started_at_utc"] = "2026-08-27T00:05:00Z"
        payload = {"scheduler": {"status": "AVAILABLE", "jobs": [older, active]}}

        projection, selected = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=NIGHT_T0, active_phase=None
        )
        self.assertIs(selected, active)
        self.assertEqual("RUNNING", projection["status"])
        self.assertEqual("NIGHTLY_JOB_RUNNING", projection["reason_code"])
        self.assertEqual("SCHEDULER_SNAPSHOT", projection["source"])

        active["started_at_utc"] = "2026-08-27T00:01:00Z"
        stale, _ = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=NIGHT_STALE_T0, active_phase=None
        )
        self.assertEqual("INTERRUPTED_STALE", stale["status"])
        self.assertEqual("STALE_RUNNING_NIGHTLY_JOB", stale["reason_code"])

        forced_running, _ = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=NIGHT_STALE_T0, active_phase="nightly"
        )
        self.assertEqual("RUNNING", forced_running["status"])
        self.assertEqual("NIGHTLY_PHASE_PROCESS_ACTIVE", forced_running["reason_code"])

    def test_scheduler_fails_safe_for_malformed_timeline_and_terminal_statuses(
        self,
    ) -> None:
        no_schedule = _nightly_job()
        no_schedule["scheduled_for_utc"] = "not-a-timestamp"
        malformed_record, _ = sites_relay_module._nightly_scheduler_projection(
            {"scheduler": {"status": "AVAILABLE", "jobs": [no_schedule]}},
            {},
            now=NIGHT_T0,
            active_phase=None,
        )
        self.assertEqual("FAILED_SAFE", malformed_record["status"])
        self.assertEqual(
            "NIGHTLY_SCHEDULER_RECORD_MALFORMED", malformed_record["reason_code"]
        )

        malformed = _nightly_job()
        malformed["started_at_utc"] = "2026-08-26T23:59:00Z"
        payload = {"scheduler": {"status": "AVAILABLE", "jobs": [malformed]}}
        invalid, job = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=NIGHT_T0, active_phase=None
        )
        self.assertIs(job, malformed)
        self.assertEqual("FAILED_SAFE", invalid["status"])
        self.assertEqual("NIGHTLY_SCHEDULER_TIMELINE_INVALID", invalid["reason_code"])

        malformed["status"] = "FAILED"
        malformed["reason_code"] = "CAPTURE_FAILED_SAFE"
        failed, _ = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=NIGHT_T0, active_phase=None
        )
        self.assertEqual("FAILED_SAFE", failed["status"])
        self.assertEqual("CAPTURE_FAILED_SAFE", failed["reason_code"])

        malformed["status"] = "ALIEN_STATE"
        unknown, _ = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=NIGHT_T0, active_phase=None
        )
        self.assertEqual("FAILED_SAFE", unknown["status"])
        self.assertEqual(
            "NIGHTLY_SCHEDULER_STATUS_UNRECOGNIZED", unknown["reason_code"]
        )

    def test_current_night_rejects_prior_future_duplicate_and_outside_window(
        self,
    ) -> None:
        prior = _nightly_job()
        prior["scheduled_for_utc"] = "2026-08-26T00:00:00Z"
        future = _nightly_job()
        future["scheduled_for_utc"] = "2026-08-28T00:00:00Z"
        current = _nightly_job()

        no_current, selected = sites_relay_module._nightly_scheduler_projection(
            {"scheduler": {"status": "AVAILABLE", "jobs": [prior, future]}},
            {},
            now=NIGHT_T0,
            active_phase=None,
        )
        self.assertIsNone(selected)
        self.assertEqual("NOT_REPORTED", no_current["status"])
        self.assertEqual(
            "CURRENT_CHICAGO_NIGHTLY_JOB_NOT_REPORTED",
            no_current["reason_code"],
        )

        ambiguous, selected = sites_relay_module._nightly_scheduler_projection(
            {
                "scheduler": {
                    "status": "AVAILABLE",
                    "jobs": [current, dict(current)],
                }
            },
            {},
            now=NIGHT_T0,
            active_phase=None,
        )
        self.assertIsNone(selected)
        self.assertEqual("FAILED_SAFE", ambiguous["status"])
        self.assertEqual(
            "CURRENT_CHICAGO_NIGHTLY_JOB_AMBIGUOUS",
            ambiguous["reason_code"],
        )

        outside, selected = sites_relay_module._nightly_scheduler_projection(
            {"scheduler": {"status": "AVAILABLE", "jobs": [current]}},
            {},
            now=T0,
            active_phase=None,
        )
        self.assertIsNone(selected)
        self.assertEqual("NOT_REPORTED", outside["status"])
        self.assertEqual("CURRENT_CHICAGO_NIGHT_OUTSIDE_WINDOW", outside["reason_code"])

    def test_chicago_nightly_identity_is_dst_safe(self) -> None:
        cases = (
            (
                datetime(2026, 7, 14, 0, 30, tzinfo=UTC),
                "2026-07-14T00:00:00Z",
            ),
            (
                datetime(2026, 12, 15, 1, 30, tzinfo=UTC),
                "2026-12-15T01:00:00Z",
            ),
        )
        for now, expected in cases:
            with self.subTest(now=now):
                window = sites_relay_module._current_chicago_nightly_window(now)
                self.assertIsNotNone(window)
                assert window is not None
                self.assertEqual(expected, sites_relay_module._utc_text(window[0]))
                self.assertEqual(timedelta(hours=8), window[1] - window[0])

    def test_research_outcome_requires_complete_partition_and_accepts_trusted_receipt(
        self,
    ) -> None:
        scheduler = {"status": "COMPLETED"}
        insufficient = _nightly_job(
            result={
                "status": "NO_ELIGIBLE_CANDIDATES_NO_MODEL_MUTATION",
                "labels_finalized": 0,
                "fixture_count": 4,
                "no_candidate_session_count": 2,
                "rejected_fixture_count": 1,
                "fixture_partition_complete": True,
            }
        )
        outcome = sites_relay_module._research_outcome_projection(
            scheduler, insufficient
        )
        self.assertEqual("FAILED_SAFE", outcome["status"])
        self.assertEqual(
            "NIGHTLY_NO_CANDIDATE_EVIDENCE_INSUFFICIENT", outcome["reason_code"]
        )

        insufficient["result"] = {
            "status": "MATURE_MARKET_LABELS_FINALIZED_NO_MODEL_MUTATION",
            "labels_finalized": 2,
            "fixture_count": 4,
            "no_candidate_session_count": 1,
            "rejected_fixture_count": 0,
            "fixture_partition_complete": True,
        }
        outcome = sites_relay_module._research_outcome_projection(
            scheduler, insufficient
        )
        self.assertEqual("FAILED_SAFE", outcome["status"])
        self.assertEqual("NIGHTLY_LABEL_EVIDENCE_INSUFFICIENT", outcome["reason_code"])

        insufficient["result"] = {
            "status": "TRUSTED_WORKFLOW_COMPLETED",
            "reason_code": "NIGHTLY_WORK_COMPLETED",
            "trial_count": 3,
            "failed_trial_count": 0,
        }
        outcome = sites_relay_module._research_outcome_projection(
            scheduler, insufficient
        )
        self.assertEqual("VERIFIED_COMPLETED", outcome["status"])
        self.assertEqual(
            "TRUSTED_WORKFLOW_RECEIPT_NO_LABEL_BREAKDOWN",
            outcome["evidence_scope"],
        )

    def test_research_outcome_projects_lifecycle_and_unrecognized_result_safely(
        self,
    ) -> None:
        job = _nightly_job(result={"status": "ALIEN_OUTCOME"})
        cases = (
            (
                {"status": "FAILED_SAFE", "reason_code": "SCHEDULER_DOWN"},
                "FAILED_SAFE",
                "SCHEDULER_DOWN",
            ),
            ({"status": "RUNNING"}, "RUNNING", "NIGHTLY_RESEARCH_OUTCOME_PENDING"),
            (
                {"status": "NOT_REPORTED"},
                "FAILED_SAFE",
                "NIGHTLY_SCHEDULER_LIFECYCLE_INVALID",
            ),
        )
        for scheduler, status, reason in cases:
            with self.subTest(status=status):
                outcome = sites_relay_module._research_outcome_projection(
                    scheduler, job
                )
                self.assertEqual(status, outcome["status"])
                self.assertEqual(reason, outcome["reason_code"])

        completed = {"status": "COMPLETED"}
        self.assertEqual(
            "NOT_REPORTED",
            sites_relay_module._research_outcome_projection(completed, _nightly_job())[
                "status"
            ],
        )
        job["result"] = {"reason_code": "NO_STATUS"}
        self.assertEqual(
            "NOT_REPORTED",
            sites_relay_module._research_outcome_projection(completed, job)["status"],
        )
        job["result"] = {"status": "BLOCKED_SAFE", "reason_code": "POLICY_HOLD"}
        blocked = sites_relay_module._research_outcome_projection(completed, job)
        self.assertEqual("FAILED_SAFE", blocked["status"])
        self.assertEqual("POLICY_HOLD", blocked["reason_code"])
        job["result"] = {"status": "ALIEN_OUTCOME"}
        unrecognized = sites_relay_module._research_outcome_projection(completed, job)
        self.assertEqual("FAILED_SAFE", unrecognized["status"])
        self.assertEqual(
            "NIGHTLY_RESEARCH_OUTCOME_UNRECOGNIZED", unrecognized["reason_code"]
        )

    def test_status_document_bounds_operator_detail_before_relay(self) -> None:
        payload = _operator_payload()
        operator = payload["operator_view"]
        assert isinstance(operator, dict)
        safety = operator["safety"]
        assert isinstance(safety, dict)
        safety["large_offline_detail"] = {
            f"row_{index}": "x" * 4_000 for index in range(100)
        }
        with patch(
            "alpaca_bot.sites_relay.build_live_state", return_value=_State(payload)
        ):
            document = build_status_document(Path("unused"), now=T0)
        self.assertEqual("SUMMARY_ONLY_SIZE_LIMIT", document["detail_status"])
        self.assertNotIn("operator_view", document)

    def test_projection_helpers_bound_sensitive_and_malformed_values(self) -> None:
        projected = sites_relay_module._safe_projection(
            {
                "token": "must-be-omitted",
                "apiKeys": "x",
                "clientSecrets": "tiny",
                "databasePasswords": "q",
                "accountId": "private-account",
                "broker.UUID": "private-broker",
                "client-order-ids": ["private-order"],
                "normal": float("nan"),
                "nested": [
                    "Bear" + "er x",
                    "relayTokens=z",
                    "api%25254Bey%252549d=x",
                    r'\u0061ccountId=x',
                    r'\"orderId\":\"x\"',
                    object(),
                ],
            }
        )
        self.assertIsInstance(projected, dict)
        assert isinstance(projected, dict)
        self.assertIsNone(projected["normal"])
        nested = projected["nested"]
        self.assertIsInstance(nested, list)
        assert isinstance(nested, list)
        self.assertEqual("[REDACTED_UNSAFE_VALUE]", nested[0])
        self.assertEqual("[REDACTED_UNSAFE_VALUE]", nested[1])
        self.assertEqual("[REDACTED_UNSAFE_VALUE]", nested[2])
        self.assertEqual("[REDACTED_UNSAFE_VALUE]", nested[3])
        self.assertEqual("[REDACTED_UNSAFE_VALUE]", nested[4])
        self.assertTrue(str(nested[5]).startswith("<object object at "))
        self.assertNotIn("token", projected)
        self.assertNotIn("apiKeys", projected)
        self.assertNotIn("clientSecrets", projected)
        self.assertNotIn("databasePasswords", projected)
        self.assertNotIn("accountId", projected)
        self.assertNotIn("broker.UUID", projected)
        self.assertNotIn("client-order-ids", projected)
        self.assertEqual("fallback", sites_relay_module._display("", "fallback"))
        self.assertFalse(sites_relay_module._nightly_input_reason(None))
        self.assertTrue(
            sites_relay_module._contains_unsafe_content({"nested": {"password": "x"}})
        )
        for unsafe in (
            {"apiKeys": "x"},
            {"clientSecrets": "tiny"},
            {"passwords": "q"},
            {"relayTokens": "abc"},
            {"databasePasswords": "z"},
            {"accountId": "x"},
            {"brokerUUID": "x"},
            {"client-order-ids": ["x"]},
            {"order_uuid": "x"},
            {"providerApiKeyId": "x"},
            {"account": {"id": "x"}},
            {"broker": {"order": {"uuid": "x"}}},
            ["apiKeys=x"],
            ["Bearer x"],
            ["prefix Bearer x suffix"],
            ["--acct-id x"],
            ["postgres://" + "user:p@example.test/db"],
            ["-----BEGIN " + "PRIVATE KEY-----"],
            ["Account ID ABC123"],
            ["Broker order ID 2f1dfb6e-8cc4-444e-a7aa-7530ad3f8a0c"],
            ["Client order ID aab4-run-123"],
            ["Order UUID <2f1dfb6e-8cc4-444e-a7aa-7530ad3f8a0c>"],
            ["api%25254Bey%252549d=x"],
            [r'\u0061ccountId=x'],
            [r'\"orderId\":\"x\"'],
        ):
            with self.subTest(unsafe=unsafe):
                self.assertTrue(sites_relay_module._contains_unsafe_content(unsafe))
        self.assertFalse(sites_relay_module._contains_unsafe_content(["offline", 1]))
        self.assertFalse(
            sites_relay_module._contains_unsafe_content(
                [
                    "passwordless research",
                    "tokenization outcome",
                    "Account ID",
                    "Broker order ID unavailable",
                ]
            )
        )
        self.assertIsNone(sites_relay_module._parse_timestamp("not-a-timestamp"))
        self.assertIsNone(sites_relay_module._parse_timestamp("2026-08-27T14:30:00"))
        with self.assertRaisesRegex(SitesRelayError, "timezone-aware"):
            sites_relay_module._utc_text(datetime(2026, 8, 27, 14, 30))
        self.assertEqual(
            "DETAIL_DEPTH_LIMIT_REACHED",
            sites_relay_module._safe_projection("offline", depth=11),
        )
        self.assertIsNone(sites_relay_module._nonnegative_count(True))
        self.assertIsNone(sites_relay_module._nonnegative_count(-1))


class ClientTests(unittest.TestCase):
    def test_client_rejects_duplicate_or_encoded_sensitive_content_before_transport(
        self,
    ) -> None:
        calls: list[bytes] = []

        def transport(body: bytes, *_args: object) -> tuple[int, bytes]:
            calls.append(body)
            raise AssertionError("unsafe content reached transport")

        client = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=transport)
        unsafe_documents = (
            '{"summary":"safe","summary":"accountId=hidden"}',
            '{"summary":"api%25254Bey%252549d=x"}',
            r'{"summary":"\u0062rokerOrderId=x"}',
            r'{"summary":"\"clientOrderUuid\":\"x\""}',
            json.dumps({"summary": r"C:\Users\operator\runtime.json"}),
            json.dumps({"summary": r"\\server\share\runtime.json"}),
            json.dumps({"summary": "/var/lib/aab4/autonomy.sqlite3"}),
            json.dumps({"summary": "/custom/runtime/operator.json"}),
            json.dumps({"summary": "cwd:/home/operator/runtime.json"}),
            json.dumps({"summary": "/dev/null"}),
            json.dumps({"summary": "../private/runtime.json"}),
            json.dumps({"summary": "file:///tmp/operator-result.json"}),
        )
        for raw in unsafe_documents:
            with self.subTest(raw=raw):
                with self.assertRaises(SitesRelayError) as raised:
                    client.post(
                        kind="status",
                        observed_at="2026-08-27T14:30:00Z",
                        content_json=raw,
                    )
                self.assertNotIn("hidden", repr(raised.exception))
                self.assertIsNone(raised.exception.__cause__)
        self.assertEqual([], calls)

    def test_recovered_pending_duplicate_envelope_is_not_transmitted(self) -> None:
        calls: list[bytes] = []

        def transport(body: bytes, *_args: object) -> tuple[int, bytes]:
            calls.append(body)
            raise AssertionError("invalid pending body reached transport")

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_path = root / "autonomy" / "sites_relay_sequence_v2.json"
            state_path.parent.mkdir(parents=True)
            hidden = "accountId=hidden"
            pending = (
                '{"schema_version":"alpaca-sites-relay-v2",'
                '"schema_version":"' + hidden + '"}'
            ).encode()
            state_path.write_text(
                sites_relay_module._canonical_json(
                    {
                        "epoch": 1,
                        "last_sequence": 1,
                        "previous_ack_sha256": "0" * 64,
                        "pending_envelope_b64": base64.b64encode(pending).decode(),
                    }
                ),
                encoding="utf-8",
            )
            client = SitesRelayClient(
                TOKEN,
                BYPASS_TOKEN,
                signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(root),
                transport=transport,
            )
            with self.assertRaises(SitesRelayError) as raised:
                client.post(
                    kind="status",
                    observed_at="2026-08-27T14:30:00Z",
                    content_json='{"run":1}',
                )
            self.assertNotIn(hidden, repr(raised.exception))
            self.assertIsNone(raised.exception.__cause__)
        self.assertEqual([], calls)

    def test_exact_git_dev_null_draft_sentinel_is_the_only_path_exception(
        self,
    ) -> None:
        bodies: list[bytes] = []

        def transport(body: bytes, *_args: object) -> tuple[int, bytes]:
            bodies.append(body)
            envelope = json.loads(body)
            return 201, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "disposition": "inserted",
                }
            ).encode()

        client = SitesRelayClient(TOKEN, BYPASS_TOKEN, transport=transport)
        draft = json.dumps(
            {
                "diff": (
                    "diff --git a/new.py b/new.py\n"
                    "--- /dev/null\n"
                    "+++ b/new.py\n"
                )
            }
        )
        client.post(
            kind="draft",
            observed_at="2026-08-27T14:30:00Z",
            content_json=draft,
        )
        self.assertEqual(1, len(bodies))

        for unsafe in (
            json.dumps({"summary": "Provider path /dev/null"}),
            json.dumps({"diff": "+value=/dev/null\n"}),
            json.dumps({"diff": "+account[id]=ABC123\n"}),
            json.dumps({"diff": "+broker[order][id]=BO123\n"}),
            json.dumps({"diff": "+client[order][uuid]=CO123\n"}),
            json.dumps({"diff": "+order[id]=O123\n"}),
            json.dumps({"diff": "+account/id=ABC123\n"}),
            json.dumps({"diff": '+account["id"]=ABC123\n'}),
            json.dumps({"diff": "+broker['order']['id']=BO123\n"}),
            json.dumps({"diff": "+apiKey sk-test\n"}),
            json.dumps({"diff": "+Account ID\nABC123\n"}),
            json.dumps({"diff": "+cwd://server/share/x\n"}),
        ):
            with self.subTest(unsafe=unsafe):
                with self.assertRaises(SitesRelayError):
                    client.post(
                        kind="draft",
                        observed_at="2026-08-27T14:30:00Z",
                        content_json=unsafe,
                    )
        self.assertEqual(1, len(bodies))

    def _expire_pending_envelope(self, root: Path) -> bytes:
        path = root / "autonomy" / "sites_relay_sequence_v2.json"
        state = json.loads(path.read_text(encoding="utf-8"))
        envelope = json.loads(
            base64.b64decode(state["pending_envelope_b64"].encode()).decode()
        )
        envelope["iat"] = "2020-01-01T00:00:00Z"
        envelope["exp"] = "2020-01-01T00:05:00Z"
        unsigned = dict(envelope)
        unsigned.pop("signature_hmac_sha256")
        envelope["signature_hmac_sha256"] = hmac.new(
            SIGNING_KEY.encode(),
            sites_relay_module._canonical_json(unsigned).encode(),
            hashlib.sha256,
        ).hexdigest()
        body = sites_relay_module._canonical_json(envelope).encode()
        state["pending_envelope_b64"] = base64.b64encode(body).decode()
        path.write_text(sites_relay_module._canonical_json(state), encoding="utf-8")
        return body

    def _assert_recovered_pending_cannot_ack_request(
        self,
        *,
        old_kind: str,
        old_content: str,
        requested_kind: str,
        requested_content: str,
    ) -> None:
        initial_bodies: list[bytes] = []

        def lose_response(body: bytes, *_args: object) -> tuple[int, bytes]:
            initial_bodies.append(body)
            raise OSError("response lost")

        retry_bodies: list[bytes] = []

        def settle_then_reject(body: bytes, *_args: object) -> tuple[int, bytes]:
            retry_bodies.append(body)
            if len(retry_bodies) == 2:
                return 503, b"requested body unavailable"
            envelope = json.loads(body)
            return 201, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "envelope_sha256": hashlib.sha256(body).hexdigest(),
                    "disposition": "inserted",
                }
            ).encode()

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            initial = SitesRelayClient(
                TOKEN,
                BYPASS_TOKEN,
                signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(root),
                transport=lose_response,
            )
            with self.assertRaises(OSError):
                initial.post(
                    kind=old_kind,
                    observed_at="2026-08-27T14:30:00Z",
                    content_json=old_content,
                )

            restarted = SitesRelayClient(
                TOKEN,
                BYPASS_TOKEN,
                signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(root),
                transport=settle_then_reject,
            )
            with self.assertRaises(SitesRelayResponseError) as raised:
                restarted.post(
                    kind=requested_kind,
                    observed_at="2026-08-27T14:31:00Z",
                    content_json=requested_content,
                )
            self.assertEqual(503, raised.exception.status_code)

            state = json.loads(
                (
                    root / "autonomy" / "sites_relay_sequence_v2.json"
                ).read_text(encoding="utf-8")
            )

        self.assertEqual(initial_bodies, retry_bodies[:1])
        requested_envelope = json.loads(retry_bodies[1])
        self.assertEqual(requested_kind, requested_envelope["kind"])
        self.assertEqual(
            hashlib.sha256(requested_content.encode()).hexdigest(),
            requested_envelope["content_sha256"],
        )
        self.assertEqual("2026-08-27T14:31:00Z", requested_envelope["observed_at"])
        self.assertEqual(2, requested_envelope["sequence"])
        self.assertEqual(
            retry_bodies[1],
            base64.b64decode(state["pending_envelope_b64"].encode()),
        )

    def test_expired_pending_canonical_exact_request_retries_exact_body(self) -> None:
        def lost_response(_body: bytes, *_args: object) -> tuple[int, bytes]:
            raise OSError("accepted response lost")

        accepted_bodies: list[bytes] = []

        def accepted_response(body: bytes, *_args: object) -> tuple[int, bytes]:
            accepted_bodies.append(body)
            envelope = json.loads(body)
            return 201, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "envelope_sha256": hashlib.sha256(body).hexdigest(),
                    "disposition": "inserted",
                }
            ).encode()

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            client = SitesRelayClient(
                TOKEN, BYPASS_TOKEN, signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(root),
                transport=lost_response,
            )
            with self.assertRaises(OSError):
                client.post(
                    kind="status",
                    observed_at="2026-08-27T09:30:00-05:00",
                    content_json="{}",
                )
            expired_body = self._expire_pending_envelope(root)
            restarted = SitesRelayClient(
                TOKEN, BYPASS_TOKEN, signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(root),
                transport=accepted_response,
            )
            restarted.post(kind="status", observed_at="2026-08-27T14:30:00Z", content_json="{}")

        self.assertEqual([expired_body], accepted_bodies)
        self.assertEqual("2026-08-27T14:30:00Z", json.loads(accepted_bodies[0])["observed_at"])
        self.assertEqual("2020-01-01T00:05:00Z", json.loads(accepted_bodies[0])["exp"])

    def test_expired_unaccepted_410_clears_pending_and_advances_sequence(self) -> None:
        first_body: list[bytes] = []

        def lost_response(body: bytes, *_args: object) -> tuple[int, bytes]:
            first_body.append(body)
            raise OSError("response lost")

        def expired_response(_body: bytes, *_args: object) -> tuple[int, bytes]:
            return 410, b'{"error":"expired_unaccepted_envelope"}'

        replacement_body: list[bytes] = []

        def accepted_response(body: bytes, *_args: object) -> tuple[int, bytes]:
            replacement_body.append(body)
            envelope = json.loads(body)
            return 201, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "envelope_sha256": hashlib.sha256(body).hexdigest(),
                    "disposition": "inserted",
                }
            ).encode()

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            store = sites_relay_module._RelaySequenceStore(root)
            first = SitesRelayClient(TOKEN, BYPASS_TOKEN, signing_key=SIGNING_KEY, sequence_store=store, transport=lost_response)
            with self.assertRaises(OSError):
                first.post(kind="status", observed_at="2026-08-27T14:30:00Z", content_json="{}")
            self._expire_pending_envelope(root)
            expired = SitesRelayClient(TOKEN, BYPASS_TOKEN, signing_key=SIGNING_KEY, sequence_store=sites_relay_module._RelaySequenceStore(root), transport=expired_response)
            with self.assertRaises(SitesRelayResponseError):
                expired.post(kind="status", observed_at="2026-08-27T14:31:00Z", content_json="{}")
            cleared = json.loads((root / "autonomy" / "sites_relay_sequence_v2.json").read_text(encoding="utf-8"))
            replacement = SitesRelayClient(TOKEN, BYPASS_TOKEN, signing_key=SIGNING_KEY, sequence_store=sites_relay_module._RelaySequenceStore(root), transport=accepted_response)
            replacement.post(kind="status", observed_at="2026-08-27T14:32:00Z", content_json="{}")

        self.assertIsNone(cleared["pending_envelope_b64"])
        self.assertEqual(1, cleared["last_sequence"])
        self.assertEqual(1, json.loads(first_body[0])["sequence"])
        self.assertEqual(2, json.loads(replacement_body[0])["sequence"])
    def test_cross_kind_recovered_pending_cannot_ack_requested_body(self) -> None:
        self._assert_recovered_pending_cannot_ack_request(
            old_kind="status",
            old_content="{}",
            requested_kind="draft",
            requested_content="{}",
        )

    def test_same_kind_different_content_cannot_ack_requested_body(self) -> None:
        self._assert_recovered_pending_cannot_ack_request(
            old_kind="status",
            old_content='{"run":1}',
            requested_kind="status",
            requested_content='{"run":2}',
        )

    def test_same_kind_same_content_different_observation_cannot_ack_request(
        self,
    ) -> None:
        self._assert_recovered_pending_cannot_ack_request(
            old_kind="status",
            old_content='{"run":1}',
            requested_kind="status",
            requested_content='{"run":1}',
        )

    def test_recovered_pending_is_settled_then_requested_body_is_sent(self) -> None:
        bodies: list[bytes] = []

        def lost_response(body: bytes, *_args: object) -> tuple[int, bytes]:
            bodies.append(body)
            raise OSError("response lost after remote acceptance")

        def accepted_response(body: bytes, *_args: object) -> tuple[int, bytes]:
            bodies.append(body)
            envelope = json.loads(body)
            return 201, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "envelope_sha256": hashlib.sha256(body).hexdigest(),
                    "disposition": "inserted",
                },
                separators=(",", ":"),
            ).encode()

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            client = SitesRelayClient(
                TOKEN,
                BYPASS_TOKEN,
                signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(root),
                transport=lost_response,
            )
            with self.assertRaises(OSError):
                client.post(
                    kind="status",
                    observed_at="2026-08-27T14:30:00Z",
                    content_json='{"run":1}',
                )
            persisted = json.loads(
                (root / "autonomy" / "sites_relay_sequence_v2.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(
                bodies[0],
                base64.b64decode(persisted["pending_envelope_b64"].encode()),
            )

            restarted = SitesRelayClient(
                TOKEN,
                BYPASS_TOKEN,
                signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(root),
                transport=accepted_response,
            )
            result = restarted.post(
                kind="status",
                observed_at="2026-08-27T14:31:00Z",
                content_json='{"run":2}',
            )
            settled = json.loads(
                (root / "autonomy" / "sites_relay_sequence_v2.json").read_text(
                    encoding="utf-8"
                )
            )

        self.assertEqual(bodies[0], bodies[1])
        self.assertEqual(1, json.loads(bodies[1])["sequence"])
        self.assertEqual(2, json.loads(bodies[2])["sequence"])
        self.assertEqual("status", json.loads(bodies[2])["kind"])
        requested_sha256 = hashlib.sha256(b'{"run":2}').hexdigest()
        self.assertEqual(requested_sha256, json.loads(bodies[2])["content_sha256"])
        self.assertEqual(requested_sha256, result)
        self.assertIsNone(settled["pending_envelope_b64"])
        self.assertNotEqual("0" * 64, settled["previous_ack_sha256"])

    def test_replaced_pending_digest_cannot_advance_chain(self) -> None:
        replacement = b'{"replacement":true}'

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_path = root / "autonomy" / "sites_relay_sequence_v2.json"

            def replace_pending_then_ack(
                body: bytes, *_args: object
            ) -> tuple[int, bytes]:
                state = json.loads(state_path.read_text(encoding="utf-8"))
                state["pending_envelope_b64"] = base64.b64encode(replacement).decode()
                state_path.write_text(
                    sites_relay_module._canonical_json(state), encoding="utf-8"
                )
                envelope = json.loads(body)
                return 201, json.dumps(
                    {
                        "content_sha256": envelope["content_sha256"],
                        "envelope_sha256": hashlib.sha256(body).hexdigest(),
                        "disposition": "inserted",
                    }
                ).encode()

            client = SitesRelayClient(
                TOKEN,
                BYPASS_TOKEN,
                signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(root),
                transport=replace_pending_then_ack,
            )
            with self.assertRaisesRegex(SitesRelayError, "changed before acknowledgement"):
                client.post(
                    kind="status",
                    observed_at="2026-08-27T14:30:00Z",
                    content_json="{}",
                )
            state = json.loads(state_path.read_text(encoding="utf-8"))

        self.assertEqual("0" * 64, state["previous_ack_sha256"])
        self.assertEqual(
            replacement,
            base64.b64decode(state["pending_envelope_b64"].encode()),
        )

    def test_v2_envelope_is_signed_and_chained_on_persistent_state(self) -> None:
        calls: list[dict[str, object]] = []

        def transport(body: bytes, *_args: object) -> tuple[int, bytes]:
            envelope = json.loads(body)
            calls.append(envelope)
            unsigned = dict(envelope)
            signature = unsigned.pop("signature_hmac_sha256")
            expected = hmac.new(
                SIGNING_KEY.encode(),
                sites_relay_module._canonical_json(unsigned).encode(),
                hashlib.sha256,
            ).hexdigest()
            self.assertEqual(expected, signature)
            return 201, json.dumps(
                {
                    "content_sha256": envelope["content_sha256"],
                    "envelope_sha256": hashlib.sha256(body).hexdigest(),
                    "disposition": "inserted",
                }
            ).encode()

        content = json.dumps({"schema_version": STATUS_SCHEMA}, sort_keys=True)
        with tempfile.TemporaryDirectory() as temporary:
            client = SitesRelayClient(
                TOKEN,
                BYPASS_TOKEN,
                signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(Path(temporary)),
                transport=transport,
            )
            client.post(kind="status", observed_at="2026-08-27T14:30:00Z", content_json=content)
            client.post(kind="status", observed_at="2026-08-27T14:30:01Z", content_json=content)

        self.assertEqual(2, len(calls))
        self.assertEqual(sites_relay_module.RELAY_SCHEMA_V2, calls[0]["schema_version"])
        self.assertEqual(1, calls[0]["epoch"])
        self.assertEqual(1, calls[0]["sequence"])
        self.assertEqual("0" * 64, calls[0]["previous_ack_sha256"])
        self.assertEqual(2, calls[1]["sequence"])
        self.assertNotEqual("0" * 64, calls[1]["previous_ack_sha256"])
        self.assertEqual("AAB4_RENDER_PAPER_WORKER", calls[0]["issuer"])
        self.assertEqual("RENDER_PAPER_ONLY", calls[0]["runtime"])
        self.assertEqual("ALPACA_OPERATOR_DASHBOARD", calls[0]["audience"])

    def test_v2_old_artifact_receives_fresh_signed_validity_window(self) -> None:
        captured: dict[str, object] = {}

        def transport(body: bytes, *_args: object) -> tuple[int, bytes]:
            captured.update(json.loads(body))
            return 201, json.dumps(
                {
                    "content_sha256": captured["content_sha256"],
                    "envelope_sha256": hashlib.sha256(body).hexdigest(),
                    "disposition": "inserted",
                }
            ).encode()

        with tempfile.TemporaryDirectory() as temporary:
            client = SitesRelayClient(
                TOKEN,
                BYPASS_TOKEN,
                signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(Path(temporary)),
                transport=transport,
            )
            client.post(
                kind="draft",
                observed_at="2020-01-01T00:00:00Z",
                content_json="{}",
            )

        self.assertEqual("2020-01-01T00:00:00Z", captured["observed_at"])
        self.assertNotEqual(captured["observed_at"], captured["iat"])
        issued = datetime.fromisoformat(str(captured["iat"]).replace("Z", "+00:00"))
        expires = datetime.fromisoformat(str(captured["exp"]).replace("Z", "+00:00"))
        self.assertEqual(timedelta(minutes=5), expires - issued)

    def test_v2_404_and_405_fail_closed_and_preserve_pending(self) -> None:
        for status_code in (404, 405):
            with self.subTest(status_code=status_code):
                calls: list[bytes] = []

                def transport(body: bytes, *_args: object) -> tuple[int, bytes]:
                    calls.append(body)
                    return status_code, b"not implemented"

                with tempfile.TemporaryDirectory() as temporary:
                    root = Path(temporary)
                    client = SitesRelayClient(
                        TOKEN,
                        BYPASS_TOKEN,
                        signing_key=SIGNING_KEY,
                        sequence_store=sites_relay_module._RelaySequenceStore(root),
                        transport=transport,
                    )
                    with self.assertRaises(SitesRelayResponseError) as raised:
                        client.post(
                            kind="status",
                            observed_at="2026-08-27T14:30:00Z",
                            content_json="{}",
                        )
                    self.assertEqual(status_code, raised.exception.status_code)
                    state = json.loads(
                        (
                            root / "autonomy" / "sites_relay_sequence_v2.json"
                        ).read_text(encoding="utf-8")
                    )

                self.assertEqual(1, len(calls))
                self.assertEqual(
                    sites_relay_module.RELAY_SCHEMA_V2,
                    json.loads(calls[0])["schema_version"],
                )
                self.assertEqual(
                    calls[0],
                    base64.b64decode(state["pending_envelope_b64"].encode()),
                )

    def test_v2_authentication_failure_never_falls_back_to_v1(self) -> None:
        calls: list[str] = []

        def transport(body: bytes, *_args: object) -> tuple[int, bytes]:
            calls.append(json.loads(body)["schema_version"])
            return 401, b"unauthorized"

        with tempfile.TemporaryDirectory() as temporary:
            client = SitesRelayClient(
                TOKEN,
                BYPASS_TOKEN,
                signing_key=SIGNING_KEY,
                sequence_store=sites_relay_module._RelaySequenceStore(Path(temporary)),
                transport=transport,
            )
            with self.assertRaises(SitesRelayResponseError):
                client.post(
                    kind="status",
                    observed_at="2026-08-27T14:30:00Z",
                    content_json="{}",
                )
        self.assertEqual([sites_relay_module.RELAY_SCHEMA_V2], calls)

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

    def test_signed_v2_credentials_must_be_pairwise_distinct(self) -> None:
        cases = {
            "relay_equals_bypass": (TOKEN, TOKEN, SIGNING_KEY),
            "relay_equals_signing": (TOKEN, BYPASS_TOKEN, TOKEN),
            "bypass_equals_signing": (TOKEN, BYPASS_TOKEN, BYPASS_TOKEN),
        }
        with tempfile.TemporaryDirectory() as temporary:
            for name, (token, bypass_token, signing_key) in cases.items():
                with self.subTest(name=name):
                    transport = Mock()
                    with self.assertRaisesRegex(
                        SitesRelayError, "credentials must be distinct"
                    ) as raised:
                        SitesRelayClient(
                            token,
                            bypass_token,
                            signing_key=signing_key,
                            sequence_store=sites_relay_module._RelaySequenceStore(
                                Path(temporary)
                            ),
                            transport=transport,
                        )
                    transport.assert_not_called()
                    message = str(raised.exception)
                    self.assertNotIn(token, message)
                    self.assertNotIn(bypass_token, message)
                    self.assertNotIn(signing_key, message)

    def test_signed_v2_rejects_weak_or_malformed_key_before_transport(self) -> None:
        invalid_keys = (
            "",
            "short",
            "A" * 42,
            "A" * 43,
            SIGNING_KEY + "=",
            ("A" * 42) + "!",
            "A" * 257,
        )
        with tempfile.TemporaryDirectory() as temporary:
            for signing_key in invalid_keys:
                with self.subTest(length=len(signing_key)):
                    transport = Mock()
                    with self.assertRaisesRegex(SitesRelayError, "signing key"):
                        SitesRelayClient(
                            TOKEN,
                            BYPASS_TOKEN,
                            signing_key=signing_key,
                            sequence_store=sites_relay_module._RelaySequenceStore(
                                Path(temporary)
                            ),
                            transport=transport,
                        )
                    transport.assert_not_called()

    def test_client_rejects_invalid_timeout_kind_and_content_before_transport(
        self,
    ) -> None:
        with self.assertRaisesRegex(SitesRelayError, "timeout"):
            SitesRelayClient(TOKEN, BYPASS_TOKEN, timeout_seconds=0.5)
        client = SitesRelayClient(
            TOKEN,
            BYPASS_TOKEN,
            transport=Mock(side_effect=AssertionError("network is forbidden")),
        )
        for kind, content, expected in (
            ("unknown", "{}", "kind"),
            ("status", "", "content size"),
            ("status", "x" * (sites_relay_module.MAX_STATUS_BYTES + 1), "content size"),
        ):
            with self.subTest(kind=kind):
                with self.assertRaisesRegex(SitesRelayError, expected):
                    client.post(
                        kind=kind,
                        observed_at="2026-08-27T14:30:00Z",
                        content_json=content,
                    )
        assert isinstance(client.transport, Mock)
        client.transport.assert_not_called()

    def test_fixed_transport_uses_exact_endpoint_and_treats_http_error_as_response(
        self,
    ) -> None:
        response = Mock(status=201)
        response.read.return_value = b'{"accepted":true}'
        opener = Mock()
        context_manager = MagicMock()
        context_manager.__enter__.return_value = response
        opener.open.return_value = context_manager
        with patch.object(sites_relay_module, "build_opener", return_value=opener):
            status, body = sites_relay_module._default_transport(
                b"{}", TOKEN, BYPASS_TOKEN, 3.0
            )
        self.assertEqual((201, b'{"accepted":true}'), (status, body))
        request = opener.open.call_args.args[0]
        self.assertEqual(SITES_RELAY_ENDPOINT, request.full_url)
        self.assertEqual(TOKEN, request.get_header("X-alpaca-relay-token"))
        self.assertEqual(
            f"Bearer {BYPASS_TOKEN}", request.get_header("Oai-sites-authorization")
        )

        rejected = HTTPError(
            SITES_RELAY_ENDPOINT,
            429,
            "too many requests",
            hdrs=None,
            fp=BytesIO(b"retry later"),
        )
        opener.open.side_effect = rejected
        with patch.object(sites_relay_module, "build_opener", return_value=opener):
            self.assertEqual(
                (429, b"retry later"),
                sites_relay_module._default_transport(b"{}", TOKEN, BYPASS_TOKEN, 3.0),
            )

    def test_malformed_or_wrong_acknowledgement_fails_closed(self) -> None:
        content = json.dumps({"schema_version": STATUS_SCHEMA}, sort_keys=True)
        for response in (
            b"not-json",
            b'{"content_sha256":"wrong","disposition":"inserted"}',
            b'{"content_sha256":"'
            + hashlib.sha256(content.encode()).hexdigest().encode()
            + b'","disposition":"unknown"}',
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

    def test_supervisor_rejects_pairwise_credential_collisions_before_thread(
        self,
    ) -> None:
        cases = {
            "relay_equals_bypass": (TOKEN, TOKEN, SIGNING_KEY),
            "relay_equals_signing": (TOKEN, BYPASS_TOKEN, TOKEN),
            "bypass_equals_signing": (TOKEN, BYPASS_TOKEN, BYPASS_TOKEN),
        }
        for name, (token, bypass_token, signing_key) in cases.items():
            with self.subTest(name=name):
                events: list[tuple[str, dict[str, object]]] = []
                relay = SitesRelaySupervisor(
                    state_root=Path("unused"),
                    event_sink=lambda event, **fields: events.append((event, fields)),
                    token=token,
                    bypass_token=bypass_token,
                    signing_key=signing_key,
                )
                with patch.object(sites_relay_module.threading, "Thread") as factory:
                    self.assertFalse(relay.start())
                factory.assert_not_called()
                self.assertIsNone(relay.thread)
                self.assertIsNone(relay._client)
                self.assertEqual(
                    [
                        (
                            "AAB4_SITES_RELAY_DISABLED",
                            {
                                "status": "DISABLED_DASHBOARD_ONLY",
                                "reason_code": "RELAY_CREDENTIALS_NOT_DISTINCT",
                                "trading_session_affected": False,
                            },
                        )
                    ],
                    events,
                )
                serialized_events = repr(events)
                self.assertNotIn(token, serialized_events)
                self.assertNotIn(bypass_token, serialized_events)
                self.assertNotIn(signing_key, serialized_events)

    def test_supervisor_rejects_weak_or_malformed_signing_key_before_thread(
        self,
    ) -> None:
        invalid_keys = (
            "short",
            "A" * 42,
            "A" * 43,
            SIGNING_KEY + "=",
            ("A" * 42) + "!",
            "A" * 257,
        )
        for signing_key in invalid_keys:
            with self.subTest(length=len(signing_key)):
                events: list[tuple[str, dict[str, object]]] = []
                relay = SitesRelaySupervisor(
                    state_root=Path("unused"),
                    event_sink=lambda event, **fields: events.append((event, fields)),
                    token=TOKEN,
                    bypass_token=BYPASS_TOKEN,
                    signing_key=signing_key,
                )
                with patch.object(sites_relay_module.threading, "Thread") as factory:
                    self.assertFalse(relay.start())

                factory.assert_not_called()
                self.assertIsNone(relay.thread)
                self.assertIsNone(relay._client)
                self.assertEqual("TOKEN_ABSENT_OR_INVALID", events[0][1]["reason_code"])
                self.assertNotIn(signing_key, repr(events))

    def test_start_validates_interval_and_starts_one_dashboard_only_thread(
        self,
    ) -> None:
        relay = SitesRelaySupervisor(
            token=TOKEN,
            bypass_token=BYPASS_TOKEN,
            signing_key=SIGNING_KEY,
            interval_seconds=0.5,
        )
        with self.assertRaisesRegex(SitesRelayError, "interval"):
            relay.start()

        events: list[tuple[str, dict[str, object]]] = []
        relay = SitesRelaySupervisor(
            token=TOKEN,
            bypass_token=BYPASS_TOKEN,
            signing_key=SIGNING_KEY,
            event_sink=lambda event, **fields: events.append((event, fields)),
        )
        thread = Mock()
        thread.is_alive.return_value = True
        with patch.object(
            sites_relay_module.threading, "Thread", return_value=thread
        ) as factory:
            self.assertTrue(relay.start())
            self.assertFalse(relay.start())
        factory.assert_called_once_with(
            target=relay._run,
            name="aab4-sites-relay",
            daemon=True,
        )
        thread.start.assert_called_once()
        self.assertEqual("AAB4_SITES_RELAY_STARTED", events[-1][0])

    def test_retry_cancel_queue_failure_and_loop_failures_remain_dashboard_only(
        self,
    ) -> None:
        events: list[tuple[str, dict[str, object]]] = []
        relay = SitesRelaySupervisor(
            state_root=Path("unused"),
            token=TOKEN,
            bypass_token=BYPASS_TOKEN,
            event_sink=lambda event, **fields: events.append((event, fields)),
        )
        relay._client = SitesRelayClient(
            TOKEN,
            BYPASS_TOKEN,
            transport=lambda *_args: (503, b"{}"),
        )
        with patch.object(relay._stop, "wait", return_value=True):
            self.assertFalse(
                relay._post_with_retry(
                    kind="status", observed_at="2026-08-27T14:30:00Z", content_json="{}"
                )
            )

        with (
            patch.object(
                sites_relay_module, "list_queue", side_effect=OSError("offline")
            ),
            patch.object(SitesRelaySupervisor, "_post_with_retry", return_value=False),
            patch.object(sites_relay_module, "build_status_document", return_value={}),
        ):
            self.assertEqual((False, 0), relay.relay_once(now=T0))
        self.assertIn(
            "QUEUE_SCAN_FAILED", [fields.get("reason_code") for _, fields in events]
        )

        relay._stop = Mock()
        relay._stop.is_set.side_effect = (False, True)
        relay._stop.wait.return_value = None
        with patch.object(
            SitesRelaySupervisor, "relay_once", side_effect=OSError("offline")
        ):
            relay._run()
        self.assertIn(
            "CYCLE_FAILED", [fields.get("reason_code") for _, fields in events]
        )

        joining_thread = Mock()
        relay._thread = joining_thread
        relay.stop()
        joining_thread.join.assert_called_once_with(timeout=30)

    def test_relay_skips_invalid_or_mutated_drafts_without_posting_them(self) -> None:
        invalid_entry = Mock(error="signature invalid")
        changed_entry = Mock(error=None, file="changed.json")
        changed = Mock()
        changed.file_sha256 = "a" * 64
        changed.path = Mock()
        changed.path.read_bytes.return_value = (
            b'{"created_at_utc":"2026-08-27T14:30:00Z"}'
        )
        relay = SitesRelaySupervisor(token=TOKEN, bypass_token=BYPASS_TOKEN)
        with (
            patch.object(
                sites_relay_module,
                "list_queue",
                return_value=[invalid_entry, changed_entry],
            ),
            patch.object(sites_relay_module, "resolve_draft", return_value=changed),
            patch.object(
                SitesRelaySupervisor, "_post_with_retry", return_value=False
            ) as post,
            patch.object(sites_relay_module, "build_status_document", return_value={}),
        ):
            self.assertEqual((False, 0), relay.relay_once(now=T0))
        post.assert_called_once()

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
        self.assertEqual(
            hashlib.sha256(raw).hexdigest(), draft_envelope["content_sha256"]
        )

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
            + "\n+databasePass"
            + "words=q\n"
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

    def test_absolute_host_path_draft_is_not_transmitted(self) -> None:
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
        private_path = r"C:\Users\operator\runtime.json"
        payload["diff"] = str(payload["diff"]) + f"\n+runtime_path={private_path}\n"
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
            relay._client = SitesRelayClient(
                TOKEN, BYPASS_TOKEN, transport=transport
            )
            with patch(
                "alpaca_bot.sites_relay.build_live_state",
                return_value=_State(_operator_payload()),
            ):
                status_ok, drafts_sent = relay.relay_once(now=T0)
        self.assertTrue(status_ok)
        self.assertEqual(0, drafts_sent)
        self.assertEqual(["status"], [call["kind"] for call in calls])
        self.assertNotIn(private_path, json.dumps(calls))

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
        with (
            patch(
                "alpaca_bot.sites_relay.build_live_state",
                return_value=_State(_operator_payload()),
            ),
            patch.object(relay._stop, "wait", return_value=False),
        ):
            status_ok, drafts_sent = relay.relay_once(now=T0)
        self.assertFalse(status_ok)
        self.assertEqual(0, drafts_sent)
        self.assertNotIn(TOKEN, json.dumps(events))
        self.assertTrue(
            all(fields["trading_session_affected"] is False for _, fields in events)
        )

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
            return 400, b"{}"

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
        with (
            patch.dict(
                os.environ,
                {
                    "AAB4_SITES_RELAY_TOKEN": TOKEN,
                    "AAB4_SITES_BYPASS_TOKEN": BYPASS_TOKEN,
                    "AAB4_SITES_SIGNING_KEY": SIGNING_KEY,
                },
            ),
            patch(
                "alpaca_bot.render_worker.subprocess.Popen", return_value=process
            ) as popen,
        ):
            self.assertEqual(0, PhaseProcess().run(item, threading.Event()))
        child_environment = popen.call_args.kwargs["env"]
        self.assertNotIn("AAB4_SITES_RELAY_TOKEN", child_environment)
        self.assertNotIn("AAB4_SITES_BYPASS_TOKEN", child_environment)
        self.assertNotIn("AAB4_SITES_SIGNING_KEY", child_environment)


if __name__ == "__main__":
    unittest.main()
