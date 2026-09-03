from __future__ import annotations

from io import BytesIO
from datetime import UTC, datetime, timedelta
import hashlib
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
        "scheduled_for_utc": "2026-08-26T23:00:00Z",
        "started_at_utc": "2026-08-26T23:01:00Z",
        "finished_at_utc": "2026-08-26T23:08:00Z",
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
        self.assertTrue(document["worker_active"])
        self.assertTrue(document["current_session_active"])
        self.assertEqual("BOUNDED_PAPER_ONLY", document["paper_order_authority"])
        self.assertIsNone(document["orders_submitted"])
        self.assertEqual("NOT_VERIFIED", document["orders_evidence"]["status"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", document["live_money"])
        self.assertEqual("NOT_CONFIGURED", document["cloud_operator"]["status"])
        self.assertEqual("NOT_REPORTED", document["cloud_operator"]["model_run_status"])
        self.assertFalse(document["cloud_operator"]["model_ran"])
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
            document = build_status_document(Path("unused"), now=T0)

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
            document = build_status_document(Path("unused"), now=T0)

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
            document = build_status_document(Path("unused"), now=T0)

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
            document = build_status_document(Path("unused"), now=T0)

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
            document = build_status_document(Path("unused"), now=T0)

        self.assertEqual("COMPLETED", document["nightly_scheduler"]["status"])
        self.assertEqual("FAILED_SAFE", document["research_outcome"]["status"])
        self.assertEqual(
            "NIGHTLY_RESEARCH_RESULT_MALFORMED",
            document["research_outcome"]["reason_code"],
        )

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
                "NO_NIGHTLY_SCHEDULER_JOB_REPORTED",
            ),
        )
        for payload, operator, status, reason in cases:
            with self.subTest(reason=reason):
                projection, job = sites_relay_module._nightly_scheduler_projection(
                    payload, operator, now=T0, active_phase=None
                )
                self.assertEqual(status, projection["status"])
                self.assertEqual(reason, projection["reason_code"])
                self.assertIsNone(job)

    def test_scheduler_uses_latest_nightly_record_and_projects_running_states(
        self,
    ) -> None:
        older = _nightly_job()
        older["scheduled_for_utc"] = "2026-08-25T23:00:00Z"
        active = _nightly_job()
        active["status"] = "RUNNING"
        active["started_at_utc"] = "2026-08-27T14:00:00Z"
        payload = {"scheduler": {"status": "AVAILABLE", "jobs": [older, active]}}

        projection, selected = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=T0, active_phase=None
        )
        self.assertIs(selected, active)
        self.assertEqual("RUNNING", projection["status"])
        self.assertEqual("NIGHTLY_JOB_RUNNING", projection["reason_code"])
        self.assertEqual("SCHEDULER_SNAPSHOT", projection["source"])

        active["started_at_utc"] = "2026-08-27T07:00:00Z"
        stale, _ = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=T0, active_phase=None
        )
        self.assertEqual("INTERRUPTED_STALE", stale["status"])
        self.assertEqual("STALE_RUNNING_NIGHTLY_JOB", stale["reason_code"])

        forced_running, _ = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=T0, active_phase="nightly"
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
            now=T0,
            active_phase=None,
        )
        self.assertEqual("FAILED_SAFE", malformed_record["status"])
        self.assertEqual(
            "NIGHTLY_SCHEDULER_RECORD_MALFORMED", malformed_record["reason_code"]
        )

        malformed = _nightly_job()
        malformed["started_at_utc"] = "2026-08-26T22:59:00Z"
        payload = {"scheduler": {"status": "AVAILABLE", "jobs": [malformed]}}
        invalid, job = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=T0, active_phase=None
        )
        self.assertIs(job, malformed)
        self.assertEqual("FAILED_SAFE", invalid["status"])
        self.assertEqual("NIGHTLY_SCHEDULER_TIMELINE_INVALID", invalid["reason_code"])

        malformed["status"] = "FAILED"
        malformed["reason_code"] = "CAPTURE_FAILED_SAFE"
        failed, _ = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=T0, active_phase=None
        )
        self.assertEqual("FAILED_SAFE", failed["status"])
        self.assertEqual("CAPTURE_FAILED_SAFE", failed["reason_code"])

        malformed["status"] = "ALIEN_STATE"
        unknown, _ = sites_relay_module._nightly_scheduler_projection(
            payload, {}, now=T0, active_phase=None
        )
        self.assertEqual("FAILED_SAFE", unknown["status"])
        self.assertEqual(
            "NIGHTLY_SCHEDULER_STATUS_UNRECOGNIZED", unknown["reason_code"]
        )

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
                "normal": float("nan"),
                "nested": ["Bear" + "er " + "abcdefghijklmnopqrstuvwxyz", object()],
            }
        )
        self.assertIsInstance(projected, dict)
        assert isinstance(projected, dict)
        self.assertIsNone(projected["normal"])
        nested = projected["nested"]
        self.assertIsInstance(nested, list)
        assert isinstance(nested, list)
        self.assertEqual("[REDACTED_UNSAFE_VALUE]", nested[0])
        self.assertTrue(str(nested[1]).startswith("<object object at "))
        self.assertNotIn("token", projected)
        self.assertEqual("fallback", sites_relay_module._display("", "fallback"))
        self.assertFalse(sites_relay_module._nightly_input_reason(None))
        self.assertTrue(
            sites_relay_module._contains_unsafe_content({"nested": {"password": "x"}})
        )
        self.assertFalse(sites_relay_module._contains_unsafe_content(["offline", 1]))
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

    def test_start_validates_interval_and_starts_one_dashboard_only_thread(
        self,
    ) -> None:
        relay = SitesRelaySupervisor(
            token=TOKEN,
            bypass_token=BYPASS_TOKEN,
            interval_seconds=0.5,
        )
        with self.assertRaisesRegex(SitesRelayError, "interval"):
            relay.start()

        events: list[tuple[str, dict[str, object]]] = []
        relay = SitesRelaySupervisor(
            token=TOKEN,
            bypass_token=BYPASS_TOKEN,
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


if __name__ == "__main__":
    unittest.main()
