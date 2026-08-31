from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import inspect
import sqlite3
import tempfile
from typing import Any, Mapping
import unittest
from unittest import mock

import alpaca_bot.cli as cli
import alpaca_bot.status_monitor as status_monitor

from alpaca_bot.status_monitor import (
    AMBER,
    GREEN,
    RED,
    CompactStatus,
    _StatusWindow,
    _read_research_worker_status,
    _window_size,
    build_status_state,
    project_compact_status,
    refresh_failure_status,
)


NOW = datetime(2026, 7, 23, 17, 30, tzinfo=timezone.utc)
NIGHTLY_DUE = datetime(2026, 7, 24, 0, 0, tzinfo=timezone.utc)


def official_clock(
    phase: str, *, session_date: str = "2026-07-23"
) -> dict[str, object]:
    if phase == "OFFICIAL_CLOSURE":
        return {
            "status": phase,
            "official_calendar_loaded": True,
            "session_date": session_date,
            "session_open_utc": None,
            "session_close_utc": None,
        }
    if phase == "PRE_MARKET":
        opened = NOW + timedelta(hours=1)
        closed = NOW + timedelta(hours=7, minutes=30)
    elif phase == "OPEN":
        opened = NOW - timedelta(hours=4)
        closed = NOW + timedelta(hours=2, minutes=30)
    elif phase == "AFTER_HOURS":
        opened = NOW - timedelta(hours=8)
        closed = NOW - timedelta(hours=1)
    else:
        raise ValueError("unsupported test clock phase")
    return {
        "status": phase,
        "official_calendar_loaded": True,
        "session_date": session_date,
        "session_open_utc": opened.isoformat(),
        "session_close_utc": closed.isoformat(),
    }


def payload(
    *,
    feed_status: str = "STREAM_ASSISTED",
    freshness_status: str = "STREAM_FRESH",
    age_seconds: int = 5,
    canary: str = "RUNNING_AWAITING_CANDIDATE",
    full_autonomy: str = "RUNNING",
    control_plane: str = "ACTIVE",
    state: str = "DETERMINISTIC_CANARY_READY",
    latest_reason: str = "AUTONOMOUS_SESSION_CANARY_ACTIVE",
    latest_phase: str = "session",
    latest_phase_status: str = "TRUSTED_SESSION_COMPLETE",
    worker_active: bool = True,
    reconciliation_status: str = "RECONCILED_FLAT",
    durable_lifecycle_proven: bool = True,
    session_reason_codes: tuple[str, ...] = (),
    session_display: str = "NOT_RUN",
    symbols_remaining: int | None = None,
    market_clock: dict[str, object] | None = None,
    session_phase_status: str | None = None,
    session_phase_reason: str = "SESSION_ENGINE_FAILED_CLOSED",
    session_phase_age_seconds: int = 5,
    nightly_status: str | None = None,
    nightly_reason: str | None = "FOUR_SYMBOL_CAPTURE_INCOMPLETE",
    nightly_result_status: str | None = "DUE_WORK_PERSISTED",
    nightly_worker_active: bool = False,
) -> dict[str, object]:
    observed = NOW - timedelta(seconds=age_seconds)
    document: dict[str, object] = {
        "dashboard_refresh": {
            "status": "LIVE_LOCAL_SNAPSHOT",
            "observed_at_utc": observed.isoformat(),
            "error_type": None,
        },
        "session_resilience": {
            "status": "SCANNING",
            "reason_codes": session_reason_codes,
            "recorded_at_utc": observed.isoformat(),
            "symbols_remaining": symbols_remaining,
        },
        "autonomy": {
            "status": "READY",
            "scheduler_heartbeat": {
                "fresh": True,
                "observed_at_utc": observed.isoformat(),
            },
            "scheduler_executor_worker": {
                "status": (
                    "ACTIVE_SESSION_WORKER" if worker_active else "INACTIVE"
                ),
                "active": worker_active,
            },
            "phase_work": {
                "latest_receipt": {
                    "phase": latest_phase,
                    "status": latest_phase_status,
                    "reason_code": latest_reason,
                    "observed_at_utc": observed.isoformat(),
                    "durable_lifecycle_proven": durable_lifecycle_proven,
                },
                "latest_receipts_by_phase": (
                    {}
                    if session_phase_status is None
                    else {
                        "session": {
                            "phase": "session",
                            "status": session_phase_status,
                            "reason_code": session_phase_reason,
                            "observed_at_utc": (
                                NOW
                                - timedelta(seconds=session_phase_age_seconds)
                            ).isoformat(),
                        }
                    }
                ),
            },
            "task_installation": {
                "status": "INSTALLED",
                "receipt_valid": True,
                "task_contract_valid": True,
                "private_acl_contract_valid": True,
                "tasks_enabled": True,
                "task_count": 6,
            },
        },
        "operator_view": {
            "safety": {
                "paper_only": True,
                "live_order_routing": False,
                "kill_switch": False,
                # Historical plumbing counts must not influence current health.
                "orders_submitted": 999,
                "paper_fills_observed": 999,
            },
            "autonomy": {
                "state": state,
                "paper_execution_path": "VALIDATED",
                "deterministic_canary": canary,
                "full_autonomy": full_autonomy,
                "control_plane": control_plane,
                "paper_order_authority": "DISABLED",
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
                "latest_phase": latest_phase,
                "latest_reason": latest_reason,
                "session_display": session_display,
            },
            "market": {
                "session": "2026-07-23",
                "startup_bound": True,
                "feed_status": feed_status,
                "freshness_status": freshness_status,
                "stream_status": "RUNNING",
                "decision_authority": "FIXED_ORIGIN_IEX_REST",
                "quote_authority": "FIXED_ORIGIN_IEX_REST",
                "observed_at_utc": observed.isoformat(),
            },
            "reconciliation": {
                "status": reconciliation_status,
                "owned_open_orders": 0,
                "owned_positions": 0,
            },
        },
    }
    if market_clock is not None:
        document["market_clock"] = market_clock
    if nightly_status is not None:
        nightly_started = NIGHTLY_DUE
        nightly_job: dict[str, object] = {
            "job_name": "autonomy_nightly_r1_read_only_preflight",
            "status": nightly_status.lower(),
            "scheduled_for_utc": nightly_started.isoformat(),
            "started_at_utc": nightly_started.isoformat(),
            "finished_at_utc": (
                (nightly_started + timedelta(minutes=5)).isoformat()
                if nightly_status == "COMPLETED"
                else None
            ),
            "result": {
                **(
                    {}
                    if nightly_result_status is None
                    else {"status": nightly_result_status}
                ),
                **(
                    {} if nightly_reason is None else {"reason_code": nightly_reason}
                ),
            },
        }
        document["scheduler"] = {"status": "AVAILABLE", "jobs": [nightly_job]}
        document["night_research_worker"] = {
            "status": "ACTIVE" if nightly_worker_active else "INACTIVE",
            "active": nightly_worker_active,
            "lane": "research",
            "job_name": nightly_job["job_name"] if nightly_worker_active else None,
            "heartbeat_at_utc": NOW.isoformat() if nightly_worker_active else None,
        }
    return document


class StatusProjectionTests(unittest.TestCase):
    def test_nightly_has_a_bounded_start_grace_before_missed(self) -> None:
        starting = NIGHTLY_DUE + timedelta(minutes=2)
        result = project_compact_status(payload(worker_active=False), now_utc=starting)

        self.assertEqual(AMBER, result.lamp)
        self.assertEqual("NIGHT WORK STARTING", result.headline)
        self.assertEqual("NIGHTLY_RESEARCH_DUE", result.reason_code)

    def test_nightly_due_uses_central_standard_time_in_winter(self) -> None:
        winter_due = datetime(2026, 1, 16, 1, 0, tzinfo=timezone.utc)
        result = project_compact_status(
            payload(worker_active=False), now_utc=winter_due
        )

        self.assertEqual(AMBER, result.lamp)
        self.assertEqual("NIGHT WORK STARTING", result.headline)
        self.assertEqual("NIGHTLY_RESEARCH_DUE", result.reason_code)

    def test_nightly_due_uses_central_daylight_time_in_summer(self) -> None:
        summer_due = NIGHTLY_DUE
        result = project_compact_status(
            payload(worker_active=False), now_utc=summer_due
        )

        self.assertEqual(AMBER, result.lamp)
        self.assertEqual("NIGHT WORK STARTING", result.headline)
        self.assertEqual("NIGHTLY_RESEARCH_DUE", result.reason_code)

    def test_nightly_exact_five_minute_start_grace_is_inclusive(self) -> None:
        grace_boundary = NIGHTLY_DUE + timedelta(minutes=5)
        result = project_compact_status(
            payload(worker_active=False), now_utc=grace_boundary
        )

        self.assertEqual(AMBER, result.lamp)
        self.assertEqual("NIGHT WORK STARTING", result.headline)
        self.assertEqual("NIGHTLY_RESEARCH_DUE", result.reason_code)

        after_grace = grace_boundary + timedelta(microseconds=1)
        missed = project_compact_status(
            payload(worker_active=False), now_utc=after_grace
        )
        self.assertEqual(RED, missed.lamp)
        self.assertEqual("NIGHT WORK MISSED", missed.headline)
        self.assertEqual("NIGHTLY_RESEARCH_MISSED", missed.reason_code)

    def test_research_worker_status_reads_fresh_lease_without_writes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / "scheduler.sqlite3"
            started = NOW - timedelta(minutes=5)
            heartbeat = NOW - timedelta(seconds=10)
            expires = NOW + timedelta(minutes=30)
            connection = sqlite3.connect(database)
            try:
                self.assertEqual(
                    "wal",
                    connection.execute("PRAGMA journal_mode=WAL").fetchone()[0],
                )
                connection.executescript(
                    """
                    CREATE TABLE scheduler_leases (
                        lane TEXT PRIMARY KEY,
                        owner TEXT NOT NULL,
                        invocation_token TEXT NOT NULL,
                        expires_at_utc TEXT NOT NULL,
                        heartbeat_at_utc TEXT NOT NULL
                    );
                    CREATE TABLE scheduler_jobs (
                        job_id TEXT PRIMARY KEY,
                        job_name TEXT NOT NULL,
                        lane TEXT NOT NULL,
                        scheduled_for_utc TEXT NOT NULL,
                        status TEXT NOT NULL,
                        started_at_utc TEXT NOT NULL,
                        finished_at_utc TEXT,
                        result_json TEXT NOT NULL
                    );
                    """
                )
                connection.execute(
                    "INSERT INTO scheduler_leases VALUES (?,?,?,?,?)",
                    (
                        "research",
                        "private-owner",
                        "private-token",
                        expires.isoformat(),
                        heartbeat.isoformat(),
                    ),
                )
                connection.execute(
                    "INSERT INTO scheduler_jobs VALUES (?,?,?,?,?,?,?,?)",
                    (
                        "job-1",
                        "autonomy_nightly_r1_read_only_preflight",
                        "research",
                        started.isoformat(),
                        "running",
                        started.isoformat(),
                        None,
                        "{}",
                    ),
                )
                connection.commit()
            finally:
                connection.close()

            result = _read_research_worker_status(database, now_utc=NOW)

            self.assertTrue(result["active"])
            self.assertEqual("ACTIVE", result["status"])
            self.assertNotIn("owner", result)
            self.assertNotIn("invocation_token", result)

    def test_research_worker_status_rejects_unresolved_database_symlink(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "actual.sqlite3"
            sqlite3.connect(target).close()
            link = root / "scheduler.sqlite3"
            try:
                link.symlink_to(target)
            except OSError as exc:
                self.skipTest(f"symlink creation is unavailable: {exc}")

            result = _read_research_worker_status(
                link,
                state_root=root,
                now_utc=NOW,
            )

            self.assertEqual("INVALID", result["status"])
            self.assertFalse(result["active"])

    def test_research_worker_status_rejects_database_outside_state_root(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            parent = Path(temporary)
            state_root = parent / "runtime"
            state_root.mkdir()
            outside = parent / "outside.sqlite3"
            sqlite3.connect(outside).close()

            result = _read_research_worker_status(
                outside,
                state_root=state_root,
                now_utc=NOW,
            )

            self.assertEqual("INVALID", result["status"])
            self.assertFalse(result["active"])

    def test_monitor_refresh_preserves_active_runtime_wal_files(self) -> None:
        class ReadOnlyConnection:
            def __init__(self, connection: sqlite3.Connection) -> None:
                self.connection = connection

            @property
            def row_factory(self) -> object:
                return self.connection.row_factory

            @row_factory.setter
            def row_factory(self, value: Any) -> None:
                self.connection.row_factory = value

            def execute(
                self, statement: str, parameters: object = ()
            ) -> sqlite3.Cursor:
                normalized = " ".join(statement.upper().split())
                self.assert_read_only_statement(normalized)
                return self.connection.execute(statement, parameters)  # type: ignore[arg-type]

            @staticmethod
            def assert_read_only_statement(statement: str) -> None:
                allowed = (
                    "PRAGMA QUERY_ONLY=ON",
                    "PRAGMA JOURNAL_MODE",
                    "PRAGMA QUICK_CHECK",
                    "SELECT ",
                )
                if not statement.startswith(allowed):
                    raise AssertionError(f"status monitor attempted SQL mutation: {statement}")

            def close(self) -> None:
                self.connection.close()

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database = root / "scheduler.sqlite3"
            observed_now = datetime.now(timezone.utc)
            started = observed_now - timedelta(minutes=5)
            heartbeat = observed_now - timedelta(seconds=10)
            expires = observed_now + timedelta(minutes=30)
            writer = sqlite3.connect(database)
            try:
                self.assertEqual(
                    "wal", writer.execute("PRAGMA journal_mode=WAL").fetchone()[0]
                )
                writer.execute("PRAGMA wal_autocheckpoint=0")
                writer.executescript(
                    """
                    CREATE TABLE scheduler_leases (
                        lane TEXT PRIMARY KEY,
                        owner TEXT NOT NULL,
                        invocation_token TEXT NOT NULL,
                        expires_at_utc TEXT NOT NULL,
                        heartbeat_at_utc TEXT NOT NULL
                    );
                    CREATE TABLE scheduler_jobs (
                        job_id TEXT PRIMARY KEY,
                        job_name TEXT NOT NULL,
                        lane TEXT NOT NULL,
                        scheduled_for_utc TEXT NOT NULL,
                        status TEXT NOT NULL,
                        started_at_utc TEXT NOT NULL,
                        finished_at_utc TEXT,
                        result_json TEXT NOT NULL
                    );
                    """
                )
                writer.execute(
                    "INSERT INTO scheduler_leases VALUES (?,?,?,?,?)",
                    (
                        "research",
                        "private-owner",
                        "private-token",
                        expires.isoformat(),
                        heartbeat.isoformat(),
                    ),
                )
                writer.execute(
                    "INSERT INTO scheduler_jobs VALUES (?,?,?,?,?,?,?,?)",
                    (
                        "job-read-only",
                        "autonomy_nightly_r19_bounded_evidence",
                        "research",
                        started.isoformat(),
                        "running",
                        started.isoformat(),
                        None,
                        "{}",
                    ),
                )
                writer.commit()
                before = {
                    item.relative_to(root).as_posix(): (
                        item.read_bytes(),
                        item.stat().st_mtime_ns,
                    )
                    for item in root.rglob("*")
                    if item.is_file()
                }
                self.assertTrue(
                    {
                        "scheduler.sqlite3",
                        "scheduler.sqlite3-wal",
                        "scheduler.sqlite3-shm",
                    }.issubset(before)
                )
                real_connect: Any = sqlite3.connect
                opened: list[str] = []

                def read_only_connect(
                    database_uri: object, *args: object, **kwargs: object
                ) -> ReadOnlyConnection:
                    self.assertIsInstance(database_uri, str)
                    self.assertIn("mode=ro", str(database_uri))
                    self.assertNotIn(database.as_posix(), str(database_uri))
                    self.assertTrue(kwargs.get("uri"))
                    opened.append(str(database_uri))
                    return ReadOnlyConnection(
                        real_connect(database_uri, *args, **kwargs)
                    )

                with (
                    mock.patch.object(
                        cli,
                        "LocalScheduler",
                        side_effect=AssertionError(
                            "status constructed LocalScheduler"
                        ),
                    ),
                    mock.patch.object(
                        Path,
                        "mkdir",
                        side_effect=AssertionError("status attempted mkdir"),
                    ),
                    mock.patch.object(
                        sqlite3, "connect", side_effect=read_only_connect
                    ),
                ):
                    state = build_status_state(root)
                    loader = state.snapshot_loader
                    self.assertIsNotNone(loader)
                    assert loader is not None
                    refreshed = loader()

                scheduler = refreshed["scheduler"]
                self.assertIsInstance(scheduler, Mapping)
                assert isinstance(scheduler, Mapping)
                jobs = scheduler["jobs"]
                self.assertIsInstance(jobs, (list, tuple))
                assert isinstance(jobs, (list, tuple))
                self.assertEqual("AVAILABLE", scheduler["status"])
                self.assertEqual(
                    "autonomy_nightly_r19_bounded_evidence",
                    jobs[0]["job_name"],
                )
                worker = refreshed["night_research_worker"]
                self.assertIsInstance(worker, Mapping)
                assert isinstance(worker, Mapping)
                self.assertTrue(worker["active"])
                self.assertGreaterEqual(len(opened), 2)
                after = {
                    item.relative_to(root).as_posix(): (
                        item.read_bytes(),
                        item.stat().st_mtime_ns,
                    )
                    for item in root.rglob("*")
                    if item.is_file()
                }
                self.assertEqual(before, after)
            finally:
                writer.close()

    def test_after_hours_active_nightly_reports_same_day_session_failure(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=5)
        result = project_compact_status(
            payload(
                worker_active=False,
                session_phase_status="BLOCKED_SAFE",
                nightly_status="RUNNING",
                nightly_worker_active=True,
            ),
            now_utc=after_hours,
        )

        self.assertEqual(RED, result.lamp)
        self.assertEqual("STOPPED SAFELY", result.headline)
        self.assertEqual("SESSION_ENGINE_FAILED_CLOSED", result.reason_code)
        self.assertEqual(
            "SESSION_ENGINE_FAILED_CLOSED",
            result.session_failure_reason_code,
        )

    def test_after_hours_active_nightly_ignores_prior_day_session_failure(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=5)
        result = project_compact_status(
            payload(
                worker_active=False,
                session_phase_status="BLOCKED_SAFE",
                session_phase_age_seconds=86_400,
                nightly_status="RUNNING",
                nightly_worker_active=True,
            ),
            now_utc=after_hours,
        )

        self.assertEqual(AMBER, result.lamp)
        self.assertEqual("NIGHT WORK RUNNING", result.headline)
        self.assertEqual("NIGHTLY_RESEARCH_ACTIVE", result.reason_code)

    def test_after_hours_stale_running_job_is_red(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=5)
        result = project_compact_status(
            payload(
                worker_active=False,
                nightly_status="RUNNING",
                nightly_worker_active=False,
            ),
            now_utc=after_hours,
        )

        self.assertEqual(RED, result.lamp)
        self.assertEqual("NIGHT WORK STALLED", result.headline)

    def test_after_hours_incomplete_nightly_is_amber_not_complete(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)
        result = project_compact_status(
            payload(
                worker_active=False,
                nightly_status="COMPLETED",
                nightly_reason="FOUR_SYMBOL_CAPTURE_INCOMPLETE",
            ),
            now_utc=after_hours,
        )

        self.assertEqual(AMBER, result.lamp)
        self.assertEqual("NIGHT WORK NEEDS DATA", result.headline)
        self.assertEqual("FOUR_SYMBOL_CAPTURE_INCOMPLETE", result.reason_code)

    def test_after_hours_completed_nightly_requires_proven_success_reason(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)
        result = project_compact_status(
            payload(
                nightly_status="COMPLETED",
                nightly_reason="NIGHTLY_WORK_COMPLETED",
                nightly_result_status="TRUSTED_WORKFLOW_COMPLETED",
            ),
            now_utc=after_hours,
        )

        self.assertEqual(GREEN, result.lamp)
        self.assertEqual("NIGHT WORK COMPLETE", result.headline)
        self.assertEqual("NIGHTLY_WORK_COMPLETED", result.reason_code)

    def test_after_hours_completed_nightly_rejects_inner_outcome_reasons(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)
        for reason in (
            "NIGHTLY_VERIFIED_LABEL_EVIDENCE_COMPLETED",
            "NIGHTLY_VERIFIED_NO_CANDIDATES_NO_MODEL_MUTATION",
        ):
            with self.subTest(reason=reason):
                result = project_compact_status(
                    payload(
                        nightly_status="COMPLETED",
                        nightly_reason=reason,
                        nightly_result_status="TRUSTED_WORKFLOW_COMPLETED",
                    ),
                    now_utc=after_hours,
                )

                self.assertEqual(RED, result.lamp)
                self.assertEqual("NIGHT WORK FAILED", result.headline)
                self.assertEqual(reason, result.reason_code)

    def test_after_hours_completed_nightly_reports_same_day_session_failure(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)
        result = project_compact_status(
            payload(
                worker_active=False,
                session_phase_status="BLOCKED_SAFE",
                nightly_status="COMPLETED",
                nightly_reason="NIGHTLY_WORK_COMPLETED",
                nightly_result_status="TRUSTED_WORKFLOW_COMPLETED",
            ),
            now_utc=after_hours,
        )

        self.assertEqual(RED, result.lamp)
        self.assertEqual("STOPPED SAFELY", result.headline)
        self.assertEqual("SESSION_ENGINE_FAILED_CLOSED", result.reason_code)
        self.assertEqual(
            "SESSION_ENGINE_FAILED_CLOSED",
            result.session_failure_reason_code,
        )

    def test_after_hours_completed_nightly_ignores_prior_day_session_failure(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)
        result = project_compact_status(
            payload(
                worker_active=False,
                session_phase_status="BLOCKED_SAFE",
                session_phase_age_seconds=86_400,
                nightly_status="COMPLETED",
                nightly_reason="NIGHTLY_WORK_COMPLETED",
                nightly_result_status="TRUSTED_WORKFLOW_COMPLETED",
            ),
            now_utc=after_hours,
        )

        self.assertEqual(GREEN, result.lamp)
        self.assertEqual("NIGHT WORK COMPLETE", result.headline)
        self.assertEqual("NIGHTLY_WORK_COMPLETED", result.reason_code)

    def test_after_hours_completed_nightly_requires_valid_timeline(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)
        valid = payload(
            nightly_status="COMPLETED",
            nightly_reason="NIGHTLY_WORK_COMPLETED",
            nightly_result_status="TRUSTED_WORKFLOW_COMPLETED",
        )
        scheduler = valid["scheduler"]
        self.assertIsInstance(scheduler, dict)
        job = scheduler["jobs"][0]  # type: ignore[index]
        self.assertIsInstance(job, dict)
        assert isinstance(job, dict)
        scheduled = str(job["scheduled_for_utc"])
        started = str(job["started_at_utc"])

        invalid_timelines = {
            "missing_scheduled": {"scheduled_for_utc": None},
            "malformed_scheduled": {"scheduled_for_utc": "not-a-timestamp"},
            "missing_started": {"started_at_utc": None},
            "malformed_started": {"started_at_utc": "not-a-timestamp"},
            "missing_finished": {"finished_at_utc": None},
            "malformed_finished": {"finished_at_utc": "not-a-timestamp"},
            "started_before_scheduled": {
                "started_at_utc": (
                    datetime.fromisoformat(scheduled) - timedelta(microseconds=1)
                ).isoformat()
            },
            "finished_before_started": {
                "finished_at_utc": (
                    datetime.fromisoformat(started) - timedelta(microseconds=1)
                ).isoformat()
            },
            "finished_in_future": {
                "finished_at_utc": (
                    after_hours + timedelta(microseconds=1)
                ).isoformat()
            },
        }
        for name, changes in invalid_timelines.items():
            with self.subTest(name=name):
                document = payload(
                    nightly_status="COMPLETED",
                    nightly_reason="NIGHTLY_WORK_COMPLETED",
                    nightly_result_status="TRUSTED_WORKFLOW_COMPLETED",
                )
                scheduler = document["scheduler"]
                assert isinstance(scheduler, dict)
                candidate = scheduler["jobs"][0]  # type: ignore[index]
                assert isinstance(candidate, dict)
                candidate.update(changes)

                result = project_compact_status(document, now_utc=after_hours)

                self.assertEqual(RED, result.lamp)
                self.assertEqual("NIGHT WORK EVIDENCE INVALID", result.headline)
                self.assertEqual(
                    "NIGHTLY_RESEARCH_INVALID_TIMELINE", result.reason_code
                )

    def test_after_hours_completed_nightly_with_incomplete_inputs_is_amber(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)

        for reason in (
            "LATEST_OFFICIAL_SESSION_NOT_CAPTURED",
            "NIGHTLY_VERIFIED_FIXTURES_MISSING",
            "NIGHTLY_FIXTURE_ACCOUNTING_INCOMPLETE",
        ):
            with self.subTest(reason=reason):
                result = project_compact_status(
                    payload(nightly_status="COMPLETED", nightly_reason=reason),
                    now_utc=after_hours,
                )

                self.assertEqual(AMBER, result.lamp)
                self.assertEqual("NIGHT WORK NEEDS DATA", result.headline)
                self.assertEqual(reason, result.reason_code)

    def test_after_hours_completed_nightly_blocked_reasons_fail_closed(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)

        for reason in (
            "NIGHTLY_EVIDENCE_INTEGRITY_FAILED",
            "NIGHTLY_WORKFLOW_EVIDENCE_REJECTED",
            "MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED",
            "NIGHTLY_SOMETHING_NEW_AND_UNCLASSIFIED",
        ):
            with self.subTest(reason=reason):
                result = project_compact_status(
                    payload(
                        nightly_status="COMPLETED",
                        nightly_reason=reason,
                        nightly_result_status=(
                            "BLOCKED_SAFE"
                            if reason
                            != "NIGHTLY_SOMETHING_NEW_AND_UNCLASSIFIED"
                            else "TRUSTED_WORKFLOW_COMPLETED"
                        ),
                    ),
                    now_utc=after_hours,
                )

                self.assertEqual(RED, result.lamp)
                self.assertEqual("NIGHT WORK FAILED", result.headline)
                self.assertEqual(reason, result.reason_code)

    def test_after_hours_completed_nightly_missing_reason_fails_closed(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)
        result = project_compact_status(
            payload(
                nightly_status="COMPLETED",
                nightly_reason=None,
                nightly_result_status="TRUSTED_WORKFLOW_COMPLETED",
            ),
            now_utc=after_hours,
        )

        self.assertEqual(RED, result.lamp)
        self.assertEqual("NIGHT WORK FAILED", result.headline)
        self.assertEqual("NIGHTLY_RESULT_NOT_RECORDED", result.reason_code)

    def test_after_hours_completed_nightly_missing_result_status_fails_closed(self) -> None:
        after_hours = NIGHTLY_DUE + timedelta(minutes=10)
        result = project_compact_status(
            payload(
                nightly_status="COMPLETED",
                nightly_reason="NIGHTLY_WORK_COMPLETED",
                nightly_result_status=None,
            ),
            now_utc=after_hours,
        )

        self.assertEqual(RED, result.lamp)
        self.assertEqual("NIGHT WORK FAILED", result.headline)
        self.assertEqual("NIGHTLY_WORK_COMPLETED", result.reason_code)

    def test_detailed_dashboard_uses_canonical_loopback_service(self) -> None:
        """The compact server never substitutes for the approvals dashboard."""

        class FakeState:
            def sanitized(self) -> dict[str, object]:
                return {}

        class FakeWindow:
            details_url: str | None = None

            def __init__(
                self,
                source: object,
                *,
                details_url: str,
                refresh_seconds: int,
                start_minimized: bool,
                on_exit: object,
            ) -> None:
                del source, refresh_seconds, start_minimized, on_exit
                FakeWindow.details_url = details_url

            def run(self) -> None:
                return None

        state = FakeState()
        with (
            mock.patch.object(status_monitor, "build_status_state", return_value=state),
            mock.patch.object(status_monitor, "_StatusWindow", FakeWindow),
            mock.patch.object(status_monitor, "_single_instance_mutex", return_value=object()),
        ):
            self.assertEqual(0, status_monitor.main(["--state-root", "runtime"]))

        self.assertEqual("http://127.0.0.1:8765/", FakeWindow.details_url)

    def test_zero_order_active_stream_session_is_green(self) -> None:
        status = project_compact_status(payload(), now_utc=NOW)

        self.assertEqual(GREEN, status.lamp)
        self.assertEqual("WORKING", status.headline)
        self.assertEqual("No qualifying setup yet", status.trade_status)
        self.assertNotIn("999", str(status.as_dict()))
        self.assertEqual("ACTIVE_SESSION_STREAM_HEALTHY", status.reason_code)

    def test_verified_rest_fallback_is_amber_not_stopped(self) -> None:
        status = project_compact_status(
            payload(
                feed_status="REST_AUTHORITATIVE_FALLBACK",
                freshness_status="REST_AUTHORITATIVE_FALLBACK",
            ),
            now_utc=NOW,
        )

        self.assertEqual(AMBER, status.lamp)
        self.assertEqual("WORKING WITH BACKUP DATA", status.headline)
        self.assertEqual("No qualifying setup yet", status.trade_status)
        self.assertEqual("ACTIVE_SESSION_REST_FALLBACK", status.reason_code)

    def test_symbol_expiry_truthfully_shows_continued_scanning(self) -> None:
        status = project_compact_status(
            payload(
                session_reason_codes=(
                    "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
                    "signal_expired",
                    "EXPIRED_SYMBOL_IWM",
                    "SYMBOLS_REMAINING_3",
                ),
                session_display=(
                    "SCANNING — IWM opportunity expired, 3 symbols remaining"
                ),
                symbols_remaining=3,
            ),
            now_utc=NOW,
        )

        self.assertEqual(GREEN, status.lamp)
        self.assertEqual(
            "SCANNING — IWM opportunity expired, 3 symbols remaining",
            status.headline,
        )
        self.assertEqual(
            "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES", status.reason_code
        )

    def test_symbol_expiry_with_verified_rest_fallback_is_amber(self) -> None:
        status = project_compact_status(
            payload(
                feed_status="REST_AUTHORITATIVE_FALLBACK",
                freshness_status="REST_AUTHORITATIVE_FALLBACK",
                session_reason_codes=(
                    "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
                    "EXPIRED_SYMBOL_IWM",
                    "SYMBOLS_REMAINING_3",
                ),
                session_display=(
                    "SCANNING — IWM opportunity expired, 3 symbols remaining"
                ),
                symbols_remaining=3,
            ),
            now_utc=NOW,
        )

        self.assertEqual(AMBER, status.lamp)
        self.assertEqual(
            "SCANNING — IWM opportunity expired, 3 symbols remaining",
            status.headline,
        )
        self.assertEqual(
            "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES", status.reason_code
        )
        self.assertEqual("IEX REST backup is active", status.data)

    def test_symbol_expiry_with_invalid_decision_data_is_red(self) -> None:
        document = payload(
            session_reason_codes=(
                "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
                "EXPIRED_SYMBOL_IWM",
                "SYMBOLS_REMAINING_3",
            ),
            session_display=(
                "SCANNING — IWM opportunity expired, 3 symbols remaining"
            ),
            symbols_remaining=3,
        )
        market = document["operator_view"]["market"]  # type: ignore[index]
        market["stream_status"] = "FAILED"  # type: ignore[index]
        market["feed_status"] = "HEALTH_EVIDENCE_INVALID"  # type: ignore[index]
        market["freshness_status"] = "UNKNOWN"  # type: ignore[index]

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual(
            "SCANNING — IWM opportunity expired, 3 symbols remaining",
            status.headline,
        )
        self.assertEqual("DECISION_DATA_NOT_VERIFIED", status.reason_code)
        self.assertIn("scanning", status.activity.lower())
        self.assertEqual("No new strategy order expected", status.trade_status)

    def test_infrastructure_retry_is_blocked_but_does_not_show_stopped(self) -> None:
        status = project_compact_status(
            payload(
                session_reason_codes=(
                    "INFRASTRUCTURE_RETRY_IN_PROGRESS",
                    "STACK_FACTORY",
                    "BrokerError",
                ),
                session_display="BLOCKED — infrastructure retry in progress",
                symbols_remaining=3,
            ),
            now_utc=NOW,
        )

        self.assertEqual(AMBER, status.lamp)
        self.assertEqual(
            "BLOCKED — infrastructure retry in progress", status.headline
        )
        self.assertEqual(
            "INFRASTRUCTURE_RETRY_IN_PROGRESS", status.reason_code
        )

    def test_old_blocked_watchdog_reason_is_superseded_by_active_evidence(self) -> None:
        status = project_compact_status(
            payload(
                latest_reason="AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED",
                latest_phase="watchdog",
                latest_phase_status="BLOCKED_SAFE",
            ),
            now_utc=NOW,
        )

        self.assertEqual(GREEN, status.lamp)

    def test_inactive_worker_with_blocked_session_engine_is_red(self) -> None:
        status = project_compact_status(
            payload(
                canary="READY",
                full_autonomy="NOT_PROVEN",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="BLOCKED_SAFE",
                latest_reason="SESSION_ENGINE_EXCEPTION_BEFORE_BROKER_STACK",
            ),
            now_utc=NOW,
        )

        self.assertEqual(RED, status.lamp)
        self.assertEqual("STOPPED SAFELY", status.headline)
        self.assertEqual(
            "SESSION_ENGINE_EXCEPTION_BEFORE_BROKER_STACK",
            status.reason_code,
        )
        self.assertEqual(
            "Autonomous session worker is inactive", status.activity
        )

    def test_inactive_ready_worker_cannot_be_amber_from_fresh_rest_data(
        self,
    ) -> None:
        status = project_compact_status(
            payload(
                feed_status="REST_AUTHORITATIVE_FALLBACK",
                freshness_status="REST_AUTHORITATIVE_FALLBACK",
                canary="READY",
                full_autonomy="NOT_PROVEN",
                worker_active=False,
                latest_phase="premarket",
                latest_phase_status="DUE_WORK_PERSISTED",
                latest_reason="READ_ONLY_PREFLIGHT_PASSED",
            ),
            now_utc=NOW,
        )

        self.assertEqual(RED, status.lamp)
        self.assertEqual("AUTONOMOUS_RUNTIME_NOT_READY", status.reason_code)

    def test_read_only_preflight_without_official_phase_is_amber(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="READ_ONLY_PREFLIGHT",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="DUE_WORK_PENDING",
                latest_reason="DUE_WORK_NOT_READY",
            ),
            now_utc=NOW,
        )

        self.assertEqual(AMBER, status.lamp)
        self.assertEqual("SCHEDULER READY", status.headline)
        self.assertEqual("OFFICIAL_SESSION_PHASE_UNVERIFIED", status.reason_code)
        self.assertEqual(
            "No strategy order expected until the session phase is proven",
            status.trade_status,
        )

    def test_read_only_preflight_with_official_premarket_is_green(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="READ_ONLY_PREFLIGHT",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="DUE_WORK_PENDING",
                latest_reason="DUE_WORK_NOT_READY",
                market_clock=official_clock("PRE_MARKET"),
            ),
            now_utc=NOW,
        )

        self.assertEqual(GREEN, status.lamp)
        self.assertEqual("READY FOR MARKET OPEN", status.headline)
        self.assertEqual("PRESESSION_PREFLIGHT_READY", status.reason_code)

    def test_read_only_preflight_during_official_open_is_red(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="READ_ONLY_PREFLIGHT",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="DUE_WORK_PENDING",
                latest_reason="DUE_WORK_NOT_READY",
                market_clock=official_clock("OPEN"),
            ),
            now_utc=NOW,
        )

        self.assertEqual(RED, status.lamp)
        self.assertEqual("SESSION WORKER INACTIVE", status.headline)
        self.assertEqual("OPEN_SESSION_WORKER_INACTIVE", status.reason_code)

    def test_current_day_session_failure_is_not_masked_by_watchdog(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="READ_ONLY_PREFLIGHT",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="DUE_WORK_PENDING",
                latest_reason="WINDOWS_RUNTIME_FAULT_CLEARED",
                session_phase_status="BLOCKED_SAFE",
                session_phase_reason=(
                    "SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_"
                    "ACQUIRED_MARKETDATAADAPTERERROR"
                ),
            ),
            now_utc=NOW,
        )

        self.assertEqual(RED, status.lamp)
        self.assertEqual("STOPPED SAFELY", status.headline)
        self.assertEqual(
            "SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_"
            "ACQUIRED_MARKETDATAADAPTERERROR",
            status.reason_code,
        )
        self.assertEqual(
            status.reason_code, status.session_failure_reason_code
        )
        self.assertEqual(
            (NOW - timedelta(seconds=5)).isoformat(),
            status.session_failure_at_utc,
        )
        self.assertEqual("WATCHDOG_HEARTBEAT_FRESH", status.watchdog_reason_code)
        self.assertEqual(5, status.watchdog_activity_age_seconds)
        self.assertEqual(5, status.last_activity_age_seconds)
        self.assertEqual("UNKNOWN", status.broker)

    def test_later_watchdog_recovery_never_replaces_terminal_session_reason(
        self,
    ) -> None:
        document = payload(
            canary="NOT_ACTIVE",
            full_autonomy="NOT_PROVEN",
            state="NO_NEW_ENTRIES",
            worker_active=False,
            latest_phase="watchdog",
            latest_phase_status="DUE_WORK_PENDING",
            latest_reason="WINDOWS_RUNTIME_FAULT_CLEARED",
            session_phase_status="BLOCKED_SAFE",
            session_phase_reason="SESSION_CONTROLLER_AUTHORITY_REVOKED",
            session_phase_age_seconds=600,
        )
        autonomy = document["operator_view"]["autonomy"]  # type: ignore[index]
        autonomy["controller_reason"] = "WINDOWS_RUNTIME_FAULT_CLEARED"  # type: ignore[index]
        phase_work = document["autonomy"]["phase_work"]  # type: ignore[index]
        by_phase = phase_work["latest_receipts_by_phase"]  # type: ignore[index]
        by_phase["watchdog"] = {  # type: ignore[index]
            "phase": "watchdog",
            "status": "DUE_WORK_PENDING",
            "reason_code": "WINDOWS_RUNTIME_FAULT_CLEARED",
            "observed_at_utc": (NOW - timedelta(seconds=5)).isoformat(),
        }

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual("STOPPED SAFELY", status.headline)
        self.assertEqual(
            "SESSION_CONTROLLER_AUTHORITY_REVOKED", status.reason_code
        )
        self.assertEqual(
            "SESSION_CONTROLLER_AUTHORITY_REVOKED",
            status.session_failure_reason_code,
        )
        self.assertEqual("WINDOWS_RUNTIME_FAULT_CLEARED", status.watchdog_reason_code)
        self.assertEqual("UNKNOWN", status.broker)
        self.assertIn("does not restore entry authority", status.message)
        self.assertIn("not inferred", status.data)
        self.assertIn("not inferred", status.trade_status)

    def test_blocked_session_keeps_original_failure_separate_from_replay(self) -> None:
        document = payload(
            age_seconds=2,
            canary="NOT_ACTIVE",
            full_autonomy="NOT_PROVEN",
            state="NO_NEW_ENTRIES",
            worker_active=False,
            latest_phase="watchdog",
            latest_phase_status="DUE_WORK_PENDING",
            latest_reason="SESSION_TERMINAL_RECORD_REUSED",
            session_phase_status="BLOCKED_SAFE",
            session_phase_reason="SESSION_ENGINE_FAILED_CLOSED",
            session_phase_age_seconds=600,
        )
        autonomy = document["operator_view"]["autonomy"]  # type: ignore[index]
        autonomy["controller_reason"] = "WINDOWS_RUNTIME_CONTRACT_FAILED"  # type: ignore[index]
        task_installation = document["autonomy"]["task_installation"]  # type: ignore[index]
        task_installation["task_contract_valid"] = False  # type: ignore[index]
        phase_work = document["autonomy"]["phase_work"]  # type: ignore[index]
        by_phase = phase_work["latest_receipts_by_phase"]  # type: ignore[index]
        by_phase["watchdog"] = {  # type: ignore[index]
            "phase": "watchdog",
            "status": "DUE_WORK_PENDING",
            "reason_code": "SESSION_TERMINAL_RECORD_REUSED",
            "observed_at_utc": (NOW - timedelta(seconds=4)).isoformat(),
        }
        flat_proof_at = NOW - timedelta(hours=2)
        document["reconciliation"] = {
            "status": "RECONCILED_FLAT",
            "observed_at_utc": flat_proof_at.isoformat(),
            "broker_truth_queried": True,
            "flat": True,
            "local_owned_open_orders": 0,
            "local_owned_positions": 0,
        }

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual("STOPPED SAFELY", status.headline)
        self.assertEqual("SESSION_ENGINE_FAILED_CLOSED", status.reason_code)
        self.assertEqual(
            "SESSION_ENGINE_FAILED_CLOSED",
            status.session_failure_reason_code,
        )
        self.assertEqual(
            (NOW - timedelta(seconds=600)).isoformat(),
            status.session_failure_at_utc,
        )
        self.assertEqual(
            "SESSION_TERMINAL_RECORD_REUSED", status.watchdog_reason_code
        )
        self.assertEqual(4, status.watchdog_activity_age_seconds)
        self.assertEqual(4, status.last_activity_age_seconds)
        self.assertEqual(
            f"Not reverified — last flat proof at {flat_proof_at.isoformat()}",
            status.broker,
        )
        rendered = " ".join(str(value) for value in status.as_dict().values()).lower()
        self.assertNotIn("market closed", rendered)
        self.assertNotIn("next session", rendered)

    def test_blocked_session_rejects_malformed_or_provider_text_evidence(
        self,
    ) -> None:
        document = payload(
            canary="NOT_ACTIVE",
            full_autonomy="NOT_PROVEN",
            state="NO_NEW_ENTRIES",
            worker_active=False,
            latest_phase="watchdog",
            latest_phase_status="DUE_WORK_PENDING",
            latest_reason="DUE_WORK_NOT_READY",
            session_phase_status="BLOCKED_SAFE",
        )
        autonomy = document["operator_view"]["autonomy"]  # type: ignore[index]
        autonomy["controller_reason"] = (  # type: ignore[index]
            "RuntimeError: provider secret payload"
        )
        phase_work = document["autonomy"]["phase_work"]  # type: ignore[index]
        by_phase = phase_work["latest_receipts_by_phase"]  # type: ignore[index]
        session_receipt = by_phase["session"]  # type: ignore[index]
        session_receipt["reason_code"] = "BrokerError: secret provider response"  # type: ignore[index]
        session_receipt["observed_at_utc"] = "malformed-session-time"  # type: ignore[index]
        by_phase["watchdog"] = {  # type: ignore[index]
            "phase": "watchdog",
            "status": "DUE_WORK_PENDING",
            "reason_code": "ProviderError: secret replay response",
            "observed_at_utc": (NOW + timedelta(seconds=1)).isoformat(),
        }
        document["autonomy"]["scheduler_heartbeat"] = {  # type: ignore[index]
            "fresh": True,
            "observed_at_utc": "malformed-heartbeat-time",
        }
        document["reconciliation"] = {
            "status": "RECONCILED_FLAT",
            "observed_at_utc": "malformed-flat-proof-time",
            "broker_truth_queried": True,
            "flat": True,
            "local_owned_open_orders": 0,
            "local_owned_positions": 0,
        }

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual("STOPPED SAFELY", status.headline)
        self.assertEqual("SESSION_ATTEMPT_EVIDENCE_INVALID", status.reason_code)
        self.assertEqual("UNKNOWN", status.broker)
        self.assertIsNone(status.session_failure_reason_code)
        self.assertIsNone(status.session_failure_at_utc)
        self.assertIsNone(status.watchdog_reason_code)
        self.assertIsNone(status.watchdog_activity_age_seconds)
        rendered = str(status.as_dict()).lower()
        self.assertNotIn("provider", rendered)
        self.assertNotIn("brokererror", rendered)
        self.assertNotIn("secret", rendered)

    def test_same_day_blocked_session_with_bad_reason_uses_safe_fallback(
        self,
    ) -> None:
        document = payload(
            canary="NOT_ACTIVE",
            full_autonomy="NOT_PROVEN",
            state="READ_ONLY_PREFLIGHT",
            worker_active=False,
            latest_phase="watchdog",
            latest_phase_status="DUE_WORK_PENDING",
            latest_reason="DUE_WORK_NOT_READY",
            session_phase_status="BLOCKED_SAFE",
        )
        by_phase = document["autonomy"]["phase_work"][  # type: ignore[index]
            "latest_receipts_by_phase"
        ]
        session_receipt = by_phase["session"]  # type: ignore[index]
        session_receipt["reason_code"] = "ProviderError: secret response"  # type: ignore[index]

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual("STOPPED SAFELY", status.headline)
        self.assertEqual("SESSION_ATTEMPT_FAILED", status.reason_code)
        self.assertEqual(
            "SESSION_ATTEMPT_FAILED", status.session_failure_reason_code
        )
        self.assertEqual(
            (NOW - timedelta(seconds=5)).isoformat(),
            status.session_failure_at_utc,
        )
        rendered = str(status.as_dict()).lower()
        self.assertNotIn("provider", rendered)
        self.assertNotIn("secret", rendered)

    def test_session_provenance_rejects_misbound_or_missing_phase(self) -> None:
        for embedded_phase in ("watchdog", None):
            with self.subTest(embedded_phase=embedded_phase):
                document = payload(
                    canary="NOT_ACTIVE",
                    full_autonomy="NOT_PROVEN",
                    state="READ_ONLY_PREFLIGHT",
                    worker_active=False,
                    latest_phase="watchdog",
                    latest_phase_status="DUE_WORK_PENDING",
                    latest_reason="DUE_WORK_NOT_READY",
                    session_phase_status="BLOCKED_SAFE",
                )
                by_phase = document["autonomy"]["phase_work"][  # type: ignore[index]
                    "latest_receipts_by_phase"
                ]
                session_receipt = by_phase["session"]  # type: ignore[index]
                if embedded_phase is None:
                    del session_receipt["phase"]  # type: ignore[index]
                else:
                    session_receipt["phase"] = embedded_phase  # type: ignore[index]
                by_phase["watchdog"] = {  # type: ignore[index]
                    "phase": "watchdog",
                    "status": "DUE_WORK_PENDING",
                    "reason_code": "SESSION_TERMINAL_RECORD_REUSED",
                    "observed_at_utc": (NOW - timedelta(seconds=2)).isoformat(),
                }

                status = project_compact_status(document, now_utc=NOW)

                self.assertEqual(RED, status.lamp)
                self.assertEqual("STOPPED SAFELY", status.headline)
                self.assertEqual(
                    "SESSION_ATTEMPT_EVIDENCE_INVALID", status.reason_code
                )
                self.assertEqual("UNKNOWN", status.broker)
                self.assertIsNone(status.session_failure_reason_code)
                self.assertIsNone(status.session_failure_at_utc)
                self.assertIsNone(status.watchdog_reason_code)
                self.assertIsNone(status.watchdog_activity_age_seconds)

    def test_prior_day_session_failure_does_not_poison_premarket(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="READ_ONLY_PREFLIGHT",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="DUE_WORK_PENDING",
                latest_reason="DUE_WORK_NOT_READY",
                market_clock=official_clock("PRE_MARKET"),
                session_phase_status="BLOCKED_SAFE",
                session_phase_age_seconds=86_400,
            ),
            now_utc=NOW,
        )

        self.assertEqual(GREEN, status.lamp)
        self.assertEqual("READY FOR MARKET OPEN", status.headline)

    def test_stale_embedded_watchdog_fresh_flag_is_not_green(self) -> None:
        status = project_compact_status(
            payload(
                age_seconds=901,
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="READ_ONLY_PREFLIGHT",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="DUE_WORK_PENDING",
                latest_reason="DUE_WORK_NOT_READY",
                market_clock=official_clock("PRE_MARKET"),
            ),
            now_utc=NOW,
        )

        self.assertEqual(RED, status.lamp)
        self.assertEqual("AUTONOMOUS_RUNTIME_NOT_READY", status.reason_code)

    def test_stale_official_clock_cannot_claim_premarket(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="READ_ONLY_PREFLIGHT",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="DUE_WORK_PENDING",
                latest_reason="DUE_WORK_NOT_READY",
                market_clock=official_clock(
                    "PRE_MARKET", session_date="2026-07-22"
                ),
            ),
            now_utc=NOW,
        )

        self.assertEqual(AMBER, status.lamp)
        self.assertEqual("OFFICIAL_SESSION_PHASE_UNVERIFIED", status.reason_code)

    def test_open_session_idle_reason_cannot_claim_market_closed(self) -> None:
        for reason in ("NO_QUALIFYING_CANDIDATE", "WAITING_FOR_OPEN"):
            with self.subTest(reason=reason):
                status = project_compact_status(
                    payload(
                        canary="NOT_ACTIVE",
                        full_autonomy="NOT_PROVEN",
                        state="READ_ONLY_PREFLIGHT",
                        worker_active=False,
                        latest_phase="watchdog",
                        latest_phase_status="DUE_WORK_PENDING",
                        latest_reason=reason,
                        market_clock=official_clock("OPEN"),
                    ),
                    now_utc=NOW,
                )

                self.assertEqual(RED, status.lamp)
                self.assertEqual("OPEN_SESSION_WORKER_INACTIVE", status.reason_code)

    def test_same_day_session_failure_remains_visible_after_close(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="READ_ONLY_PREFLIGHT",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="DUE_WORK_PENDING",
                latest_reason="OFFICIAL_SESSION_CLOSED",
                session_phase_status="BLOCKED_SAFE",
                market_clock=official_clock("AFTER_HOURS"),
            ),
            now_utc=NOW,
        )

        self.assertEqual(RED, status.lamp)
        self.assertEqual("SESSION_ENGINE_FAILED_CLOSED", status.reason_code)

    def test_no_new_entries_with_zero_orders_is_red(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="NO_NEW_ENTRIES",
                worker_active=False,
                latest_phase="session",
                latest_phase_status="BLOCKED_SAFE",
                latest_reason="SESSION_ENGINE_FAILED_CLOSED",
            ),
            now_utc=NOW,
        )

        self.assertEqual(RED, status.lamp)
        self.assertEqual("RUNTIME_STATE_NO_NEW_ENTRIES", status.reason_code)
        self.assertEqual("UNKNOWN", status.broker)

    def test_paper_authority_disabled_while_waiting_is_not_a_failure(self) -> None:
        document = payload()
        autonomy = document["operator_view"]["autonomy"]  # type: ignore[index]
        autonomy["paper_order_authority"] = "DISABLED"  # type: ignore[index]

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(GREEN, status.lamp)

    def test_stale_active_market_evidence_is_red(self) -> None:
        status = project_compact_status(payload(age_seconds=61), now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual("SESSION_ACTIVITY_STALE", status.reason_code)

    def test_market_closed_with_healthy_control_plane_is_green_ready(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                state="READ_ONLY_PREFLIGHT",
                latest_reason="OFFICIAL_SESSION_CLOSED",
                latest_phase_status="BLOCKED_SAFE",
                worker_active=False,
                market_clock=official_clock("OFFICIAL_CLOSURE"),
            ),
            now_utc=NOW,
        )

        self.assertEqual(GREEN, status.lamp)
        self.assertEqual("READY", status.headline)
        self.assertIn("Market closed", status.message)

    def test_completed_owner_lifecycle_is_green_only_when_reconciled_flat(
        self,
    ) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="LIFECYCLE_PROVEN",
                worker_active=False,
                latest_phase="session",
                latest_phase_status="TRUSTED_SESSION_COMPLETE",
                latest_reason="OWNER_SCOPED_LIFECYCLE_COMPLETE",
            ),
            now_utc=NOW,
        )

        self.assertEqual(GREEN, status.lamp)
        self.assertEqual("SESSION COMPLETE", status.headline)
        self.assertEqual(
            "OWNER_SCOPED_LIFECYCLE_COMPLETE", status.reason_code
        )
        self.assertEqual("Flat - no owned open orders", status.broker)

        for reconciliation_status in (
            "RECONCILED_WITH_OWNED_EXPOSURE",
            "STARTUP_RECONCILIATION_MISMATCH",
        ):
            with self.subTest(reconciliation_status=reconciliation_status):
                unsafe = project_compact_status(
                    payload(
                        canary="NOT_ACTIVE",
                        full_autonomy="LIFECYCLE_PROVEN",
                        worker_active=False,
                        latest_phase="session",
                        latest_phase_status="TRUSTED_SESSION_COMPLETE",
                        latest_reason="OWNER_SCOPED_LIFECYCLE_COMPLETE",
                        reconciliation_status=reconciliation_status,
                    ),
                    now_utc=NOW,
                )
                self.assertEqual(RED, unsafe.lamp)

    def test_untrusted_completed_reason_stays_red(self) -> None:
        status = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="NOT_PROVEN",
                worker_active=False,
                latest_phase="session",
                latest_phase_status="SAFE_DISABLED",
                latest_reason="OWNER_SCOPED_LIFECYCLE_COMPLETE",
            ),
            now_utc=NOW,
        )

        self.assertEqual(RED, status.lamp)
        self.assertEqual("OWNER_SCOPED_LIFECYCLE_COMPLETE", status.reason_code)

    def test_completed_owner_lifecycle_requires_durable_current_session_proof(
        self,
    ) -> None:
        not_durable = project_compact_status(
            payload(
                canary="NOT_ACTIVE",
                full_autonomy="LIFECYCLE_PROVEN",
                worker_active=False,
                latest_phase="session",
                latest_phase_status="TRUSTED_SESSION_COMPLETE",
                latest_reason="OWNER_SCOPED_LIFECYCLE_COMPLETE",
                durable_lifecycle_proven=False,
            ),
            now_utc=NOW,
        )
        previous_session = payload(
            canary="NOT_ACTIVE",
            full_autonomy="LIFECYCLE_PROVEN",
            worker_active=False,
            latest_phase="session",
            latest_phase_status="TRUSTED_SESSION_COMPLETE",
            latest_reason="OWNER_SCOPED_LIFECYCLE_COMPLETE",
            age_seconds=86_400,
        )
        previous_session["operator_view"]["market"]["session"] = "2026-07-22"  # type: ignore[index]
        stale = project_compact_status(previous_session, now_utc=NOW)

        self.assertEqual(RED, not_durable.lamp)
        self.assertEqual("AUTONOMOUS_RUNTIME_NOT_READY", not_durable.reason_code)
        self.assertEqual(RED, stale.lamp)
        self.assertEqual("AUTONOMOUS_RUNTIME_NOT_READY", stale.reason_code)

    def test_reused_terminal_no_trade_session_is_green_only_when_flat(
        self,
    ) -> None:
        status = project_compact_status(
            payload(
                canary="READY",
                full_autonomy="NOT_PROVEN",
                state="DETERMINISTIC_CANARY_READY",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="TRUSTED_SESSION_NO_TRADE",
                latest_reason="SESSION_TERMINAL_RECORD_REUSED",
            ),
            now_utc=NOW,
        )

        self.assertEqual(GREEN, status.lamp)
        self.assertEqual("SESSION COMPLETE", status.headline)
        self.assertEqual("SESSION_TERMINAL_RECORD_REUSED", status.reason_code)
        self.assertIn("No additional strategy order", status.trade_status)

        not_flat = project_compact_status(
            payload(
                canary="READY",
                full_autonomy="NOT_PROVEN",
                state="DETERMINISTIC_CANARY_READY",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="TRUSTED_SESSION_NO_TRADE",
                latest_reason="SESSION_TERMINAL_RECORD_REUSED",
                reconciliation_status="RECONCILED_WITH_OWNED_EXPOSURE",
            ),
            now_utc=NOW,
        )
        self.assertEqual(RED, not_flat.lamp)

    def test_terminal_no_trade_display_names_exhaustion_or_cutoff(self) -> None:
        cases = (
            (
                ("ALL_SYMBOLS_EXHAUSTED_NO_TRADE",),
                "SESSION COMPLETE — all symbols exhausted",
            ),
            (
                ("NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF",),
                "SESSION COMPLETE — entry cutoff reached",
            ),
        )
        for reasons, display in cases:
            with self.subTest(display=display):
                status = project_compact_status(
                    payload(
                        canary="READY",
                        full_autonomy="NOT_PROVEN",
                        state="DETERMINISTIC_CANARY_READY",
                        worker_active=False,
                        latest_phase="watchdog",
                        latest_phase_status="TRUSTED_SESSION_NO_TRADE",
                        latest_reason="SESSION_TERMINAL_RECORD_REUSED",
                        session_reason_codes=reasons,
                        session_display=display,
                        symbols_remaining=0,
                    ),
                    now_utc=NOW,
                )
                self.assertEqual(GREEN, status.lamp)
                self.assertEqual(display, status.headline)

    def test_watchdog_reused_completed_lifecycle_requires_durable_proof(
        self,
    ) -> None:
        status = project_compact_status(
            payload(
                canary="READY",
                full_autonomy="NOT_PROVEN",
                state="DETERMINISTIC_CANARY_READY",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="TRUSTED_SESSION_COMPLETE",
                latest_reason="SESSION_TERMINAL_RECORD_REUSED",
                durable_lifecycle_proven=True,
            ),
            now_utc=NOW,
        )
        not_durable = project_compact_status(
            payload(
                canary="READY",
                full_autonomy="NOT_PROVEN",
                state="DETERMINISTIC_CANARY_READY",
                worker_active=False,
                latest_phase="watchdog",
                latest_phase_status="TRUSTED_SESSION_COMPLETE",
                latest_reason="SESSION_TERMINAL_RECORD_REUSED",
                durable_lifecycle_proven=False,
            ),
            now_utc=NOW,
        )

        self.assertEqual(GREEN, status.lamp)
        self.assertIn("lifecycle complete", status.trade_status)
        self.assertEqual(RED, not_durable.lamp)

    def test_live_money_prohibition_loss_is_red(self) -> None:
        document = payload()
        autonomy = document["operator_view"]["autonomy"]  # type: ignore[index]
        autonomy["live_money_authority"] = "UNKNOWN"  # type: ignore[index]

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual("LIVE_MONEY_LOCK_NOT_PROVEN", status.reason_code)

    def test_active_worker_without_validated_paper_path_is_red(self) -> None:
        document = payload()
        autonomy = document["operator_view"]["autonomy"]  # type: ignore[index]
        autonomy["paper_execution_path"] = "AWAITING_MACHINE_EVIDENCE"  # type: ignore[index]

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual(
            "PAPER_EXECUTION_PATH_NOT_VALIDATED", status.reason_code
        )

    def test_invalid_task_contract_is_red(self) -> None:
        document = payload()
        task = document["autonomy"]["task_installation"]  # type: ignore[index]
        task["tasks_enabled"] = False  # type: ignore[index]

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual("WINDOWS_TASK_CONTRACT_NOT_PROVEN", status.reason_code)

    def test_verified_linux_systemd_contract_is_not_evaluated_as_windows(self) -> None:
        document = payload(
            canary="NOT_ACTIVE",
            full_autonomy="NOT_PROVEN",
            state="READ_ONLY_PREFLIGHT",
            worker_active=False,
            latest_phase="watchdog",
            latest_phase_status="DUE_WORK_PENDING",
            latest_reason="DUE_WORK_NOT_READY",
            market_clock=official_clock("PRE_MARKET"),
        )
        document["autonomy"]["task_installation"] = {  # type: ignore[index]
            "status": "INSTALLED",
            "receipt_valid": True,
            "task_contract_valid": True,
            "private_acl_contract_valid": True,
            "private_acl_reason_code": "LINUX_HOST_CONTRACT_VALID",
            "platform": "LINUX_SYSTEMD",
        }

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(GREEN, status.lamp)
        self.assertEqual("READY FOR MARKET OPEN", status.headline)
        self.assertNotEqual("WINDOWS_TASK_CONTRACT_NOT_PROVEN", status.reason_code)

    def test_verified_render_contract_is_not_evaluated_as_windows(self) -> None:
        document = payload(
            canary="NOT_ACTIVE",
            full_autonomy="NOT_PROVEN",
            state="READ_ONLY_PREFLIGHT",
            worker_active=False,
            latest_phase="watchdog",
            latest_phase_status="DUE_WORK_PENDING",
            latest_reason="DUE_WORK_NOT_READY",
            market_clock=official_clock("PRE_MARKET"),
        )
        document["autonomy"]["task_installation"] = {  # type: ignore[index]
            "status": "INSTALLED",
            "receipt_valid": True,
            "task_contract_valid": True,
            "private_acl_contract_valid": True,
            "private_acl_reason_code": "RENDER_HOST_CONTRACT_VALID",
            "platform": "RENDER_BACKGROUND_WORKER",
            "render_service_id_sha256": "1" * 64,
            "render_git_commit": "2" * 40,
            "render_cutover_epoch_sha256": "3" * 64,
        }

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(GREEN, status.lamp)
        self.assertNotEqual("WINDOWS_TASK_CONTRACT_NOT_PROVEN", status.reason_code)

    def test_malformed_render_contract_fails_closed_with_render_reason(self) -> None:
        document = payload(
            canary="NOT_ACTIVE",
            full_autonomy="NOT_PROVEN",
            state="READ_ONLY_PREFLIGHT",
            worker_active=False,
            latest_phase="watchdog",
            latest_phase_status="DUE_WORK_PENDING",
            latest_reason="DUE_WORK_NOT_READY",
            market_clock=official_clock("PRE_MARKET"),
        )
        document["autonomy"]["task_installation"] = {  # type: ignore[index]
            "status": "INSTALLED",
            "receipt_valid": True,
            "task_contract_valid": True,
            "private_acl_contract_valid": True,
            "private_acl_reason_code": "RENDER_HOST_CONTRACT_VALID",
            "platform": "RENDER_BACKGROUND_WORKER",
            "render_service_id_sha256": "bad",
            "render_git_commit": "2" * 40,
            "render_cutover_epoch_sha256": "3" * 64,
        }

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual("RENDER_HOST_CONTRACT_NOT_PROVEN", status.reason_code)

    def test_malformed_linux_systemd_contract_fails_closed_with_linux_reason(
        self,
    ) -> None:
        document = payload(
            canary="NOT_ACTIVE",
            full_autonomy="NOT_PROVEN",
            state="READ_ONLY_PREFLIGHT",
            worker_active=False,
            latest_phase="watchdog",
            latest_phase_status="DUE_WORK_PENDING",
            latest_reason="DUE_WORK_NOT_READY",
            market_clock=official_clock("PRE_MARKET"),
        )
        # A Windows-only field may not be used to pad a Linux proof.
        document["autonomy"]["task_installation"] = {  # type: ignore[index]
            "status": "INSTALLED",
            "receipt_valid": True,
            "task_contract_valid": True,
            "private_acl_contract_valid": True,
            "private_acl_reason_code": "LINUX_HOST_CONTRACT_VALID",
            "platform": "LINUX_SYSTEMD",
            "tasks_enabled": True,
        }

        status = project_compact_status(document, now_utc=NOW)

        self.assertEqual(RED, status.lamp)
        self.assertEqual("STOPPED SAFELY", status.headline)
        self.assertEqual("LINUX_SYSTEMD_CONTRACT_NOT_PROVEN", status.reason_code)

    def test_unresolved_reconciliation_is_red(self) -> None:
        status = project_compact_status(
            payload(reconciliation_status="STARTUP_RECONCILIATION_MISMATCH"),
            now_utc=NOW,
        )

        self.assertEqual(RED, status.lamp)
        self.assertIn("RECONCILIATION_", status.reason_code)

    def test_hard_fail_fields_never_render_green(self) -> None:
        for path, value in (
            (("operator_view", "safety", "kill_switch"), True),
            (("autonomy", "status"), "TAMPERED_FAIL_CLOSED"),
            (("operator_view", "reconciliation", "status"), "STARTUP_RECONCILIATION_MISMATCH"),
        ):
            with self.subTest(path=path):
                document = payload()
                selected = document
                for key in path[:-1]:
                    selected = selected[key]  # type: ignore[index]
                selected[path[-1]] = value  # type: ignore[index]
                status = project_compact_status(document, now_utc=NOW)
                self.assertNotEqual(GREEN, status.lamp)

    def test_refresh_hysteresis_retains_then_rejects_last_good(self) -> None:
        good = project_compact_status(payload(), now_utc=NOW)

        first = refresh_failure_status(good, consecutive_failures=1)
        third = refresh_failure_status(good, consecutive_failures=3)

        self.assertEqual(AMBER, first.lamp)
        self.assertEqual(good.broker, first.broker)
        self.assertEqual(RED, third.lamp)
        self.assertEqual("STATUS UNAVAILABLE", third.headline)

    def test_failure_without_prior_status_is_red_and_sanitized(self) -> None:
        status = refresh_failure_status(None, consecutive_failures=1)

        self.assertEqual(RED, status.lamp)
        self.assertNotIn("exception", str(status.as_dict()).lower())
        self.assertNotIn("secret", str(status.as_dict()).lower())

    def test_summary_is_a_small_fixed_schema(self) -> None:
        status = project_compact_status(payload(), now_utc=NOW)

        self.assertIsInstance(status, CompactStatus)
        self.assertEqual(
            {
                "lamp",
                "headline",
                "message",
                "activity",
                "data",
                "broker",
                "trade_status",
                "safety",
                "last_verified_at_utc",
                "last_activity_age_seconds",
                "reason_code",
                "session_failure_reason_code",
                "session_failure_at_utc",
                "watchdog_reason_code",
                "watchdog_activity_age_seconds",
            },
            set(status.as_dict()),
        )

    def test_shortcut_installer_uses_pythonw_and_starts_login_copy_minimized(
        self,
    ) -> None:
        repository = Path(__file__).resolve().parents[1]
        script = (
            repository / "ops" / "autonomy" / "install_status_monitor_shortcuts.ps1"
        ).read_text(encoding="utf-8")

        self.assertIn(r".venv\Scripts\pythonw.exe", script)
        self.assertIn("-m alpaca_bot.status_monitor", script)
        self.assertIn('[Environment]::GetFolderPath("Desktop")', script)
        self.assertIn('[Environment]::GetFolderPath("Startup")', script)
        self.assertIn("--start-minimized", script)
        self.assertNotIn(".env", script)

    def test_monitor_grows_to_keep_wrapped_controls_visible(self) -> None:
        class FakeRoot:
            def __init__(self) -> None:
                self.minimum: tuple[int, int] | None = None
                self.geometry_value: str | None = None

            def update_idletasks(self) -> None:
                return None

            def winfo_reqwidth(self) -> int:
                return 428

            def winfo_reqheight(self) -> int:
                return 486

            def winfo_width(self) -> int:
                return 430

            def winfo_height(self) -> int:
                return 390

            def winfo_screenwidth(self) -> int:
                return 1920

            def winfo_screenheight(self) -> int:
                return 1080

            def minsize(self, width: int, height: int) -> None:
                self.minimum = (width, height)

            def geometry(self, value: str) -> None:
                self.geometry_value = value

        root = FakeRoot()
        window = object.__new__(_StatusWindow)
        window.root = root  # type: ignore[assignment]
        window._fit_window_to_contents()

        self.assertEqual((430, 390), root.minimum)
        self.assertEqual("430x486", root.geometry_value)
        self.assertEqual(
            (430, 486), _window_size(428, 486, 430, 390, 1920, 1080)
        )
        self.assertEqual(
            (1880, 1000), _window_size(3000, 3000, 430, 390, 1920, 1080)
        )

        constructor = inspect.getsource(_StatusWindow.__init__)
        self.assertLess(
            constructor.index("\n        buttons = tk.Frame"),
            constructor.index("\n        top = tk.Frame"),
        )
        self.assertIn('buttons.pack(side="bottom"', constructor)
        for label in ("Refresh now", "Detailed dashboard", "Exit monitor"):
            self.assertIn(label, constructor)


if __name__ == "__main__":
    unittest.main()
