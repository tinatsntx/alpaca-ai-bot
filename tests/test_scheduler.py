from __future__ import annotations

import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from alpaca_bot.scheduler import (
    IntradayMutationBlocked,
    JobOverlap,
    LocalScheduler,
    deterministic_job_id,
)


class SchedulerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.now = datetime(2026, 7, 20, 23, 0, tzinfo=timezone.utc)
        self.scheduler = LocalScheduler(
            Path(self.temp.name) / "scheduler.sqlite3", now=lambda: self.now
        )

    def test_deterministic_job_id_is_timezone_normalized(self) -> None:
        left = deterministic_job_id("nightly", self.now)
        right = deterministic_job_id("nightly", self.now.astimezone(timezone(timedelta(hours=-5))))
        self.assertEqual(left, right)

    def test_completed_job_is_idempotently_reused(self) -> None:
        calls: list[str] = []

        def handler(job_id: str) -> dict[str, object]:
            calls.append(job_id)
            return {"labels_finalized": 0, "status": "no_mature_labels"}

        first = self.scheduler.run_once(
            job_name="nightly",
            lane="research",
            scheduled_for=self.now,
            owner="test-owner",
            handler=handler,
        )
        second = self.scheduler.run_once(
            job_name="nightly",
            lane="research",
            scheduled_for=self.now,
            owner="another-owner",
            handler=handler,
        )
        self.assertFalse(first.reused)
        self.assertTrue(second.reused)
        self.assertEqual(1, len(calls))
        self.assertEqual(first.result, second.result)

    def test_unexpired_foreign_lane_blocks_overlap(self) -> None:
        with self.scheduler._connection() as connection:  # exercise durable crash residue
            connection.execute(
                "INSERT INTO scheduler_leases "
                "(lane, owner, invocation_token, expires_at_utc, heartbeat_at_utc) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    "research",
                    "foreign-owner",
                    "foreign-token",
                    (self.now + timedelta(minutes=5)).isoformat(),
                    self.now.isoformat(),
                ),
            )
        with self.assertRaises(JobOverlap):
            self.scheduler.run_once(
                job_name="weekly",
                lane="research",
                scheduled_for=self.now,
                owner="test-owner",
                handler=lambda _: {},
            )

    def test_same_owner_cannot_overlap_two_invocations(self) -> None:
        started = threading.Event()
        release = threading.Event()
        errors: list[BaseException] = []

        def first_handler(_: str) -> dict[str, object]:
            started.set()
            release.wait(timeout=3)
            return {"status": "done"}

        def run_first() -> None:
            try:
                self.scheduler.run_once(
                    job_name="weekly",
                    lane="research",
                    scheduled_for=self.now,
                    owner="same-owner",
                    handler=first_handler,
                    lease_ttl=timedelta(seconds=1),
                )
            except BaseException as exc:  # test thread captures for assertion
                errors.append(exc)

        thread = threading.Thread(target=run_first)
        thread.start()
        self.assertTrue(started.wait(timeout=2))
        try:
            with self.assertRaises(JobOverlap):
                self.scheduler.run_once(
                    job_name="nightly",
                    lane="research",
                    scheduled_for=self.now + timedelta(minutes=1),
                    owner="same-owner",
                    handler=lambda _: {},
                )
        finally:
            release.set()
            thread.join(timeout=3)
        self.assertFalse(thread.is_alive())
        self.assertEqual([], errors)

    def test_active_lane_reports_only_sanitized_running_worker_proof(self) -> None:
        started = threading.Event()
        release = threading.Event()
        errors: list[BaseException] = []

        def handler(_: str) -> dict[str, object]:
            started.set()
            release.wait(timeout=3)
            return {"status": "done"}

        def run_worker() -> None:
            try:
                self.scheduler.run_once(
                    job_name="autonomy_session_r4_ready",
                    lane="executor",
                    scheduled_for=self.now,
                    owner="private-worker-owner",
                    handler=handler,
                    lease_ttl=timedelta(seconds=1),
                )
            except BaseException as exc:  # test thread captures for assertion
                errors.append(exc)

        thread = threading.Thread(target=run_worker)
        thread.start()
        self.assertTrue(started.wait(timeout=2))
        try:
            active = self.scheduler.active_lane("executor")
            self.assertTrue(active["active"])
            self.assertEqual("autonomy_session_r4_ready", active["job_name"])
            self.assertNotIn("owner", active)
            self.assertNotIn("invocation_token", active)
        finally:
            release.set()
            thread.join(timeout=3)
        self.assertFalse(thread.is_alive())
        self.assertEqual([], errors)
        self.assertFalse(self.scheduler.active_lane("executor")["active"])

    def test_crashed_session_worker_can_be_replaced_after_short_lease(self) -> None:
        with self.scheduler._connection() as connection:
            connection.execute(
                "INSERT INTO scheduler_leases "
                "(lane,owner,invocation_token,expires_at_utc,heartbeat_at_utc) "
                "VALUES(?,?,?,?,?)",
                (
                    "executor",
                    "crashed-owner",
                    "crashed-token",
                    (self.now + timedelta(seconds=45)).isoformat(),
                    self.now.isoformat(),
                ),
            )
            connection.execute(
                "INSERT INTO scheduler_jobs "
                "(job_id,job_name,lane,scheduled_for_utc,status,started_at_utc,"
                "finished_at_utc,result_json) VALUES(?,?,?,?,?,?,?,?)",
                (
                    "crashed-job",
                    "autonomy_session_r3_ready",
                    "executor",
                    self.now.isoformat(),
                    "running",
                    self.now.isoformat(),
                    None,
                    "{}",
                ),
            )
        with self.assertRaises(JobOverlap):
            self.scheduler.run_once(
                job_name="autonomy_watchdog_r3_ready",
                lane="executor",
                scheduled_for=self.now,
                owner="recovery-owner",
                handler=lambda _: {"status": "recovered"},
                lease_ttl=timedelta(seconds=45),
            )

        self.now += timedelta(seconds=46)
        recovered = self.scheduler.run_once(
            job_name="autonomy_watchdog_r3_ready",
            lane="executor",
            scheduled_for=self.now,
            owner="recovery-owner",
            handler=lambda _: {"status": "recovered"},
            lease_ttl=timedelta(seconds=45),
        )
        self.assertEqual("completed", recovered.status)
        self.assertEqual("recovered", recovered.result["status"])

    def test_exclusive_startup_recovery_closes_crash_residue_and_is_idempotent(self) -> None:
        with self.scheduler._connection() as connection:
            connection.execute(
                "INSERT INTO scheduler_leases "
                "(lane,owner,invocation_token,expires_at_utc,heartbeat_at_utc) "
                "VALUES(?,?,?,?,?)",
                (
                    "research",
                    "crashed-owner",
                    "crashed-token",
                    (self.now + timedelta(minutes=30)).isoformat(),
                    self.now.isoformat(),
                ),
            )
            connection.execute(
                "INSERT INTO scheduler_jobs "
                "(job_id,job_name,lane,scheduled_for_utc,status,started_at_utc,"
                "finished_at_utc,result_json) VALUES(?,?,?,?,?,?,?,?)",
                (
                    "crashed-nightly-job",
                    "autonomy_nightly_r2_active",
                    "research",
                    self.now.isoformat(),
                    "running",
                    self.now.isoformat(),
                    None,
                    "{}",
                ),
            )

        with self.assertRaisesRegex(ValueError, "exclusive runtime ownership"):
            self.scheduler.recover_interrupted_jobs(exclusive_runtime_claimed=False)

        recovery = self.scheduler.recover_interrupted_jobs(
            exclusive_runtime_claimed=True
        )
        self.assertEqual(1, recovery["jobs_recovered"])
        self.assertEqual(1, recovery["leases_cleared"])
        jobs = {job["job_id"]: job for job in self.scheduler.jobs()}
        crashed = jobs["crashed-nightly-job"]
        self.assertEqual("failed", crashed["status"])
        self.assertEqual(
            "RUNTIME_RESTART_RECOVERED_STALE_JOB",
            crashed["result"]["reason_code"],
        )

        nightly = self.scheduler.run_once(
            job_name="autonomy_nightly_r2_active",
            lane="research",
            scheduled_for=self.now + timedelta(days=1),
            owner="replacement-owner",
            handler=lambda _: {"status": "completed_after_recovery"},
        )
        self.assertEqual("completed", nightly.status)
        second = self.scheduler.recover_interrupted_jobs(
            exclusive_runtime_claimed=True
        )
        self.assertEqual(0, second["jobs_recovered"])
        self.assertEqual(0, second["leases_cleared"])

    def test_training_is_blocked_intraday(self) -> None:
        with self.assertRaises(IntradayMutationBlocked):
            self.scheduler.run_once(
                job_name="weekly",
                lane="research",
                scheduled_for=self.now,
                owner="test-owner",
                handler=lambda _: {},
                market_is_open=True,
            )

    def test_naive_time_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            deterministic_job_id("nightly", datetime(2026, 7, 20, 18, 0))


if __name__ == "__main__":
    unittest.main()
