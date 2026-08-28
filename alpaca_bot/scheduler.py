"""Idempotent, lease-protected local learning scheduler.

No OS service is installed by this module.  Windows Task Scheduler may invoke
the CLI commands documented in the operations runbook.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import sqlite3
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterator, Mapping


UTC = timezone.utc
SESSION_WORKER_LEASE_TTL = timedelta(seconds=45)
SESSION_WORKER_LEASE_MAX_AGE = timedelta(seconds=60)


class JobOverlap(RuntimeError):
    """Raised when another unexpired owner holds a scheduler lane."""


class IntradayMutationBlocked(RuntimeError):
    """Raised when a train or promotion job is attempted during a session."""


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("scheduler timestamps must be timezone-aware")
    return value.astimezone(UTC)


def deterministic_job_id(job_name: str, scheduled_for: datetime) -> str:
    stamp = _utc(scheduled_for).replace(microsecond=0).isoformat()
    digest = hashlib.sha256(f"aab4|{job_name}|{stamp}".encode("utf-8")).hexdigest()
    return f"job-{digest[:24]}"


@dataclass(frozen=True, slots=True)
class JobResult:
    job_id: str
    status: str
    result: Mapping[str, object]
    reused: bool


class LocalScheduler:
    """SQLite-backed executor/research scheduler with transactional leases."""

    def __init__(self, database: Path, *, now: Callable[[], datetime] | None = None) -> None:
        self.database = database
        self.database.parent.mkdir(parents=True, exist_ok=True)
        self._now = now or (lambda: datetime.now(UTC))
        self._migrate()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database, timeout=5.0, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            yield connection
        finally:
            connection.close()

    def _migrate(self) -> None:
        with self._connection() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS scheduler_leases (
                    lane TEXT PRIMARY KEY,
                    owner TEXT NOT NULL,
                    invocation_token TEXT NOT NULL,
                    expires_at_utc TEXT NOT NULL,
                    heartbeat_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS scheduler_jobs (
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
            columns = {
                str(row[1])
                for row in connection.execute("PRAGMA table_info(scheduler_leases)")
            }
            if "invocation_token" not in columns:
                connection.execute(
                    "ALTER TABLE scheduler_leases ADD COLUMN invocation_token TEXT NOT NULL DEFAULT ''"
                )

    def _now_utc(self) -> datetime:
        return _utc(self._now())

    def recover_interrupted_jobs(
        self,
        *,
        exclusive_runtime_claimed: bool,
    ) -> Mapping[str, object]:
        """Close crash residue after exclusive process ownership is proven.

        A process exit can occur after a job and its renewable lease are written
        but before ``_finish`` records the terminal state. The Render worker
        calls this only after acquiring the persistent-disk singleton lock, so
        no live scheduler invocation can be mistaken for abandoned work.
        """

        if exclusive_runtime_claimed is not True:
            raise ValueError(
                "interrupted-job recovery requires exclusive runtime ownership"
            )
        now = self._now_utc().isoformat()
        result_json = json.dumps(
            {
                "error_type": "InterruptedJob",
                "reason_code": "RUNTIME_RESTART_RECOVERED_STALE_JOB",
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            integrity = connection.execute("PRAGMA quick_check").fetchone()
            if integrity is None or str(integrity[0]).casefold() != "ok":
                connection.execute("ROLLBACK")
                raise RuntimeError("scheduler database integrity check failed")
            recovered = connection.execute(
                "UPDATE scheduler_jobs SET status='failed', finished_at_utc=?, "
                "result_json=? WHERE status='running'",
                (now, result_json),
            ).rowcount
            cleared = connection.execute("DELETE FROM scheduler_leases").rowcount
            connection.execute("COMMIT")
        return {
            "status": "INTERRUPTED_JOBS_RECOVERED",
            "jobs_recovered": max(0, int(recovered)),
            "leases_cleared": max(0, int(cleared)),
            "reason_code": "RUNTIME_RESTART_RECOVERED_STALE_JOB",
        }

    def run_once(
        self,
        *,
        job_name: str,
        lane: str,
        scheduled_for: datetime,
        owner: str,
        handler: Callable[[str], Mapping[str, object]],
        lease_ttl: timedelta = timedelta(minutes=30),
        market_is_open: bool = False,
    ) -> JobResult:
        if not job_name or not owner or lane not in {"executor", "research"}:
            raise ValueError("job_name, owner, and an allowlisted lane are required")
        if lease_ttl <= timedelta(0) or lease_ttl > timedelta(hours=6):
            raise ValueError("lease TTL must be greater than zero and at most six hours")
        if market_is_open and job_name in {"nightly", "weekly", "train", "promote", "rollback"}:
            raise IntradayMutationBlocked("model training/registry mutation is forbidden intraday")

        job_id = deterministic_job_id(job_name, scheduled_for)
        invocation_token = secrets.token_hex(16)
        now = self._now_utc()
        expires = now + lease_ttl
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            prior = connection.execute(
                "SELECT status, result_json FROM scheduler_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if prior and prior["status"] == "completed":
                connection.execute("COMMIT")
                return JobResult(job_id, "completed", json.loads(prior["result_json"]), True)

            lease = connection.execute(
                "SELECT owner, invocation_token, expires_at_utc "
                "FROM scheduler_leases WHERE lane = ?",
                (lane,),
            ).fetchone()
            if lease:
                lease_expiry = datetime.fromisoformat(lease["expires_at_utc"])
                if lease_expiry > now:
                    connection.execute("ROLLBACK")
                    raise JobOverlap(f"scheduler lane {lane!r} is already leased")

            connection.execute(
                """
                INSERT INTO scheduler_leases(
                    lane, owner, invocation_token, expires_at_utc, heartbeat_at_utc
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(lane) DO UPDATE SET
                    owner=excluded.owner,
                    invocation_token=excluded.invocation_token,
                    expires_at_utc=excluded.expires_at_utc,
                    heartbeat_at_utc=excluded.heartbeat_at_utc
                """,
                (lane, owner, invocation_token, expires.isoformat(), now.isoformat()),
            )
            connection.execute(
                """
                INSERT INTO scheduler_jobs(
                    job_id, job_name, lane, scheduled_for_utc, status,
                    started_at_utc, finished_at_utc, result_json
                ) VALUES (?, ?, ?, ?, 'running', ?, NULL, '{}')
                ON CONFLICT(job_id) DO UPDATE SET
                    status='running', started_at_utc=excluded.started_at_utc,
                    finished_at_utc=NULL, result_json='{}'
                """,
                (job_id, job_name, lane, _utc(scheduled_for).isoformat(), now.isoformat()),
            )
            connection.execute("COMMIT")

        heartbeat_stop = threading.Event()
        heartbeat_lost = threading.Event()

        def renew() -> None:
            interval = max(0.05, lease_ttl.total_seconds() / 3)
            while not heartbeat_stop.wait(interval):
                heartbeat_now = self._now_utc()
                with self._connection() as connection:
                    cursor = connection.execute(
                        "UPDATE scheduler_leases SET expires_at_utc=?, heartbeat_at_utc=? "
                        "WHERE lane=? AND owner=? AND invocation_token=?",
                        (
                            (heartbeat_now + lease_ttl).isoformat(),
                            heartbeat_now.isoformat(),
                            lane,
                            owner,
                            invocation_token,
                        ),
                    )
                if cursor.rowcount != 1:
                    heartbeat_lost.set()
                    return

        heartbeat = threading.Thread(
            target=renew,
            name=f"aab4-scheduler-{lane}-heartbeat",
            daemon=True,
        )
        heartbeat.start()
        try:
            result = dict(handler(job_id))
            if heartbeat_lost.is_set():
                raise JobOverlap(f"scheduler lane {lane!r} lost its fencing lease")
            status = "completed"
        except Exception as exc:
            # Only the exception type is persisted; provider payloads and
            # credentials must never enter the scheduler journal.
            result = {"reason_code": "JOB_FAILED", "error_type": type(exc).__name__}
            status = "failed"
            with self._connection() as connection:
                connection.execute("BEGIN IMMEDIATE")
                try:
                    self._finish(
                        connection,
                        job_id,
                        lane,
                        owner,
                        invocation_token,
                        status,
                        result,
                    )
                except JobOverlap:
                    connection.execute("ROLLBACK")
                else:
                    connection.execute("COMMIT")
            raise
        finally:
            heartbeat_stop.set()
            heartbeat.join(timeout=min(2.0, max(0.1, lease_ttl.total_seconds())))

        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._finish(
                connection,
                job_id,
                lane,
                owner,
                invocation_token,
                status,
                result,
            )
            connection.execute("COMMIT")
        return JobResult(job_id, status, result, False)

    def _finish(
        self,
        connection: sqlite3.Connection,
        job_id: str,
        lane: str,
        owner: str,
        invocation_token: str,
        status: str,
        result: Mapping[str, object],
    ) -> None:
        lease = connection.execute(
            "SELECT invocation_token FROM scheduler_leases "
            "WHERE lane=? AND owner=?",
            (lane, owner),
        ).fetchone()
        if lease is None or not secrets.compare_digest(
            str(lease["invocation_token"]), invocation_token
        ):
            raise JobOverlap(f"scheduler lane {lane!r} fencing token changed")
        encoded = json.dumps(result, sort_keys=True, separators=(",", ":"), default=str)
        connection.execute(
            "UPDATE scheduler_jobs SET status=?, finished_at_utc=?, result_json=? WHERE job_id=?",
            (status, self._now_utc().isoformat(), encoded, job_id),
        )
        connection.execute(
            "DELETE FROM scheduler_leases "
            "WHERE lane=? AND owner=? AND invocation_token=?",
            (lane, owner, invocation_token),
        )

    def jobs(self) -> tuple[Mapping[str, object], ...]:
        with self._connection() as connection:
            rows = connection.execute(
                "SELECT job_id, job_name, lane, scheduled_for_utc, status, "
                "started_at_utc, finished_at_utc, result_json "
                "FROM scheduler_jobs ORDER BY scheduled_for_utc, job_id"
            ).fetchall()
        return tuple(
            {
                **dict(row),
                "result": json.loads(row["result_json"]),
            }
            for row in rows
        )

    def active_lane(self, lane: str) -> Mapping[str, object]:
        """Return a sanitized proof of an actively heartbeating scheduler lane.

        A long-running regular-session worker cannot publish its terminal phase
        receipt until the session loop returns.  Status readers may therefore
        use this read-only view to distinguish an active fenced worker from a
        stale phase heartbeat.  The lease owner and invocation token are
        intentionally never returned.
        """

        if lane not in {"executor", "research"}:
            raise ValueError("scheduler lane is not allowlisted")
        now = self._now_utc()
        with self._connection() as connection:
            integrity = connection.execute("PRAGMA quick_check").fetchone()
            lease = connection.execute(
                "SELECT expires_at_utc,heartbeat_at_utc "
                "FROM scheduler_leases WHERE lane=?",
                (lane,),
            ).fetchone()
            job = connection.execute(
                "SELECT job_id,job_name,started_at_utc FROM scheduler_jobs "
                "WHERE lane=? AND status='running' "
                "ORDER BY started_at_utc DESC,job_id DESC LIMIT 1",
                (lane,),
            ).fetchone()
        if (
            integrity is None
            or str(integrity[0]).lower() != "ok"
            or lease is None
            or job is None
        ):
            return {"status": "INACTIVE", "active": False, "lane": lane}
        try:
            expires = _utc(datetime.fromisoformat(str(lease["expires_at_utc"])))
            heartbeat = _utc(datetime.fromisoformat(str(lease["heartbeat_at_utc"])))
            started = _utc(datetime.fromisoformat(str(job["started_at_utc"])))
        except (TypeError, ValueError):
            return {"status": "INVALID", "active": False, "lane": lane}
        session_worker = str(job["job_name"]).startswith("autonomy_session_")
        max_lease_age = (
            SESSION_WORKER_LEASE_MAX_AGE
            if session_worker
            else timedelta(hours=6)
        )
        # Session workers use a deliberately short renewable lease so a dead
        # process can be replaced promptly.  Other lanes retain the scheduler's
        # six-hour hard cap for backward-compatible research jobs.
        valid = (
            started <= now
            and heartbeat <= now
            and heartbeat >= started
            and expires > now
            and expires - heartbeat <= max_lease_age
            and now - heartbeat <= max_lease_age
        )
        if not valid:
            return {"status": "STALE_OR_INVALID", "active": False, "lane": lane}
        return {
            "status": "ACTIVE",
            "active": True,
            "lane": lane,
            "job_id": str(job["job_id"]),
            "job_name": str(job["job_name"]),
            "started_at_utc": started.isoformat(),
            "heartbeat_at_utc": heartbeat.isoformat(),
            "expires_at_utc": expires.isoformat(),
        }
