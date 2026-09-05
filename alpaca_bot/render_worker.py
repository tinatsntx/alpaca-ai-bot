"""Single-process Render scheduler for the fixed paper-only autonomy phases."""

from __future__ import annotations

import argparse
import json
import hashlib
import os
import secrets
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, time as wall_time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from .render_host_contract import (
    RENDER_REPOSITORY_ROOT,
    RENDER_STATE_ROOT,
    prepare_render_state_root,
    require_render_paper_secret_contents,
    require_render_runtime_contract,
)


CHICAGO = ZoneInfo("America/Chicago")
WATCHDOG_INTERVAL_SECONDS = 300
POLL_SECONDS = 15
_LAUNCHER = RENDER_REPOSITORY_ROOT / "ops" / "render_worker" / "isolated_launcher.py"
_BACKFILL_TOOL = RENDER_REPOSITORY_ROOT / "tools" / "backfill_history.py"
_BACKFILL_SYMBOLS = "SPY,QQQ,IWM,DIA"
_BACKFILL_CAPTURE_DEADLINE_SECONDS = 300
_BACKFILL_PAUSE_SECONDS = 20
_BACKFILL_WEEKDAY_MAX_RUNS = 4
_BACKFILL_WEEKEND_MAX_RUNS = 16
_BACKFILL_WEEKDAY_WALL_SECONDS = 1_500
_BACKFILL_WEEKEND_WALL_SECONDS = 5_400
_PHASE_TIMEOUT_SECONDS = {
    "bootstrap": 300,
    "premarket": 1_800,
    "session": 27_000,
    "session-end": 1_800,
    "nightly": 7_200,
    "weekly": 7_200,
    # Weekend backfill is the largest bounded profile (sixteen sequential
    # GET-only cells with a 5,400-second outer wall).  The supervisor retains
    # a short cleanup margin without allowing the phase to run indefinitely.
    "backfill": 6_000,
    # A watchdog can repair a missed same-day session, pass the preserved
    # lifecycle gate, and intentionally become that continuous session in the
    # same isolated child.  Give that recovery path the same bounded lifetime
    # as the scheduled session instead of killing it after four minutes.
    "watchdog": 27_000,
}
_RETRY_LIMIT = 3
_NIGHTLY_REPAIR_MIGRATION_ID = "2026-08-27-nightly-after-stale-state-repair-v1"
_NIGHTLY_REPAIR_SCHEDULED_UTC = "2026-08-27T23:00:00+00:00"
_BOOTSTRAP_APPROVAL = RENDER_STATE_ROOT / "render_bootstrap_approval.json"
_DISK_IDENTITY = RENDER_STATE_ROOT / "render_disk_identity"
_CORE_DATABASE = RENDER_STATE_ROOT / "core.sqlite3"
RENDER_ENROLLMENT_CONFIRMATION = "ENROLL_DEDICATED_ALPACA_PAPER_ACCOUNT_READ_ONLY"


class RenderWorkerError(RuntimeError):
    """The fixed worker scheduler could not retain safe execution."""


def _effective_uid() -> int:
    return int(getattr(os, "geteuid")())


def _effective_gid() -> int:
    return int(getattr(os, "getegid")())


def _require_dedicated_account_binding() -> object:
    """Re-prove the private read-only enrollment on this exact Render disk."""

    from .storage import CoreStore

    try:
        metadata = _CORE_DATABASE.lstat()
    except OSError as exc:
        raise RenderWorkerError("Render paper account enrollment is absent") from exc
    if (
        _CORE_DATABASE.is_symlink()
        or not _CORE_DATABASE.is_file()
        or metadata.st_uid != _effective_uid()
        or metadata.st_gid != _effective_gid()
        or metadata.st_nlink != 1
        or metadata.st_mode & 0o7777 != 0o600
    ):
        raise RenderWorkerError("Render paper account enrollment store differs")
    with CoreStore(_CORE_DATABASE) as store:
        binding = store.get_account_binding()
    if binding is None or binding.dedicated is not True:
        raise RenderWorkerError("Render dedicated paper account is not enrolled")
    return binding


def enroll_paper_account(exact_confirmation: str) -> dict[str, object]:
    """Perform the explicit read-only account enrollment on a fresh disk."""

    if exact_confirmation != RENDER_ENROLLMENT_CONFIRMATION:
        raise RenderWorkerError("Render enrollment confirmation differs")
    require_render_runtime_contract(RENDER_STATE_ROOT)
    require_render_paper_secret_contents()
    if _DISK_IDENTITY.exists() or _BOOTSTRAP_APPROVAL.exists():
        raise RenderWorkerError(
            "Render enrollment is closed after owner bootstrap begins"
        )
    from .cli import _command_enroll

    result = _command_enroll(
        argparse.Namespace(
            state_root=str(RENDER_STATE_ROOT),
            env_file=str(RENDER_REPOSITORY_ROOT / ".env"),
            dedicated=True,
        )
    )
    if result != 0:
        raise RenderWorkerError("Render read-only account enrollment failed")
    binding = _require_dedicated_account_binding()
    return {
        "status": "RENDER_PAPER_ACCOUNT_ENROLLED_READ_ONLY",
        "account_hash": getattr(binding, "account_hash"),
        "account_suffix": getattr(binding, "safe_suffix"),
        "dedicated_assertion": True,
        "orders_submitted": 0,
        "restart_required": True,
    }


@dataclass(frozen=True, slots=True)
class ScheduleSpec:
    phase: str
    weekdays: frozenset[int]
    local_time: wall_time
    grace: timedelta


@dataclass(frozen=True, slots=True)
class ScheduledPhase:
    phase: str
    scheduled_for_utc: datetime


SCHEDULE = (
    ScheduleSpec(
        "premarket", frozenset(range(5)), wall_time(7, 45), timedelta(hours=1)
    ),
    ScheduleSpec(
        "session", frozenset(range(5)), wall_time(8, 31), timedelta(hours=6, minutes=29)
    ),
    ScheduleSpec(
        "session-end", frozenset(range(5)), wall_time(15, 5), timedelta(hours=2)
    ),
    ScheduleSpec("nightly", frozenset(range(5)), wall_time(19, 0), timedelta(hours=8)),
    # Historical reconstruction is deliberately later than the nightly slot
    # and outside regular and extended market hours.  Weekdays advance one
    # fixed four-symbol session at most; weekends receive the larger bounded
    # chunk while remaining well separated from Sunday weekly research.
    ScheduleSpec(
        "backfill", frozenset(range(5)), wall_time(21, 30), timedelta(hours=3)
    ),
    ScheduleSpec("backfill", frozenset({5, 6}), wall_time(10, 0), timedelta(hours=2)),
    ScheduleSpec("weekly", frozenset({6}), wall_time(18, 30), timedelta(hours=24)),
)


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("worker timestamps must be timezone-aware")
    return value.astimezone(UTC)


def scheduled_phases_due(now: datetime) -> tuple[ScheduledPhase, ...]:
    """Return only current bounded slots; never replay an old trading day."""

    observed = _utc(now)
    local_now = observed.astimezone(CHICAGO)
    due: list[ScheduledPhase] = []
    for spec in SCHEDULE:
        candidate_local = datetime.combine(
            local_now.date(), spec.local_time, tzinfo=CHICAGO
        )
        if candidate_local > local_now and spec.phase != "weekly":
            previous_date = local_now.date() - timedelta(days=1)
            if previous_date.weekday() in spec.weekdays:
                candidate_local = datetime.combine(
                    previous_date, spec.local_time, tzinfo=CHICAGO
                )
        if candidate_local.weekday() not in spec.weekdays:
            if spec.phase != "weekly":
                continue
            days_since_sunday = (local_now.weekday() - 6) % 7
            candidate_date = local_now.date() - timedelta(days=days_since_sunday)
            candidate_local = datetime.combine(
                candidate_date, spec.local_time, tzinfo=CHICAGO
            )
        candidate_utc = candidate_local.astimezone(UTC)
        age = observed - candidate_utc
        if timedelta(0) <= age <= spec.grace:
            due.append(ScheduledPhase(spec.phase, candidate_utc))
    watchdog_epoch = int(observed.timestamp())
    watchdog_epoch -= watchdog_epoch % WATCHDOG_INTERVAL_SECONDS
    due.append(
        ScheduledPhase(
            "watchdog",
            datetime.fromtimestamp(watchdog_epoch, tz=UTC),
        )
    )
    priority = {
        "premarket": 0,
        "session": 1,
        "session-end": 2,
        "nightly": 3,
        "weekly": 4,
        "backfill": 5,
        "watchdog": 6,
    }
    return tuple(sorted(due, key=lambda item: priority[item.phase]))


def _backfill_bounds(item: ScheduledPhase) -> tuple[int, int, str, str]:
    """Return the fixed off-market profile and rolling completed-day window."""

    local_slot = _utc(item.scheduled_for_utc).astimezone(CHICAGO)
    weekday = local_slot.weekday()
    if weekday < 5:
        if local_slot.time() != wall_time(21, 30):
            raise RenderWorkerError("weekday backfill schedule identity differs")
        max_runs = _BACKFILL_WEEKDAY_MAX_RUNS
        wall_seconds = _BACKFILL_WEEKDAY_WALL_SECONDS
    else:
        if local_slot.time() != wall_time(10, 0):
            raise RenderWorkerError("weekend backfill schedule identity differs")
        max_runs = _BACKFILL_WEEKEND_MAX_RUNS
        wall_seconds = _BACKFILL_WEEKEND_WALL_SECONDS
    end_date = local_slot.date()
    start_date = end_date - timedelta(days=365)
    return max_runs, wall_seconds, start_date.isoformat(), end_date.isoformat()


def _phase_arguments(item: ScheduledPhase) -> list[str]:
    """Build one fixed child command without adding execution authority."""

    if item.phase != "backfill":
        return [
            sys.executable,
            "-I",
            "-B",
            str(_LAUNCHER),
            "--phase",
            item.phase,
            "--scheduled-for-utc",
            _utc(item.scheduled_for_utc).isoformat(),
        ]
    max_runs, wall_seconds, start_date, end_date = _backfill_bounds(item)
    return [
        sys.executable,
        "-I",
        "-B",
        str(_BACKFILL_TOOL),
        "--state-root",
        str(RENDER_STATE_ROOT),
        "--start-date",
        start_date,
        "--end-date",
        end_date,
        "--symbols",
        _BACKFILL_SYMBOLS,
        "--deadline-seconds",
        str(_BACKFILL_CAPTURE_DEADLINE_SECONDS),
        "--pause-seconds",
        str(_BACKFILL_PAUSE_SECONDS),
        "--max-runs",
        str(max_runs),
        "--wall-deadline-seconds",
        str(wall_seconds),
        "--env-file",
        str(RENDER_REPOSITORY_ROOT / ".env"),
    ]


def _phase_evidence(item: ScheduledPhase) -> dict[str, object]:
    if item.phase != "backfill":
        return {}
    max_runs, wall_seconds, start_date, end_date = _backfill_bounds(item)
    return {
        "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
        "provider_access": "GET_ONLY",
        "feed": "iex",
        "denominator_symbols": _BACKFILL_SYMBOLS,
        "minimum_usable_symbols": 3,
        "start_date": start_date,
        "end_date": end_date,
        "max_runs": max_runs,
        "wall_deadline_seconds": wall_seconds,
        "orders_submitted": 0,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }


class ScheduleLedger:
    """Durable claim/retry ledger; watchdog recovers an interrupted phase."""

    def __init__(self, database: Path) -> None:
        self.database = database
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.database) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS render_schedule_v1 (
                    phase TEXT NOT NULL,
                    scheduled_for_utc TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (phase, scheduled_for_utc)
                )
                """
            )

    def claim(self, item: ScheduledPhase, *, now: datetime) -> bool:
        scheduled = _utc(item.scheduled_for_utc).isoformat()
        updated = _utc(now).isoformat()
        with sqlite3.connect(
            self.database, timeout=5, isolation_level=None
        ) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT status, attempts FROM render_schedule_v1 "
                "WHERE phase=? AND scheduled_for_utc=?",
                (item.phase, scheduled),
            ).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO render_schedule_v1 VALUES (?, ?, 'running', 1, ?)",
                    (item.phase, scheduled, updated),
                )
                connection.execute("COMMIT")
                return True
            status, attempts = str(row[0]), int(row[1])
            if status == "completed" or attempts >= _RETRY_LIMIT:
                connection.execute("COMMIT")
                return False
            connection.execute(
                "UPDATE render_schedule_v1 SET status='running', attempts=?, "
                "updated_at_utc=? WHERE phase=? AND scheduled_for_utc=?",
                (attempts + 1, updated, item.phase, scheduled),
            )
            connection.execute("COMMIT")
            return True

    def recover_interrupted_claims(
        self,
        *,
        exclusive_runtime_claimed: bool,
        now: datetime,
    ) -> Mapping[str, object]:
        """Release attempts reserved by a container that stopped mid-phase."""

        if exclusive_runtime_claimed is not True:
            raise ValueError("schedule recovery requires exclusive runtime ownership")
        with sqlite3.connect(
            self.database, timeout=5, isolation_level=None
        ) as connection:
            connection.execute("BEGIN IMMEDIATE")
            integrity = connection.execute("PRAGMA quick_check").fetchone()
            if integrity is None or str(integrity[0]).casefold() != "ok":
                connection.execute("ROLLBACK")
                raise RenderWorkerError(
                    "Render schedule database integrity check failed"
                )
            recovered = connection.execute(
                "UPDATE render_schedule_v1 SET status='interrupted_released', "
                "attempts=CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END, "
                "updated_at_utc=? WHERE status IN ('running', 'interrupted')",
                (_utc(now).isoformat(),),
            ).rowcount
            connection.execute(
                "CREATE TABLE IF NOT EXISTS render_schedule_repairs_v1 ("
                "migration_id TEXT PRIMARY KEY, applied_at_utc TEXT NOT NULL)"
            )
            migration_exists = connection.execute(
                "SELECT 1 FROM render_schedule_repairs_v1 WHERE migration_id=?",
                (_NIGHTLY_REPAIR_MIGRATION_ID,),
            ).fetchone()
            repair_retries_released = 0
            if migration_exists is None:
                repair_retries_released = connection.execute(
                    "UPDATE render_schedule_v1 SET status='repair_retry_released', "
                    "attempts=?, updated_at_utc=? WHERE phase='nightly' "
                    "AND scheduled_for_utc=? AND status='failed' AND attempts>=?",
                    (
                        _RETRY_LIMIT - 1,
                        _utc(now).isoformat(),
                        _NIGHTLY_REPAIR_SCHEDULED_UTC,
                        _RETRY_LIMIT,
                    ),
                ).rowcount
                if repair_retries_released == 1:
                    connection.execute(
                        "INSERT INTO render_schedule_repairs_v1 VALUES (?, ?)",
                        (_NIGHTLY_REPAIR_MIGRATION_ID, _utc(now).isoformat()),
                    )
            connection.execute("COMMIT")
        return {
            "status": "INTERRUPTED_PHASE_CLAIMS_RECOVERED",
            "phase_claims_recovered": max(0, int(recovered)),
            "repair_retries_released": max(0, int(repair_retries_released)),
            "reason_code": "RUNTIME_RESTART_RELEASED_PHASE_CLAIM",
            "repair_reason_code": "OWNER_AUTHORIZED_STALE_STATE_REPAIR_RETRY",
        }

    def finish(self, item: ScheduledPhase, *, status: str, now: datetime) -> None:
        if status not in {"completed", "failed", "interrupted"}:
            raise ValueError("schedule status is not allowlisted")
        with sqlite3.connect(self.database) as connection:
            if status == "interrupted":
                cursor = connection.execute(
                    "UPDATE render_schedule_v1 SET status='interrupted_released', "
                    "attempts=CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END, "
                    "updated_at_utc=? WHERE phase=? AND scheduled_for_utc=? "
                    "AND status='running'",
                    (
                        _utc(now).isoformat(),
                        item.phase,
                        _utc(item.scheduled_for_utc).isoformat(),
                    ),
                )
            else:
                cursor = connection.execute(
                    "UPDATE render_schedule_v1 SET status=?, updated_at_utc=? "
                    "WHERE phase=? AND scheduled_for_utc=? AND status='running'",
                    (
                        status,
                        _utc(now).isoformat(),
                        item.phase,
                        _utc(item.scheduled_for_utc).isoformat(),
                    ),
                )
            if cursor.rowcount != 1:
                raise RenderWorkerError("Render schedule claim was lost")


class PhaseProcess:
    """Own one child process group and sanitize every externally visible field."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._process: subprocess.Popen[bytes] | None = None
        self._active_phase: str | None = None

    @property
    def active_phase(self) -> str | None:
        """Return only the live child phase name, never child output or identity."""

        with self._lock:
            process = self._process
            phase = self._active_phase
        return phase if process is not None and process.poll() is None else None

    def run(self, item: ScheduledPhase, stop: threading.Event) -> int:
        phase = item.phase
        arguments = _phase_arguments(item)
        child_environment = dict(os.environ)
        child_environment.pop("AAB4_SITES_RELAY_TOKEN", None)
        child_environment.pop("AAB4_SITES_BYPASS_TOKEN", None)
        child_environment.pop("AAB4_SITES_SIGNING_KEY", None)
        process = subprocess.Popen(
            arguments,
            cwd=RENDER_REPOSITORY_ROOT,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            env=child_environment,
        )
        with self._lock:
            self._process = process
            self._active_phase = phase
        deadline = time.monotonic() + _PHASE_TIMEOUT_SECONDS[phase]
        try:
            while process.poll() is None:
                if stop.wait(0.5):
                    self.terminate()
                    return 143
                if time.monotonic() >= deadline:
                    self.terminate()
                    return 124
            return int(process.returncode)
        finally:
            with self._lock:
                self._process = None
                self._active_phase = None

    def terminate(self) -> None:
        with self._lock:
            process = self._process
        if process is None:
            return

        def group_alive() -> bool:
            try:
                getattr(os, "killpg")(process.pid, 0)
                return True
            except ProcessLookupError:
                return False

        try:
            getattr(os, "killpg")(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        graceful_deadline = time.monotonic() + 20
        while group_alive() and time.monotonic() < graceful_deadline:
            process.poll()
            time.sleep(0.1)
        if not group_alive():
            process.wait(timeout=1)
            return
        try:
            getattr(os, "killpg")(process.pid, getattr(signal, "SIGKILL"))
        except ProcessLookupError:
            return
        forced_deadline = time.monotonic() + 15
        while group_alive() and time.monotonic() < forced_deadline:
            process.poll()
            time.sleep(0.1)
        if group_alive():
            raise RenderWorkerError("Render phase process group did not terminate")
        process.wait(timeout=1)


class PhaseArbiter:
    """Prevent the worker's session and watchdog threads from racing one lane."""

    def __init__(self) -> None:
        self._lock = threading.Lock()

    def try_acquire(self) -> bool:
        return self._lock.acquire(blocking=False)

    def release(self) -> None:
        self._lock.release()


def _emit(event: str, **fields: object) -> None:
    payload = {"event": event, **fields, "child_output": "REDACTED"}
    print(json.dumps(payload, sort_keys=True, separators=(",", ":")), flush=True)


def _run_serialized_phase(
    item: ScheduledPhase,
    process: PhaseProcess,
    *,
    ledger: ScheduleLedger,
    stop: threading.Event,
    arbiter: PhaseArbiter,
) -> bool:
    """Launch one phase only when this worker's shared executor lane is idle."""

    if stop.is_set() or not arbiter.try_acquire():
        return False
    try:
        now = datetime.now(UTC)
        if stop.is_set() or not ledger.claim(item, now=now):
            return False
        _emit(
            "AAB4_RENDER_PHASE_STARTED",
            phase=item.phase,
            scheduled_for_utc=_utc(item.scheduled_for_utc).isoformat(),
            status="RUNNING",
            **_phase_evidence(item),
        )
        result = process.run(item, stop)
        status = (
            "interrupted"
            if stop.is_set()
            else ("completed" if result == 0 else "failed")
        )
        ledger.finish(item, status=status, now=datetime.now(UTC))
        _emit(
            "AAB4_RENDER_PHASE_COMPLETED",
            phase=item.phase,
            exit_code=result,
            status=status.upper(),
            **_phase_evidence(item),
        )
        if result != 0 and not stop.is_set() and item.phase != "backfill":
            raise RenderWorkerError(f"Render {item.phase} phase failed safely")
        return True
    finally:
        arbiter.release()


def _run_due_phases(
    *,
    now: datetime,
    scheduled_process: PhaseProcess,
    watchdog_process: PhaseProcess,
    ledger: ScheduleLedger,
    stop: threading.Event,
    arbiter: PhaseArbiter,
) -> None:
    """Run due trading and research work before the lower-priority watchdog."""

    for item in scheduled_phases_due(now):
        process = watchdog_process if item.phase == "watchdog" else scheduled_process
        _run_serialized_phase(
            item,
            process,
            ledger=ledger,
            stop=stop,
            arbiter=arbiter,
        )


def authorize_bootstrap(exact_acknowledgement: str) -> dict[str, object]:
    """Perform the separately invoked, owner-gated one-time Render bootstrap."""

    from .autonomy import BOOTSTRAP_ACKNOWLEDGEMENT
    from .autonomy_service import AutonomyService

    if exact_acknowledgement != BOOTSTRAP_ACKNOWLEDGEMENT:
        raise RenderWorkerError("Render bootstrap acknowledgement differs")
    proof = require_render_runtime_contract(RENDER_STATE_ROOT)
    require_render_paper_secret_contents()
    binding = _require_dedicated_account_binding()
    if _DISK_IDENTITY.exists():
        if _DISK_IDENTITY.is_symlink() or not _DISK_IDENTITY.is_file():
            raise RenderWorkerError("Render disk identity is unsafe")
        disk_identity = _DISK_IDENTITY.read_bytes()
    else:
        disk_identity = secrets.token_bytes(32)
        with _DISK_IDENTITY.open("xb") as stream:
            stream.write(disk_identity)
            stream.flush()
            os.fsync(stream.fileno())
    disk_metadata = _DISK_IDENTITY.lstat()
    if (
        len(disk_identity) != 32
        or disk_metadata.st_uid != _effective_uid()
        or disk_metadata.st_gid != _effective_gid()
        or disk_metadata.st_nlink != 1
        or disk_metadata.st_mode & 0o7777 != 0o600
    ):
        raise RenderWorkerError("Render disk identity differs")
    service = AutonomyService(RENDER_STATE_ROOT)
    acknowledgement = service.acknowledge_bootstrap(
        exact_acknowledgement=exact_acknowledgement,
        credential_rotation_confirmed=True,
        private_credentials_present=True,
    )
    material: dict[str, object] = {
        "schema_version": 1,
        "receipt_type": "AAB4_RENDER_OWNER_BOOTSTRAP_APPROVAL_V1",
        "render_service_id_sha256": proof["render_service_id_sha256"],
        "render_cutover_epoch_sha256": proof["render_cutover_epoch_sha256"],
        "disk_identity_sha256": hashlib.sha256(disk_identity).hexdigest(),
        "paper_account_hash": getattr(binding, "account_hash"),
        "autonomy_receipt_id": acknowledgement["receipt_id"],
        "policy_hash": acknowledgement["policy_hash"],
        "paper_only": True,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }
    document = {
        **material,
        "content_sha256": hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
            ).encode("ascii")
        ).hexdigest(),
    }
    encoded = (
        json.dumps(
            document,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("ascii")
        + b"\n"
    )
    if _BOOTSTRAP_APPROVAL.exists():
        if (
            _BOOTSTRAP_APPROVAL.is_symlink()
            or _BOOTSTRAP_APPROVAL.read_bytes() != encoded
        ):
            raise RenderWorkerError("Render bootstrap approval identity differs")
    else:
        temporary = _BOOTSTRAP_APPROVAL.with_suffix(".tmp")
        with temporary.open("xb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, _BOOTSTRAP_APPROVAL)
    return document


def require_bootstrap_approval() -> dict[str, object]:
    """Re-prove owner approval, durable disk identity, and autonomy receipt."""

    from .autonomy import AutonomyController, POLICY_HASH

    try:
        metadata = _BOOTSTRAP_APPROVAL.lstat()
        raw = _BOOTSTRAP_APPROVAL.read_bytes()
        document = json.loads(raw.decode("ascii"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RenderWorkerError("Render owner bootstrap approval is absent") from exc
    if (
        _BOOTSTRAP_APPROVAL.is_symlink()
        or not _BOOTSTRAP_APPROVAL.is_file()
        or metadata.st_uid != _effective_uid()
        or metadata.st_gid != _effective_gid()
        or metadata.st_nlink != 1
        or metadata.st_mode & 0o7777 != 0o600
        or not isinstance(document, dict)
        or set(document)
        != {
            "autonomy_receipt_id",
            "content_sha256",
            "disk_identity_sha256",
            "live_money_authority",
            "paper_only",
            "paper_account_hash",
            "policy_hash",
            "receipt_type",
            "render_cutover_epoch_sha256",
            "render_service_id_sha256",
            "schema_version",
        }
    ):
        raise RenderWorkerError("Render owner bootstrap approval shape differs")
    claimed = document.get("content_sha256")
    material = {
        key: value for key, value in document.items() if key != "content_sha256"
    }
    expected = hashlib.sha256(
        json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("ascii")
    ).hexdigest()
    proof = require_render_runtime_contract(RENDER_STATE_ROOT)
    binding = _require_dedicated_account_binding()
    try:
        disk_metadata = _DISK_IDENTITY.lstat()
        disk_identity = _DISK_IDENTITY.read_bytes()
    except OSError as exc:
        raise RenderWorkerError("Render disk identity is absent") from exc
    if (
        claimed != expected
        or document.get("schema_version") != 1
        or document.get("receipt_type") != "AAB4_RENDER_OWNER_BOOTSTRAP_APPROVAL_V1"
        or document.get("paper_only") is not True
        or document.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN"
        or document.get("paper_account_hash") != getattr(binding, "account_hash")
        or document.get("policy_hash") != POLICY_HASH
        or document.get("render_service_id_sha256") != proof["render_service_id_sha256"]
        or document.get("render_cutover_epoch_sha256")
        != proof["render_cutover_epoch_sha256"]
        or _DISK_IDENTITY.is_symlink()
        or not _DISK_IDENTITY.is_file()
        or disk_metadata.st_uid != _effective_uid()
        or disk_metadata.st_gid != _effective_gid()
        or disk_metadata.st_nlink != 1
        or disk_metadata.st_mode & 0o7777 != 0o600
        or len(disk_identity) != 32
        or document.get("disk_identity_sha256")
        != hashlib.sha256(disk_identity).hexdigest()
    ):
        raise RenderWorkerError("Render owner bootstrap approval identity differs")
    controller = AutonomyController(RENDER_STATE_ROOT / "autonomy" / "autonomy.sqlite3")
    controller.verify_event_chain()
    if not controller.status().bootstrap_complete:
        raise RenderWorkerError("Render autonomy bootstrap receipt did not verify")
    with sqlite3.connect(
        RENDER_STATE_ROOT / "autonomy" / "autonomy.sqlite3"
    ) as connection:
        row = connection.execute(
            "SELECT receipt_id FROM autonomy_bootstrap_v1 WHERE singleton=1"
        ).fetchone()
    if row is None or row[0] != document.get("autonomy_receipt_id"):
        raise RenderWorkerError("Render autonomy receipt identity differs")
    return document


def run_worker() -> int:
    os.umask(0o077)
    prepare_render_state_root()
    # The relay token belongs only to the in-process observability companion.
    # Remove it before any phase subprocess inherits the worker environment.
    sites_relay_token = os.environ.pop("AAB4_SITES_RELAY_TOKEN", None)
    sites_bypass_token = os.environ.pop("AAB4_SITES_BYPASS_TOKEN", None)
    sites_signing_key = os.environ.pop("AAB4_SITES_SIGNING_KEY", None)
    import fcntl

    singleton_path = RENDER_STATE_ROOT / "render_worker.lock"
    singleton_stream = singleton_path.open("a+b")
    try:
        getattr(fcntl, "flock")(
            singleton_stream.fileno(),
            int(getattr(fcntl, "LOCK_EX")) | int(getattr(fcntl, "LOCK_NB")),
        )
    except OSError as exc:
        singleton_stream.close()
        raise RenderWorkerError(
            "another Render worker owns the persistent disk"
        ) from exc
    proof = require_render_runtime_contract(RENDER_STATE_ROOT)
    require_render_paper_secret_contents()
    scheduled_process = PhaseProcess()
    watchdog_process = PhaseProcess()
    stop = threading.Event()

    def request_stop(_signum: int, _frame: object) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    ledger = ScheduleLedger(RENDER_STATE_ROOT / "render_schedule.sqlite3")
    phase_arbiter = PhaseArbiter()
    waiting_reported = False
    while not stop.is_set():
        try:
            require_bootstrap_approval()
            break
        except RenderWorkerError:
            if not waiting_reported:
                _emit(
                    "AAB4_RENDER_OWNER_BOOTSTRAP_REQUIRED",
                    status="WAITING_SAFELY",
                    orders_submitted=0,
                    paper_only=True,
                    live_money_authority="STRUCTURALLY_FORBIDDEN",
                )
                waiting_reported = True
            stop.wait(60)
    if stop.is_set():
        _emit("AAB4_RENDER_WORKER_STOPPED", status="STOPPED_SAFELY")
        singleton_stream.close()
        return 0
    # The flock above proves this process is the only worker attached to the
    # persistent disk. Close any inner scheduler rows and leases that a prior
    # container could not finish during a hard restart before new phases start.
    from .scheduler import LocalScheduler

    phase_recovery = ledger.recover_interrupted_claims(
        exclusive_runtime_claimed=True,
        now=datetime.now(UTC),
    )
    recovery = LocalScheduler(
        RENDER_STATE_ROOT / "scheduler.sqlite3"
    ).recover_interrupted_jobs(exclusive_runtime_claimed=True)
    if (
        phase_recovery["phase_claims_recovered"]
        or phase_recovery["repair_retries_released"]
        or recovery["jobs_recovered"]
        or recovery["leases_cleared"]
    ):
        _emit(
            "AAB4_RENDER_INTERRUPTED_JOBS_RECOVERED",
            status=recovery["status"],
            reason_code=recovery["reason_code"],
            phase_claims_recovered=phase_recovery["phase_claims_recovered"],
            repair_retries_released=phase_recovery["repair_retries_released"],
            repair_reason_code=phase_recovery["repair_reason_code"],
            jobs_recovered=recovery["jobs_recovered"],
            leases_cleared=recovery["leases_cleared"],
            trading_session_affected=False,
            paper_only=True,
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )
    _emit(
        "AAB4_RENDER_WORKER_READY",
        platform=proof["platform"],
        paper_only=True,
        live_money_authority="STRUCTURALLY_FORBIDDEN",
    )
    # The dashboard is an optional operator view.  Import and start it only
    # after bootstrap has been re-proved; any dashboard fault is reported as a
    # degraded view and must never stop the paper execution lane.
    render_dashboard: object | None = None
    try:
        from .render_dashboard import RenderDashboardSupervisor

        render_dashboard = RenderDashboardSupervisor(
            state_root=RENDER_STATE_ROOT,
            event_sink=_emit,
        )
        render_dashboard.start()
    except Exception as exc:
        _emit(
            "AAB4_RENDER_DASHBOARD_DEGRADED",
            status="DEGRADED_DASHBOARD_ONLY",
            reason_code="START_FAILED",
            error_type=type(exc).__name__,
            trading_session_affected=False,
            paper_only=True,
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )

    # The private Site relay is also observability-only.  It inherits only its
    # dedicated bearer token from Render and sends sanitized status plus inert,
    # content-addressed review drafts.  Its lifecycle cannot stop the worker.
    sites_relay: object | None = None
    try:
        from .sites_relay import SitesRelaySupervisor

        sites_relay = SitesRelaySupervisor(
            state_root=RENDER_STATE_ROOT,
            event_sink=_emit,
            token=sites_relay_token,
            bypass_token=sites_bypass_token,
            signing_key=sites_signing_key,
            runtime_evidence_loader=lambda: {
                "active_phase": scheduled_process.active_phase,
                "watchdog_active": watchdog_process.active_phase == "watchdog",
            },
        )
        sites_relay.start()
    except Exception as exc:
        _emit(
            "AAB4_SITES_RELAY_DEGRADED",
            status="DEGRADED_DASHBOARD_ONLY",
            reason_code="START_FAILED",
            error_type=type(exc).__name__,
            trading_session_affected=False,
            paper_only=True,
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )

    try:
        while not stop.is_set():
            _run_due_phases(
                now=datetime.now(UTC),
                scheduled_process=scheduled_process,
                watchdog_process=watchdog_process,
                ledger=ledger,
                stop=stop,
                arbiter=phase_arbiter,
            )
            stop.wait(POLL_SECONDS)
    finally:
        stop.set()
        # Trading phase children terminate before optional observability joins.
        scheduled_process.terminate()
        watchdog_process.terminate()
        if sites_relay is not None:
            stop_relay = getattr(sites_relay, "stop", None)
            if callable(stop_relay):
                try:
                    stop_relay()
                except Exception as exc:
                    _emit(
                        "AAB4_SITES_RELAY_DEGRADED",
                        status="DEGRADED_DASHBOARD_ONLY",
                        reason_code="STOP_FAILED",
                        error_type=type(exc).__name__,
                        trading_session_affected=False,
                        paper_only=True,
                        live_money_authority="STRUCTURALLY_FORBIDDEN",
                    )
        if render_dashboard is not None:
            stop_dashboard = getattr(render_dashboard, "stop", None)
            if callable(stop_dashboard):
                try:
                    stop_dashboard()
                except Exception as exc:
                    _emit(
                        "AAB4_RENDER_DASHBOARD_DEGRADED",
                        status="DEGRADED_DASHBOARD_ONLY",
                        reason_code="STOP_FAILED",
                        error_type=type(exc).__name__,
                        trading_session_affected=False,
                        paper_only=True,
                        live_money_authority="STRUCTURALLY_FORBIDDEN",
                    )
        singleton_stream.close()
    _emit("AAB4_RENDER_WORKER_STOPPED", status="STOPPED_SAFELY")
    return 0


def main() -> int:
    try:
        return run_worker()
    except Exception as exc:
        _emit(
            "AAB4_RENDER_WORKER_BLOCKED",
            status="BLOCKED_SAFELY",
            error_type=type(exc).__name__,
            paper_only=True,
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "CHICAGO",
    "PhaseArbiter",
    "PhaseProcess",
    "RenderWorkerError",
    "SCHEDULE",
    "ScheduleLedger",
    "ScheduleSpec",
    "ScheduledPhase",
    "authorize_bootstrap",
    "enroll_paper_account",
    "main",
    "RENDER_ENROLLMENT_CONFIRMATION",
    "require_bootstrap_approval",
    "scheduled_phases_due",
]
