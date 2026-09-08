"""Append-only scanner supervision receipts and restart cleanup verification."""

from __future__ import annotations

from contextlib import closing
from datetime import UTC, date, datetime
import hashlib
import json
import os
import re
from pathlib import Path
import sqlite3
from typing import Mapping

from .domain import canonical_json
from .path_identity import path_has_link_component


SCHEMA = "render-scanner-worker-receipt-v1"
STATUSES = frozenset(
    {
        "STARTED",
        "SCANNER_SKIPPED",
        "ADMISSION_PROBE_FAILED",
        "CAPTURE_FAILED",
        "SCANNER_COMPLETED",
        "CLEANUP_BLOCKED",
        "GROUP_START_INTENT",
        "GROUP_STARTED",
        "GROUP_CLEANED",
        "INTERRUPTED_CLEANED",
        "RESTART_CLEANUP_PROVEN",
    }
)
_MAX_RECEIPT_BYTES = 16384


def initialize(connection: sqlite3.Connection) -> None:
    connection.execute("""CREATE TABLE IF NOT EXISTS render_scanner_receipts_v1 (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT, scheduled_for_utc TEXT NOT NULL,
        receipt_sha256 TEXT NOT NULL UNIQUE, receipt_json TEXT NOT NULL)""")
    connection.execute(
        "CREATE INDEX IF NOT EXISTS render_scanner_receipt_slot ON render_scanner_receipts_v1(scheduled_for_utc,sequence)"
    )


def record(
    database: Path,
    *,
    scheduled_for_utc: datetime,
    status: str,
    reason_code: str,
    now: datetime,
    group: Mapping[str, object] | None = None,
) -> str:
    if (
        status not in STATUSES
        or not reason_code
        or len(reason_code) > 100
        or any(
            character not in "ABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789"
            for character in reason_code
        )
        or now.tzinfo is None
        or scheduled_for_utc.tzinfo is None
    ):
        raise ValueError("scanner supervision receipt identity differs")
    material = {
        "schema_version": SCHEMA,
        "phase": "scanner",
        "status": status,
        "reason_code": reason_code,
        "scheduled_for_utc": scheduled_for_utc.astimezone(UTC).isoformat(),
        "observed_at_utc": now.astimezone(UTC).isoformat(),
        "group": dict(group) if group is not None else None,
        "orders_submitted": 0,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }
    digest = hashlib.sha256(canonical_json(material).encode()).hexdigest()
    raw = canonical_json({**material, "receipt_sha256": digest})
    if len(raw) > _MAX_RECEIPT_BYTES:
        raise ValueError("scanner supervision receipt exceeds bound")
    with closing(sqlite3.connect(database, timeout=1)) as db:
        db.execute(
            "INSERT OR IGNORE INTO render_scanner_receipts_v1(scheduled_for_utc,receipt_sha256,receipt_json) VALUES(?,?,?)",
            (material["scheduled_for_utc"], digest, raw),
        )
        db.commit()
    return digest


def _verified(row: object) -> dict[str, object]:
    if (
        not isinstance(row, tuple)
        or len(row) != 2
        or not isinstance(row[1], str)
        or len(row[1]) > _MAX_RECEIPT_BYTES
    ):
        raise ValueError("scanner supervision receipt missing")
    value = json.loads(row[1])
    if not isinstance(value, dict) or set(value) != {
        "schema_version",
        "phase",
        "status",
        "reason_code",
        "scheduled_for_utc",
        "observed_at_utc",
        "group",
        "orders_submitted",
        "live_money_authority",
        "receipt_sha256",
    }:
        raise ValueError("scanner supervision receipt invalid")
    material = {key: item for key, item in value.items() if key != "receipt_sha256"}
    if (
        value.get("schema_version") != SCHEMA
        or value.get("phase") != "scanner"
        or value.get("status") not in STATUSES
        or value.get("receipt_sha256") != row[0]
        or hashlib.sha256(canonical_json(material).encode()).hexdigest() != row[0]
    ):
        raise ValueError("scanner supervision receipt hash differs")
    reason = value.get("reason_code")
    if (
        not isinstance(reason, str)
        or not 0 < len(reason) <= 100
        or any(
            character not in "ABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789"
            for character in reason
        )
        or type(value.get("orders_submitted")) is not int
        or value["orders_submitted"] != 0
        or value.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN"
    ):
        raise ValueError("scanner supervision receipt authority differs")
    for key in ("scheduled_for_utc", "observed_at_utc"):
        if (
            not isinstance(value[key], str)
            or datetime.fromisoformat(value[key]).tzinfo is None
        ):
            raise ValueError("scanner supervision receipt timestamp invalid")
    group = value.get("group")
    if group is not None and (
        not isinstance(group, dict)
        or set(group) != {"boot_id", "pid_namespace", "pgid", "start_ticks"}
        or not isinstance(group.get("boot_id"), str)
        or re.fullmatch(
            r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
            str(group.get("boot_id")),
        )
        is None
        or type(group.get("pid_namespace")) is not int
        or group["pid_namespace"] <= 0
        or type(group.get("pgid")) is not int
        or group["pgid"] <= 1
        or not isinstance(group.get("start_ticks"), str)
        or not str(group["start_ticks"]).isdigit()
    ):
        raise ValueError("scanner supervision group identity invalid")
    return value


def _latest(database: Path, scheduled: str) -> dict[str, object]:
    if path_has_link_component(database):
        raise ValueError("scanner supervision store unavailable")
    if not database.exists():
        raise FileNotFoundError("scanner supervision store absent")
    if not database.is_file():
        raise ValueError("scanner supervision store invalid")
    with closing(
        sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)
    ) as db:
        exists = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='render_scanner_receipts_v1'"
        ).fetchone()
        if exists is None:
            raise FileNotFoundError("scanner supervision table absent")
        row = db.execute(
            "SELECT receipt_sha256,receipt_json FROM render_scanner_receipts_v1 WHERE scheduled_for_utc=? ORDER BY sequence DESC LIMIT 1",
            (scheduled,),
        ).fetchone()
    if row is None:
        raise FileNotFoundError("scanner supervision receipt absent")
    value = _verified(row)
    if value["scheduled_for_utc"] != scheduled:
        raise ValueError("scanner supervision slot identity differs")
    return value


def load_scanner_worker_status(
    state_root: Path, session_date: date
) -> dict[str, object]:
    from zoneinfo import ZoneInfo

    slot = datetime(
        session_date.year,
        session_date.month,
        session_date.day,
        8,
        tzinfo=ZoneInfo("America/Chicago"),
    )
    missing: dict[str, object] = {
        "schema_version": SCHEMA,
        "phase": "scanner",
        "session_date": session_date.isoformat(),
        "status": "NOT_REPORTED",
        "reason_code": None,
        "observed_at_utc": None,
        "receipt_sha256": None,
    }
    try:
        value = _latest(
            Path(state_root) / "render_schedule.sqlite3",
            slot.astimezone(UTC).isoformat(),
        )
        return {
            **missing,
            **{
                key: value[key]
                for key in (
                    "status",
                    "reason_code",
                    "observed_at_utc",
                    "receipt_sha256",
                )
            },
        }
    except FileNotFoundError:
        return missing


def admission_failure_reason(database: Path, scheduled: datetime) -> str | None:
    """Read the separately supervised probe's retained sanitized stage."""
    if path_has_link_component(database) or not database.is_file():
        return None
    with closing(
        sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)
    ) as db:
        rows = db.execute(
            "SELECT receipt_sha256,receipt_json FROM render_scanner_receipts_v1 WHERE scheduled_for_utc=? ORDER BY sequence DESC LIMIT 12",
            (scheduled.astimezone(UTC).isoformat(),),
        ).fetchall()
    for row in rows:
        value = _verified(row)
        if value["status"] == "ADMISSION_PROBE_FAILED":
            return str(value["reason_code"])
    return None


def _kernel_identity() -> tuple[str, int]:
    boot = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
    namespace = os.stat("/proc/self/ns/pid").st_ino
    return boot, namespace


def group_identity(pgid: int) -> dict[str, object]:
    """Record kernel identities without exposing provider/account material."""
    boot, namespace = _kernel_identity()
    raw = Path(f"/proc/{pgid}/stat").read_text(encoding="ascii")
    fields = raw.rsplit(")", 1)[1].split()
    if int(fields[2]) != pgid:
        raise ValueError("scanner child process group differs")
    return {
        "boot_id": boot,
        "pid_namespace": namespace,
        "pgid": pgid,
        "start_ticks": fields[19],
    }


def recovery_proven(database: Path, scheduled: str) -> bool:
    """Re-prove absence; unfamiliar namespaces or missing identities stay blocked."""
    try:
        # A child can append its diagnostic failure while its process group
        # still exists. Terminal-looking diagnostics never establish cleanup.
        # Find the latest authenticated group lifecycle event instead; a newer
        # launch reservation supersedes every earlier group's cleanup proof.
        _latest(database, scheduled)
        with closing(
            sqlite3.connect(
                database.resolve().as_uri() + "?mode=ro", uri=True, timeout=1
            )
        ) as db:
            rows = db.execute(
                "SELECT receipt_sha256,receipt_json FROM render_scanner_receipts_v1 WHERE scheduled_for_utc=? ORDER BY sequence DESC LIMIT 64",
                (scheduled,),
            ).fetchall()
        group: object = None
        for row in rows:
            event = _verified(row)
            if event["scheduled_for_utc"] != scheduled:
                return False
            status = event["status"]
            if status in {"GROUP_CLEANED", "RESTART_CLEANUP_PROVEN"}:
                return True
            if status == "GROUP_START_INTENT":
                return False
            if status == "GROUP_STARTED":
                group = event.get("group")
                break
        if not isinstance(group, dict) or set(group) != {
            "boot_id",
            "pid_namespace",
            "pgid",
            "start_ticks",
        }:
            return False
        boot, namespace = _kernel_identity()
        if boot != group["boot_id"]:
            return True
        if namespace != group["pid_namespace"]:
            return False
        pgid = group["pgid"]
        if type(pgid) is not int or pgid <= 1:
            return False
        try:
            getattr(os, "killpg")(pgid, 0)
        except ProcessLookupError:
            return True
        return False
    except Exception:
        return False
