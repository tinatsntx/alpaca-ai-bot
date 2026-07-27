#!/usr/bin/env python3
"""Assemble reviewable, offline soak evidence from an existing runtime tree.

The report is deliberately evidence-only.  It never contacts a provider,
constructs a broker client, or marks backlog item #3 or #4 satisfied.  Missing
or invalid evidence stays explicit for the operator review.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
from typing import Iterator, Mapping, Sequence


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from alpaca_bot.path_identity import path_has_link_component  # noqa: E402
from alpaca_bot.production_session_market_data import (  # noqa: E402
    ProductionSessionMarketDataError,
    load_verified_hybrid_health,
)


SCHEMA_VERSION = "runtime_soak_evidence_v1"
PROVENANCE = "EVIDENCE_PENDING_OPERATOR_RUN"
MAX_JSON_FILES = 4096
MAX_JSON_BYTES = 5 * 1024 * 1024
_STAND_DOWN_REASONS = {
    "FENCED_SESSION_WORKER_ALREADY_ACTIVE",
    "SESSION_TERMINAL_RECORD_REUSED",
    "WATCHDOG_TICK_COMPLETE",
}


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def _relative(path: Path, root: Path) -> str:
    return path.relative_to(root).as_posix()


def _source(path: Path, root: Path) -> dict[str, object]:
    raw = path.read_bytes()
    return {
        "path": _relative(path, root),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "size_bytes": len(raw),
    }


def _read_json(path: Path) -> object:
    if path.is_symlink() or not path.is_file():
        raise ValueError("JSON evidence path is not a regular file")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_JSON_BYTES:
        raise ValueError("JSON evidence size is outside the fixed bound")
    return json.loads(raw.decode("utf-8"))


def _mapping(value: object) -> Mapping[str, object]:
    return value if isinstance(value, Mapping) else {}


def _walk(value: object) -> Iterator[Mapping[str, object]]:
    if isinstance(value, Mapping):
        yield value
        for child in value.values():
            yield from _walk(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk(child)


def _scheduler_evidence(
    root: Path,
) -> tuple[list[dict[str, object]], list[dict[str, object]], list[str], list[dict[str, object]]]:
    database = root / "scheduler.sqlite3"
    if not database.exists():
        return [], [], ["SCHEDULER_DATABASE_ABSENT"], []
    if database.is_symlink() or not database.is_file():
        return [], [], ["SCHEDULER_DATABASE_UNREADABLE"], []
    leases: list[dict[str, object]] = []
    watchdog: list[dict[str, object]] = []
    issues: list[str] = []
    try:
        connection = sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        jobs = tuple(
            connection.execute(
                """
                SELECT job_id,job_name,lane,scheduled_for_utc,status,
                       started_at_utc,finished_at_utc,result_json
                FROM scheduler_jobs
                ORDER BY started_at_utc,job_id
                """
            )
        )
        active_leases = tuple(
            connection.execute(
                """
                SELECT lane,expires_at_utc,heartbeat_at_utc
                FROM scheduler_leases
                ORDER BY lane
                """
            )
        )
    except (OSError, sqlite3.Error):
        return [], [], ["SCHEDULER_DATABASE_UNREADABLE"], []
    finally:
        if "connection" in locals():
            connection.close()

    latest_start_by_lane: dict[str, str] = {}
    for row in jobs:
        lane = str(row["lane"])
        latest_start_by_lane[lane] = str(row["started_at_utc"])
        try:
            result = json.loads(str(row["result_json"]))
        except json.JSONDecodeError:
            issues.append("SCHEDULER_JOB_RESULT_INVALID")
            result = {}
        lowered_job_name = str(row["job_name"]).lower()
        if "watchdog" not in lowered_job_name and "session_recovery" not in lowered_job_name:
            continue
        result_mapping = _mapping(result)
        nested = _mapping(result_mapping.get("result"))
        reason = str(
            nested.get(
                "reason_code",
                result_mapping.get("reason_code", "NOT_RECORDED"),
            )
        )
        recovery = "session_recovery" in lowered_job_name or "RECOVER" in reason.upper()
        watchdog.append(
            {
                "job_id": row["job_id"],
                "job_name": row["job_name"],
                "started_at_utc": row["started_at_utc"],
                "finished_at_utc": row["finished_at_utc"],
                "terminal_status": row["status"],
                "reason_code": reason,
                "decision": (
                    "RECOVERY"
                    if recovery
                    else "STAND_DOWN"
                    if reason in _STAND_DOWN_REASONS
                    else "OTHER"
                ),
            }
        )
    for row in active_leases:
        lane = str(row["lane"])
        started = latest_start_by_lane.get(lane)
        heartbeat = str(row["heartbeat_at_utc"])
        leases.append(
            {
                "lane": lane,
                "latest_job_started_at_utc": started,
                "heartbeat_at_utc": heartbeat,
                "expires_at_utc": row["expires_at_utc"],
                "renewal_observed": started is not None and heartbeat > started,
                "expiry_observed": False,
            }
        )
    source = [
        _source(path, root)
        for path in (
            database,
            Path(os.fspath(database) + "-wal"),
            Path(os.fspath(database) + "-shm"),
        )
        if path.exists() and path.is_file() and not path.is_symlink()
    ]
    return leases, watchdog, sorted(set(issues)), source


def _session_receipts(
    root: Path,
) -> tuple[list[dict[str, object]], list[str], list[dict[str, object]]]:
    receipt_root = root / "autonomy" / "session_evidence" / "session_receipt"
    if not receipt_root.exists():
        return [], ["SESSION_RECEIPTS_ABSENT"], []
    files = sorted(receipt_root.rglob("*.json"), key=lambda item: item.as_posix())
    if len(files) > MAX_JSON_FILES:
        return [], ["SESSION_RECEIPT_BOUND_EXCEEDED"], []
    receipts: list[dict[str, object]] = []
    issues: list[str] = []
    sources: list[dict[str, object]] = []
    for path in files:
        try:
            raw = path.read_bytes()
            document = _read_json(path)
            if (
                hashlib.sha256(raw).hexdigest() != path.stem
                or not isinstance(document, Mapping)
                or document.get("schema_version")
                != "autonomous_paper_session_evidence_v1"
                or document.get("kind") != "session_receipt"
                or document.get("live_money_authority")
                != "STRUCTURALLY_FORBIDDEN"
            ):
                raise ValueError("session receipt envelope is invalid")
            payload = _mapping(document.get("payload"))
            receipts.append(
                {
                    "artifact_sha256": path.stem,
                    "run_id": payload.get("run_id"),
                    "session_date": payload.get("session_date"),
                    "recorded_at_utc": payload.get("recorded_at_utc"),
                    "terminal_status": payload.get("status", "UNKNOWN"),
                    "reason_codes": payload.get("reason_codes", []),
                    "broker_mutations": payload.get("broker_mutations"),
                    "live_money_authority": "STRUCTURALLY_FORBIDDEN",
                }
            )
            sources.append(_source(path, root))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
            issues.append(f"SESSION_RECEIPT_INVALID:{_relative(path, root)}")
    receipts.sort(
        key=lambda item: (
            str(item["session_date"]),
            str(item["recorded_at_utc"]),
            str(item["artifact_sha256"]),
        )
    )
    return receipts, issues, sources


def _health_evidence(
    root: Path,
) -> tuple[dict[str, object], list[str], list[dict[str, object]]]:
    health_root = root / "session_market_data"
    if not health_root.exists():
        return {
            "observations": [],
            "stream_readiness_windows": [],
            "rest_fallback_intervals": [],
            "reconnect_repairs": [],
        }, ["HYBRID_HEALTH_EVIDENCE_ABSENT"], []
    paths = sorted(
        {
            path
            for path in health_root.rglob("*.json")
            if path.name == "latest_health.json"
            or "health" in path.name.lower()
        },
        key=lambda item: item.as_posix(),
    )
    if len(paths) > MAX_JSON_FILES:
        return {
            "observations": [],
            "stream_readiness_windows": [],
            "rest_fallback_intervals": [],
            "reconnect_repairs": [],
        }, ["HYBRID_HEALTH_BOUND_EXCEEDED"], []
    observations: list[dict[str, object]] = []
    repairs: list[dict[str, object]] = []
    issues: list[str] = []
    sources: list[dict[str, object]] = []
    for path in paths:
        try:
            health = load_verified_hybrid_health(path)
            observed = health.observed_at_utc.isoformat().replace("+00:00", "Z")
            observations.append(
                {
                    "observed_at_utc": observed,
                    "stream_ready": health.stream_ready,
                    "stream_status": health.stream_status,
                    "decision_authority": health.decision_authority,
                    "quote_authority": health.quote_authority,
                    "degraded": health.degraded,
                    "degraded_reason": health.degraded_reason,
                    "all_symbol_bars_fresh": bool(
                        health.per_symbol_freshness
                        and all(item.bar_fresh for item in health.per_symbol_freshness)
                    ),
                    "supervisor_health_sha256": health.supervisor_health_sha256,
                }
            )
            document = _read_json(path)
            for mapping in _walk(document):
                if {
                    "reconnect_attempts",
                    "repair_attempts",
                    "successful_repairs",
                }.issubset(mapping):
                    repairs.append(
                        {
                            "observed_at_utc": mapping.get(
                                "observed_at_utc", observed
                            ),
                            "reconnect_attempts": mapping["reconnect_attempts"],
                            "repair_attempts": mapping["repair_attempts"],
                            "successful_repairs": mapping["successful_repairs"],
                            "last_error_code": mapping.get("last_error_code"),
                        }
                    )
            sources.append(_source(path, root))
        except (
            OSError,
            UnicodeDecodeError,
            json.JSONDecodeError,
            ValueError,
            ProductionSessionMarketDataError,
        ):
            issues.append(f"HYBRID_HEALTH_INVALID:{_relative(path, root)}")
    observations.sort(key=lambda item: str(item["observed_at_utc"]))
    windows: list[dict[str, object]] = []
    for observation in observations:
        ready = observation["stream_ready"]
        if windows and windows[-1]["stream_ready"] == ready:
            windows[-1]["ended_at_utc"] = observation["observed_at_utc"]
            windows[-1]["observation_count"] = (
                int(windows[-1]["observation_count"]) + 1
            )
        else:
            windows.append(
                {
                    "started_at_utc": observation["observed_at_utc"],
                    "ended_at_utc": observation["observed_at_utc"],
                    "stream_ready": ready,
                    "observation_count": 1,
                }
            )
    fallback = [
        {
            "started_at_utc": window["started_at_utc"],
            "ended_at_utc": window["ended_at_utc"],
            "observation_count": window["observation_count"],
        }
        for window in windows
        if window["stream_ready"] is False
    ]
    return {
        "observations": observations,
        "stream_readiness_windows": windows,
        "rest_fallback_intervals": fallback,
        "reconnect_repairs": repairs,
    }, issues, sources


def build_soak_report(state_root: Path) -> dict[str, object]:
    root = Path(state_root).resolve(strict=True)
    if path_has_link_component(root):
        raise ValueError("state root may not contain links or junctions")
    if not root.is_dir():
        raise ValueError("state root must be a directory")
    leases, watchdog, scheduler_issues, scheduler_sources = _scheduler_evidence(root)
    receipts, receipt_issues, receipt_sources = _session_receipts(root)
    health, health_issues, health_sources = _health_evidence(root)
    issues = sorted(set(scheduler_issues + receipt_issues + health_issues))
    sources = sorted(
        scheduler_sources + receipt_sources + health_sources,
        key=lambda item: str(item["path"]),
    )
    unsigned: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "provenance": PROVENANCE,
        "offline": True,
        "paper_only": True,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        "backlog_items": {
            "3": {
                "satisfied": False,
                "status": "EVIDENCE_PENDING_OPERATOR_REVIEW",
            },
            "4": {
                "satisfied": False,
                "status": "EVIDENCE_PENDING_OPERATOR_REVIEW",
            },
        },
        "worker_leases": leases,
        "watchdog_decisions": watchdog,
        "session_receipts": receipts,
        "hybrid_stream_health": health,
        "evidence_issues": issues,
        "source_files": sources,
    }
    return {
        **unsigned,
        "report_sha256": hashlib.sha256(_canonical(unsigned)).hexdigest(),
    }


def write_soak_report(report: Mapping[str, object], output: Path) -> Path:
    target = Path(output)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(_canonical(dict(report)) + b"\n")
    return target


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    report = build_soak_report(args.state_root)
    if args.output is not None:
        write_soak_report(report, args.output)
    print(json.dumps(report, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["build_soak_report", "main", "write_soak_report"]
