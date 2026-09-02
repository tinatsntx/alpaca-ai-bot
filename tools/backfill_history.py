"""Operator-run batch backfill of immutable historical IEX capture pairs.

Every capture is delegated by subprocess to the frozen
``alpaca_bot.scalable_historical_capture`` module. This orchestrator constructs
no broker client, submits no order, performs no provider write, and never
modifies or removes existing fixture artifacts. Discovery failures, abnormal
child termination, or entry-budget exhaustion fail closed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import secrets
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Sequence

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from alpaca_bot.automated_research import (  # noqa: E402
    CAPTURE_DEADLINE_SECONDS,
    CAPTURE_FEED,
    CAPTURE_SCENARIO,
    CAPTURE_SEED,
    CATCHUP_CAPTURE_DEADLINE_SECONDS,
    FIXED_RESEARCH_UNIVERSE,
    MAX_FIXTURE_DIRECTORY_ENTRIES,
    AutomatedResearchError,
    discover_completed_iex_fixtures,
)
from alpaca_bot.market_calendar import MarketSession  # noqa: E402
from alpaca_bot.market_data_adapter import AlpacaOfficialCalendarRest  # noqa: E402
from alpaca_bot.scalable_historical_capture import (  # noqa: E402
    CAPTURE_FAILURE_REASON_CODES,
)

SCHEMA_VERSION = "backfill_history_receipt_v1"
PLAN_SCHEMA_VERSION = "historical-backfill-plan-v1"
CAPTURED_REASON_CODE = "GET_ONLY_CAPTURE_COMPLETE"
ALLOWED_DEADLINE_SECONDS = (CATCHUP_CAPTURE_DEADLINE_SECONDS, CAPTURE_DEADLINE_SECONDS)
CHILD_TIMEOUT_GRACE_SECONDS = 60
CALENDAR_DEADLINE_SECONDS = 120
DEFAULT_PAUSE_SECONDS = 20.0
MAX_WINDOW_DAYS = 366
ENTRY_COST_PER_CAPTURE = 2
DENOMINATOR_SYMBOLS = ("SPY", "QQQ", "IWM", "DIA")
MINIMUM_USABLE_SESSION_SYMBOLS = 3
_SHA256 = re.compile(r"[0-9a-f]{64}")

TERMINAL_FAILURE_REASON_CODES = frozenset(
    {
        "CAPTURE_CLOSE_BOUNDARY_BAR_INVALID",
        "CAPTURE_FIXTURE_SIZE_BOUND_EXCEEDED",
        "CAPTURE_FULL_SESSION_QUOTES_INCOMPLETE",
        "CAPTURE_MARKET_CLOSED",
        "CAPTURE_NORMALIZATION_CONSECUTIVE_BOUND_EXCEEDED",
        "CAPTURE_NORMALIZATION_FRACTION_BOUND_EXCEEDED",
        "CAPTURE_NORMALIZATION_OPEN_BAR_ABSENT",
        "CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED",
    }
)

EXIT_OK = 0
EXIT_ABORTED = 1


class PayloadValidationError(RuntimeError):
    """The delegated capture process returned an unusable report."""


class PlanValidationError(RuntimeError):
    """A durable historical-backfill plan is malformed or has drifted."""


@dataclass(frozen=True, slots=True)
class ChildOutcome:
    return_code: int
    stdout: str
    stderr_tail: str = ""
    timed_out: bool = False


@dataclass(frozen=True, slots=True)
class ToolDependencies:
    clock: Callable[[], datetime]
    load_credentials: Callable[[Path], tuple[str, str]]
    fetch_calendar: Callable[[str, str, date, date, datetime], object]
    run_child: Callable[[Sequence[str], int], ChildOutcome]
    sleep: Callable[[float], None]


def _default_load_credentials(env_file: Path) -> tuple[str, str]:
    from alpaca_bot.cli import _require_rotated_credentials

    return _require_rotated_credentials(env_file)


def _default_fetch_calendar(
    api_key: str,
    secret_key: str,
    start_date: date,
    end_date: date,
    deadline_at_utc: datetime,
) -> object:
    return AlpacaOfficialCalendarRest(
        api_key=api_key,
        secret_key=secret_key,
        clock=lambda: datetime.now(timezone.utc),
    ).calendar(start_date, end_date, deadline_at_utc=deadline_at_utc)


def _decode_stream(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value or "")


def _default_run_child(command: Sequence[str], timeout_seconds: int) -> ChildOutcome:
    try:
        completed = subprocess.run(
            list(command),
            cwd=REPOSITORY_ROOT,
            check=False,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout_seconds,
        )
    except subprocess.TimeoutExpired as exc:
        return ChildOutcome(
            return_code=-1,
            stdout=_decode_stream(exc.stdout),
            stderr_tail=_decode_stream(exc.stderr)[-2000:],
            timed_out=True,
        )
    return ChildOutcome(
        return_code=completed.returncode,
        stdout=completed.stdout or "",
        stderr_tail=(completed.stderr or "")[-2000:],
    )


def default_dependencies() -> ToolDependencies:
    def utc_now() -> datetime:
        return datetime.now(timezone.utc)

    return ToolDependencies(
        clock=utc_now,
        load_credentials=_default_load_credentials,
        fetch_calendar=_default_fetch_calendar,
        run_child=_default_run_child,
        sleep=time.sleep,
    )


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid ISO date: {value!r}") from None


def _parse_symbols(value: str | None) -> tuple[str, ...]:
    if value is None or not value.strip():
        return FIXED_RESEARCH_UNIVERSE
    requested = [item.strip().upper() for item in value.split(",") if item.strip()]
    unknown = sorted(
        {item for item in requested if item not in FIXED_RESEARCH_UNIVERSE}
    )
    if unknown:
        raise ValueError(f"unknown symbol(s): {', '.join(unknown)}")
    unique = list(dict.fromkeys(requested))
    return tuple(symbol for symbol in FIXED_RESEARCH_UNIVERSE if symbol in unique)


def _parse_deadline(value: str) -> int:
    parsed = int(value)
    if parsed not in ALLOWED_DEADLINE_SECONDS:
        joined = ", ".join(str(item) for item in ALLOWED_DEADLINE_SECONDS)
        raise argparse.ArgumentTypeError(f"deadline must be one of: {joined}")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, default=Path("runtime"))
    parser.add_argument("--start-date", type=_parse_iso_date, required=True)
    parser.add_argument("--end-date", type=_parse_iso_date, required=True)
    parser.add_argument(
        "--symbols", type=_parse_symbols, default=FIXED_RESEARCH_UNIVERSE
    )
    parser.add_argument(
        "--deadline-seconds", type=_parse_deadline, default=CAPTURE_DEADLINE_SECONDS
    )
    parser.add_argument("--pause-seconds", type=float, default=DEFAULT_PAUSE_SECONDS)
    parser.add_argument("--max-runs", type=int, default=None)
    parser.add_argument(
        "--wall-deadline-seconds",
        "--outer-wall-deadline-seconds",
        dest="wall_deadline_seconds",
        type=int,
        default=None,
        help="stop cleanly before this outer elapsed-time bound",
    )
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--dry-run", action="store_true")
    return parser


def _directory_entry_count(root: Path) -> int:
    if not root.exists():
        return 0
    return sum(1 for _ in root.iterdir())


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")


def _plan_scope(plan: dict[str, object]) -> tuple[str, str]:
    window = plan.get("window")
    if not isinstance(window, dict):
        raise PlanValidationError("historical backfill plan window is malformed")
    start = window.get("start")
    end = window.get("end")
    if not isinstance(start, str) or not isinstance(end, str):
        raise PlanValidationError("historical backfill plan dates are malformed")
    return start, end


def _publish_immutable_plan(
    plan_root: Path, plan: dict[str, object]
) -> tuple[Path, str]:
    """Publish exact canonical bytes and reject a different plan for this window."""

    encoded = _canonical_json_bytes(plan)
    plan_sha256 = hashlib.sha256(encoded).hexdigest()
    plan_root.mkdir(parents=True, exist_ok=True)
    requested_scope = _plan_scope(plan)
    for existing_path in sorted(plan_root.glob("*.json")):
        existing_bytes = existing_path.read_bytes()
        existing_sha256 = hashlib.sha256(existing_bytes).hexdigest()
        if existing_path.stem != existing_sha256:
            raise PlanValidationError(
                f"content-addressed plan failed filename verification: {existing_path.name}"
            )
        try:
            existing = json.loads(existing_bytes)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise PlanValidationError(
                f"content-addressed plan is not canonical JSON: {existing_path.name}"
            ) from exc
        if (
            not isinstance(existing, dict)
            or _canonical_json_bytes(existing) != existing_bytes
        ):
            raise PlanValidationError(
                f"content-addressed plan is not canonical: {existing_path.name}"
            )
        if existing.get("schema_version") != PLAN_SCHEMA_VERSION:
            raise PlanValidationError(
                f"content-addressed plan schema is unsupported: {existing_path.name}"
            )
        if _plan_scope(existing) == requested_scope and existing_sha256 != plan_sha256:
            raise PlanValidationError(
                "historical backfill plan drift rejected for the requested window"
            )

    destination = plan_root / f"{plan_sha256}.json"
    try:
        with destination.open("xb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        if destination.read_bytes() != encoded:
            raise PlanValidationError("existing content-addressed plan was altered")
    return destination, plan_sha256


def _build_plan(
    arguments: argparse.Namespace, completed_sessions: Sequence[MarketSession]
) -> dict[str, object]:
    return {
        "schema_version": PLAN_SCHEMA_VERSION,
        "window": {
            "start": arguments.start_date.isoformat(),
            "end": arguments.end_date.isoformat(),
        },
        "capture_contract": {
            "feed": CAPTURE_FEED,
            "scenario": CAPTURE_SCENARIO,
            "seed": CAPTURE_SEED,
            "deadline_seconds": arguments.deadline_seconds,
            "fixture_directory_entry_bound": MAX_FIXTURE_DIRECTORY_ENTRIES,
            "fixture_directory_entries_per_capture": ENTRY_COST_PER_CAPTURE,
        },
        "capture_symbols": list(arguments.symbols),
        "usable_session_contract": {
            "denominator_symbols": list(DENOMINATOR_SYMBOLS),
            "minimum_verified_symbols": MINIMUM_USABLE_SESSION_SYMBOLS,
        },
        "sessions": [
            {
                "session_date": session.session_date.isoformat(),
                "open_utc": _iso(session.open_utc),
                "close_utc": _iso(session.close_utc),
                "calendar_name": session.calendar_name,
                "calendar_version": session.calendar_version,
                "calendar_source": session.source,
                "is_early_close": session.is_early_close,
            }
            for session in completed_sessions
        ],
        "cells": [
            {
                "session_date": session.session_date.isoformat(),
                "symbol": symbol,
                "selected_for_capture": symbol in arguments.symbols,
            }
            for session in completed_sessions
            for symbol in DENOMINATOR_SYMBOLS
        ],
    }


def _load_cell_failures(
    receipts_path: Path,
    *,
    plan_sha256: str,
    allowed_cells: frozenset[tuple[date, str]],
) -> tuple[dict[tuple[date, str], str], dict[tuple[date, str], str]]:
    terminal: dict[tuple[date, str], str] = {}
    transient: dict[tuple[date, str], str] = {}
    if not receipts_path.exists():
        return terminal, transient
    for line_number, line in enumerate(
        receipts_path.read_text(encoding="utf-8").splitlines(), start=1
    ):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError as exc:
            raise PlanValidationError(
                f"backfill receipt line {line_number} is malformed"
            ) from exc
        if not isinstance(record, dict) or record.get("plan_sha256") != plan_sha256:
            continue
        if record.get("action") not in {
            "FAILED_SAFE",
            "ABORT_CHILD_TIMEOUT",
            "STOPPED_WALL_DEADLINE_CHILD_TIMEOUT",
            "SKIPPED_TERMINAL_FAILURE",
        }:
            continue
        classification = record.get("failure_classification")
        reason_code = record.get("reason_code")
        session_text = record.get("session_date")
        symbol = record.get("symbol")
        if classification not in {"terminal", "transient"}:
            raise PlanValidationError("planned cell receipt has invalid classification")
        if (
            not isinstance(reason_code, str)
            or reason_code not in CAPTURE_FAILURE_REASON_CODES
        ):
            raise PlanValidationError("planned cell receipt has invalid reason code")
        if not isinstance(session_text, str) or not isinstance(symbol, str):
            raise PlanValidationError("planned cell receipt has invalid identity")
        try:
            session_date = date.fromisoformat(session_text)
        except ValueError as exc:
            raise PlanValidationError("planned cell receipt has invalid date") from exc
        key = (session_date, symbol)
        if key not in allowed_cells:
            raise PlanValidationError(
                "planned cell receipt is outside the immutable plan"
            )
        if classification == "terminal":
            if reason_code not in TERMINAL_FAILURE_REASON_CODES:
                raise PlanValidationError(
                    "nonterminal reason was persisted as terminal"
                )
            terminal[key] = reason_code
            transient.pop(key, None)
        elif key not in terminal:
            transient[key] = reason_code
    return terminal, transient


def _official_sessions_in_window(
    calendar: object, start_date: date, end_date: date
) -> list[MarketSession]:
    sessions: list[MarketSession] = []
    cursor = start_date
    while cursor <= end_date:
        session = calendar.session_on(cursor)  # type: ignore[attr-defined]
        if session is not None:
            sessions.append(session)
        cursor += timedelta(days=1)
    sessions.sort(key=lambda item: item.session_date)
    return sessions


def _parse_child_stdout(stdout: str) -> dict[str, object]:
    lines = [line for line in stdout.splitlines() if line.strip()]
    if not lines:
        raise PayloadValidationError("capture process produced no JSON report")
    try:
        payload = json.loads(lines[-1])
    except json.JSONDecodeError as exc:
        raise PayloadValidationError(f"capture report is not JSON: {exc}") from None
    if not isinstance(payload, dict):
        raise PayloadValidationError("capture report is not an object")
    return payload


def _require_mapping(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise PayloadValidationError(f"{label} is not an object")
    return value


def _require_digest(value: object, label: str) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise PayloadValidationError(f"{label} digest is missing or malformed")
    return value


def _validate_captured_payload(
    payload: dict[str, object],
    *,
    session_date: date,
    symbol: str,
    deadline_seconds: int,
    fixture_root: Path,
) -> dict[str, object]:
    if payload.get("status") != "CAPTURED":
        raise PayloadValidationError("successful process did not report CAPTURED")
    if payload.get("reason_code") != CAPTURED_REASON_CODE:
        raise PayloadValidationError(
            "capture reason code is not the GET-only completion code"
        )
    if payload.get("symbol") != symbol or payload.get("feed") != CAPTURE_FEED:
        raise PayloadValidationError("capture report names a different request")
    if (
        payload.get("scenario") != CAPTURE_SCENARIO
        or payload.get("seed") != CAPTURE_SEED
    ):
        raise PayloadValidationError(
            "capture report names a different scenario or seed"
        )
    bounds = _require_mapping(payload.get("bounds"), "bounds")
    if bounds.get("deadline_seconds") != deadline_seconds:
        raise PayloadValidationError("capture report names a different deadline")
    session = _require_mapping(payload.get("session"), "session")
    if session.get("date") != session_date.isoformat():
        raise PayloadValidationError("capture report names a different session date")
    fixture = _require_mapping(payload.get("fixture"), "fixture")
    fixture_sha256 = _require_digest(fixture.get("sha256"), "fixture sha256")
    fixture_path_text = fixture.get("path")
    if not isinstance(fixture_path_text, str) or not fixture_path_text:
        raise PayloadValidationError("capture fixture path is missing")
    if Path(fixture_path_text).resolve().parent != fixture_root:
        raise PayloadValidationError("capture wrote outside the fixture root")
    manifest = _require_mapping(payload.get("manifest"), "manifest")
    manifest_sha256 = _require_digest(manifest.get("sha256"), "manifest sha256")
    return {
        "fixture_sha256": fixture_sha256,
        "manifest_sha256": manifest_sha256,
        "event_count": fixture.get("event_count"),
    }


def _validate_failed_safe_payload(payload: dict[str, object]) -> str:
    if payload.get("status") != "FAILED_SAFE":
        raise PayloadValidationError("failed process did not report FAILED_SAFE")
    error_type = payload.get("error_type")
    if not isinstance(error_type, str) or not error_type:
        raise PayloadValidationError("failure report lacks an error type")
    reason_code = payload.get("reason_code")
    if (
        not isinstance(reason_code, str)
        or reason_code not in CAPTURE_FAILURE_REASON_CODES
    ):
        raise PayloadValidationError(
            "failure reason code is outside the reviewed vocabulary"
        )
    return reason_code


def _failure_classification(reason_code: str) -> str:
    """Unknown/retryable reviewed failures can never silently become terminal."""

    return "terminal" if reason_code in TERMINAL_FAILURE_REASON_CODES else "transient"


class _ReceiptLog:
    def __init__(self, path: Path) -> None:
        self._path = path
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, record: dict[str, object]) -> None:
        encoded = (
            json.dumps(
                record,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        )
        with self._path.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())


def run_backfill(arguments: argparse.Namespace, dependencies: ToolDependencies) -> int:
    if arguments.start_date > arguments.end_date:
        raise ValueError("--start-date must not follow --end-date")
    window_days = (arguments.end_date - arguments.start_date).days + 1
    if window_days > MAX_WINDOW_DAYS:
        raise ValueError("requested window exceeds the bounded maximum")
    if arguments.pause_seconds < 0:
        raise ValueError("--pause-seconds cannot be negative")
    if arguments.max_runs is not None and arguments.max_runs < 1:
        raise ValueError("--max-runs must be at least 1")
    wall_deadline_seconds = getattr(arguments, "wall_deadline_seconds", None)
    if wall_deadline_seconds is not None and wall_deadline_seconds < 1:
        raise ValueError("--wall-deadline-seconds must be at least 1")
    if tuple(FIXED_RESEARCH_UNIVERSE) != DENOMINATOR_SYMBOLS:
        raise RuntimeError(
            "historical backfill denominator drifted from the fixed universe"
        )

    started_at = dependencies.clock()
    wall_deadline_at = (
        started_at + timedelta(seconds=wall_deadline_seconds)
        if wall_deadline_seconds is not None
        else None
    )
    state_root = arguments.state_root.resolve()
    fixture_root = state_root / "research" / "fixtures"
    backfill_root = state_root / "research" / "backfill"
    receipts_path = backfill_root / "receipts.jsonl"
    plan_root = backfill_root / "plans"
    log = _ReceiptLog(receipts_path)
    run_id = (
        "backfill_"
        + started_at.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        + "_"
        + secrets.token_hex(4)
    )
    action_counts: dict[str, int] = {}
    plan_sha256: str | None = None
    plan_path: Path | None = None
    completed_sessions: list[MarketSession] = []
    verified_keys: set[tuple[date, str]] = set()
    captured_keys: set[tuple[date, str]] = set()
    transient_cells: dict[tuple[date, str], str] = {}
    terminal_cells: dict[tuple[date, str], str] = {}

    def record(action: str, **fields: object) -> None:
        action_counts[action] = action_counts.get(action, 0) + 1
        log.append(
            {
                "schema_version": SCHEMA_VERSION,
                "run_id": run_id,
                "recorded_at_utc": _iso(dependencies.clock()),
                "action": action,
                **({"plan_sha256": plan_sha256} if plan_sha256 is not None else {}),
                **fields,
            }
        )

    def session_accounting() -> list[dict[str, object]]:
        accounting: list[dict[str, object]] = []
        for session in completed_sessions:
            cells: list[dict[str, object]] = []
            verified_count = 0
            for symbol in DENOMINATOR_SYMBOLS:
                key = (session.session_date, symbol)
                if key in verified_keys or key in captured_keys:
                    status = "VERIFIED"
                    reason_code = None
                    verified_count += 1
                elif key in terminal_cells:
                    status = "TERMINAL"
                    reason_code = terminal_cells[key]
                elif key in transient_cells:
                    status = "TRANSIENT"
                    reason_code = transient_cells[key]
                else:
                    status = "PENDING"
                    reason_code = None
                cell: dict[str, object] = {"symbol": symbol, "status": status}
                if reason_code is not None:
                    cell["reason_code"] = reason_code
                cells.append(cell)
            accounting.append(
                {
                    "session_date": session.session_date.isoformat(),
                    "verified_symbol_count": verified_count,
                    "denominator_symbol_count": len(DENOMINATOR_SYMBOLS),
                    "usable": verified_count >= MINIMUM_USABLE_SESSION_SYMBOLS,
                    "cells": cells,
                }
            )
        return accounting

    def finish(status: str, stop_reason: str | None, extra: dict[str, object]) -> int:
        entries_after = _directory_entry_count(fixture_root)
        accounting = session_accounting()
        cell_status_counts = {
            status_name: sum(
                1
                for session_item in accounting
                for cell in session_item["cells"]  # type: ignore[union-attr]
                if cell["status"] == status_name
            )
            for status_name in ("VERIFIED", "TERMINAL", "TRANSIENT", "PENDING")
        }
        summary = {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "status": status,
            "stop_reason": stop_reason,
            "dry_run": bool(arguments.dry_run),
            "state_root": str(state_root),
            "fixture_root": str(fixture_root),
            "receipts_path": str(receipts_path),
            "window": {
                "start": arguments.start_date.isoformat(),
                "end": arguments.end_date.isoformat(),
            },
            "symbols": list(arguments.symbols),
            "denominator_symbols": list(DENOMINATOR_SYMBOLS),
            "minimum_usable_session_symbols": MINIMUM_USABLE_SESSION_SYMBOLS,
            "deadline_seconds": arguments.deadline_seconds,
            "wall_deadline_seconds": wall_deadline_seconds,
            "plan_schema_version": (
                PLAN_SCHEMA_VERSION if plan_sha256 is not None else None
            ),
            "plan_sha256": plan_sha256,
            "plan_path": str(plan_path) if plan_path is not None else None,
            "action_counts": dict(sorted(action_counts.items())),
            "session_accounting": accounting,
            "cell_status_counts": cell_status_counts,
            "usable_session_count": sum(1 for item in accounting if item["usable"]),
            "usable_session_dates": [
                item["session_date"] for item in accounting if item["usable"]
            ],
            "fixture_directory_entries_after": entries_after,
            "fixture_directory_entry_bound": MAX_FIXTURE_DIRECTORY_ENTRIES,
            "entry_capacity_pairs_remaining": max(
                0,
                (MAX_FIXTURE_DIRECTORY_ENTRIES - entries_after)
                // ENTRY_COST_PER_CAPTURE,
            ),
            **extra,
        }
        print(json.dumps(summary, indent=2, sort_keys=True, ensure_ascii=False))
        return EXIT_OK if status in {"COMPLETED", "STOPPED"} else EXIT_ABORTED

    try:
        api_key, secret_key = dependencies.load_credentials(arguments.env_file)
    except Exception as exc:
        reason_code = getattr(exc, "reason_code", None)
        record(
            "BLOCKED_CREDENTIALS",
            reason_code=(
                reason_code
                if isinstance(reason_code, str)
                else "CREDENTIAL_GATE_BLOCKED"
            ),
            error_type=type(exc).__name__,
        )
        return finish("BLOCKED", "CREDENTIAL_GATE", {})

    now_utc = dependencies.clock()
    if wall_deadline_at is not None and now_utc >= wall_deadline_at:
        record("STOPPED_WALL_DEADLINE_REACHED", phase="before_calendar")
        return finish("STOPPED", "WALL_DEADLINE_REACHED", {})
    try:
        calendar_deadline_at = now_utc + timedelta(seconds=CALENDAR_DEADLINE_SECONDS)
        if wall_deadline_at is not None:
            calendar_deadline_at = min(calendar_deadline_at, wall_deadline_at)
        calendar = dependencies.fetch_calendar(
            api_key,
            secret_key,
            arguments.start_date,
            arguments.end_date,
            calendar_deadline_at,
        )
    except Exception as exc:
        record("BLOCKED_CALENDAR_UNAVAILABLE", error_type=type(exc).__name__)
        return finish("BLOCKED", "CALENDAR_UNAVAILABLE", {})

    try:
        verified_index = discover_completed_iex_fixtures(
            fixture_root, as_of_utc=now_utc
        ).by_key()
    except AutomatedResearchError as exc:
        record("ABORT_DISCOVERY_FAILED", error_type=type(exc).__name__, detail=str(exc))
        return finish("ABORTED", "DISCOVERY_FAILED", {})

    completed_sessions = [
        session
        for session in _official_sessions_in_window(
            calendar, arguments.start_date, arguments.end_date
        )
        if session.close_utc < now_utc
    ]
    verified_keys = set(verified_index)
    plan = _build_plan(arguments, completed_sessions)
    try:
        plan_path, plan_sha256 = _publish_immutable_plan(plan_root, plan)
        allowed_cells = frozenset(
            (session.session_date, symbol)
            for session in completed_sessions
            for symbol in DENOMINATOR_SYMBOLS
        )
        terminal_cells, transient_cells = _load_cell_failures(
            receipts_path,
            plan_sha256=plan_sha256,
            allowed_cells=allowed_cells,
        )
    except (OSError, PlanValidationError) as exc:
        record("ABORT_PLAN_DRIFT", error_type=type(exc).__name__, detail=str(exc))
        return finish("ABORTED", "PLAN_DRIFT", {})
    record(
        "PLAN_READY",
        plan_path=str(plan_path),
        plan_schema_version=PLAN_SCHEMA_VERSION,
        planned_session_count=len(completed_sessions),
        planned_cell_count=len(completed_sessions) * len(DENOMINATOR_SYMBOLS),
    )
    planned_pairs = sum(
        1
        for session in completed_sessions
        for symbol in arguments.symbols
        if (session.session_date, symbol) not in verified_index
        and (session.session_date, symbol) not in terminal_cells
    )

    executed_captures = 0
    deferred_remainder = False
    stop_reason: str | None = None
    integrity_error_type: str | None = None
    previous_capture_executed = False
    abnormal_child_termination = False

    for session in completed_sessions:
        if stop_reason is not None:
            deferred_remainder = True
            break
        for symbol in arguments.symbols:
            key = (session.session_date, symbol)
            if key in verified_index:
                record(
                    "SKIPPED_ALREADY_VERIFIED",
                    session_date=session.session_date.isoformat(),
                    symbol=symbol,
                    fixture_sha256=verified_index[key].fixture_sha256,
                )
                continue
            if key in terminal_cells:
                record(
                    "SKIPPED_TERMINAL_FAILURE",
                    session_date=session.session_date.isoformat(),
                    symbol=symbol,
                    reason_code=terminal_cells[key],
                    failure_classification="terminal",
                )
                continue
            if arguments.dry_run:
                record(
                    "DRY_RUN_PLANNED",
                    session_date=session.session_date.isoformat(),
                    symbol=symbol,
                )
                continue
            if (
                arguments.max_runs is not None
                and executed_captures >= arguments.max_runs
            ):
                stop_reason = "MAX_RUNS_REACHED"
                deferred_remainder = True
                break
            now_before_capture = dependencies.clock()
            if wall_deadline_at is not None and now_before_capture >= wall_deadline_at:
                record(
                    "STOPPED_WALL_DEADLINE_REACHED",
                    phase="before_capture",
                    session_date=session.session_date.isoformat(),
                    symbol=symbol,
                )
                stop_reason = "WALL_DEADLINE_REACHED"
                deferred_remainder = True
                break
            entries_before = _directory_entry_count(fixture_root)
            if entries_before + ENTRY_COST_PER_CAPTURE > MAX_FIXTURE_DIRECTORY_ENTRIES:
                record(
                    "STOPPED_ENTRY_BUDGET_EXHAUSTED",
                    session_date=session.session_date.isoformat(),
                    symbol=symbol,
                    fixture_directory_entries_before=entries_before,
                )
                stop_reason = "ENTRY_BUDGET_EXHAUSTED"
                deferred_remainder = True
                break
            if previous_capture_executed and arguments.pause_seconds > 0:
                if (
                    wall_deadline_at is not None
                    and dependencies.clock()
                    + timedelta(seconds=arguments.pause_seconds)
                    >= wall_deadline_at
                ):
                    record(
                        "STOPPED_WALL_DEADLINE_REACHED",
                        phase="before_pause",
                        session_date=session.session_date.isoformat(),
                        symbol=symbol,
                    )
                    stop_reason = "WALL_DEADLINE_REACHED"
                    deferred_remainder = True
                    break
                dependencies.sleep(arguments.pause_seconds)
            command = [
                sys.executable,
                "-m",
                "alpaca_bot.scalable_historical_capture",
                "--state-root",
                str(state_root),
                "--date",
                session.session_date.isoformat(),
                "--symbol",
                symbol,
                "--feed",
                CAPTURE_FEED,
                "--scenario",
                CAPTURE_SCENARIO,
                "--seed",
                str(CAPTURE_SEED),
                "--deadline-seconds",
                str(arguments.deadline_seconds),
                "--env-file",
                str(arguments.env_file),
            ]
            child_timeout_seconds = (
                arguments.deadline_seconds + CHILD_TIMEOUT_GRACE_SECONDS
            )
            wall_limited_child = False
            if wall_deadline_at is not None:
                remaining_seconds = (
                    wall_deadline_at - dependencies.clock()
                ).total_seconds()
                if remaining_seconds <= 0:
                    record(
                        "STOPPED_WALL_DEADLINE_REACHED",
                        phase="before_child",
                        session_date=session.session_date.isoformat(),
                        symbol=symbol,
                    )
                    stop_reason = "WALL_DEADLINE_REACHED"
                    deferred_remainder = True
                    break
                if remaining_seconds < 1:
                    record(
                        "STOPPED_WALL_DEADLINE_REACHED",
                        phase="insufficient_child_budget",
                        session_date=session.session_date.isoformat(),
                        symbol=symbol,
                    )
                    stop_reason = "WALL_DEADLINE_REACHED"
                    deferred_remainder = True
                    break
                bounded_timeout = math.floor(remaining_seconds)
                if bounded_timeout <= child_timeout_seconds:
                    child_timeout_seconds = bounded_timeout
                    wall_limited_child = True
            outcome = dependencies.run_child(command, child_timeout_seconds)
            executed_captures += 1
            previous_capture_executed = True
            if outcome.timed_out:
                abnormal_child_termination = True
                transient_cells[key] = "CAPTURE_DEADLINE_EXHAUSTED"
                record(
                    (
                        "STOPPED_WALL_DEADLINE_CHILD_TIMEOUT"
                        if wall_limited_child
                        else "ABORT_CHILD_TIMEOUT"
                    ),
                    session_date=session.session_date.isoformat(),
                    symbol=symbol,
                    timeout_seconds=child_timeout_seconds,
                    reason_code="CAPTURE_DEADLINE_EXHAUSTED",
                    failure_classification="transient",
                )
                stop_reason = (
                    "WALL_DEADLINE_REACHED" if wall_limited_child else "CHILD_TIMEOUT"
                )
                break
            try:
                payload = _parse_child_stdout(outcome.stdout)
                if outcome.return_code == 0:
                    detail = _validate_captured_payload(
                        payload,
                        session_date=session.session_date,
                        symbol=symbol,
                        deadline_seconds=arguments.deadline_seconds,
                        fixture_root=fixture_root,
                    )
                    record(
                        "CAPTURED",
                        session_date=session.session_date.isoformat(),
                        symbol=symbol,
                        **detail,
                    )
                    captured_keys.add(key)
                    transient_cells.pop(key, None)
                else:
                    reason_code = _validate_failed_safe_payload(payload)
                    classification = _failure_classification(reason_code)
                    if classification == "terminal":
                        terminal_cells[key] = reason_code
                        transient_cells.pop(key, None)
                    else:
                        transient_cells[key] = reason_code
                    record(
                        "FAILED_SAFE",
                        session_date=session.session_date.isoformat(),
                        symbol=symbol,
                        reason_code=reason_code,
                        failure_classification=classification,
                    )
            except PayloadValidationError as exc:
                record(
                    "ABORT_INVALID_CHILD_PAYLOAD",
                    session_date=session.session_date.isoformat(),
                    symbol=symbol,
                    return_code=outcome.return_code,
                    detail=str(exc),
                )
                stop_reason = "INVALID_CHILD_PAYLOAD"
                break

    if abnormal_child_termination or stop_reason == "INVALID_CHILD_PAYLOAD":
        try:
            discover_completed_iex_fixtures(
                fixture_root, as_of_utc=dependencies.clock()
            )
        except AutomatedResearchError as exc:
            integrity_error_type = type(exc).__name__
            record(
                "ABORT_TREE_INTEGRITY_FAILURE",
                error_type=integrity_error_type,
                detail=(
                    "fixture tree failed verification after the abnormal child "
                    "termination; inspect the fixture root manually and remove "
                    "only leftover incomplete artifacts after review"
                ),
            )

    if stop_reason is not None:
        extra: dict[str, object] = {
            "executed_captures": executed_captures,
            "planned_pairs": planned_pairs,
            "remaining_pairs_deferred_to_next_run": deferred_remainder,
        }
        if integrity_error_type is not None:
            extra["tree_integrity_error_type"] = integrity_error_type
        aborted = stop_reason.startswith(("CHILD_", "INVALID"))
        return finish("ABORTED" if aborted else "STOPPED", stop_reason, extra)

    unresolved_transient_cells = sorted(
        (
            {key for key in transient_cells if key not in captured_keys}
            - verified_keys
            - set(terminal_cells)
        ),
        key=lambda item: (item[0], DENOMINATOR_SYMBOLS.index(item[1])),
    )
    if unresolved_transient_cells:
        return finish(
            "STOPPED",
            "TRANSIENT_CELLS_REMAIN",
            {
                "executed_captures": executed_captures,
                "planned_pairs": planned_pairs,
                "remaining_pairs_deferred_to_next_run": True,
                "transient_cells_remaining": [
                    {
                        "session_date": session_date.isoformat(),
                        "symbol": symbol,
                        "reason_code": transient_cells[(session_date, symbol)],
                    }
                    for session_date, symbol in unresolved_transient_cells
                ],
            },
        )

    return finish(
        "COMPLETED",
        None,
        {"executed_captures": executed_captures, "planned_pairs": planned_pairs},
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        return run_backfill(arguments, default_dependencies())
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
