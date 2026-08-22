"""Operator-run batch backfill of immutable historical IEX capture pairs.

Every capture is delegated by subprocess to the frozen
``alpaca_bot.scalable_historical_capture`` module. This orchestrator constructs
no broker client, submits no order, performs no provider write, and never
modifies or removes existing fixture artifacts. Discovery failures, abnormal
child termination, or entry-budget exhaustion fail closed.
"""

from __future__ import annotations

import argparse
import json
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
CAPTURED_REASON_CODE = "GET_ONLY_CAPTURE_COMPLETE"
ALLOWED_DEADLINE_SECONDS = (CATCHUP_CAPTURE_DEADLINE_SECONDS, CAPTURE_DEADLINE_SECONDS)
CHILD_TIMEOUT_GRACE_SECONDS = 60
CALENDAR_DEADLINE_SECONDS = 120
DEFAULT_PAUSE_SECONDS = 20.0
MAX_WINDOW_DAYS = 366
ENTRY_COST_PER_CAPTURE = 2
_SHA256 = re.compile(r"[0-9a-f]{64}")

EXIT_OK = 0
EXIT_ABORTED = 1


class PayloadValidationError(RuntimeError):
    """The delegated capture process returned an unusable report."""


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
    unknown = sorted({item for item in requested if item not in FIXED_RESEARCH_UNIVERSE})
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
    parser.add_argument("--symbols", type=_parse_symbols, default=FIXED_RESEARCH_UNIVERSE)
    parser.add_argument(
        "--deadline-seconds", type=_parse_deadline, default=CAPTURE_DEADLINE_SECONDS
    )
    parser.add_argument("--pause-seconds", type=float, default=DEFAULT_PAUSE_SECONDS)
    parser.add_argument("--max-runs", type=int, default=None)
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--dry-run", action="store_true")
    return parser


def _directory_entry_count(root: Path) -> int:
    if not root.exists():
        return 0
    return sum(1 for _ in root.iterdir())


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
        raise PayloadValidationError("capture reason code is not the GET-only completion code")
    if payload.get("symbol") != symbol or payload.get("feed") != CAPTURE_FEED:
        raise PayloadValidationError("capture report names a different request")
    if payload.get("scenario") != CAPTURE_SCENARIO or payload.get("seed") != CAPTURE_SEED:
        raise PayloadValidationError("capture report names a different scenario or seed")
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
    if not isinstance(reason_code, str) or reason_code not in CAPTURE_FAILURE_REASON_CODES:
        raise PayloadValidationError("failure reason code is outside the reviewed vocabulary")
    return reason_code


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

    started_at = dependencies.clock()
    state_root = arguments.state_root.resolve()
    fixture_root = state_root / "research" / "fixtures"
    receipts_path = state_root / "research" / "backfill" / "receipts.jsonl"
    log = _ReceiptLog(receipts_path)
    run_id = (
        "backfill_"
        + started_at.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        + "_"
        + secrets.token_hex(4)
    )
    action_counts: dict[str, int] = {}

    def record(action: str, **fields: object) -> None:
        action_counts[action] = action_counts.get(action, 0) + 1
        log.append(
            {
                "schema_version": SCHEMA_VERSION,
                "run_id": run_id,
                "recorded_at_utc": _iso(dependencies.clock()),
                "action": action,
                **fields,
            }
        )

    def finish(status: str, stop_reason: str | None, extra: dict[str, object]) -> int:
        entries_after = _directory_entry_count(fixture_root)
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
            "deadline_seconds": arguments.deadline_seconds,
            "action_counts": dict(sorted(action_counts.items())),
            "fixture_directory_entries_after": entries_after,
            "fixture_directory_entry_bound": MAX_FIXTURE_DIRECTORY_ENTRIES,
            "entry_capacity_pairs_remaining": max(
                0,
                (MAX_FIXTURE_DIRECTORY_ENTRIES - entries_after) // ENTRY_COST_PER_CAPTURE,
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
                reason_code if isinstance(reason_code, str) else "CREDENTIAL_GATE_BLOCKED"
            ),
            error_type=type(exc).__name__,
        )
        return finish("BLOCKED", "CREDENTIAL_GATE", {})

    now_utc = dependencies.clock()
    try:
        calendar = dependencies.fetch_calendar(
            api_key,
            secret_key,
            arguments.start_date,
            arguments.end_date,
            now_utc + timedelta(seconds=CALENDAR_DEADLINE_SECONDS),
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
    planned_pairs = sum(
        1
        for session in completed_sessions
        for symbol in arguments.symbols
        if (session.session_date, symbol) not in verified_index
    )

    executed_captures = 0
    deferred_remainder = False
    stop_reason: str | None = None
    integrity_error_type: str | None = None
    previous_capture_executed = False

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
            if arguments.dry_run:
                record(
                    "DRY_RUN_PLANNED",
                    session_date=session.session_date.isoformat(),
                    symbol=symbol,
                )
                continue
            if arguments.max_runs is not None and executed_captures >= arguments.max_runs:
                stop_reason = "MAX_RUNS_REACHED"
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
            outcome = dependencies.run_child(
                command, arguments.deadline_seconds + CHILD_TIMEOUT_GRACE_SECONDS
            )
            executed_captures += 1
            previous_capture_executed = True
            if outcome.timed_out:
                record(
                    "ABORT_CHILD_TIMEOUT",
                    session_date=session.session_date.isoformat(),
                    symbol=symbol,
                    timeout_seconds=arguments.deadline_seconds + CHILD_TIMEOUT_GRACE_SECONDS,
                )
                stop_reason = "CHILD_TIMEOUT"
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
                else:
                    reason_code = _validate_failed_safe_payload(payload)
                    record(
                        "FAILED_SAFE",
                        session_date=session.session_date.isoformat(),
                        symbol=symbol,
                        reason_code=reason_code,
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

    if stop_reason in {"CHILD_TIMEOUT", "INVALID_CHILD_PAYLOAD"}:
        try:
            discover_completed_iex_fixtures(fixture_root, as_of_utc=dependencies.clock())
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
