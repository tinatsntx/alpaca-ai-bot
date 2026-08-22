from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import json
import tempfile
import unittest
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Sequence

from alpaca_bot.automated_research import MAX_FIXTURE_DIRECTORY_ENTRIES
from alpaca_bot.cli import CliBlocked
from alpaca_bot.data import Feed
from alpaca_bot.historical_capture import HistoricalCaptureRequest
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.market_data_adapter import EventBatch
from alpaca_bot.scalable_historical_capture import capture_scalable_fixture
from tests.test_historical_capture import (
    SESSION_DATE,
    _InjectedCalendar,
    _source_batches,
)
from tools.backfill_history import (
    EXIT_ABORTED,
    EXIT_OK,
    ChildOutcome,
    PayloadValidationError,
    ToolDependencies,
    _parse_child_stdout,
    _validate_captured_payload,
    _validate_failed_safe_payload,
    build_parser,
    run_backfill,
)

UTC = timezone.utc
RETRIEVED_AT = datetime(2026, 7, 6, 14, tzinfo=UTC)
NOW = datetime(2026, 7, 6, 15, tzinfo=UTC)
WINDOW_START = date(2026, 7, 1)
WINDOW_END = date(2026, 7, 6)
PRIOR_DATE = date(2026, 7, 2)
LATE_DATE = date(2026, 7, 6)
SYMBOLS = ("SPY", "QQQ", "IWM", "DIA")


def _session(session_day: date, *, close_time: time):
    return session_from_eastern(
        session_day,
        open_time=time(9, 30),
        close_time=close_time,
        calendar_version="alpaca_v2_backfill_test",
        source="alpaca_paper_v2_calendar",
        is_early_close=close_time < time(16, 0),
    )


def _tool_calendar() -> OfficialSessionCalendar:
    sessions = (
        _session(PRIOR_DATE, close_time=time(16, 0)),
        _session(SESSION_DATE, close_time=time(13, 0)),
        _session(LATE_DATE, close_time=time(16, 0)),
    )
    covered = []
    cursor = WINDOW_START
    while cursor <= WINDOW_END:
        covered.append(cursor)
        cursor += timedelta(days=1)
    return OfficialSessionCalendar(
        sessions,
        covered_dates=tuple(covered),
        calendar_name="XNYS",
        calendar_version="alpaca_v2_backfill_test",
        source="alpaca_paper_v2_calendar",
    )


def _success_payload(
    session_day: date, symbol: str, *, fixture_root: Path, deadline: int = 900
) -> dict[str, object]:
    digest = hashlib.sha256(f"{session_day.isoformat()}:{symbol}".encode()).hexdigest()
    stem = f"{session_day.isoformat()}_{symbol}_{digest}"
    return {
        "status": "CAPTURED",
        "reason_code": "GET_ONLY_CAPTURE_COMPLETE",
        "symbol": symbol,
        "feed": "iex",
        "scenario": "base",
        "seed": 17,
        "bounds": {"deadline_seconds": deadline},
        "session": {"date": session_day.isoformat()},
        "fixture": {
            "path": str(fixture_root / f"{stem}.replay.json"),
            "sha256": digest,
            "event_count": 11,
        },
        "manifest": {
            "path": str(fixture_root / f"{stem}.manifest.json"),
            "sha256": hashlib.sha256(stem.encode()).hexdigest(),
        },
    }


class _FakeRunner:
    def __init__(
        self,
        outcomes: list[ChildOutcome],
        *,
        side_effect=None,
        materialize: bool = False,
    ) -> None:
        self.outcomes = list(outcomes)
        self.side_effect = side_effect
        self.materialize = materialize
        self.commands: list[tuple[list[str], int]] = []

    def __call__(self, command: Sequence[str], timeout_seconds: int) -> ChildOutcome:
        self.commands.append((list(command), timeout_seconds))
        if self.side_effect is not None:
            self.side_effect(list(command))
        if self.outcomes:
            return self.outcomes.pop(0)
        arguments = self.commands[-1][0]
        session_day = date.fromisoformat(arguments[arguments.index("--date") + 1])
        symbol = arguments[arguments.index("--symbol") + 1]
        state_root = Path(arguments[arguments.index("--state-root") + 1])
        fixture_root = state_root / "research" / "fixtures"
        payload = _success_payload(session_day, symbol, fixture_root=fixture_root)
        if self.materialize:
            fixture_root.mkdir(parents=True, exist_ok=True)
            fixture = payload["fixture"]
            manifest = payload["manifest"]
            assert isinstance(fixture, dict) and isinstance(manifest, dict)
            Path(str(fixture["path"])).write_text("{}", encoding="utf-8")
            Path(str(manifest["path"])).write_text("{}", encoding="utf-8")
        return ChildOutcome(
            return_code=0,
            stdout=json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n",
        )


class _FakeCalendarFetcher:
    def __init__(self, calendar: OfficialSessionCalendar | Exception) -> None:
        self.calendar = calendar
        self.calls: list[tuple[date, date]] = []

    def __call__(self, api_key, secret_key, start_date, end_date, deadline_at_utc):
        del api_key, secret_key, deadline_at_utc
        self.calls.append((start_date, end_date))
        if isinstance(self.calendar, Exception):
            raise self.calendar
        return self.calendar


class _Harness:
    def __init__(
        self,
        root: Path,
        *,
        outcomes: list[ChildOutcome] | None = None,
        runner: _FakeRunner | None = None,
        calendar: OfficialSessionCalendar | Exception | None = None,
        credentials_error: Exception | None = None,
        dry_run: bool = False,
        max_runs: int | None = None,
        pause_seconds: float = 5.0,
    ) -> None:
        self.root = root
        self.state_root = root / "runtime"
        self.fixture_root = self.state_root / "research" / "fixtures"
        self.receipts_path = self.state_root / "research" / "backfill" / "receipts.jsonl"
        self.runner = runner or _FakeRunner(outcomes or [])
        self.calendar_fetcher = _FakeCalendarFetcher(
            _tool_calendar() if calendar is None else calendar
        )
        self.sleeps: list[float] = []
        self.credentials_calls = 0
        self._credentials_error = credentials_error
        self.arguments = argparse.Namespace(
            state_root=self.state_root,
            start_date=WINDOW_START,
            end_date=WINDOW_END,
            symbols=SYMBOLS,
            deadline_seconds=900,
            pause_seconds=pause_seconds,
            max_runs=max_runs,
            env_file=Path(".env"),
            dry_run=dry_run,
        )

    def _load_credentials(self, env_file: Path) -> tuple[str, str]:
        del env_file
        self.credentials_calls += 1
        if self._credentials_error is not None:
            raise self._credentials_error
        return ("key", "secret")

    @property
    def dependencies(self) -> ToolDependencies:
        return ToolDependencies(
            clock=lambda: NOW,
            load_credentials=self._load_credentials,
            fetch_calendar=self.calendar_fetcher,
            run_child=self.runner,
            sleep=self.sleeps.append,
        )

    def run(self) -> int:
        return run_backfill(self.arguments, self.dependencies)

    def receipts(self) -> list[dict[str, object]]:
        lines = self.receipts_path.read_text(encoding="utf-8").splitlines()
        return [json.loads(line) for line in lines if line.strip()]

    def commands(self) -> list[list[str]]:
        return [command for command, _ in self.runner.commands]


def _command_field(command: list[str], flag: str) -> str:
    return command[command.index(flag) + 1]


def _run_capturing(harness: "_Harness") -> tuple[int, dict[str, object]]:
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        exit_code = harness.run()
    summary = json.loads(buffer.getvalue())
    return exit_code, summary


def _write_real_pair(fixture_root: Path, marker: str) -> None:
    bars, quotes = _source_batches(
        received_at=RETRIEVED_AT,
        retrieval_marker=marker,
    )

    class _ChunkedMarketData:
        def __init__(self, bar_batch: EventBatch, quote_batch: EventBatch) -> None:
            self.bars = bar_batch
            self.quotes = quote_batch
            self.provider_writes = 0
            self.orders_submitted = 0
            self.broker_clients_constructed = 0

        def historical_bar_batch(self, symbol: str, **kwargs: object) -> EventBatch:
            del symbol, kwargs
            return self.bars

        def historical_quote_batch(self, symbol: str, **kwargs: object) -> EventBatch:
            start = kwargs["start_at_utc"]
            end = kwargs["end_at_utc"]
            assert isinstance(start, datetime) and isinstance(end, datetime)
            events = tuple(
                event
                for event in self.quotes.events
                if start <= event.exchange_timestamp <= end
            )
            return EventBatch(
                events,
                pages_read=1,
                complete=True,
                next_page_token=None,
                endpoint=self.quotes.endpoint,
            )

    fixture_root.mkdir(parents=True, exist_ok=True)
    capture_scalable_fixture(
        request=HistoricalCaptureRequest(SESSION_DATE, "SPY", Feed.IEX, fixture_root),
        calendar_rest=_InjectedCalendar(),  # type: ignore[arg-type]
        market_data_rest=_ChunkedMarketData(bars, quotes),  # type: ignore[arg-type]
    )


class ParserTests(unittest.TestCase):
    def test_symbols_default_to_canonical_universe(self) -> None:
        parsed = build_parser().parse_args(
            ["--start-date", "2026-07-01", "--end-date", "2026-07-06"]
        )
        self.assertEqual(SYMBOLS, parsed.symbols)

    def test_symbols_reorder_to_canonical_order(self) -> None:
        parsed = build_parser().parse_args(
            [
                "--start-date",
                "2026-07-01",
                "--end-date",
                "2026-07-06",
                "--symbols",
                "DIA,SPY,DIA",
            ]
        )
        self.assertEqual(("SPY", "DIA"), parsed.symbols)

    def test_unknown_symbol_rejected(self) -> None:
        with self.assertRaises(SystemExit):
            build_parser().parse_args(
                [
                    "--start-date",
                    "2026-07-01",
                    "--end-date",
                    "2026-07-06",
                    "--symbols",
                    "TSLA",
                ]
            )

    def test_disallowed_deadline_rejected(self) -> None:
        with self.assertRaises(SystemExit):
            build_parser().parse_args(
                [
                    "--start-date",
                    "2026-07-01",
                    "--end-date",
                    "2026-07-06",
                    "--deadline-seconds",
                    "600",
                ]
            )


class PayloadValidationTests(unittest.TestCase):
    def test_valid_captured_payload_passes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture_root = Path(directory).resolve()
            payload = _success_payload(SESSION_DATE, "SPY", fixture_root=fixture_root)
            detail = _validate_captured_payload(
                payload,
                session_date=SESSION_DATE,
                symbol="SPY",
                deadline_seconds=900,
                fixture_root=fixture_root,
            )
            expected_digest = hashlib.sha256(
                f"{SESSION_DATE.isoformat()}:SPY".encode()
            ).hexdigest()
            self.assertEqual(expected_digest, detail["fixture_sha256"])

    def test_tampered_captured_payloads_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture_root = Path(directory).resolve()
            base = _success_payload(SESSION_DATE, "SPY", fixture_root=fixture_root)
            cases: list[dict[str, object]] = []
            wrong_reason = dict(base)
            wrong_reason["reason_code"] = "SOMETHING_ELSE"
            cases.append(wrong_reason)
            wrong_symbol = dict(base)
            wrong_symbol["symbol"] = "QQQ"
            cases.append(wrong_symbol)
            outside = json.loads(json.dumps(base))
            outside["fixture"]["path"] = str(fixture_root.parent / "escape.replay.json")
            cases.append(outside)
            bad_digest = json.loads(json.dumps(base))
            bad_digest["fixture"]["sha256"] = "nothex"
            cases.append(bad_digest)
            for index, payload in enumerate(cases):
                with self.subTest(index=index):
                    with self.assertRaises(PayloadValidationError):
                        _validate_captured_payload(
                            payload,
                            session_date=SESSION_DATE,
                            symbol="SPY",
                            deadline_seconds=900,
                            fixture_root=fixture_root,
                        )

    def test_failed_safe_reason_must_be_reviewed(self) -> None:
        payload: dict[str, object] = {
            "status": "FAILED_SAFE",
            "error_type": "ScalableHistoricalCaptureError",
            "reason_code": "CAPTURE_PROVIDER_READ_UNAVAILABLE",
        }
        self.assertEqual(
            "CAPTURE_PROVIDER_READ_UNAVAILABLE",
            _validate_failed_safe_payload(payload),
        )
        unreviewed: dict[str, object] = dict(payload)
        unreviewed["reason_code"] = "TOTALLY_NOVEL_CODE"
        with self.assertRaises(PayloadValidationError):
            _validate_failed_safe_payload(unreviewed)

    def test_stdout_parser_takes_last_json_line(self) -> None:
        payload = _parse_child_stdout('noise\n{"status": "CAPTURED"}\n')
        self.assertEqual("CAPTURED", payload["status"])
        with self.assertRaises(PayloadValidationError):
            _parse_child_stdout("")


class RunTests(unittest.TestCase):
    def test_skips_verified_pair_and_captures_remaining_oldest_first(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory))
            harness.fixture_root.mkdir(parents=True, exist_ok=True)
            _write_real_pair(harness.fixture_root, "backfill-skip")
            exit_code, _summary = _run_capturing(harness)
            self.assertEqual(EXIT_OK, exit_code)
            commands = harness.commands()
            self.assertEqual(7, len(commands))
            self.assertEqual(PRIOR_DATE.isoformat(), _command_field(commands[0], "--date"))
            self.assertEqual("SPY", _command_field(commands[0], "--symbol"))
            self.assertEqual(SESSION_DATE.isoformat(), _command_field(commands[-1], "--date"))
            self.assertEqual("DIA", _command_field(commands[-1], "--symbol"))
            for command in commands:
                self.assertNotEqual(LATE_DATE.isoformat(), _command_field(command, "--date"))
                self.assertEqual("iex", _command_field(command, "--feed"))
                self.assertEqual("base", _command_field(command, "--scenario"))
                self.assertEqual("17", _command_field(command, "--seed"))
                self.assertEqual("900", _command_field(command, "--deadline-seconds"))
                self.assertEqual(
                    str(harness.state_root), _command_field(command, "--state-root")
                )
                self.assertTrue(Path(command[0]).name.lower().startswith("python"))
            receipts = harness.receipts()
            skipped = [
                item
                for item in receipts
                if item["action"] == "SKIPPED_ALREADY_VERIFIED"
            ]
            self.assertEqual(1, len(skipped))
            self.assertEqual(SESSION_DATE.isoformat(), skipped[0]["session_date"])
            self.assertEqual("SPY", skipped[0]["symbol"])
            captured = [item for item in receipts if item["action"] == "CAPTURED"]
            self.assertEqual(7, len(captured))
            self.assertEqual(6, len(harness.sleeps))
            self.assertEqual({960}, {timeout for _, timeout in harness.runner.commands})

    def test_failed_safe_is_recorded_and_loop_continues(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory))
            first_failure = ChildOutcome(
                return_code=1,
                stdout=json.dumps(
                    {
                        "status": "FAILED_SAFE",
                        "error_type": "ScalableHistoricalCaptureError",
                        "reason_code": "CAPTURE_PROVIDER_READ_UNAVAILABLE",
                    }
                ),
            )
            harness.runner.outcomes.append(first_failure)
            exit_code, _summary = _run_capturing(harness)
            self.assertEqual(EXIT_OK, exit_code)
            self.assertEqual(8, len(harness.commands()))
            receipts = harness.receipts()
            self.assertEqual(1, sum(1 for item in receipts if item["action"] == "FAILED_SAFE"))
            self.assertEqual(7, sum(1 for item in receipts if item["action"] == "CAPTURED"))

    def test_invalid_payload_aborts_without_further_children(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory))
            harness.runner.outcomes.append(
                ChildOutcome(return_code=0, stdout=json.dumps({"status": "CAPTURED"}))
            )
            exit_code, summary = _run_capturing(harness)
            self.assertEqual(EXIT_ABORTED, exit_code)
            self.assertEqual("ABORTED", summary["status"])
            self.assertEqual("INVALID_CHILD_PAYLOAD", summary["stop_reason"])
            self.assertEqual(1, len(harness.commands()))
            actions = [item["action"] for item in harness.receipts()]
            self.assertIn("ABORT_INVALID_CHILD_PAYLOAD", actions)
            self.assertNotIn("ABORT_TREE_INTEGRITY_FAILURE", actions)

    def test_child_timeout_aborts_and_reports_intact_tree(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory))
            harness.runner.outcomes.append(
                ChildOutcome(return_code=-1, stdout="", timed_out=True)
            )
            exit_code, _summary = _run_capturing(harness)
            self.assertEqual(EXIT_ABORTED, exit_code)
            self.assertEqual(1, len(harness.commands()))
            actions = [item["action"] for item in harness.receipts()]
            self.assertIn("ABORT_CHILD_TIMEOUT", actions)
            self.assertNotIn("ABORT_TREE_INTEGRITY_FAILURE", actions)

    def test_timeout_with_damaged_tree_records_integrity_failure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory))
            harness.fixture_root.mkdir(parents=True, exist_ok=True)

            def damage(command: list[str]) -> None:
                del command
                (harness.fixture_root / "broken.replay.json").write_text(
                    "{not json", encoding="utf-8"
                )

            harness.runner.side_effect = damage
            harness.runner.outcomes.append(
                ChildOutcome(return_code=-1, stdout="", timed_out=True)
            )
            exit_code, _summary = _run_capturing(harness)
            self.assertEqual(EXIT_ABORTED, exit_code)
            actions = [item["action"] for item in harness.receipts()]
            self.assertIn("ABORT_TREE_INTEGRITY_FAILURE", actions)

    def test_entry_budget_exhaustion_stops_before_any_child(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory))
            harness.fixture_root.mkdir(parents=True, exist_ok=True)
            for index in range(MAX_FIXTURE_DIRECTORY_ENTRIES - 1):
                (harness.fixture_root / f"pad_{index:05d}.txt").write_text(
                    "pad", encoding="utf-8"
                )
            exit_code, summary = _run_capturing(harness)
            self.assertEqual(EXIT_OK, exit_code)
            self.assertEqual("STOPPED", summary["status"])
            self.assertEqual("ENTRY_BUDGET_EXHAUSTED", summary["stop_reason"])
            self.assertEqual([], harness.commands())
            actions = [item["action"] for item in harness.receipts()]
            self.assertIn("STOPPED_ENTRY_BUDGET_EXHAUSTED", actions)

    def test_boundary_budget_allows_exactly_one_more_pair(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory))
            harness.runner.materialize = True
            harness.fixture_root.mkdir(parents=True, exist_ok=True)
            for index in range(MAX_FIXTURE_DIRECTORY_ENTRIES - 2):
                (harness.fixture_root / f"pad_{index:05d}.txt").write_text(
                    "pad", encoding="utf-8"
                )
            exit_code, summary = _run_capturing(harness)
            self.assertEqual(EXIT_OK, exit_code)
            self.assertEqual(1, len(harness.commands()))
            self.assertEqual("STOPPED", summary["status"])
            self.assertEqual("ENTRY_BUDGET_EXHAUSTED", summary["stop_reason"])

    def test_dry_run_performs_zero_children(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory), dry_run=True)
            harness.fixture_root.mkdir(parents=True, exist_ok=True)
            _write_real_pair(harness.fixture_root, "backfill-dry")
            exit_code, _summary = _run_capturing(harness)
            self.assertEqual(EXIT_OK, exit_code)
            self.assertEqual([], harness.commands())
            self.assertEqual([], harness.sleeps)
            actions = [item["action"] for item in harness.receipts()]
            self.assertEqual(1, actions.count("SKIPPED_ALREADY_VERIFIED"))
            self.assertEqual(7, actions.count("DRY_RUN_PLANNED"))

    def test_blocked_credentials_stop_before_calendar(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(
                Path(directory),
                credentials_error=CliBlocked(
                    "ROTATED_ALPACA_CREDENTIALS_MISSING", "rotation required"
                ),
            )
            exit_code, _summary = _run_capturing(harness)
            self.assertEqual(EXIT_ABORTED, exit_code)
            self.assertEqual([], harness.calendar_fetcher.calls)
            self.assertEqual([], harness.commands())
            actions = [item["action"] for item in harness.receipts()]
            self.assertIn("BLOCKED_CREDENTIALS", actions)

    def test_calendar_failure_blocks_before_discovery_children(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory), calendar=RuntimeError("provider down"))
            exit_code, _summary = _run_capturing(harness)
            self.assertEqual(EXIT_ABORTED, exit_code)
            self.assertEqual([], harness.commands())
            actions = [item["action"] for item in harness.receipts()]
            self.assertIn("BLOCKED_CALENDAR_UNAVAILABLE", actions)

    def test_discovery_failure_aborts_before_children(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory))
            harness.fixture_root.mkdir(parents=True, exist_ok=True)
            (harness.fixture_root / "broken.replay.json").write_text(
                "{not json", encoding="utf-8"
            )
            exit_code, _summary = _run_capturing(harness)
            self.assertEqual(EXIT_ABORTED, exit_code)
            self.assertEqual([], harness.commands())
            actions = [item["action"] for item in harness.receipts()]
            self.assertIn("ABORT_DISCOVERY_FAILED", actions)

    def test_max_runs_limits_children_and_defers_remainder(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory), max_runs=2)
            exit_code, summary = _run_capturing(harness)
            self.assertEqual(EXIT_OK, exit_code)
            self.assertEqual("STOPPED", summary["status"])
            self.assertEqual("MAX_RUNS_REACHED", summary["stop_reason"])
            self.assertEqual(2, len(harness.commands()))
            receipts = harness.receipts()
            self.assertTrue(
                all(
                    item["action"] != "STOPPED_ENTRY_BUDGET_EXHAUSTED"
                    for item in receipts
                )
            )

    def test_incomplete_session_is_never_planned(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            harness = _Harness(Path(directory), dry_run=True)
            exit_code, _summary = _run_capturing(harness)
            self.assertEqual(EXIT_OK, exit_code)
            receipts = harness.receipts()
            self.assertFalse(
                any(
                    item.get("session_date") == LATE_DATE.isoformat()
                    for item in receipts
                )
            )


if __name__ == "__main__":
    unittest.main()
