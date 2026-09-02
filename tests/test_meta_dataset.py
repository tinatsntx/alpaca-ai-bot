from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import alpaca_bot.meta_dataset as meta_dataset_module
from alpaca_bot.domain import canonical_json
from alpaca_bot.meta_dataset import (
    FEATURE_SCHEMA,
    ImmutableDatasetConflict,
    MetaDatasetCausalityError,
    NON_PROVIDER_REGULAR_SESSION_MATURITY_WITNESS_MISSING,
    NON_PROVIDER_REGULAR_SESSION_OUTCOME_EVIDENCE_MISSING,
    OutcomeImmatureError,
    RESOURCE_BOUNDED_FIXTURE_DEFERRED,
    build_meta_dataset,
)
from alpaca_bot.meta_trainer import load_observations_jsonl
from alpaca_bot.research import (
    IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE,
    IMPUTED_OUTCOME_MARK_FORBIDDEN,
)


UTC = timezone.utc
SOURCE_FIXTURE = Path(__file__).parent / "fixtures" / "replay_session.json"
AS_OF = datetime(2026, 9, 1, 12, tzinfo=UTC)


def _shift_timestamp(value: str, days: int) -> str:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    shifted = datetime.fromisoformat(normalized) + timedelta(days=days)
    return shifted.astimezone(UTC).isoformat().replace("+00:00", "Z")


def mature_fixture(
    root: Path,
    name: str,
    *,
    outcome: str,
    day_offset: int = 0,
) -> Path:
    document = json.loads(SOURCE_FIXTURE.read_text(encoding="utf-8"))
    document["run_id"] = f"run_meta_{name}"
    document["correlation_id"] = f"corr_meta_{name}"
    document["model_id"] = "CONTEXT_GATED_ORB_FROZEN_V1"
    session_date = datetime.fromisoformat(document["session"]["date"]).date()
    document["session"]["date"] = (
        session_date + timedelta(days=day_offset)
    ).isoformat()
    for event in document["events"]:
        event["available_at"] = _shift_timestamp(event["available_at"], day_offset)
        for key in ("start_at", "end_at", "event_at", "observed_at"):
            if key in event["payload"]:
                event["payload"][key] = _shift_timestamp(
                    event["payload"][key], day_offset
                )

    if outcome == "winner":
        low, high, close = "100.8", "102.1", "101.9"
    elif outcome == "loser":
        low, high, close = "99.0", "101.3", "99.4"
    else:
        raise AssertionError(outcome)

    def shift(value):  # noqa: ANN001, ANN202 - compact fixture timestamp helper
        return _shift_timestamp(value, day_offset)

    document["events"].extend(
        [
            {
                "event_id": f"bar_outcome_{name}",
                "event_type": "bar",
                "symbol": "SPY",
                "available_at": shift("2026-07-20T15:01:02Z"),
                "sequence": 31,
                "payload": {
                    "start_at": shift("2026-07-20T15:00:00Z"),
                    "end_at": shift("2026-07-20T15:01:00Z"),
                    "open": "101.0",
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": "5000",
                },
            },
            {
                "event_id": f"heartbeat_exit_0_{name}",
                "event_type": "heartbeat",
                "symbol": None,
                "available_at": shift("2026-07-20T15:01:03Z"),
                "sequence": 4,
                "payload": {},
            },
            {
                "event_id": f"heartbeat_exit_1_{name}",
                "event_type": "heartbeat",
                "symbol": None,
                "available_at": shift("2026-07-20T15:01:04Z"),
                "sequence": 5,
                "payload": {},
            },
            {
                "event_id": f"heartbeat_exit_2_{name}",
                "event_type": "heartbeat",
                "symbol": None,
                "available_at": shift("2026-07-20T15:01:05Z"),
                "sequence": 6,
                "payload": {},
            },
        ]
    )
    path = root / f"{name}.json"
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def set_symbol_and_fixed_universe(path: Path, symbol: str) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    document["strategy"]["universe"] = ["SPY", "QQQ", "IWM", "DIA"]
    for event in document["events"]:
        if event["symbol"] is not None:
            event["symbol"] = symbol
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def move_meta_outcome_after_regular_close(
    path: Path,
    name: str,
    *,
    day_offset: int = 0,
) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    outcome = next(
        event
        for event in document["events"]
        if event["event_id"] == f"bar_outcome_{name}"
    )
    outcome["available_at"] = _shift_timestamp("2026-07-20T20:01:02Z", day_offset)
    outcome["payload"].update(
        {
            "start_at": _shift_timestamp("2026-07-20T20:00:00Z", day_offset),
            "end_at": _shift_timestamp("2026-07-20T20:01:00Z", day_offset),
        }
    )
    for index in range(3):
        heartbeat = next(
            event
            for event in document["events"]
            if event["event_id"] == f"heartbeat_exit_{index}_{name}"
        )
        heartbeat["available_at"] = _shift_timestamp(
            f"2026-07-20T20:01:0{index + 3}Z", day_offset
        )
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def move_meta_outcome_before_label_horizon(
    path: Path,
    name: str,
    *,
    day_offset: int = 0,
) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    outcome = next(
        event
        for event in document["events"]
        if event["event_id"] == f"bar_outcome_{name}"
    )
    outcome["available_at"] = _shift_timestamp("2026-07-20T15:01:00.500Z", day_offset)
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def mark_meta_outcome_imputed(path: Path, name: str) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    outcome = next(
        event
        for event in document["events"]
        if event["event_id"] == f"bar_outcome_{name}"
    )
    outcome["payload"]["bar_origin"] = "IMPUTED_NO_PROVIDER_BAR"
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def mark_meta_signal_imputed(path: Path) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    signal = next(
        event for event in document["events"] if event["event_id"] == "bar_signal"
    )
    signal["payload"]["bar_origin"] = "IMPUTED_NO_PROVIDER_BAR"
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


class MetaDatasetTests(unittest.TestCase):
    def test_isolated_fixture_result_round_trips_with_content_identity(self) -> None:
        result = meta_dataset_module._process_fixture_isolated(SOURCE_FIXTURE, AS_OF)
        self.assertEqual(
            hashlib.sha256(SOURCE_FIXTURE.read_bytes()).hexdigest(),
            result.fixture_sha256,
        )
        self.assertEqual("SPY", result.symbol)
        self.assertIsNotNone(result.rejection)

    def test_large_fixture_batches_are_loaded_and_released_sequentially(self) -> None:
        first_at = datetime(2026, 7, 20, 13, 30, tzinfo=UTC)
        sessions = {
            "first": SimpleNamespace(
                fixture_sha256="a" * 64,
                events=(
                    SimpleNamespace(
                        session_id="session-1",
                        symbol="SPY",
                        available_at=first_at,
                    ),
                ),
            ),
            "second": SimpleNamespace(
                fixture_sha256="b" * 64,
                events=(
                    SimpleNamespace(
                        session_id="session-2",
                        symbol="SPY",
                        available_at=first_at + timedelta(days=1),
                    ),
                ),
            ),
        }
        calls: list[str] = []

        def load(path: Path) -> SimpleNamespace:
            calls.append(f"load:{path.name}")
            return sessions[path.name]

        def observe(loaded: SimpleNamespace, _as_of: datetime) -> None:
            calls.append(f"observe:{loaded.events[0].session_id}")
            return None

        with (
            tempfile.TemporaryDirectory() as temporary,
            patch.object(meta_dataset_module, "load_replay_fixture", side_effect=load),
            patch.object(meta_dataset_module, "_observation", side_effect=observe),
            patch.object(
                meta_dataset_module.gc,
                "collect",
                side_effect=lambda: calls.append("collect") or 0,
            ),
        ):
            result = build_meta_dataset(
                (Path("first"), Path("second")),
                as_of_utc=AS_OF,
                output_path=Path(temporary) / "streamed.jsonl",
            )

        self.assertEqual(
            [
                "load:first",
                "observe:session-1",
                "collect",
                "load:second",
                "observe:session-2",
                "collect",
            ],
            calls,
        )
        self.assertEqual(("a" * 64, "b" * 64), result.fixture_sha256s)

    def test_builds_canonical_mature_context_observation(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "winner", outcome="winner")
            output = root / "observations.jsonl"
            result = build_meta_dataset((fixture,), as_of_utc=AS_OF, output_path=output)

            self.assertEqual(1, len(result.observations))
            row = result.observations[0]
            self.assertEqual(1, row.label)
            self.assertGreater(row.net_return, 0)
            self.assertEqual("SPY", row.symbol)
            self.assertEqual("risk_on", row.regime)
            self.assertEqual(FEATURE_SCHEMA, tuple(name for name, _ in row.features))
            self.assertLessEqual(row.features_available_at_utc, row.decided_at_utc)
            self.assertLess(row.decided_at_utc, row.outcome_matures_at_utc)
            self.assertLessEqual(
                row.outcome_matures_at_utc,
                row.outcome_finalized_at_utc,
            )
            self.assertLessEqual(row.outcome_finalized_at_utc, AS_OF)
            self.assertEqual((row,), load_observations_jsonl(output))
            expected = (canonical_json(row.to_dict()) + "\n").encode("utf-8")
            self.assertEqual(expected, output.read_bytes())
            self.assertEqual(
                hashlib.sha256(expected).hexdigest(),
                result.dataset_sha256,
            )
            self.assertNotIn(b"paper_fill", output.read_bytes())

    def test_after_hours_market_event_cannot_mature_meta_label(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = move_meta_outcome_after_regular_close(
                mature_fixture(root, "after_close", outcome="winner"),
                "after_close",
            )

            with self.assertRaisesRegex(
                OutcomeImmatureError,
                "regular-session",
            ):
                build_meta_dataset(
                    (fixture,),
                    as_of_utc=AS_OF,
                    output_path=root / "after-close.jsonl",
                )

    def test_future_outcome_changes_label_and_lineage_not_features(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            winner = mature_fixture(root, "winner", outcome="winner")
            loser = mature_fixture(root, "loser", outcome="loser")
            winning = build_meta_dataset(
                (winner,), as_of_utc=AS_OF, output_path=root / "winning.jsonl"
            ).observations[0]
            losing = build_meta_dataset(
                (loser,), as_of_utc=AS_OF, output_path=root / "losing.jsonl"
            ).observations[0]

            self.assertEqual(winning.features, losing.features)
            self.assertEqual(
                winning.features_available_at_utc, losing.features_available_at_utc
            )
            self.assertEqual(1, winning.label)
            self.assertEqual(0, losing.label)
            self.assertNotEqual(winning.market_data_sha256, losing.market_data_sha256)
            self.assertGreater(winning.net_return, 0)
            self.assertLess(losing.net_return, 0)

    def test_imputed_outcome_cannot_produce_a_meta_label(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "imputed_outcome", outcome="winner")
            document = json.loads(fixture.read_text(encoding="utf-8"))
            outcome_bar = next(
                event
                for event in document["events"]
                if event["event_id"] == "bar_outcome_imputed_outcome"
            )
            outcome_bar["payload"]["bar_origin"] = "IMPUTED_NO_PROVIDER_BAR"
            fixture.write_text(
                json.dumps(document, indent=2) + "\n",
                encoding="utf-8",
            )
            output = root / "imputed-label.jsonl"

            with self.assertRaises(MetaDatasetCausalityError) as raised:
                build_meta_dataset(
                    (fixture,),
                    as_of_utc=AS_OF,
                    output_path=output,
                )

            self.assertEqual(IMPUTED_OUTCOME_MARK_FORBIDDEN, str(raised.exception))
            self.assertFalse(output.exists())

    def test_time_exit_selects_later_source_bound_maturity_witness(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "bound_witness", outcome="winner")
            document = json.loads(fixture.read_text(encoding="utf-8"))
            outcome = next(
                event
                for event in document["events"]
                if event["event_id"] == "bar_outcome_bound_witness"
            )
            outcome["available_at"] = "2026-07-20T15:02:02Z"
            outcome["payload"].update(
                {
                    "start_at": "2026-07-20T15:01:00Z",
                    "end_at": "2026-07-20T15:02:00Z",
                    "high": "101.5",
                    "low": "100.8",
                    "close": "101.2",
                }
            )
            document["events"].append(
                {
                    "event_id": "quote_staged_before_bound_witness",
                    "event_type": "quote",
                    "symbol": "SPY",
                    "available_at": "2026-07-20T15:01:02Z",
                    "sequence": 1,
                    "payload": {
                        "event_at": "2026-07-20T15:00:59.900Z",
                        "bid": "101.00",
                        "ask": "101.02",
                    },
                }
            )
            heartbeats = {
                event["event_id"]: event
                for event in document["events"]
                if event["event_id"].startswith("heartbeat_exit_")
            }
            heartbeats["heartbeat_exit_0_bound_witness"]["available_at"] = (
                "2026-07-20T15:02:03Z"
            )
            heartbeats["heartbeat_exit_1_bound_witness"]["available_at"] = (
                "2026-07-20T15:03:03Z"
            )
            heartbeats["heartbeat_exit_2_bound_witness"]["available_at"] = (
                "2026-07-20T15:03:04Z"
            )
            document["events"].append(
                {
                    "event_id": "bar_time_exit_due_mark",
                    "event_type": "bar",
                    "symbol": "SPY",
                    "available_at": "2026-07-20T15:03:02Z",
                    "sequence": 32,
                    "payload": {
                        "start_at": "2026-07-20T15:02:00Z",
                        "end_at": "2026-07-20T15:03:00Z",
                        "open": "101.2",
                        "high": "101.4",
                        "low": "101.0",
                        "close": "101.3",
                        "volume": "4000",
                    },
                }
            )
            document["events"].sort(
                key=lambda event: datetime.fromisoformat(
                    event["available_at"].replace("Z", "+00:00")
                )
            )
            fixture.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")

            result = build_meta_dataset(
                (fixture,),
                as_of_utc=AS_OF,
                output_path=root / "bound-witness.jsonl",
            )

            self.assertEqual(1, len(result.observations))
            self.assertEqual(
                datetime(2026, 7, 20, 15, 3, 2, tzinfo=UTC),
                result.observations[0].outcome_finalized_at_utc,
            )

    def test_mixed_valid_and_imputed_fixture_quarantines_without_labeling(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            valid = mature_fixture(root, "mixed_valid", outcome="winner")
            imputed = mark_meta_outcome_imputed(
                mature_fixture(
                    root,
                    "mixed_imputed",
                    outcome="winner",
                    day_offset=1,
                ),
                "mixed_imputed",
            )

            result = build_meta_dataset(
                (valid, imputed),
                as_of_utc=AS_OF,
                output_path=root / "mixed.jsonl",
            )

            self.assertEqual(1, len(result.observations))
            self.assertEqual(
                "2026-07-20", result.observations[0].decided_at_utc.date().isoformat()
            )
            self.assertEqual((), result.no_candidate_fixture_sha256s)
            self.assertEqual(1, len(result.rejected_fixtures))
            rejection = result.rejected_fixtures[0]
            self.assertEqual(result.fixture_sha256s[1], rejection.fixture_sha256)
            self.assertEqual(
                (IMPUTED_OUTCOME_MARK_FORBIDDEN,),
                rejection.reason_codes,
            )

    def test_all_imputed_candidate_dependencies_persist_empty_accounted_dataset(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = mark_meta_signal_imputed(
                mature_fixture(root, "all_imputed_first", outcome="winner")
            )
            second = mark_meta_signal_imputed(
                mature_fixture(
                    root,
                    "all_imputed_second",
                    outcome="loser",
                    day_offset=1,
                )
            )
            output = root / "all-imputed.jsonl"

            result = build_meta_dataset(
                (first, second), as_of_utc=AS_OF, output_path=output
            )

            self.assertEqual((), result.observations)
            self.assertEqual((), result.no_candidate_fixture_sha256s)
            self.assertEqual(
                tuple(
                    hashlib.sha256(path.read_bytes()).hexdigest()
                    for path in (first, second)
                ),
                result.fixture_sha256s,
            )
            self.assertEqual(
                result.fixture_sha256s,
                tuple(
                    rejection.fixture_sha256 for rejection in result.rejected_fixtures
                ),
            )
            self.assertEqual(
                ((IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE,),) * 2,
                tuple(rejection.reason_codes for rejection in result.rejected_fixtures),
            )
            self.assertEqual(b"", output.read_bytes())
            self.assertEqual(hashlib.sha256(b"").hexdigest(), result.dataset_sha256)

    def test_render_defers_oversized_fixture_before_json_loading(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = root / "oversized-captured-session.json"
            fixture.write_bytes(b"{" + b"x" * (1024 * 1024))
            output = root / "resource-deferred.jsonl"
            memory_limit = root / "memory.max"
            memory_limit.write_text(str(512 * 1024 * 1024), encoding="ascii")

            with (
                patch.dict(meta_dataset_module.os.environ, {"RENDER": "true"}),
                patch.object(
                    meta_dataset_module,
                    "_RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                    (memory_limit,),
                ),
                patch.object(
                    meta_dataset_module.os,
                    "posix_fadvise",
                    create=True,
                ) as advise,
                patch.object(
                    meta_dataset_module.os,
                    "POSIX_FADV_DONTNEED",
                    4,
                    create=True,
                ),
                patch.object(
                    meta_dataset_module,
                    "load_replay_fixture",
                    side_effect=AssertionError("oversized fixture was parsed"),
                ),
            ):
                result = build_meta_dataset(
                    (fixture,),
                    as_of_utc=AS_OF,
                    output_path=output,
                )

            fixture_hash = hashlib.sha256(fixture.read_bytes()).hexdigest()
            self.assertEqual((), result.observations)
            self.assertEqual((fixture_hash,), result.fixture_sha256s)
            self.assertEqual(1, len(result.rejected_fixtures))
            self.assertEqual(
                (RESOURCE_BOUNDED_FIXTURE_DEFERRED,),
                result.rejected_fixtures[0].reason_codes,
            )
            advise.assert_called_once()
            self.assertEqual(b"", output.read_bytes())

    def test_render_two_gib_processes_verified_fixture(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "render_two_gib", outcome="winner")
            memory_limit = root / "memory.max"
            memory_limit.write_text(str(2 * 1024**3), encoding="ascii")

            with (
                patch.dict(meta_dataset_module.os.environ, {"RENDER": "true"}),
                patch.object(
                    meta_dataset_module,
                    "_RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                    (memory_limit,),
                ),
            ):
                result = build_meta_dataset(
                    (fixture,),
                    as_of_utc=AS_OF,
                    output_path=root / "render-two-gib.jsonl",
                )

            self.assertEqual(1, len(result.observations))
            self.assertEqual((), result.rejected_fixtures)

    def test_render_two_gib_routes_fixture_through_isolated_child(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            memory_limit = root / "memory.max"
            memory_limit.write_text(str(2 * 1024**3), encoding="ascii")
            fixture = root / "fixture.json"
            fixture.write_text("{}", encoding="utf-8")
            expected = object()

            with (
                patch.dict(meta_dataset_module.os.environ, {"RENDER": "true"}),
                patch.object(
                    meta_dataset_module,
                    "_RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                    (memory_limit,),
                ),
                patch.object(meta_dataset_module.os, "fork", create=True),
                patch.object(
                    meta_dataset_module,
                    "_process_fixture_forked",
                    return_value=expected,
                ) as forked,
            ):
                result = meta_dataset_module._load_processed_fixture(fixture, AS_OF)

        self.assertIs(expected, result)
        forked.assert_called_once_with(fixture, AS_OF)

    def test_render_two_gib_isolated_child_retains_fixed_headroom(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            memory_limit = Path(temporary) / "memory.max"
            memory_limit.write_text(str(2 * 1024**3), encoding="ascii")
            with patch.object(
                meta_dataset_module,
                "_RENDER_CGROUP_MEMORY_LIMIT_PATHS",
                (memory_limit,),
            ):
                thresholds = meta_dataset_module._render_fixture_memory_thresholds()

        self.assertEqual((1536 * 1024**2, 512 * 1024**2), thresholds)

    def test_forked_fixture_does_not_reap_pid_again_while_draining_eof(self) -> None:
        """A final child result and its terminal status can share one read."""

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = root / "fixture.json"
            fixture.write_text("{}", encoding="utf-8")
            expected = object()
            waitpid_calls: list[tuple[int, int]] = []

            def waitpid_once(pid: int, options: int) -> tuple[int, int]:
                waitpid_calls.append((pid, options))
                if len(waitpid_calls) > 1:
                    raise AssertionError("already-reaped child was waited on again")
                return pid, 0

            with (
                patch.object(
                    meta_dataset_module,
                    "_render_fixture_memory_thresholds",
                    return_value=(10**18, 10**18),
                ),
                patch.object(
                    meta_dataset_module,
                    "_RENDER_CGROUP_MEMORY_CURRENT_PATH",
                    root / "memory.current",
                ),
                patch.object(meta_dataset_module.os, "pipe", return_value=(10, 11)),
                patch.object(
                    meta_dataset_module.os,
                    "fork",
                    return_value=1234,
                    create=True,
                ),
                patch.object(meta_dataset_module.os, "close"),
                patch.object(meta_dataset_module.os, "set_blocking"),
                patch.object(
                    meta_dataset_module.os,
                    "WNOHANG",
                    1,
                    create=True,
                ),
                patch.object(
                    meta_dataset_module.signal,
                    "SIGKILL",
                    9,
                    create=True,
                ),
                patch.object(
                    meta_dataset_module.os,
                    "read",
                    side_effect=[b"identity\nresult\n", b""],
                ),
                patch.object(
                    meta_dataset_module.os, "waitpid", side_effect=waitpid_once
                ),
                patch.object(
                    meta_dataset_module,
                    "_processed_fixture_from_json",
                    return_value=expected,
                ),
                patch.object(meta_dataset_module, "_drop_fixture_file_cache"),
                patch.object(meta_dataset_module.time, "sleep"),
            ):
                result = meta_dataset_module._process_fixture_forked(fixture, AS_OF)

        self.assertIs(expected, result)
        self.assertEqual(
            [(1234, 1)],
            waitpid_calls,
        )

    def test_forked_fixture_child_writes_identity_before_completed_result(self) -> None:
        """The child sends immutable identity before its bounded result payload."""

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = root / "fixture.json"
            fixture.write_text("{}", encoding="utf-8")
            loaded = SimpleNamespace(
                fixture_sha256="a" * 64,
                events=(
                    SimpleNamespace(
                        session_id="session-1", symbol="SPY", available_at=AS_OF
                    ),
                ),
            )
            completed = meta_dataset_module._ProcessedFixture(
                fixture_sha256="a" * 64,
                session_id="session-1",
                symbol="SPY",
                available_at=AS_OF,
                observation=None,
                rejection=None,
            )

            class ChildExit(BaseException):
                pass

            writes: list[bytes] = []

            def record_write(_fd: int, payload: object) -> int:
                encoded = bytes(payload)
                writes.append(encoded)
                return len(encoded)

            with (
                patch.object(
                    meta_dataset_module,
                    "_render_fixture_memory_thresholds",
                    return_value=(10**18, 10**18),
                ),
                patch.object(meta_dataset_module.os, "pipe", return_value=(10, 11)),
                patch.object(
                    meta_dataset_module.os, "fork", return_value=0, create=True
                ),
                patch.object(meta_dataset_module.os, "close"),
                patch.object(meta_dataset_module.os, "write", side_effect=record_write),
                patch.object(meta_dataset_module.os, "_exit", side_effect=ChildExit),
                patch.object(
                    meta_dataset_module, "_bound_fixture_address_space"
                ) as bound,
                patch.object(
                    meta_dataset_module, "load_replay_fixture", return_value=loaded
                ),
                patch.object(
                    meta_dataset_module,
                    "_process_loaded_fixture",
                    return_value=completed,
                ) as process,
                self.assertRaises(ChildExit),
            ):
                meta_dataset_module._process_fixture_forked(fixture, AS_OF)

        payloads = [json.loads(line) for line in b"".join(writes).splitlines()]
        self.assertEqual(2, len(payloads))
        self.assertEqual("session-1", payloads[0]["session_id"])
        self.assertEqual("session-1", payloads[1]["session_id"])
        bound.assert_called_once_with()
        process.assert_called_once_with(loaded, AS_OF, memory_bound=False)

    def test_forked_fixture_parent_turns_killed_child_into_resource_deferral(
        self,
    ) -> None:
        """A cgroup cutoff retains only the already-published identity."""

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = root / "fixture.json"
            fixture.write_text("{}", encoding="utf-8")
            current_memory = root / "memory.current"
            current_memory.write_text("1", encoding="ascii")
            identity = meta_dataset_module._ProcessedFixture(
                fixture_sha256="b" * 64,
                session_id="session-2",
                symbol="QQQ",
                available_at=AS_OF,
                observation=None,
                rejection=None,
            )
            with (
                patch.object(
                    meta_dataset_module,
                    "_render_fixture_memory_thresholds",
                    return_value=(1, 10**18),
                ),
                patch.object(
                    meta_dataset_module,
                    "_RENDER_CGROUP_MEMORY_CURRENT_PATH",
                    current_memory,
                ),
                patch.object(meta_dataset_module.os, "pipe", return_value=(10, 11)),
                patch.object(
                    meta_dataset_module.os, "fork", return_value=1234, create=True
                ),
                patch.object(meta_dataset_module.os, "close"),
                patch.object(meta_dataset_module.os, "set_blocking"),
                patch.object(meta_dataset_module.os, "WNOHANG", 1, create=True),
                patch.object(meta_dataset_module.signal, "SIGKILL", 9, create=True),
                patch.object(
                    meta_dataset_module.os, "read", side_effect=[b"identity\n", b""]
                ),
                patch.object(
                    meta_dataset_module.os,
                    "waitpid",
                    side_effect=[(0, 0), (1234, 9)],
                ),
                patch.object(meta_dataset_module.os, "kill") as kill,
                patch.object(
                    meta_dataset_module,
                    "_processed_fixture_from_json",
                    return_value=identity,
                ),
                patch.object(meta_dataset_module, "_drop_fixture_file_cache"),
                patch.object(meta_dataset_module.time, "sleep"),
            ):
                result = meta_dataset_module._process_fixture_forked(fixture, AS_OF)

        self.assertEqual(identity.fixture_sha256, result.fixture_sha256)
        self.assertEqual(
            (RESOURCE_BOUNDED_FIXTURE_DEFERRED,), result.rejection.reason_codes
        )
        kill.assert_called_once()

    def test_isolated_fixture_result_rechecks_hash_and_typed_identity(self) -> None:
        """A child JSON payload cannot substitute a different fixture identity."""

        with tempfile.TemporaryDirectory() as temporary:
            fixture = Path(temporary) / "fixture.json"
            fixture.write_bytes(b"immutable fixture bytes")
            fixture_hash = hashlib.sha256(fixture.read_bytes()).hexdigest()
            payload = {
                "schema_version": "META_DATASET_FIXTURE_RESULT_V1",
                "fixture_sha256": fixture_hash,
                "session_id": "session-3",
                "symbol": "IWM",
                "available_at_utc": AS_OF.isoformat(),
                "observation": None,
                "rejection_type": None,
                "rejection_reason_codes": [],
            }

            result = meta_dataset_module._processed_fixture_from_json(
                fixture, json.dumps(payload).encode("utf-8")
            )
            self.assertEqual(
                (fixture_hash, "session-3", "IWM"),
                (
                    result.fixture_sha256,
                    result.session_id,
                    result.symbol,
                ),
            )

            payload["fixture_sha256"] = "0" * 64
            with self.assertRaisesRegex(
                meta_dataset_module.MetaDatasetError,
                "identity did not verify",
            ):
                meta_dataset_module._processed_fixture_from_json(
                    fixture, json.dumps(payload).encode("utf-8")
                )

    def test_fixture_address_space_guard_sets_bounded_soft_limit(self) -> None:
        """A Linux child reserves only its working margin below the hard cap."""

        statm = SimpleNamespace(
            is_file=lambda: True,
            read_text=lambda **_kwargs: "20 0 0 0 0 0 0",
        )
        resource = SimpleNamespace(
            RLIMIT_AS=7,
            RLIM_INFINITY=-1,
            getrlimit=lambda _limit: (0, 100_000),
            setrlimit=unittest.mock.Mock(),
        )
        with (
            patch.object(meta_dataset_module.os, "name", "posix"),
            patch.object(meta_dataset_module, "Path", return_value=statm),
            patch.object(
                meta_dataset_module.os, "sysconf", return_value=4096, create=True
            ),
            patch("builtins.__import__", return_value=resource),
        ):
            meta_dataset_module._bound_fixture_address_space(32_000)
            with self.assertRaisesRegex(
                meta_dataset_module.MetaDatasetError, "margin must be positive"
            ):
                meta_dataset_module._bound_fixture_address_space(0)

        resource.setrlimit.assert_called_once_with(7, (100_000, 100_000))

    def test_isolated_fixture_result_rejects_malformed_rejection_contracts(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fixture = Path(temporary) / "fixture.json"
            fixture.write_bytes(b"immutable fixture bytes")
            fixture_hash = hashlib.sha256(fixture.read_bytes()).hexdigest()
            payload = {
                "schema_version": "META_DATASET_FIXTURE_RESULT_V1",
                "fixture_sha256": fixture_hash,
                "session_id": "session-4",
                "symbol": "DIA",
                "available_at_utc": AS_OF.isoformat(),
                "observation": None,
                "rejection_type": None,
                "rejection_reason_codes": [],
            }
            invalid_payloads = (
                b"{",
                json.dumps({}).encode("utf-8"),
                json.dumps({**payload, "available_at_utc": "not-a-time"}).encode(
                    "utf-8"
                ),
                json.dumps({**payload, "rejection_reason_codes": [""]}).encode("utf-8"),
                json.dumps(
                    {
                        **payload,
                        "rejection_type": "UnknownRejection",
                        "rejection_reason_codes": ["KNOWN_REASON"],
                    }
                ).encode("utf-8"),
                json.dumps(
                    {**payload, "rejection_reason_codes": ["KNOWN_REASON"]}
                ).encode("utf-8"),
            )
            for raw in invalid_payloads:
                with (
                    self.subTest(raw=raw),
                    self.assertRaises(meta_dataset_module.MetaDatasetError),
                ):
                    meta_dataset_module._processed_fixture_from_json(fixture, raw)

    def test_mixed_batch_quarantines_missing_maturity_witness(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            valid = mature_fixture(root, "witness_valid", outcome="winner")
            missing_witness = move_meta_outcome_before_label_horizon(
                mature_fixture(
                    root,
                    "missing_witness",
                    outcome="winner",
                    day_offset=1,
                ),
                "missing_witness",
                day_offset=1,
            )

            result = build_meta_dataset(
                (valid, missing_witness),
                as_of_utc=AS_OF,
                output_path=root / "missing-witness.jsonl",
            )

            self.assertEqual(1, len(result.observations))
            self.assertEqual(1, len(result.rejected_fixtures))
            self.assertEqual(
                (NON_PROVIDER_REGULAR_SESSION_MATURITY_WITNESS_MISSING,),
                result.rejected_fixtures[0].reason_codes,
            )

    def test_mixed_batch_quarantines_missing_outcome_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            valid = mature_fixture(root, "outcome_valid", outcome="winner")
            missing_outcome = move_meta_outcome_after_regular_close(
                mature_fixture(
                    root,
                    "missing_outcome",
                    outcome="winner",
                    day_offset=1,
                ),
                "missing_outcome",
                day_offset=1,
            )

            result = build_meta_dataset(
                (valid, missing_outcome),
                as_of_utc=AS_OF,
                output_path=root / "missing-outcome.jsonl",
            )

            self.assertEqual(1, len(result.observations))
            self.assertEqual(1, len(result.rejected_fixtures))
            self.assertEqual(
                (NON_PROVIDER_REGULAR_SESSION_OUTCOME_EVIDENCE_MISSING,),
                result.rejected_fixtures[0].reason_codes,
            )

    def test_temporally_immature_fixture_aborts_mixed_batch(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            mature = mature_fixture(root, "mature_first", outcome="winner")
            immature = mature_fixture(
                root,
                "temporally_immature",
                outcome="winner",
                day_offset=1,
            )
            output = root / "temporally-immature.jsonl"

            with self.assertRaises(OutcomeImmatureError):
                build_meta_dataset(
                    (mature, immature),
                    as_of_utc=datetime(2026, 7, 21, 15, 1, 1, tzinfo=UTC),
                    output_path=output,
                )

            self.assertFalse(output.exists())

    def test_current_session_missing_maturity_witness_aborts_mixed_batch(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            mature = mature_fixture(root, "witness_mature_first", outcome="winner")
            immature = move_meta_outcome_before_label_horizon(
                mature_fixture(
                    root,
                    "current_session_missing_witness",
                    outcome="winner",
                    day_offset=1,
                ),
                "current_session_missing_witness",
                day_offset=1,
            )
            output = root / "current-session-missing-witness.jsonl"

            with self.assertRaises(OutcomeImmatureError):
                build_meta_dataset(
                    (mature, immature),
                    as_of_utc=datetime(2026, 7, 21, 15, 1, 6, tzinfo=UTC),
                    output_path=output,
                )

            self.assertFalse(output.exists())

    def test_current_session_missing_outcome_aborts_mixed_batch(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            mature = mature_fixture(root, "outcome_mature_first", outcome="winner")
            immature = mature_fixture(
                root,
                "current_session_missing_outcome",
                outcome="winner",
                day_offset=1,
            )
            document = json.loads(immature.read_text(encoding="utf-8"))
            document["events"] = [
                event
                for event in document["events"]
                if event["event_id"] != "bar_outcome_current_session_missing_outcome"
            ]
            immature.write_text(
                json.dumps(document, indent=2) + "\n",
                encoding="utf-8",
            )
            output = root / "current-session-missing-outcome.jsonl"

            with self.assertRaises(OutcomeImmatureError):
                build_meta_dataset(
                    (mature, immature),
                    as_of_utc=datetime(2026, 7, 21, 15, 1, 6, tzinfo=UTC),
                    output_path=output,
                )

            self.assertFalse(output.exists())

    def test_all_imputed_fixtures_abort_instead_of_writing_empty_dataset(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = mark_meta_outcome_imputed(
                mature_fixture(root, "all_imputed_first", outcome="winner"),
                "all_imputed_first",
            )
            second = mark_meta_outcome_imputed(
                mature_fixture(
                    root,
                    "all_imputed_second",
                    outcome="winner",
                    day_offset=1,
                ),
                "all_imputed_second",
            )
            output = root / "all-imputed.jsonl"

            with self.assertRaises(MetaDatasetCausalityError) as raised:
                build_meta_dataset(
                    (first, second),
                    as_of_utc=AS_OF,
                    output_path=output,
                )

            self.assertEqual(IMPUTED_OUTCOME_MARK_FORBIDDEN, str(raised.exception))
            self.assertFalse(output.exists())

    def test_features_bind_to_exact_anchor_not_a_later_closed_bar(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "later_bar", outcome="winner")
            document = json.loads(fixture.read_text(encoding="utf-8"))
            quote = next(
                event
                for event in document["events"]
                if event["event_id"] == "quote_decision"
            )
            quote["available_at"] = "2026-07-20T14:02:01Z"
            quote["payload"]["event_at"] = "2026-07-20T14:02:00.900Z"
            quote_index = document["events"].index(quote)
            document["events"].insert(
                quote_index,
                {
                    "event_id": "bar_after_anchor",
                    "event_type": "bar",
                    "symbol": "SPY",
                    "available_at": "2026-07-20T14:02:00Z",
                    "sequence": 31,
                    "payload": {
                        "start_at": "2026-07-20T14:01:00Z",
                        "end_at": "2026-07-20T14:02:00Z",
                        "open": "101",
                        "high": "101.2",
                        "low": "100.4",
                        "close": "100.5",
                        "volume": "9000",
                    },
                },
            )
            document["events"].append(
                {
                    "event_id": "heartbeat_after_delayed_decision",
                    "event_type": "heartbeat",
                    "symbol": None,
                    "available_at": "2026-07-20T14:02:02Z",
                    "sequence": 4,
                    "payload": {},
                }
            )
            for event in document["events"]:
                if event["event_id"].startswith("heartbeat_exit_"):
                    event["sequence"] += 1
            outcome_bar = next(
                event
                for event in document["events"]
                if event["event_type"] == "bar"
                and event["event_id"].startswith("bar_outcome")
            )
            outcome_bar["sequence"] = 32
            document["events"].append(
                {
                    "event_id": "bar_maturity_witness",
                    "event_type": "bar",
                    "symbol": "SPY",
                    "available_at": "2026-07-20T15:03:02Z",
                    "sequence": 33,
                    "payload": {
                        "start_at": "2026-07-20T15:02:00Z",
                        "end_at": "2026-07-20T15:03:00Z",
                        "open": "102.0",
                        "high": "102.1",
                        "low": "101.9",
                        "close": "102.0",
                        "volume": "1000",
                    },
                }
            )
            document["events"].append(
                {
                    "event_id": "heartbeat_after_maturity",
                    "event_type": "heartbeat",
                    "symbol": None,
                    "available_at": "2026-07-20T15:03:03Z",
                    "sequence": 8,
                    "payload": {},
                }
            )
            document["events"].sort(
                key=lambda event: datetime.fromisoformat(
                    event["available_at"].replace("Z", "+00:00")
                )
            )
            fixture.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")

            row = build_meta_dataset(
                (fixture,),
                as_of_utc=AS_OF,
                output_path=root / "anchor-bound.jsonl",
            ).observations[0]
            features = dict(row.features)
            self.assertEqual(100, features["breakout_distance_bps"])
            self.assertEqual(3, features["relative_volume"])

    def test_meta_dataset_requires_context_identity_and_context_filters(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            wrong_identity = mature_fixture(root, "wrong_identity", outcome="winner")
            document = json.loads(wrong_identity.read_text(encoding="utf-8"))
            document["model_id"] = "PRICE_ONLY_CONTROL_V1"
            wrong_identity.write_text(
                json.dumps(document, indent=2) + "\n", encoding="utf-8"
            )
            with self.assertRaises(MetaDatasetCausalityError):
                build_meta_dataset(
                    (wrong_identity,),
                    as_of_utc=AS_OF,
                    output_path=root / "wrong-identity.jsonl",
                )

            low_volume = mature_fixture(root, "low_volume", outcome="winner")
            document = json.loads(low_volume.read_text(encoding="utf-8"))
            signal = next(
                event
                for event in document["events"]
                if event["event_id"] == "bar_signal"
            )
            signal["payload"]["volume"] = "1000"
            low_volume.write_text(
                json.dumps(document, indent=2) + "\n", encoding="utf-8"
            )
            result = build_meta_dataset(
                (low_volume,),
                as_of_utc=AS_OF,
                output_path=root / "low-volume.jsonl",
            )
            self.assertEqual((), result.observations)
            self.assertEqual(
                result.fixture_sha256s, result.no_candidate_fixture_sha256s
            )

    def test_complete_no_candidate_session_is_accounted_without_selection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "no_candidate", outcome="winner")
            document = json.loads(fixture.read_text(encoding="utf-8"))
            signal = next(
                event
                for event in document["events"]
                if event["event_id"] == "bar_signal"
            )
            signal["payload"]["high"] = "100"
            signal["payload"]["close"] = "99.9"
            fixture.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")

            output = root / "no-candidate.jsonl"
            result = build_meta_dataset((fixture,), as_of_utc=AS_OF, output_path=output)

            self.assertEqual((), result.observations)
            self.assertEqual(
                result.fixture_sha256s, result.no_candidate_fixture_sha256s
            )
            self.assertEqual(b"", output.read_bytes())
            self.assertEqual(hashlib.sha256(b"").hexdigest(), result.dataset_sha256)

    def test_immature_as_of_and_redundant_feature_cannot_replace_anchor(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "maturity", outcome="winner")
            with self.assertRaises(OutcomeImmatureError):
                build_meta_dataset(
                    (fixture,),
                    as_of_utc=datetime(2026, 7, 20, 14, 46, 2, tzinfo=UTC),
                    output_path=root / "immature.jsonl",
                )

            # Operational heartbeats after the horizon are not market-data
            # evidence and cannot mature an economic label by themselves.
            heartbeat_only = json.loads(fixture.read_text(encoding="utf-8"))
            outcome_bar = next(
                event
                for event in heartbeat_only["events"]
                if event["event_type"] == "bar"
                and event["event_id"].startswith("bar_outcome")
            )
            outcome_bar["available_at"] = "2026-07-20T15:01:00.500Z"
            outcome_bar["payload"]["start_at"] = "2026-07-20T15:00:00Z"
            outcome_bar["payload"]["end_at"] = "2026-07-20T15:01:00Z"
            heartbeat_only_path = root / "heartbeat-only-maturity.json"
            heartbeat_only_path.write_text(
                json.dumps(heartbeat_only, indent=2) + "\n", encoding="utf-8"
            )
            with self.assertRaises(OutcomeImmatureError):
                build_meta_dataset(
                    (heartbeat_only_path,),
                    as_of_utc=AS_OF,
                    output_path=root / "heartbeat-only.jsonl",
                )

            reference = build_meta_dataset(
                (fixture,),
                as_of_utc=AS_OF,
                output_path=root / "reference.jsonl",
            ).observations[0]
            document = json.loads(fixture.read_text(encoding="utf-8"))
            relative = next(
                event
                for event in document["events"]
                if event["event_type"] == "relative_volume"
            )
            relative["available_at"] = "2026-07-20T14:01:01.500Z"
            document["events"].remove(relative)
            relative_available = datetime.fromisoformat(
                relative["available_at"].replace("Z", "+00:00")
            )
            insertion = next(
                index
                for index, event in enumerate(document["events"])
                if datetime.fromisoformat(event["available_at"].replace("Z", "+00:00"))
                > relative_available
            )
            document["events"].insert(insertion, relative)
            late_feature = root / "late-feature.json"
            late_feature.write_text(
                json.dumps(document, indent=2) + "\n", encoding="utf-8"
            )
            delayed = build_meta_dataset(
                (late_feature,), as_of_utc=AS_OF, output_path=root / "late.jsonl"
            ).observations[0]
            self.assertEqual(reference.candidate_id, delayed.candidate_id)
            self.assertEqual(reference.features, delayed.features)
            self.assertNotEqual(
                reference.market_data_sha256, delayed.market_data_sha256
            )

    def test_duplicate_sessions_reverse_order_and_output_conflicts_are_rejected(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = mature_fixture(root, "first", outcome="winner")
            same_session = mature_fixture(root, "same", outcome="loser")
            second = mature_fixture(root, "second", outcome="winner", day_offset=1)
            with self.assertRaises(MetaDatasetCausalityError):
                build_meta_dataset(
                    (first, same_session),
                    as_of_utc=AS_OF,
                    output_path=root / "duplicate-session.jsonl",
                )
            with self.assertRaises(MetaDatasetCausalityError):
                build_meta_dataset(
                    (second, first),
                    as_of_utc=AS_OF,
                    output_path=root / "reverse.jsonl",
                )

            output = root / "immutable.jsonl"
            original = build_meta_dataset((first,), as_of_utc=AS_OF, output_path=output)
            repeated = build_meta_dataset((first,), as_of_utc=AS_OF, output_path=output)
            self.assertEqual(original.dataset_sha256, repeated.dataset_sha256)
            with self.assertRaises(ImmutableDatasetConflict):
                build_meta_dataset((same_session,), as_of_utc=AS_OF, output_path=output)

    def test_same_day_symbols_are_distinct_chronological_opportunities(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            qqq = set_symbol_and_fixed_universe(
                mature_fixture(root, "same_day_qqq", outcome="winner"),
                "QQQ",
            )
            spy = set_symbol_and_fixed_universe(
                mature_fixture(root, "same_day_spy", outcome="winner"),
                "SPY",
            )
            result = build_meta_dataset(
                (qqq, spy),
                as_of_utc=AS_OF,
                output_path=root / "same-day-symbols.jsonl",
            )

            self.assertEqual(2, len(result.observations))
            self.assertEqual(
                ("QQQ", "SPY"),
                tuple(item.symbol for item in result.observations),
            )
            self.assertEqual(2, len(result.fixture_sha256s))

    def test_same_session_labels_sort_by_decision_time_not_fixture_symbol(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            qqq = set_symbol_and_fixed_universe(
                mature_fixture(root, "later_same_day_qqq", outcome="winner"),
                "QQQ",
            )
            document = json.loads(qqq.read_text(encoding="utf-8"))
            quote = next(
                event
                for event in document["events"]
                if event["event_id"] == "quote_decision"
            )
            quote["available_at"] = "2026-07-20T14:01:01.100Z"
            quote["payload"]["event_at"] = "2026-07-20T14:01:01.050Z"
            qqq.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
            spy = set_symbol_and_fixed_universe(
                mature_fixture(root, "earlier_same_day_spy", outcome="winner"),
                "SPY",
            )

            result = build_meta_dataset(
                (qqq, spy),
                as_of_utc=AS_OF,
                output_path=root / "decision-time-order.jsonl",
            )

            self.assertEqual(
                ("SPY", "QQQ"),
                tuple(item.symbol for item in result.observations),
            )
            self.assertLess(
                result.observations[0].decided_at_utc,
                result.observations[1].decided_at_utc,
            )
            self.assertEqual(2, len(result.fixture_sha256s))


if __name__ == "__main__":
    unittest.main()
