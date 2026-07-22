from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.domain import canonical_json
from alpaca_bot.meta_dataset import (
    FEATURE_SCHEMA,
    ImmutableDatasetConflict,
    MetaDatasetCausalityError,
    OutcomeImmatureError,
    build_meta_dataset,
)
from alpaca_bot.meta_trainer import load_observations_jsonl
from alpaca_bot.research import IMPUTED_OUTCOME_MARK_FORBIDDEN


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
    document["session"]["date"] = (session_date + timedelta(days=day_offset)).isoformat()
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


def move_meta_outcome_after_regular_close(path: Path, name: str) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    outcome = next(
        event
        for event in document["events"]
        if event["event_id"] == f"bar_outcome_{name}"
    )
    outcome["available_at"] = "2026-07-20T20:01:02Z"
    outcome["payload"].update(
        {
            "start_at": "2026-07-20T20:00:00Z",
            "end_at": "2026-07-20T20:01:00Z",
        }
    )
    for index in range(3):
        heartbeat = next(
            event
            for event in document["events"]
            if event["event_id"] == f"heartbeat_exit_{index}_{name}"
        )
        heartbeat["available_at"] = f"2026-07-20T20:01:0{index + 3}Z"
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


class MetaDatasetTests(unittest.TestCase):
    def test_builds_canonical_mature_context_observation(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "winner", outcome="winner")
            output = root / "observations.jsonl"
            result = build_meta_dataset(
                (fixture,), as_of_utc=AS_OF, output_path=output
            )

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
            self.assertEqual(winning.features_available_at_utc, losing.features_available_at_utc)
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
            wrong_identity = mature_fixture(
                root, "wrong_identity", outcome="winner"
            )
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
                event for event in document["events"] if event["event_id"] == "bar_signal"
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
            self.assertEqual(result.fixture_sha256s, result.no_candidate_fixture_sha256s)

    def test_complete_no_candidate_session_is_accounted_without_selection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mature_fixture(root, "no_candidate", outcome="winner")
            document = json.loads(fixture.read_text(encoding="utf-8"))
            signal = next(
                event for event in document["events"] if event["event_id"] == "bar_signal"
            )
            signal["payload"]["high"] = "100"
            signal["payload"]["close"] = "99.9"
            fixture.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")

            output = root / "no-candidate.jsonl"
            result = build_meta_dataset(
                (fixture,), as_of_utc=AS_OF, output_path=output
            )

            self.assertEqual((), result.observations)
            self.assertEqual(result.fixture_sha256s, result.no_candidate_fixture_sha256s)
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
                if event["event_type"] == "bar" and event["event_id"].startswith("bar_outcome")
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
                event for event in document["events"] if event["event_type"] == "relative_volume"
            )
            relative["available_at"] = "2026-07-20T14:01:01.500Z"
            document["events"].remove(relative)
            relative_available = datetime.fromisoformat(
                relative["available_at"].replace("Z", "+00:00")
            )
            insertion = next(
                index
                for index, event in enumerate(document["events"])
                if datetime.fromisoformat(
                    event["available_at"].replace("Z", "+00:00")
                )
                > relative_available
            )
            document["events"].insert(insertion, relative)
            late_feature = root / "late-feature.json"
            late_feature.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
            delayed = build_meta_dataset(
                (late_feature,), as_of_utc=AS_OF, output_path=root / "late.jsonl"
            ).observations[0]
            self.assertEqual(reference.candidate_id, delayed.candidate_id)
            self.assertEqual(reference.features, delayed.features)
            self.assertNotEqual(reference.market_data_sha256, delayed.market_data_sha256)

    def test_duplicate_sessions_reverse_order_and_output_conflicts_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = mature_fixture(root, "first", outcome="winner")
            same_session = mature_fixture(root, "same", outcome="loser")
            second = mature_fixture(
                root, "second", outcome="winner", day_offset=1
            )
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
            original = build_meta_dataset(
                (first,), as_of_utc=AS_OF, output_path=output
            )
            repeated = build_meta_dataset(
                (first,), as_of_utc=AS_OF, output_path=output
            )
            self.assertEqual(original.dataset_sha256, repeated.dataset_sha256)
            with self.assertRaises(ImmutableDatasetConflict):
                build_meta_dataset(
                    (same_session,), as_of_utc=AS_OF, output_path=output
                )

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


if __name__ == "__main__":
    unittest.main()
