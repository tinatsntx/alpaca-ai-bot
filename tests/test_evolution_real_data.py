from __future__ import annotations

import ast
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
import hashlib
import inspect
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.evolution import (
    HISTORICAL_SPLIT_POLICY_VERSION,
    HistoricalEvolutionDataError,
    NUMERIC_CONVERSION_CONTRACT,
    load_verified_historical_episodes,
)
from alpaca_bot.evolution.domain import content_sha256
from alpaca_bot.evolution import real_data
from alpaca_bot.automated_research import FixtureInventory
from alpaca_bot.historical_capture import (
    HistoricalCaptureRequest,
    HistoricalFixtureCapture,
)
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.market_data_adapter import EventBatch
from alpaca_bot.scalable_historical_capture import (
    BAR_ORIGIN_IMPUTED,
    BAR_ORIGIN_OBSERVED,
    capture_scalable_fixture,
)
from tests.test_historical_capture import (
    SESSION_DATE,
    _InjectedCalendar,
    _InjectedMarketData,
    _source_batches,
)
from tests.test_scalable_historical_capture import (
    _ChunkedMarketData,
    _without_bar_indices,
)


def _canonical(value: object) -> bytes:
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


class _ShiftedCalendar:
    def __init__(self, session_date: date) -> None:
        session = session_from_eastern(
            session_date,
            open_time=time(9, 30),
            close_time=time(13, 0),
            calendar_version="alpaca_v2_test_early_close",
            source="alpaca_paper_v2_calendar",
            is_early_close=True,
        )
        self.value = OfficialSessionCalendar(
            (session,),
            covered_dates=(session_date,),
            calendar_name="XNYS",
            calendar_version=session.calendar_version,
            source=session.source,
        )

    def calendar(self, start_date, end_date, *, deadline_at_utc=None):
        del start_date, end_date, deadline_at_utc
        return self.value


def _shift_batch(
    batch: EventBatch,
    *,
    target_date: date,
    symbol: str,
) -> EventBatch:
    delta = timedelta(days=(target_date - SESSION_DATE).days)
    shifted = []
    for event in batch.events:
        payload = dict(event.payload)
        payload["symbol"] = symbol
        for key in ("start_at", "end_at", "event_at"):
            value = payload.get(key)
            if isinstance(value, datetime):
                payload[key] = value + delta
        shifted.append(
            replace(
                event,
                event_id=f"{event.event_id}_{target_date.isoformat()}",
                exchange_timestamp=event.exchange_timestamp + delta,
                provider_received_at=event.provider_received_at + delta,
                ingested_at=event.ingested_at + delta,
                available_at=event.available_at + delta,
                session_id=target_date.isoformat(),
                symbol=symbol,
                payload=payload,
                payload_checksum=None,
            )
        )
    return EventBatch(
        tuple(shifted),
        batch.pages_read,
        batch.complete,
        batch.next_page_token,
        batch.endpoint,
    )


def _capture_session(root: Path, session_date: date, symbol: str = "SPY"):
    bars, quotes = _source_batches(
        received_at=datetime(2026, 7, 10, 12, tzinfo=UTC),
        retrieval_marker=f"evolution-{session_date.isoformat()}",
    )
    capture = HistoricalFixtureCapture(
        calendar_rest=_ShiftedCalendar(session_date),
        market_data_rest=_InjectedMarketData(
            _shift_batch(bars, target_date=session_date, symbol=symbol),
            _shift_batch(quotes, target_date=session_date, symbol=symbol),
        ),
    )
    return capture.capture(
        HistoricalCaptureRequest(
            session_date=session_date,
            symbol=symbol,
            feed="iex",
            output_directory=root,
            seed=17,
            scenario="base",
        )
    )


def _capture_gap_aware_session(root: Path):
    bars, quotes = _source_batches(
        received_at=datetime(2026, 7, 10, 12, tzinfo=UTC),
        retrieval_marker="evolution-bar-origin-lineage",
    )
    market = _ChunkedMarketData(
        _without_bar_indices(bars, {10}),
        quotes,
    )
    return capture_scalable_fixture(
        request=HistoricalCaptureRequest(
            session_date=SESSION_DATE,
            symbol="SPY",
            feed="iex",
            output_directory=root,
            seed=17,
            scenario="base",
        ),
        calendar_rest=_InjectedCalendar(),
        market_data_rest=market,
    )


def _fixture_with_all_bar_origins(verified, root: Path, origin: str):
    document = json.loads(verified.path.read_text(encoding="utf-8"))
    for event in document["events"]:
        if event["event_type"] == "bar":
            event["payload"]["bar_origin"] = origin
    raw = _canonical(document)
    digest = hashlib.sha256(raw).hexdigest()
    path = root / f"bar-origin-variant-{digest}.replay.json"
    path.write_bytes(raw)
    return replace(verified, path=path, fixture_sha256=digest)


def _rewrite_pair(result, mutate_fixture) -> tuple[Path, Path]:
    fixture_path = Path(result.fixture_path)
    manifest_path = Path(result.manifest_path)
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
    mutate_fixture(fixture)
    fixture_raw = _canonical(fixture)
    fixture_sha = hashlib.sha256(fixture_raw).hexdigest()
    prefix = fixture_path.name[: -(64 + len(".replay.json") + 1)]
    new_fixture = fixture_path.parent / f"{prefix}_{fixture_sha}.replay.json"
    new_fixture.write_bytes(fixture_raw)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["fixture"]["filename"] = new_fixture.name
    manifest["fixture"]["sha256"] = fixture_sha
    manifest["fixture"]["event_count"] = len(fixture["events"])
    manifest_raw = _canonical(manifest)
    manifest_sha = hashlib.sha256(manifest_raw).hexdigest()
    new_manifest = (
        manifest_path.parent / f"{prefix}_{manifest_sha}.manifest.json"
    )
    new_manifest.write_bytes(manifest_raw)
    fixture_path.unlink()
    manifest_path.unlink()
    return new_fixture, new_manifest


def _clone_pair_with_new_correlation(result) -> tuple[Path, Path]:
    fixture_path = Path(result.fixture_path)
    manifest_path = Path(result.manifest_path)
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
    fixture["correlation_id"] = "duplicate_historical_evolution_source"
    fixture_raw = _canonical(fixture)
    fixture_sha = hashlib.sha256(fixture_raw).hexdigest()
    prefix = fixture_path.name[: -(64 + len(".replay.json") + 1)]
    cloned_fixture = fixture_path.parent / f"{prefix}_{fixture_sha}.replay.json"
    cloned_fixture.write_bytes(fixture_raw)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["fixture"]["filename"] = cloned_fixture.name
    manifest["fixture"]["sha256"] = fixture_sha
    manifest_raw = _canonical(manifest)
    manifest_sha = hashlib.sha256(manifest_raw).hexdigest()
    cloned_manifest = (
        manifest_path.parent / f"{prefix}_{manifest_sha}.manifest.json"
    )
    cloned_manifest.write_bytes(manifest_raw)
    return cloned_fixture, cloned_manifest


def _inventory_with_manifest_mutation(
    inventory: FixtureInventory,
    root: Path,
    mutate,
) -> FixtureInventory:
    adjusted = []
    for item in inventory.fixtures:
        document = json.loads(item.manifest_path.read_text(encoding="utf-8"))
        mutate(document, item)
        raw = _canonical(document)
        digest = hashlib.sha256(raw).hexdigest()
        path = root / (
            f"adjusted-{item.session_date.isoformat()}-{item.symbol}-{digest}.json"
        )
        path.write_bytes(raw)
        adjusted.append(
            replace(
                item,
                manifest_path=path,
                manifest_sha256=digest,
            )
        )
    return FixtureInventory(
        tuple(adjusted),
        inventory.inventory_sha256,
        inventory.strategy_contract_sha256,
    )


class HistoricalEvolutionAdapterTests(unittest.TestCase):
    def test_split_policy_is_registered_automatic_and_blocks_low_evidence(self) -> None:
        signature = inspect.signature(load_verified_historical_episodes)
        self.assertEqual(
            ("fixture_root", "as_of_utc", "library_only"),
            tuple(signature.parameters),
        )
        self.assertNotIn("HistoricalSplitPlan", real_data.__all__)
        with self.assertRaisesRegex(
            HistoricalEvolutionDataError,
            "RESEARCH_BLOCKED: minimum complete date-block evidence",
        ):
            real_data._automatic_split_by_date(
                FixtureInventory((), "a" * 64, "b" * 64)
            )

    def test_verified_bar_origins_load_mixed_and_reject_invalid_sets(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            result = _capture_gap_aware_session(root)
            inventory = real_data.discover_completed_iex_fixtures(
                root,
                as_of_utc=datetime(2026, 7, 10, 12, tzinfo=UTC),
            )
            self.assertEqual((result.fixture_path,), inventory.fixture_paths)
            self.assertEqual(1, len(inventory.fixtures))
            verified = inventory.fixtures[0]

            episode, source = real_data._episode_from_fixture(
                verified,
                split="train",
            )
            fixture = real_data.load_replay_fixture(verified.path)
            self.assertEqual(210, len(episode.bars))
            self.assertEqual(
                {BAR_ORIGIN_OBSERVED, BAR_ORIGIN_IMPUTED},
                {
                    event.payload["bar_origin"]
                    for event in fixture.events
                    if event.event_type == "bar"
                },
            )
            self.assertEqual(
                "verified_observed_and_imputed",
                source.bar_origin,
            )

            rejected = (
                (
                    BAR_ORIGIN_IMPUTED,
                    "historical bar origins are mixed, unknown, or imputed-only",
                ),
                (
                    "UNKNOWN_PROVIDER_BAR",
                    "unknown historical bar origin is forbidden",
                ),
            )
            for origin, error in rejected:
                with self.subTest(origin=origin):
                    variant = _fixture_with_all_bar_origins(
                        verified,
                        root,
                        origin,
                    )
                    with self.assertRaisesRegex(
                        HistoricalEvolutionDataError,
                        error,
                    ):
                        real_data._episode_from_fixture(
                            variant,
                            split="train",
                        )

    def test_verified_sessions_split_chronologically_and_preserve_hashes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            session_dates = tuple(
                date(2026, 7, day) for day in range(1, 11)
            )
            captures = tuple(
                (session_date, symbol, _capture_session(root, session_date, symbol))
                for session_date in session_dates
                for symbol in ("DIA", "IWM", "QQQ", "SPY")
            )

            loaded = load_verified_historical_episodes(
                root,
                as_of_utc=datetime(2026, 7, 20, tzinfo=UTC),
            )
            capture_hash_by_key = {
                (
                    session_date,
                    symbol,
                ): (
                    result.fixture_sha256,
                    hashlib.sha256(
                        Path(result.manifest_path).read_bytes()
                    ).hexdigest(),
                )
                for session_date, symbol, result in captures
            }

        self.assertEqual(28, len(loaded.episodes))
        self.assertEqual(20, sum(
            episode.split == "train" for episode in loaded.episodes
        ))
        self.assertEqual(8, sum(
            episode.split == "validation" for episode in loaded.episodes
        ))
        self.assertNotIn("holdout", {
            episode.split for episode in loaded.episodes
        })
        self.assertEqual(session_dates[:5], loaded.metadata.train_session_dates)
        self.assertEqual(session_dates[5:6], loaded.metadata.purge_session_dates)
        self.assertEqual(
            session_dates[6:8],
            loaded.metadata.validation_session_dates,
        )
        self.assertEqual(
            session_dates[8:9],
            loaded.metadata.embargo_session_dates,
        )
        self.assertEqual(session_dates[9:], loaded.metadata.holdout_session_dates)
        self.assertTrue(all(len(episode.bars) == 210 for episode in loaded.episodes))
        self.assertTrue(all(
            source.bar_origin == "legacy_observed"
            for source in loaded.metadata.sources
        ))
        for source in loaded.metadata.sources:
            expected_fixture, expected_manifest = capture_hash_by_key[
                (source.session_date, source.symbol)
            ]
            self.assertEqual(expected_fixture, source.fixture_sha256)
            self.assertEqual(
                expected_manifest,
                source.capture_manifest_sha256,
            )
        self.assertTrue(all(
            len(source.source_bar_record_sha256s) == 210
            for source in loaded.metadata.sources
        ))
        self.assertEqual(
            "HISTORICAL_RECONSTRUCTION_ONLY_NO_EDGE_CLAIM",
            loaded.metadata.evidence_classification,
        )
        self.assertEqual("SHADOW_ONLY", loaded.metadata.adaptive_authority)
        self.assertEqual(0, loaded.metadata.orders_submitted)
        self.assertEqual("NONE", loaded.metadata.runtime_source_authority)
        self.assertEqual(
            NUMERIC_CONVERSION_CONTRACT,
            loaded.metadata.numeric_conversion_contract,
        )
        self.assertEqual(
            HISTORICAL_SPLIT_POLICY_VERSION,
            loaded.metadata.split_policy_version,
        )
        self.assertEqual(10, len(loaded.metadata.date_blocks))
        self.assertEqual(
            (
                "train",
                "train",
                "train",
                "train",
                "train",
                "purge",
                "validation",
                "validation",
                "embargo",
                "holdout",
            ),
            tuple(block.role for block in loaded.metadata.date_blocks),
        )
        self.assertTrue(all(
            block.symbols == ("DIA", "IWM", "QQQ", "SPY")
            for block in loaded.metadata.date_blocks
        ))
        self.assertTrue(all(
            len(block.source_bar_record_hashes_sha256s) == 4
            for block in loaded.metadata.date_blocks
        ))
        self.assertEqual(
            loaded.metadata.dataset_manifest_sha256,
            content_sha256(loaded.metadata.manifest_payload()),
        )
        self.assertEqual(
            "SEALED_UNTIL_EXPERIMENT_CLOSE",
            loaded.sealed_holdout.state,
        )
        self.assertEqual(4, len(loaded.sealed_holdout.episode_ids))
        self.assertEqual(
            loaded.metadata.sealed_holdout_commitment_sha256,
            loaded.sealed_holdout.commitment_sha256,
        )
        self.assertTrue(all(
            source.sealed == (source.split == "holdout")
            for source in loaded.metadata.sources
        ))

    def test_tampered_fixture_is_rejected_before_episode_construction(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            results = [
                _capture_session(root, date(2026, 7, day))
                for day in (1, 2, 3)
            ]
            results[0].fixture_path.write_bytes(
                results[0].fixture_path.read_bytes() + b" "
            )

            with self.assertRaisesRegex(
                HistoricalEvolutionDataError,
                "verification failed",
            ):
                load_verified_historical_episodes(
                    root,
                    as_of_utc=datetime(2026, 7, 11, tzinfo=UTC),
                )

    def test_mixed_feed_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            results = [
                _capture_session(root, date(2026, 7, day))
                for day in (1, 2, 3)
            ]

            def use_sip(fixture):
                fixture["feed"] = "sip"

            _rewrite_pair(results[1], use_sip)

            with self.assertRaisesRegex(
                HistoricalEvolutionDataError,
                "verification failed",
            ):
                load_verified_historical_episodes(
                    root,
                    as_of_utc=datetime(2026, 7, 11, tzinfo=UTC),
                )

    def test_duplicate_session_symbol_fixture_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            results = [
                _capture_session(root, date(2026, 7, day))
                for day in (1, 2, 3)
            ]
            _clone_pair_with_new_correlation(results[1])

            with self.assertRaisesRegex(
                HistoricalEvolutionDataError,
                "verification failed",
            ):
                load_verified_historical_episodes(
                    root,
                    as_of_utc=datetime(2026, 7, 11, tzinfo=UTC),
                )

    def test_bar_gap_and_noncausal_availability_are_rejected(self) -> None:
        for mutation in ("gap", "noncausal"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                results = [
                    _capture_session(root, date(2026, 7, day))
                    for day in (1, 2, 3)
                ]

                def alter(fixture):
                    bars = [
                        event
                        for event in fixture["events"]
                        if event["event_type"] == "bar"
                    ]
                    if mutation == "gap":
                        fixture["events"].remove(bars[10])
                    else:
                        bars[10]["available_at"] = bars[10]["payload"]["start_at"]

                _rewrite_pair(results[1], alter)

                with self.assertRaises(HistoricalEvolutionDataError):
                    load_verified_historical_episodes(
                        root,
                        as_of_utc=datetime(2026, 7, 11, tzinfo=UTC),
                    )

    def test_three_of_four_date_blocks_train_split_and_seal_exact_lineage(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for day in range(1, 11):
                for symbol in ("DIA", "IWM", "QQQ"):
                    _capture_session(root, date(2026, 7, day), symbol)

            loaded = load_verified_historical_episodes(
                root,
                as_of_utc=datetime(2026, 7, 20, tzinfo=UTC),
            )

        self.assertEqual(21, len(loaded.episodes))
        self.assertEqual(15, sum(
            episode.split == "train" for episode in loaded.episodes
        ))
        self.assertEqual(6, sum(
            episode.split == "validation" for episode in loaded.episodes
        ))
        self.assertEqual(10, len(loaded.metadata.date_blocks))
        self.assertTrue(all(
            block.symbols == ("DIA", "IWM", "QQQ")
            for block in loaded.metadata.date_blocks
        ))
        self.assertTrue(all(
            len(block.fixture_sha256s)
            == len(block.capture_manifest_sha256s)
            == len(block.source_bar_record_hashes_sha256s)
            == len(block.capture_implementation_sha256s)
            == 3
            for block in loaded.metadata.date_blocks
        ))
        self.assertEqual(3, len(loaded.sealed_holdout.episode_ids))
        self.assertEqual(
            3,
            len(loaded.sealed_holdout.capture_implementation_sha256s),
        )
        self.assertTrue(all(
            source.capture_implementation_sha256
            in {
                implementation
                for block in loaded.metadata.date_blocks
                for implementation in block.capture_implementation_sha256s
            }
            for source in loaded.metadata.sources
        ))
        self.assertEqual(
            {
                "schema_version": (
                    "completed_historical_implementation_family_v1"
                ),
                "compatible_implementation_contract_sha256s": [
                    (
                        "904e320871b699d4168aa6795439b7df3d3848d0df9d06f0"
                        "fe522cdd19adc379"
                    ),
                    (
                        "a834eadca8c56f5b487530a05097011f2db0460f0013b4dc5"
                        "200f93aeed0f4fb"
                    ),
                ],
                "compatibility_reason": (
                    "The two implementations differ only in "
                    "market_data_adapter.py: commit 5132cd6 added a "
                    "current-minute bar clamp that is a provable no-op for "
                    "already-completed historical sessions."
                ),
            },
            loaded.metadata.manifest_payload()[
                "capture_implementation_compatibility"
            ],
        )

    def test_two_symbol_fixed_universe_date_block_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for day in range(1, 11):
                symbols = (
                    ("DIA", "IWM")
                    if day == 10
                    else ("DIA", "IWM", "QQQ")
                )
                for symbol in symbols:
                    _capture_session(root, date(2026, 7, day), symbol)

            with self.assertRaisesRegex(
                HistoricalEvolutionDataError,
                "minimum complete date-block evidence",
            ):
                load_verified_historical_episodes(
                    root,
                    as_of_utc=datetime(2026, 7, 20, tzinfo=UTC),
                )

    def test_outsider_and_duplicate_date_block_symbols_are_rejected(self) -> None:
        for symbols in (
            ("AAPL", "DIA", "IWM"),
            ("DIA", "DIA", "IWM"),
        ):
            with self.subTest(symbols=symbols), self.assertRaisesRegex(
                HistoricalEvolutionDataError,
                "duplicate-free three-or-four-symbol subset",
            ):
                real_data.HistoricalDateBlock(
                    session_date=date(2026, 7, 1),
                    role="train",
                    symbols=symbols,
                    fixture_sha256s=("a" * 64,) * 3,
                    capture_manifest_sha256s=("b" * 64,) * 3,
                    source_bar_record_hashes_sha256s=("c" * 64,) * 3,
                    calendar_contract_sha256="d" * 64,
                    capture_implementation_sha256s=("e" * 64,) * 3,
                )

    def test_exact_implementation_family_and_date_specific_calendars_cohort(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for day in range(1, 12):
                for symbol in ("DIA", "IWM", "QQQ"):
                    _capture_session(root, date(2026, 7, day), symbol)
            inventory = real_data.discover_completed_iex_fixtures(
                root,
                as_of_utc=datetime(2026, 8, 1, tzinfo=UTC),
            )

            def set_compatible_contract(document, item):
                if item.session_date.day == 11:
                    # Known historical singleton: recognized, never merged.
                    raw_implementation = (
                        "ce02c399f7c1ac9b0cad45e87817abbbf0eb45ccfa2c99205c12277c3728ef62"
                    )
                elif item.session_date.day <= 5:
                    raw_implementation = (
                        "fe7db7e69db8629c683eb6c51987927a0209d2bdcf688bc369768454bc09feb4"
                    )
                else:
                    raw_implementation = (
                        "e7157bce0eb5cb8a3519c4b234affc7274fb3c0842422f8f59b4a4f0bd3d176e"
                    )
                document["capture_transport"] = {
                    "mode": "CHUNKED_INCREMENTAL_IEX_QUOTES_V1",
                    "implementation_sha256": raw_implementation,
                }
                document["calendar"]["calendar_version"] = (
                    f"exact-date-contract-{item.session_date.isoformat()}"
                )

            compatible = _inventory_with_manifest_mutation(
                inventory,
                root,
                set_compatible_contract,
            )
            selected = real_data.select_compatible_complete_fixture_library(
                compatible
            )
            split = real_data._automatic_split_by_date(selected)

        blocks = split[7]
        self.assertEqual(10, len(blocks))
        self.assertEqual(
            {
                "fe7db7e69db8629c683eb6c51987927a0209d2bdcf688bc369768454bc09feb4",
                "e7157bce0eb5cb8a3519c4b234affc7274fb3c0842422f8f59b4a4f0bd3d176e",
            },
            {
                value
                for block in blocks
                for value in block.capture_implementation_sha256s
            },
        )
        self.assertEqual(10, len({
            block.calendar_contract_sha256 for block in blocks
        }))

    def test_unknown_capture_implementation_hash_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _capture_session(root, date(2026, 7, 1), "DIA")
            inventory = real_data.discover_completed_iex_fixtures(
                root,
                as_of_utc=datetime(2026, 8, 1, tzinfo=UTC),
            )

            def set_unknown_contract(document, _item):
                document["capture_transport"] = {
                    "mode": "CHUNKED_INCREMENTAL_IEX_QUOTES_V1",
                    "implementation_sha256": "f" * 64,
                }

            unknown = _inventory_with_manifest_mutation(
                inventory,
                root,
                set_unknown_contract,
            )
            with self.assertRaisesRegex(
                HistoricalEvolutionDataError,
                "implementation contract hash is unknown",
            ):
                real_data.historical_contract_fingerprint(
                    unknown.fixtures[0]
                )

    def test_catchup_target_is_oldest_one_hole_with_exact_newest_fingerprint(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            newest = date(2026, 7, 12)
            for symbol in ("DIA", "IWM", "QQQ", "SPY"):
                _capture_session(root, newest, symbol)
            for symbol in ("DIA", "IWM", "QQQ"):
                _capture_session(root, date(2026, 7, 2), symbol)
            for symbol in ("IWM", "QQQ", "SPY"):
                _capture_session(root, date(2026, 7, 5), symbol)
            inventory = real_data.discover_completed_iex_fixtures(
                root,
                as_of_utc=datetime(2026, 8, 1, tzinfo=UTC),
            )
            adjusted = []
            for item in inventory.fixtures:
                if item.session_date != date(2026, 7, 2):
                    adjusted.append(item)
                    continue
                document = json.loads(item.manifest_path.read_text(encoding="utf-8"))
                document["calendar"]["calendar_version"] = (
                    "old_query_range_contract"
                )
                raw = _canonical(document)
                path = root / f"old-{item.symbol}.manifest.json"
                path.write_bytes(raw)
                adjusted.append(
                    replace(
                        item,
                        manifest_path=path,
                        manifest_sha256=hashlib.sha256(raw).hexdigest(),
                    )
                )
            inventory = FixtureInventory(
                tuple(adjusted),
                inventory.inventory_sha256,
                inventory.strategy_contract_sha256,
            )

            target = real_data.select_oldest_compatible_three_of_four_gap(
                inventory,
                newest_session_date=newest,
                lookback_calendar_days=30,
            )

            self.assertIsNotNone(target)
            assert target is not None
            self.assertEqual(date(2026, 7, 2), target.session_date)
            self.assertEqual("SPY", target.missing_symbol)

    def test_catchup_target_skips_mixed_provenance_and_out_of_window_dates(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            newest = date(2026, 7, 31)
            for symbol in ("DIA", "IWM", "QQQ", "SPY"):
                _capture_session(root, newest, symbol)
            for symbol in ("DIA", "IWM", "QQQ"):
                _capture_session(root, date(2026, 7, 15), symbol)
            for symbol in ("DIA", "IWM", "QQQ"):
                _capture_session(root, date(2026, 6, 1), symbol)
            inventory = real_data.discover_completed_iex_fixtures(
                root,
                as_of_utc=datetime(2026, 9, 1, tzinfo=UTC),
            )
            changed = []
            for item in inventory.fixtures:
                if item.session_date != date(2026, 7, 15) or item.symbol != "DIA":
                    changed.append(item)
                    continue
                document = json.loads(item.manifest_path.read_text(encoding="utf-8"))
                document["calendar"]["calendar_version"] = "different_contract"
                raw = _canonical(document)
                path = root / "mixed-provenance.manifest.json"
                path.write_bytes(raw)
                changed.append(
                    replace(
                        item,
                        manifest_path=path,
                        manifest_sha256=hashlib.sha256(raw).hexdigest(),
                    )
                )
            mixed = FixtureInventory(
                tuple(changed),
                inventory.inventory_sha256,
                inventory.strategy_contract_sha256,
            )

            self.assertIsNone(
                real_data.select_oldest_compatible_three_of_four_gap(
                    mixed,
                    newest_session_date=newest,
                    lookback_calendar_days=30,
                )
            )

    def test_catchup_terminal_exclusion_is_exact_and_selects_next_gap(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            newest = date(2026, 7, 12)
            for symbol in ("DIA", "IWM", "QQQ", "SPY"):
                _capture_session(root, newest, symbol)
            for symbol in ("DIA", "IWM", "QQQ"):
                _capture_session(root, date(2026, 7, 2), symbol)
            for symbol in ("IWM", "QQQ", "SPY"):
                _capture_session(root, date(2026, 7, 5), symbol)
            inventory = real_data.discover_completed_iex_fixtures(
                root,
                as_of_utc=datetime(2026, 8, 1, tzinfo=UTC),
            )
            first = real_data.select_oldest_compatible_three_of_four_gap(
                inventory,
                newest_session_date=newest,
                lookback_calendar_days=30,
            )
            self.assertIsNotNone(first)
            assert first is not None
            self.assertEqual(date(2026, 7, 2), first.session_date)
            self.assertEqual("SPY", first.missing_symbol)

            wrong_contract = (
                first.session_date,
                first.missing_symbol,
                "f" * 64,
            )
            still_first = real_data.select_oldest_compatible_three_of_four_gap(
                inventory,
                newest_session_date=newest,
                lookback_calendar_days=30,
                terminal_exclusions={wrong_contract},
            )
            self.assertEqual(first, still_first)

            second = real_data.select_oldest_compatible_three_of_four_gap(
                inventory,
                newest_session_date=newest,
                lookback_calendar_days=30,
                terminal_exclusions={first.exclusion_key},
            )
            self.assertIsNotNone(second)
            assert second is not None
            self.assertEqual(date(2026, 7, 5), second.session_date)
            self.assertEqual("DIA", second.missing_symbol)
            self.assertEqual(
                first.capture_contract_identity_sha256,
                second.capture_contract_identity_sha256,
            )

    def test_adapter_source_has_no_external_or_mutating_authority(self) -> None:
        source = Path(
            "alpaca_bot/evolution/real_data.py"
        ).read_text(encoding="utf-8")
        tree = ast.parse(source)
        forbidden_imports = {
            "alpaca",
            "http",
            "httpx",
            "os",
            "requests",
            "socket",
            "subprocess",
            "urllib",
        }
        imported_roots: set[str] = set()
        called_names: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported_roots.update(
                    alias.name.split(".", 1)[0] for alias in node.names
                )
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported_roots.add(node.module.split(".", 1)[0])
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    called_names.add(node.func.id)
                elif isinstance(node.func, ast.Attribute):
                    called_names.add(node.func.attr)

        self.assertFalse(forbidden_imports & imported_roots)
        self.assertFalse({
            "submit_order",
            "cancel_order",
            "promote",
            "system",
            "popen",
        } & called_names)


if __name__ == "__main__":
    unittest.main()
