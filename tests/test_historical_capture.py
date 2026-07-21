from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from alpaca_bot.data import EventEnvelope, Feed
from alpaca_bot.fixture_io import load_replay_fixture
from alpaca_bot.historical_capture import (
    AVAILABILITY_ASSUMPTION_VERSION,
    BAR_INTERVAL,
    BAR_ADJUSTMENT,
    FEATURE_DERIVATION_VERSION,
    MAX_PAGES,
    MAX_SELECTED_QUOTES,
    MAX_SOURCE_EVENTS,
    MODEL_ID,
    OPENING_RANGE_DURATION,
    PAGE_SIZE,
    QUOTE_BUCKET_SECONDS,
    SIGNAL_EXPIRY,
    STRATEGY_ID,
    HistoricalCaptureError,
    HistoricalCaptureRequest,
    HistoricalFixtureCapture,
)
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.market_data_adapter import EventBatch


UTC = timezone.utc
SESSION_DATE = date(2026, 7, 3)
HASH_A = "a" * 64
HASH_B = "b" * 64


def _calendar() -> OfficialSessionCalendar:
    session = session_from_eastern(
        SESSION_DATE,
        open_time=time(9, 30),
        close_time=time(13, 0),
        calendar_version="alpaca_v2_test_early_close",
        source="alpaca_paper_v2_calendar",
        is_early_close=True,
    )
    return OfficialSessionCalendar(
        (session,),
        covered_dates=(SESSION_DATE,),
        calendar_name="XNYS",
        calendar_version=session.calendar_version,
        source=session.source,
    )


def _envelope(
    *,
    event_id: str,
    event_type: str,
    exchange_at: datetime,
    received_at: datetime,
    payload: dict[str, object],
    sequence: int,
) -> EventEnvelope:
    return EventEnvelope(
        event_id=event_id,
        event_type=event_type,
        schema_version="1",
        provider="alpaca_market_data",
        feed=Feed.IEX,
        exchange_timestamp=exchange_at,
        provider_received_at=received_at,
        ingested_at=received_at,
        available_at=received_at,
        run_id="source_retrieval_run",
        session_id=SESSION_DATE.isoformat(),
        code_version="adapter-test",
        config_hash=HASH_A,
        risk_policy_hash=HASH_B,
        payload=payload,
        symbol="SPY",
        sequence=sequence,
    )


def _source_batches(
    *,
    received_at: datetime,
    retrieval_marker: str,
) -> tuple[EventBatch, EventBatch]:
    session = _calendar().require_session(SESSION_DATE)
    bars: list[EventEnvelope] = []
    for index in range(210):
        start = session.open_utc + timedelta(minutes=index)
        end = start + timedelta(minutes=1)
        bars.append(
            _envelope(
                event_id=f"retrieved_{retrieval_marker}_bar_{index}",
                event_type="bar",
                exchange_at=start,
                received_at=received_at,
                sequence=index,
                payload={
                    "symbol": "SPY",
                    "start_at": start,
                    "end_at": end,
                    "open": Decimal("100"),
                    "high": Decimal("100.05"),
                    "low": Decimal("99.95"),
                    "close": Decimal("100"),
                    "volume": Decimal("1000"),
                    "provider_request_id": retrieval_marker,
                },
            )
        )

    quote_times = [session.open_utc + timedelta(seconds=index) for index in range(12)]
    quote_times.extend(
        session.open_utc + timedelta(minutes=index, seconds=30)
        for index in range(1, 30)
    )
    # The first fully closed post-range bar closes at open+31 minutes.  This
    # quote is causally available afterward and before the fixed five-minute
    # candidate expiry.
    quote_times.append(session.open_utc + timedelta(minutes=31, seconds=1))
    quotes: list[EventEnvelope] = []
    for index, event_at in enumerate(quote_times):
        quotes.append(
            _envelope(
                event_id=f"retrieved_{retrieval_marker}_quote_{index}",
                event_type="quote",
                exchange_at=event_at,
                received_at=received_at,
                sequence=index,
                payload={
                    "symbol": "SPY",
                    "event_at": event_at,
                    "bid": Decimal("99.99"),
                    "ask": Decimal("100.01"),
                    "bid_size": Decimal("10"),
                    "ask_size": Decimal("11"),
                    "provider_request_id": retrieval_marker,
                },
            )
        )
    return (
        EventBatch(tuple(bars), 1, True, None, "stock_bars"),
        EventBatch(tuple(quotes), 1, True, None, "stock_quotes"),
    )


class _InjectedCalendar:
    def __init__(self) -> None:
        self.calls: list[tuple[date, date, datetime | None]] = []

    def calendar(self, start_date, end_date, *, deadline_at_utc=None):
        self.calls.append((start_date, end_date, deadline_at_utc))
        return _calendar()


class _InjectedMarketData:
    def __init__(self, bars: EventBatch, quotes: EventBatch) -> None:
        self.bars = bars
        self.quotes = quotes
        self.calls: list[tuple[str, str, dict[str, object]]] = []

    def historical_bar_batch(self, symbol, **kwargs):
        self.calls.append(("bars", symbol, dict(kwargs)))
        return self.bars

    def historical_quote_batch(self, symbol, **kwargs):
        self.calls.append(("quotes", symbol, dict(kwargs)))
        return self.quotes


class HistoricalCaptureTests(unittest.TestCase):
    def test_capture_is_strict_replay_compatible_and_preserves_early_close(self) -> None:
        bars, quotes = _source_batches(
            received_at=datetime(2026, 7, 10, 12, tzinfo=UTC),
            retrieval_marker="first-retrieval",
        )
        calendar = _InjectedCalendar()
        market = _InjectedMarketData(bars, quotes)
        capture = HistoricalFixtureCapture(
            calendar_rest=calendar,
            market_data_rest=market,
        )
        with tempfile.TemporaryDirectory() as directory:
            request = HistoricalCaptureRequest(
                SESSION_DATE, "spy", "iex", Path(directory)
            )
            result = capture.capture(request)
            fixture_bytes = result.fixture_path.read_bytes()
            manifest_bytes = result.manifest_path.read_bytes()
            fixture_doc = json.loads(fixture_bytes)
            manifest = json.loads(manifest_bytes)
            loaded = load_replay_fixture(result.fixture_path)
            replay = loaded.engine.run(
                loaded.events,
                context=loaded.context,
                seed=loaded.seed,
            )

            # Re-publishing identical evidence returns the existing immutable
            # paths; it never creates or replaces a second copy.
            repeated = capture.capture(request)
            self.assertEqual(result.fixture_path, repeated.fixture_path)
            self.assertEqual(result.manifest_path, repeated.manifest_path)
            self.assertEqual(2, len(tuple(Path(directory).iterdir())))

        self.assertEqual(MODEL_ID, fixture_doc["model_id"])
        self.assertEqual(STRATEGY_ID, fixture_doc["strategy"]["strategy_id"])
        self.assertEqual(30, fixture_doc["strategy"]["opening_range_minutes"])
        self.assertEqual(1, fixture_doc["strategy"]["bar_interval_minutes"])
        self.assertEqual(5, fixture_doc["strategy"]["signal_expiry_minutes"])
        self.assertEqual("13:00:00", fixture_doc["session"]["close"])
        self.assertTrue(fixture_doc["session"]["is_early_close"])
        self.assertTrue(result.session.is_early_close)
        self.assertEqual(210, result.source_bar_count)
        self.assertEqual(42, result.source_quote_count)
        self.assertEqual(33, result.selected_quote_count)
        self.assertEqual(
            result.fixture_sha256, hashlib.sha256(fixture_bytes).hexdigest()
        )
        self.assertEqual(
            result.manifest_sha256, hashlib.sha256(manifest_bytes).hexdigest()
        )
        self.assertIn(result.fixture_sha256, result.fixture_path.name)
        self.assertIn(result.manifest_sha256, result.manifest_path.name)

        self.assertEqual(
            "HISTORICAL_RECONSTRUCTION_ONLY", manifest["classification"]
        )
        self.assertFalse(manifest["claims"]["live_observation"])
        self.assertFalse(manifest["claims"]["paper_session_observation"])
        self.assertFalse(manifest["claims"]["paper_orders"])
        self.assertFalse(manifest["claims"]["paper_fills"])
        self.assertFalse(manifest["claims"]["provider_order_mutation"])
        self.assertTrue(manifest["calendar"]["is_early_close"])
        self.assertEqual(result.calendar_checksum, manifest["calendar"]["checksum"])
        self.assertEqual(
            AVAILABILITY_ASSUMPTION_VERSION,
            manifest["availability_assumption"]["version"],
        )
        self.assertFalse(
            manifest["availability_assumption"][
                "retrieval_timestamps_used_as_historical_availability"
            ]
        )
        self.assertEqual(
            210, len(manifest["source_events"]["bars"]["record_sha256"])
        )
        self.assertEqual(
            33,
            len(manifest["source_events"]["quotes"]["selected_record_sha256"]),
        )
        self.assertEqual(["GET"], manifest["provider"]["http_methods"])
        self.assertEqual(BAR_ADJUSTMENT, manifest["provider"]["bar_adjustment"])
        self.assertEqual(
            "https://paper-api.alpaca.markets/v2/calendar",
            manifest["provider"]["endpoints"]["official_calendar"],
        )

        first_bar = next(
            item for item in fixture_doc["events"] if item["event_type"] == "bar"
        )
        self.assertEqual("2026-07-03T13:31:00.250000Z", first_bar["available_at"])
        quote_times = [
            item["payload"]["event_at"]
            for item in fixture_doc["events"]
            if item["event_type"] == "quote"
        ]
        self.assertEqual(
            [
                "2026-07-03T13:30:00Z",
                "2026-07-03T13:30:05Z",
                "2026-07-03T13:30:10Z",
            ],
            quote_times[:3],
        )
        event_types = {item["event_type"] for item in fixture_doc["events"]}
        self.assertTrue(
            {"bar", "quote", "relative_volume", "regime", "heartbeat"}.issubset(
                event_types
            )
        )
        self.assertTrue(event_types.isdisjoint({"order", "fill", "paper_fill"}))
        first_relative_volume = next(
            item
            for item in fixture_doc["events"]
            if item["event_type"] == "relative_volume"
        )
        first_regime = next(
            item for item in fixture_doc["events"] if item["event_type"] == "regime"
        )
        self.assertEqual("1", first_relative_volume["payload"]["value"])
        self.assertEqual("range_bound", first_regime["payload"]["value"])
        self.assertEqual(
            FEATURE_DERIVATION_VERSION,
            first_relative_volume["payload"]["derivation_contract"],
        )
        self.assertEqual(6, len(first_relative_volume["payload"]["source_event_ids"]))
        self.assertEqual(
            first_relative_volume["payload"]["source_event_ids"],
            first_regime["payload"]["source_event_ids"],
        )
        self.assertEqual(
            "2026-07-03T13:36:00.250000Z",
            first_relative_volume["available_at"],
        )
        self.assertEqual(MODEL_ID, loaded.context.model_id)
        self.assertEqual(0, len(replay.candidates))
        self.assertEqual(0, len(replay.intents))
        self.assertEqual(0, len(replay.executions))

        self.assertEqual(
            [(SESSION_DATE, SESSION_DATE, None), (SESSION_DATE, SESSION_DATE, None)],
            calendar.calls,
        )
        for kind, symbol, arguments in market.calls:
            self.assertIn(kind, {"bars", "quotes"})
            self.assertEqual("SPY", symbol)
            self.assertEqual(Feed.IEX, arguments["feed"])
            self.assertEqual(PAGE_SIZE, arguments["page_size"])
            self.assertEqual(MAX_PAGES, arguments["max_pages"])
            self.assertEqual(MAX_SOURCE_EVENTS, arguments["max_events"])
            self.assertEqual(
                _calendar().require_session(SESSION_DATE).open_utc,
                arguments["start_at_utc"],
            )
            expected_end = _calendar().require_session(SESSION_DATE).close_utc
            self.assertEqual(expected_end, arguments["end_at_utc"])
        self.assertEqual(5, QUOTE_BUCKET_SECONDS)
        self.assertEqual(5_000, MAX_SELECTED_QUOTES)
        self.assertEqual(timedelta(minutes=30), OPENING_RANGE_DURATION)
        self.assertEqual(timedelta(minutes=1), BAR_INTERVAL)
        self.assertEqual(timedelta(minutes=5), SIGNAL_EXPIRY)

    def test_capture_replays_a_live_parity_breakout_candidate(self) -> None:
        bars, quotes = _source_batches(
            received_at=datetime(2026, 7, 10, 12, tzinfo=UTC),
            retrieval_marker="candidate-session",
        )
        events = list(bars.events)
        original = events[30]
        payload = dict(original.payload)
        payload.update(
            {
                "high": Decimal("101.10"),
                "close": Decimal("101.00"),
                "volume": Decimal("5000"),
            }
        )
        events[30] = _envelope(
            event_id="candidate_breakout_bar",
            event_type="bar",
            exchange_at=original.exchange_timestamp,
            received_at=original.provider_received_at,
            payload=payload,
            sequence=30,
        )
        with tempfile.TemporaryDirectory() as directory:
            result = HistoricalFixtureCapture(
                calendar_rest=_InjectedCalendar(),
                market_data_rest=_InjectedMarketData(
                    EventBatch(tuple(events), 1, True, None, "stock_bars"),
                    quotes,
                ),
            ).capture(
                HistoricalCaptureRequest(
                    SESSION_DATE, "SPY", Feed.IEX, Path(directory)
                )
            )
            loaded = load_replay_fixture(result.fixture_path)
            replay = loaded.engine.run(
                loaded.events, context=loaded.context, seed=loaded.seed
            )
        self.assertEqual(1, len(replay.candidates))
        candidate = replay.candidates[0]
        captured_breakout = next(
            event
            for event in loaded.events
            if event.event_type == "bar"
            and event.payload.get("close") == "101.00"
        )
        self.assertIn(captured_breakout.event_id, candidate.source_event_ids)
        self.assertTrue(
            any(source.startswith("hist_bar_") for source in candidate.source_event_ids)
        )

    def test_equal_microsecond_quotes_are_deterministically_downsampled(self) -> None:
        bars, quotes = _source_batches(
            received_at=datetime(2026, 7, 10, 12, tzinfo=UTC),
            retrieval_marker="same-microsecond",
        )
        first = quotes.events[0]
        duplicate_instant = _envelope(
            event_id="same_microsecond_second_quote",
            event_type="quote",
            exchange_at=first.exchange_timestamp,
            received_at=first.provider_received_at,
            sequence=1,
            payload={
                "event_at": first.exchange_timestamp,
                "bid": Decimal("100.00"),
                "ask": Decimal("100.02"),
                "bid_size": Decimal("12"),
                "ask_size": Decimal("13"),
            },
        )
        dense_quotes = EventBatch(
            (first, duplicate_instant, *quotes.events[1:]),
            1,
            True,
            None,
            "stock_quotes",
        )
        with tempfile.TemporaryDirectory() as directory:
            result = HistoricalFixtureCapture(
                calendar_rest=_InjectedCalendar(),
                market_data_rest=_InjectedMarketData(bars, dense_quotes),
            ).capture(
                HistoricalCaptureRequest(
                    SESSION_DATE, "SPY", Feed.IEX, Path(directory)
                )
            )
        self.assertEqual(43, result.source_quote_count)
        self.assertEqual(33, result.selected_quote_count)

    def test_sip_capture_is_rejected_before_provider_composition(self) -> None:
        with self.assertRaisesRegex(ValueError, "IEX"):
            HistoricalCaptureRequest(
                SESSION_DATE, "SPY", Feed.SIP, Path("unused")
            )

    def test_retrieval_timestamps_ids_and_request_metadata_do_not_change_outputs(self) -> None:
        first_batches = _source_batches(
            received_at=datetime(2026, 7, 10, 12, tzinfo=UTC),
            retrieval_marker="retrieval-a",
        )
        second_batches = _source_batches(
            received_at=datetime(2026, 7, 11, 18, tzinfo=UTC),
            retrieval_marker="retrieval-b",
        )
        with tempfile.TemporaryDirectory() as first_dir, tempfile.TemporaryDirectory() as second_dir:
            first = HistoricalFixtureCapture(
                calendar_rest=_InjectedCalendar(),
                market_data_rest=_InjectedMarketData(*first_batches),
            ).capture(
                HistoricalCaptureRequest(
                    SESSION_DATE, "SPY", Feed.IEX, Path(first_dir)
                )
            )
            second = HistoricalFixtureCapture(
                calendar_rest=_InjectedCalendar(),
                market_data_rest=_InjectedMarketData(*second_batches),
            ).capture(
                HistoricalCaptureRequest(
                    SESSION_DATE, "SPY", Feed.IEX, Path(second_dir)
                )
            )
            self.assertEqual(first.fixture_sha256, second.fixture_sha256)
            self.assertEqual(first.manifest_sha256, second.manifest_sha256)
            self.assertEqual(first.fixture_path.read_bytes(), second.fixture_path.read_bytes())
            self.assertEqual(first.manifest_path.read_bytes(), second.manifest_path.read_bytes())

    def test_exact_second_rollover_is_ordered_before_later_fractional_events(self) -> None:
        bars, _ = _source_batches(
            received_at=datetime(2026, 7, 10, 12, tzinfo=UTC),
            retrieval_marker="rollover",
        )
        session = _calendar().require_session(SESSION_DATE)
        received = datetime(2026, 7, 10, 12, tzinfo=UTC)
        quotes = tuple(
            _envelope(
                event_id=f"rollover_quote_{index}",
                event_type="quote",
                exchange_at=session.open_utc
                + timedelta(minutes=index, seconds=59, milliseconds=900),
                received_at=received,
                sequence=index,
                payload={
                    "event_at": session.open_utc
                    + timedelta(minutes=index, seconds=59, milliseconds=900),
                    "bid": Decimal("99.99"),
                    "ask": Decimal("100.01"),
                    "bid_size": Decimal("10"),
                    "ask_size": Decimal("11"),
                },
            )
            for index in range(30)
        )
        quote_batch = EventBatch(quotes, 1, True, None, "stock_quotes")
        with tempfile.TemporaryDirectory() as directory:
            result = HistoricalFixtureCapture(
                calendar_rest=_InjectedCalendar(),
                market_data_rest=_InjectedMarketData(bars, quote_batch),
            ).capture(
                HistoricalCaptureRequest(
                    SESSION_DATE, "SPY", Feed.IEX, Path(directory)
                )
            )
            loaded = load_replay_fixture(result.fixture_path)
            replay = loaded.engine.run(
                loaded.events, context=loaded.context, seed=loaded.seed
            )
        self.assertEqual(0, len(replay.intents))
        self.assertEqual(
            "2026-07-03T13:31:00Z", loaded.events[0].available_at.isoformat().replace("+00:00", "Z")
        )

    def test_incomplete_provider_page_walk_is_rejected_before_publication(self) -> None:
        incomplete = EventBatch((), 100, False, "more", "stock_bars")
        market = _InjectedMarketData(
            incomplete,
            EventBatch((), 0, True, None, "stock_quotes"),
        )
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(HistoricalCaptureError, "pagination"):
                HistoricalFixtureCapture(
                    calendar_rest=_InjectedCalendar(),
                    market_data_rest=market,
                ).capture(
                    HistoricalCaptureRequest(
                        SESSION_DATE, "SPY", Feed.IEX, Path(directory)
                    )
                )
            self.assertEqual([], list(Path(directory).iterdir()))
        self.assertEqual(["bars"], [call[0] for call in market.calls])


if __name__ == "__main__":
    unittest.main()
