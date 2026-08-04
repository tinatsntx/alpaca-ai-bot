from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from alpaca_bot.automated_research import (
    AutomatedResearchError,
    discover_completed_iex_fixtures,
)
from alpaca_bot.data import Feed, canonical_sha256
from alpaca_bot.fixture_io import load_replay_fixture
from alpaca_bot.historical_capture import (
    MODEL_ID,
    HistoricalCaptureRequest,
)
from alpaca_bot.market_data_adapter import (
    AlpacaEventContext,
    EventBatch,
    MarketDataUnavailableError,
)
from alpaca_bot.scalable_historical_capture import (
    BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS,
    BAR_GAP_FILL_CONTRACT,
    BAR_ORIGIN_IMPUTED,
    BAR_ORIGIN_OBSERVED,
    CAPTURE_IMPLEMENTATION_FILES,
    CHUNK_COVERAGE_CONTRACT,
    IMPLEMENTATION_HASH_CONTRACT,
    MAX_CONSECUTIVE_IMPUTED_BARS,
    MAX_IMPUTED_FRACTION_BPS,
    MAX_TOTAL_IMPUTED_BARS,
    QUOTE_CHUNK_SECONDS,
    RAW_HASH_CONTRACT,
    TRANSPORT_MODE,
    ChunkedQuoteMarketDataAdapter,
    ScalableHistoricalCaptureError,
    _capture_failure_reason_code,
    _CompletedSessionCalendarAdapter,
    capture_scalable_fixture,
)
from tests.test_historical_capture import (
    HASH_A,
    HASH_B,
    SESSION_DATE,
    _calendar,
    _envelope,
    _InjectedCalendar,
    _source_batches,
)


UTC = timezone.utc
RETRIEVED_AT = datetime(2026, 7, 10, 12, tzinfo=UTC)


def _canonical_bytes(value: object) -> bytes:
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


def _publish_readdressed_manifest(
    source: Path,
    document: dict[str, object],
) -> Path:
    raw = _canonical_bytes(document)
    digest = hashlib.sha256(raw).hexdigest()
    prefix = source.name[: -(64 + len(".manifest.json") + 1)]
    target = source.parent / f"{prefix}_{digest}.manifest.json"
    target.write_bytes(raw)
    return target


class _ChunkedMarketData:
    """Inclusive bounded GET fake matching adjacent Alpaca quote windows."""

    def __init__(
        self,
        bars: EventBatch,
        quotes: EventBatch,
        *,
        incomplete_quote_call: int | None = None,
    ) -> None:
        self.bars = bars
        self.quotes = quotes
        self.incomplete_quote_call = incomplete_quote_call
        self.calls: list[tuple[str, str, datetime, datetime]] = []
        self.quote_returned_event_ids: list[tuple[str, ...]] = []
        self.provider_writes = 0
        self.orders_submitted = 0
        self.broker_clients_constructed = 0

    def historical_bar_batch(self, symbol: str, **kwargs: object) -> EventBatch:
        self.calls.append(
            (
                "GET",
                f"bars:{symbol}",
                kwargs["start_at_utc"],  # type: ignore[arg-type]
                kwargs["end_at_utc"],  # type: ignore[arg-type]
            )
        )
        return self.bars

    def historical_quote_batch(self, symbol: str, **kwargs: object) -> EventBatch:
        start = kwargs["start_at_utc"]
        end = kwargs["end_at_utc"]
        assert isinstance(start, datetime) and isinstance(end, datetime)
        quote_call = len(self.quote_returned_event_ids)
        events = tuple(
            event
            for event in self.quotes.events
            if start <= event.exchange_timestamp <= end
        )
        self.calls.append(("GET", f"quotes:{symbol}", start, end))
        self.quote_returned_event_ids.append(tuple(event.event_id for event in events))
        incomplete = quote_call == self.incomplete_quote_call
        return EventBatch(
            events=events,
            pages_read=1,
            complete=not incomplete,
            next_page_token="more" if incomplete else None,
            endpoint=self.quotes.endpoint,
        )


def _context() -> AlpacaEventContext:
    return AlpacaEventContext(
        run_id="scalable-capture-test",
        session_id=SESSION_DATE.isoformat(),
        code_version="scalable-capture-test-v1",
        config_hash=HASH_A,
        risk_policy_hash=HASH_B,
    )


def _quote(event_id: str, event_at: datetime, sequence: int):  # noqa: ANN202
    return _envelope(
        event_id=event_id,
        event_type="quote",
        exchange_at=event_at,
        received_at=RETRIEVED_AT,
        sequence=sequence,
        payload={
            "symbol": "SPY",
            "event_at": event_at,
            "bid": Decimal("99.99"),
            "ask": Decimal("100.01"),
            "bid_size": Decimal("10"),
            "ask_size": Decimal("11"),
        },
    )


def _without_bar_indices(bars: EventBatch, indices: set[int]) -> EventBatch:
    return EventBatch(
        tuple(
            event
            for index, event in enumerate(bars.events)
            if index not in indices
        ),
        pages_read=bars.pages_read,
        complete=bars.complete,
        next_page_token=bars.next_page_token,
        endpoint=bars.endpoint,
    )


def _normalize_bar_batch(
    bars: EventBatch,
) -> tuple[ChunkedQuoteMarketDataAdapter, EventBatch, _ChunkedMarketData]:
    market = _ChunkedMarketData(
        bars,
        EventBatch((), 1, True, None, "stock_quotes"),
    )
    adapter = ChunkedQuoteMarketDataAdapter(market)  # type: ignore[arg-type]
    session = _calendar().require_session(SESSION_DATE)
    normalized = adapter.historical_bar_batch(
        "SPY",
        feed=Feed.IEX,
        start_at_utc=session.open_utc,
        end_at_utc=session.close_utc,
        context=_context(),
    )
    return adapter, normalized, market


class ScalableHistoricalCaptureTests(unittest.TestCase):
    def test_official_close_gate_allows_same_day_only_after_close(self) -> None:
        session = _calendar().require_session(SESSION_DATE)
        calendar = _InjectedCalendar()
        completed = _CompletedSessionCalendarAdapter(
            calendar,  # type: ignore[arg-type]
            session_date=SESSION_DATE,
            completed_at_utc=session.close_utc,
        )
        self.assertEqual(
            session,
            completed.calendar(SESSION_DATE, SESSION_DATE).require_session(
                SESSION_DATE
            ),
        )

        bars, quotes = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="same-day-close-gate",
        )
        market = _ChunkedMarketData(bars, quotes)
        incomplete = _CompletedSessionCalendarAdapter(
            calendar,  # type: ignore[arg-type]
            session_date=SESSION_DATE,
            completed_at_utc=session.close_utc - timedelta(microseconds=1),
        )
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(
                ScalableHistoricalCaptureError,
                "official session is not complete",
            ):
                capture_scalable_fixture(
                    request=HistoricalCaptureRequest(
                        SESSION_DATE,
                        "SPY",
                        Feed.IEX,
                        Path(directory),
                    ),
                    calendar_rest=incomplete,  # type: ignore[arg-type]
                    market_data_rest=market,  # type: ignore[arg-type]
                )
        self.assertEqual([], market.calls)
        self.assertEqual(0, market.provider_writes)
        self.assertEqual(0, market.orders_submitted)

    def test_capture_failures_reduce_to_reviewed_reason_literals(self) -> None:
        cases = (
            (
                MarketDataUnavailableError(
                    "Alpaca read deadline already expired"
                ),
                "CAPTURE_DEADLINE_EXHAUSTED",
            ),
            (
                ScalableHistoricalCaptureError(
                    "provider bar absences exceed the fixed session fraction bound"
                ),
                "CAPTURE_NORMALIZATION_FRACTION_BOUND_EXCEEDED",
            ),
            (
                ScalableHistoricalCaptureError(
                    "provider close-boundary bar evidence is inconsistent"
                ),
                "CAPTURE_CLOSE_BOUNDARY_BAR_INVALID",
            ),
        )
        for failure, expected in cases:
            with self.subTest(expected=expected):
                self.assertEqual(expected, _capture_failure_reason_code(failure))

    def test_capture_publishes_strict_replay_and_chunk_lineage_get_only(self) -> None:
        bars, quotes = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="scalable-complete",
        )
        calendar = _InjectedCalendar()
        market = _ChunkedMarketData(bars, quotes)

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            result = capture_scalable_fixture(
                request=HistoricalCaptureRequest(
                    SESSION_DATE,
                    "SPY",
                    Feed.IEX,
                    output,
                ),
                calendar_rest=calendar,  # type: ignore[arg-type]
                market_data_rest=market,  # type: ignore[arg-type]
            )
            fixture_bytes = result.fixture_path.read_bytes()
            manifest_bytes = result.manifest_path.read_bytes()
            manifest = json.loads(manifest_bytes)
            loaded = load_replay_fixture(result.fixture_path)
            replay = loaded.engine.run(
                loaded.events,
                context=loaded.context,
                seed=loaded.seed,
            )
            inventory = discover_completed_iex_fixtures(
                output,
                as_of_utc=RETRIEVED_AT,
            )

            self.assertEqual(2, len(tuple(output.iterdir())))

        expected_chunks = 7
        self.assertEqual(MODEL_ID, loaded.context.model_id)
        self.assertEqual(result.fixture_event_count, len(loaded.events))
        self.assertEqual(0, len(replay.intents))
        self.assertEqual(0, len(replay.executions))
        self.assertEqual((result.fixture_path,), inventory.fixture_paths)
        self.assertEqual((result.fixture_sha256,), inventory.fixture_sha256s)
        self.assertEqual(
            result.fixture_sha256,
            hashlib.sha256(fixture_bytes).hexdigest(),
        )
        self.assertEqual(
            result.manifest_sha256,
            hashlib.sha256(manifest_bytes).hexdigest(),
        )
        self.assertIn(result.fixture_sha256, result.fixture_path.name)
        self.assertIn(result.manifest_sha256, result.manifest_path.name)

        transport = manifest["capture_transport"]
        fixed_bounds = manifest["fixed_bounds"]
        quote_lineage = manifest["source_events"]["quotes"]
        bar_lineage = manifest["source_events"]["bars"]
        bar_gap_fill = transport["bar_gap_fill"]
        self.assertEqual(BAR_GAP_FILL_CONTRACT, bar_gap_fill["contract"])
        self.assertEqual(
            [BAR_ORIGIN_OBSERVED, BAR_ORIGIN_IMPUTED],
            bar_gap_fill["bar_origin_values"],
        )
        self.assertEqual(
            BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS,
            bar_gap_fill["absence_confirmation_delay_seconds"],
        )
        self.assertEqual(
            MAX_TOTAL_IMPUTED_BARS,
            bar_gap_fill["maximum_total_imputed_bars"],
        )
        self.assertEqual(
            MAX_CONSECUTIVE_IMPUTED_BARS,
            bar_gap_fill["maximum_consecutive_imputed_bars"],
        )
        self.assertEqual(
            MAX_IMPUTED_FRACTION_BPS,
            bar_gap_fill["maximum_imputed_fraction_bps"],
        )
        self.assertEqual(210, bar_gap_fill["provider_bar_count"])
        self.assertEqual(210, bar_gap_fill["provider_response_bar_count"])
        self.assertEqual(0, bar_gap_fill["excluded_at_global_end_bar_count"])
        self.assertEqual([], bar_gap_fill["excluded_at_global_end_bars"])
        self.assertEqual(210, bar_gap_fill["normalized_bar_count"])
        self.assertEqual(0, bar_gap_fill["imputed_bar_count"])
        self.assertEqual(0, bar_gap_fill["observed_imputed_fraction_bps"])
        self.assertEqual(
            0,
            bar_gap_fill["maximum_observed_consecutive_imputed_bars"],
        )
        self.assertEqual([], bar_gap_fill["imputed_intervals"])
        self.assertEqual(
            bar_gap_fill["provider_record_sha256"],
            bar_gap_fill["normalized_record_sha256"],
        )
        self.assertEqual(
            canonical_sha256(bar_gap_fill["provider_record_sha256"]),
            bar_gap_fill["provider_record_hashes_sha256"],
        )
        self.assertEqual(
            canonical_sha256(bar_gap_fill["normalized_record_sha256"]),
            bar_gap_fill["normalized_record_hashes_sha256"],
        )
        self.assertEqual(
            bar_gap_fill["normalized_record_sha256"],
            bar_lineage["record_sha256"],
        )
        self.assertEqual(
            {BAR_ORIGIN_OBSERVED},
            {
                event.payload["bar_origin"]
                for event in loaded.events
                if event.event_type == "bar"
            },
        )
        implementation_files = transport["implementation_files_sha256"]
        self.assertEqual(
            set(CAPTURE_IMPLEMENTATION_FILES),
            set(implementation_files),
        )
        package_root = Path(__file__).resolve().parents[1] / "alpaca_bot"
        for filename in CAPTURE_IMPLEMENTATION_FILES:
            self.assertEqual(
                hashlib.sha256((package_root / filename).read_bytes()).hexdigest(),
                implementation_files[filename],
            )
        implementation_material = {
            "contract": IMPLEMENTATION_HASH_CONTRACT,
            "files_sha256": implementation_files,
        }
        self.assertEqual(
            IMPLEMENTATION_HASH_CONTRACT,
            transport["implementation_hash_contract"],
        )
        self.assertEqual(
            hashlib.sha256(_canonical_bytes(implementation_material)).hexdigest(),
            transport["implementation_sha256"],
        )
        self.assertEqual(
            implementation_files["historical_capture.py"],
            transport["base_capture_module_sha256"],
        )
        self.assertEqual(
            implementation_files["market_data_adapter.py"],
            transport["market_data_adapter_sha256"],
        )
        self.assertEqual(TRANSPORT_MODE, transport["mode"])
        self.assertEqual(QUOTE_CHUNK_SECONDS, transport["quote_chunk_seconds"])
        self.assertEqual(expected_chunks, transport["quote_chunk_count"])
        self.assertEqual(expected_chunks, transport["raw_provider_pages_read"])
        self.assertEqual(["GET"], transport["http_methods"])
        self.assertEqual(0, transport["broker_clients_constructed"])
        self.assertEqual(0, transport["provider_writes"])
        self.assertEqual(0, transport["orders_submitted"])
        self.assertEqual(expected_chunks, fixed_bounds["quote_chunk_count"])
        self.assertEqual(expected_chunks, fixed_bounds["quotes_pages_read"])
        self.assertEqual(
            result.source_quote_count,
            transport["raw_regular_hours_quote_count"],
        )
        self.assertEqual(
            result.source_quote_count,
            quote_lineage["returned_regular_hours_count"],
        )
        self.assertEqual(result.selected_quote_count, quote_lineage["selected_count"])
        self.assertEqual(
            result.source_quote_count - result.selected_quote_count,
            quote_lineage["discarded_by_downsampling_or_cap"],
        )
        self.assertEqual(
            transport["raw_record_hashes_sha256"],
            quote_lineage["all_record_hashes_sha256"],
        )
        self.assertEqual(
            RAW_HASH_CONTRACT,
            transport["raw_record_hashes_digest_contract"],
        )
        self.assertEqual(
            RAW_HASH_CONTRACT,
            quote_lineage["all_record_hashes_digest_contract"],
        )
        for key in (
            "implementation_sha256",
            "base_capture_module_sha256",
            "market_data_adapter_sha256",
            "raw_record_hashes_sha256",
        ):
            self.assertRegex(str(transport[key]), r"^[0-9a-f]{64}$")
        self.assertEqual(result.fixture_path.name, manifest["fixture"]["filename"])
        self.assertEqual(result.fixture_sha256, manifest["fixture"]["sha256"])
        self.assertEqual(["GET"], manifest["provider"]["http_methods"])

        receipts = transport["quote_chunks"]
        receipt_keys = {
            "index",
            "request_start_at_utc",
            "request_end_at_utc",
            "pages_read",
            "pagination_complete",
            "provider_event_count",
            "accepted_regular_hours_quote_count",
            "boundary_duplicates_discarded",
            "excluded_at_global_end",
            "selected_quote_count",
            "accepted_record_hashes_sha256",
            "accepted_record_hashes_digest_contract",
        }
        self.assertEqual(
            CHUNK_COVERAGE_CONTRACT, transport["quote_chunk_coverage_contract"]
        )
        self.assertEqual(expected_chunks, len(receipts))
        self.assertEqual(
            hashlib.sha256(_canonical_bytes(receipts)).hexdigest(),
            transport["quote_chunks_sha256"],
        )
        cursor = result.session.open_utc
        receipt_pages = 0
        receipt_raw_quotes = 0
        receipt_selected_quotes = 0
        for index, receipt in enumerate(receipts):
            self.assertEqual(receipt_keys, set(receipt))
            self.assertEqual(index, receipt["index"])
            expected_end = min(
                cursor + timedelta(seconds=QUOTE_CHUNK_SECONDS),
                result.session.close_utc,
            )
            self.assertEqual(
                cursor.isoformat().replace("+00:00", "Z"),
                receipt["request_start_at_utc"],
            )
            self.assertEqual(
                expected_end.isoformat().replace("+00:00", "Z"),
                receipt["request_end_at_utc"],
            )
            self.assertTrue(receipt["pagination_complete"])
            self.assertEqual(
                receipt["provider_event_count"],
                receipt["accepted_regular_hours_quote_count"]
                + receipt["boundary_duplicates_discarded"]
                + receipt["excluded_at_global_end"],
            )
            self.assertEqual(
                RAW_HASH_CONTRACT,
                receipt["accepted_record_hashes_digest_contract"],
            )
            self.assertRegex(
                receipt["accepted_record_hashes_sha256"],
                r"^[0-9a-f]{64}$",
            )
            receipt_pages += receipt["pages_read"]
            receipt_raw_quotes += receipt["accepted_regular_hours_quote_count"]
            receipt_selected_quotes += receipt["selected_quote_count"]
            cursor = expected_end
        self.assertEqual(result.session.close_utc, cursor)
        self.assertEqual(transport["raw_provider_pages_read"], receipt_pages)
        self.assertEqual(
            transport["raw_regular_hours_quote_count"],
            receipt_raw_quotes,
        )
        self.assertEqual(result.selected_quote_count, receipt_selected_quotes)

        self.assertEqual(0, market.provider_writes)
        self.assertEqual(0, market.orders_submitted)
        self.assertEqual(0, market.broker_clients_constructed)
        self.assertEqual(1 + expected_chunks, len(market.calls))
        self.assertTrue(all(method == "GET" for method, *_ in market.calls))
        self.assertEqual(
            [(SESSION_DATE, SESSION_DATE, None)],
            calendar.calls,
        )

    def test_close_boundary_bar_is_excluded_and_receipted(self) -> None:
        bars, quotes = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="close-boundary",
        )
        session = _calendar().require_session(SESSION_DATE)
        boundary = _envelope(
            event_id="retrieved_close_boundary_bar",
            event_type="bar",
            exchange_at=session.close_utc,
            received_at=RETRIEVED_AT,
            sequence=len(bars.events),
            payload={
                "symbol": "SPY",
                "start_at": session.close_utc,
                "end_at": session.close_utc + timedelta(minutes=1),
                "open": Decimal("100"),
                "high": Decimal("100.05"),
                "low": Decimal("99.95"),
                "close": Decimal("100"),
                "volume": Decimal("1000"),
                "provider_request_id": "close-boundary",
            },
        )
        market = _ChunkedMarketData(
            EventBatch(
                (*bars.events, boundary),
                pages_read=bars.pages_read,
                complete=True,
                next_page_token=None,
                endpoint=bars.endpoint,
            ),
            quotes,
        )

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            result = capture_scalable_fixture(
                request=HistoricalCaptureRequest(
                    SESSION_DATE,
                    "SPY",
                    Feed.IEX,
                    output,
                ),
                calendar_rest=_InjectedCalendar(),  # type: ignore[arg-type]
                market_data_rest=market,  # type: ignore[arg-type]
            )
            manifest = json.loads(result.manifest_path.read_bytes())
            inventory = discover_completed_iex_fixtures(
                output,
                as_of_utc=RETRIEVED_AT,
            )

        gap = manifest["capture_transport"]["bar_gap_fill"]
        receipts = gap["excluded_at_global_end_bars"]
        self.assertEqual(211, gap["provider_response_bar_count"])
        self.assertEqual(210, gap["provider_bar_count"])
        self.assertEqual(1, gap["excluded_at_global_end_bar_count"])
        self.assertEqual(1, len(receipts))
        self.assertEqual(
            session.close_utc.isoformat().replace("+00:00", "Z"),
            receipts[0]["start_at_utc"],
        )
        self.assertEqual(
            hashlib.sha256(_canonical_bytes(receipts)).hexdigest(),
            gap["excluded_at_global_end_bars_sha256"],
        )
        self.assertEqual((result.fixture_path,), inventory.fixture_paths)
        self.assertEqual(0, market.provider_writes)
        self.assertEqual(0, market.orders_submitted)

    def test_single_consecutive_and_trailing_gaps_have_exact_causal_receipts(
        self,
    ) -> None:
        bars, _ = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="bar-gap-receipts",
        )
        session = _calendar().require_session(SESSION_DATE)
        scenarios = {
            "single": ({10}, 1),
            "consecutive": ({10, 11, 12}, 3),
            "trailing": ({209}, 1),
        }

        for name, (missing, expected_maximum) in scenarios.items():
            with self.subTest(name=name):
                adapter, normalized, market = _normalize_bar_batch(
                    _without_bar_indices(bars, missing)
                )
                evidence = adapter.bar_evidence
                self.assertIsNotNone(evidence)
                assert evidence is not None
                self.assertEqual(210 - len(missing), evidence.provider_bar_count)
                self.assertEqual(210, evidence.normalized_bar_count)
                self.assertEqual(len(missing), len(evidence.intervals))
                self.assertEqual(
                    expected_maximum,
                    evidence.maximum_consecutive_imputed_bars,
                )
                self.assertEqual(210 - len(missing), len(evidence.provider_record_sha256))
                self.assertEqual(210, len(evidence.normalized_record_sha256))
                self.assertEqual(210, len(normalized.events))

                run_start: int | None = None
                prior_missing: int | None = None
                for interval, missing_index in zip(
                    evidence.intervals,
                    sorted(missing),
                    strict=True,
                ):
                    if prior_missing is None or missing_index != prior_missing + 1:
                        run_start = missing_index
                    assert run_start is not None
                    expected_start = session.open_utc + timedelta(
                        minutes=missing_index
                    )
                    expected_end = expected_start + timedelta(minutes=1)
                    expected_confirmation = expected_end + timedelta(
                        seconds=BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
                    )
                    expected_immediate = evidence.normalized_record_sha256[
                        missing_index - 1
                    ]
                    expected_root = evidence.normalized_record_sha256[run_start - 1]

                    self.assertEqual(expected_start, interval.start_at_utc)
                    self.assertEqual(expected_end, interval.end_at_utc)
                    self.assertEqual(
                        expected_immediate,
                        interval.immediate_prior_record_sha256,
                    )
                    self.assertEqual(
                        expected_root,
                        interval.root_observed_prior_record_sha256,
                    )
                    self.assertEqual(
                        evidence.normalized_record_sha256[missing_index],
                        interval.imputed_record_sha256,
                    )
                    self.assertEqual(
                        "hist_bar_" + interval.imputed_record_sha256[:32],
                        interval.synthetic_event_id,
                    )
                    self.assertEqual(
                        expected_confirmation,
                        interval.absence_confirmation_at_utc,
                    )
                    self.assertEqual(
                        missing_index - run_start + 1,
                        interval.consecutive_index,
                    )
                    self.assertEqual(
                        missing_index > max(set(range(210)) - missing),
                        interval.trailing_session_gap,
                    )
                    normalized_event = normalized.events[missing_index]
                    self.assertEqual("0", normalized_event.payload["volume"])
                    self.assertEqual(
                        expected_immediate,
                        normalized_event.payload[
                            "immediate_prior_source_record_sha256"
                        ],
                    )
                    self.assertEqual(
                        expected_root,
                        normalized_event.payload[
                            "root_observed_source_record_sha256"
                        ],
                    )
                    prior_missing = missing_index

                self.assertEqual(0, market.provider_writes)
                self.assertEqual(0, market.orders_submitted)
                self.assertTrue(all(method == "GET" for method, *_ in market.calls))

    def test_missing_bar_safety_bounds_fail_closed(self) -> None:
        bars, _ = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="bar-gap-bounds",
        )
        session = _calendar().require_session(SESSION_DATE)
        scenarios = (
            ({0}, "first official-session bar"),
            (
                set(range(10, 10 + MAX_CONSECUTIVE_IMPUTED_BARS + 1)),
                "consecutive bound",
            ),
            (
                set(range(1, 210, 3)),
                "fraction bound",
            ),
        )

        for missing, reason in scenarios:
            with self.subTest(reason=reason):
                market = _ChunkedMarketData(
                    _without_bar_indices(bars, missing),
                    EventBatch((), 1, True, None, "stock_quotes"),
                )
                adapter = ChunkedQuoteMarketDataAdapter(
                    market  # type: ignore[arg-type]
                )
                with self.assertRaisesRegex(
                    ScalableHistoricalCaptureError,
                    reason,
                ):
                    adapter.historical_bar_batch(
                        "SPY",
                        feed=Feed.IEX,
                        start_at_utc=session.open_utc,
                        end_at_utc=session.close_utc,
                        context=_context(),
                    )
                self.assertIsNone(adapter.bar_evidence)
                self.assertEqual(0, market.provider_writes)
                self.assertEqual(0, market.orders_submitted)
                self.assertTrue(all(method == "GET" for method, *_ in market.calls))

    def test_gap_capture_binds_hashes_receipts_origins_and_confirmation_time(
        self,
    ) -> None:
        bars, quotes = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="bar-gap-integrated",
        )
        missing = {10, 11, 12, 209}
        market = _ChunkedMarketData(_without_bar_indices(bars, missing), quotes)

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            result = capture_scalable_fixture(
                request=HistoricalCaptureRequest(
                    SESSION_DATE,
                    "SPY",
                    Feed.IEX,
                    output,
                ),
                calendar_rest=_InjectedCalendar(),  # type: ignore[arg-type]
                market_data_rest=market,  # type: ignore[arg-type]
            )
            manifest = json.loads(result.manifest_path.read_bytes())
            loaded = load_replay_fixture(result.fixture_path)
            inventory = discover_completed_iex_fixtures(
                output,
                as_of_utc=RETRIEVED_AT,
            )
            self.assertEqual(2, len(tuple(output.iterdir())))

        gap = manifest["capture_transport"]["bar_gap_fill"]
        intervals = gap["imputed_intervals"]
        bars_lineage = manifest["source_events"]["bars"]
        self.assertEqual(BAR_GAP_FILL_CONTRACT, gap["contract"])
        self.assertEqual(206, gap["provider_bar_count"])
        self.assertEqual(210, gap["normalized_bar_count"])
        self.assertEqual(4, gap["imputed_bar_count"])
        self.assertEqual(4 * 10_000 // 210, gap["observed_imputed_fraction_bps"])
        self.assertEqual(3, gap["maximum_observed_consecutive_imputed_bars"])
        self.assertEqual(206, len(gap["provider_record_sha256"]))
        self.assertEqual(210, len(gap["normalized_record_sha256"]))
        self.assertNotEqual(
            gap["provider_record_hashes_sha256"],
            gap["normalized_record_hashes_sha256"],
        )
        self.assertEqual(
            canonical_sha256(gap["provider_record_sha256"]),
            gap["provider_record_hashes_sha256"],
        )
        self.assertEqual(
            canonical_sha256(gap["normalized_record_sha256"]),
            gap["normalized_record_hashes_sha256"],
        )
        self.assertEqual(
            gap["normalized_record_sha256"],
            bars_lineage["record_sha256"],
        )
        self.assertEqual(
            gap["normalized_record_hashes_sha256"],
            bars_lineage["record_hashes_sha256"],
        )
        self.assertEqual(
            hashlib.sha256(_canonical_bytes(intervals)).hexdigest(),
            gap["imputed_intervals_sha256"],
        )
        policy = gap["strategy_data_quality_policy"]
        self.assertEqual("NO_TRADE", policy["opening_range_imputation"])
        self.assertEqual("NO_TRADE", policy["candidate_anchor_imputation"])
        self.assertEqual(
            "NO_TRADE",
            policy["target_plus_prior_5_feature_window_imputation"],
        )
        self.assertEqual("FORBIDDEN", policy["imputed_bar_as_executable_mark"])
        self.assertEqual("FORBIDDEN", policy["trailing_imputation_as_exit_mark"])
        self.assertFalse(policy["automatic_strategy_promotion"])
        self.assertEqual(
            canonical_sha256(policy),
            gap["strategy_data_quality_policy_sha256"],
        )

        fixture_bars = {
            event.event_id: event for event in loaded.events if event.event_type == "bar"
        }
        self.assertEqual(210, len(fixture_bars))
        self.assertEqual(
            206,
            sum(
                event.payload["bar_origin"] == BAR_ORIGIN_OBSERVED
                for event in fixture_bars.values()
            ),
        )
        receipt_keys = {
            "start_at_utc",
            "end_at_utc",
            "immediate_prior_record_sha256",
            "root_observed_prior_record_sha256",
            "imputed_record_sha256",
            "synthetic_event_id",
            "absence_confirmation_at_utc",
            "consecutive_index",
            "trailing_session_gap",
        }
        for receipt in intervals:
            self.assertEqual(receipt_keys, set(receipt))
            event = fixture_bars[receipt["synthetic_event_id"]]
            self.assertEqual(BAR_ORIGIN_IMPUTED, event.payload["bar_origin"])
            self.assertEqual(
                receipt["imputed_record_sha256"],
                event.payload["source_record_sha256"],
            )
            self.assertEqual(
                receipt["immediate_prior_record_sha256"],
                event.payload["immediate_prior_record_sha256"],
            )
            self.assertEqual(
                receipt["root_observed_prior_record_sha256"],
                event.payload["root_observed_prior_record_sha256"],
            )
            self.assertEqual(
                receipt["consecutive_index"],
                event.payload["consecutive_index"],
            )
            self.assertEqual(
                receipt["trailing_session_gap"],
                event.payload["trailing_session_gap"],
            )
            confirmation = datetime.fromisoformat(
                receipt["absence_confirmation_at_utc"].replace("Z", "+00:00")
            )
            interval_end = datetime.fromisoformat(
                receipt["end_at_utc"].replace("Z", "+00:00")
            )
            self.assertEqual(
                interval_end
                + timedelta(seconds=BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS),
                confirmation,
            )
            self.assertEqual(confirmation, event.available_at)

        first_receipt = intervals[0]
        first_confirmation = datetime.fromisoformat(
            first_receipt["absence_confirmation_at_utc"].replace("Z", "+00:00")
        )
        first_event_id = first_receipt["synthetic_event_id"]
        visible_before_confirmation = {
            event.event_id
            for event in loaded.events
            if event.available_at < first_confirmation
        }
        visible_at_confirmation = {
            event.event_id
            for event in loaded.events
            if event.available_at <= first_confirmation
        }
        self.assertNotIn(first_event_id, visible_before_confirmation)
        self.assertIn(first_event_id, visible_at_confirmation)

        imputed_ids = {receipt["synthetic_event_id"] for receipt in intervals}
        for event in loaded.events:
            if event.event_type in {"relative_volume", "regime"}:
                self.assertTrue(
                    imputed_ids.isdisjoint(event.payload["source_event_ids"])
                )
        self.assertTrue(intervals[-1]["trailing_session_gap"])
        self.assertEqual(1, intervals[-1]["consecutive_index"])
        self.assertEqual((result.fixture_path,), inventory.fixture_paths)
        self.assertEqual(0, market.provider_writes)
        self.assertEqual(0, market.orders_submitted)
        self.assertEqual(0, market.broker_clients_constructed)
        self.assertTrue(all(method == "GET" for method, *_ in market.calls))

    def test_readdressed_gap_manifest_tamper_matrix_is_rejected(self) -> None:
        bars, quotes = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="bar-gap-tamper-matrix",
        )
        missing = {10, 11, 12, 209}
        cases = (
            "receipt_immediate_prior_hash",
            "receipt_imputed_hash",
            "receipt_root_hash",
            "receipt_confirmation",
            "receipt_consecutive_index",
            "receipt_trailing_flag",
            "provider_record_hash",
            "provider_record_count",
            "normalized_record_hash",
            "normalized_record_count",
        )

        for case in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                output = Path(directory)
                market = _ChunkedMarketData(
                    _without_bar_indices(bars, missing),
                    quotes,
                )
                result = capture_scalable_fixture(
                    request=HistoricalCaptureRequest(
                        SESSION_DATE,
                        "SPY",
                        Feed.IEX,
                        output,
                    ),
                    calendar_rest=_InjectedCalendar(),  # type: ignore[arg-type]
                    market_data_rest=market,  # type: ignore[arg-type]
                )
                baseline = discover_completed_iex_fixtures(
                    output,
                    as_of_utc=RETRIEVED_AT,
                )
                self.assertEqual((result.fixture_path,), baseline.fixture_paths)
                document = json.loads(result.manifest_path.read_bytes())
                gap = document["capture_transport"]["bar_gap_fill"]
                intervals = gap["imputed_intervals"]
                receipt = intervals[0]

                if case == "receipt_immediate_prior_hash":
                    receipt["immediate_prior_record_sha256"] = "0" * 64
                elif case == "receipt_imputed_hash":
                    receipt["imputed_record_sha256"] = "0" * 64
                elif case == "receipt_root_hash":
                    receipt["root_observed_prior_record_sha256"] = "0" * 64
                elif case == "receipt_confirmation":
                    confirmation = datetime.fromisoformat(
                        receipt["absence_confirmation_at_utc"].replace(
                            "Z", "+00:00"
                        )
                    )
                    receipt["absence_confirmation_at_utc"] = (
                        confirmation - timedelta(seconds=1)
                    ).isoformat().replace("+00:00", "Z")
                elif case == "receipt_consecutive_index":
                    receipt["consecutive_index"] += 1
                elif case == "receipt_trailing_flag":
                    receipt["trailing_session_gap"] = not receipt[
                        "trailing_session_gap"
                    ]
                elif case == "provider_record_hash":
                    gap["provider_record_sha256"][0] = "0" * 64
                    gap["provider_record_hashes_sha256"] = canonical_sha256(
                        gap["provider_record_sha256"]
                    )
                elif case == "provider_record_count":
                    gap["provider_bar_count"] += 1
                elif case == "normalized_record_hash":
                    gap["normalized_record_sha256"][0] = "0" * 64
                    gap["normalized_record_hashes_sha256"] = canonical_sha256(
                        gap["normalized_record_sha256"]
                    )
                elif case == "normalized_record_count":
                    gap["normalized_bar_count"] -= 1
                else:  # pragma: no cover - exhaustive test table guard
                    self.fail(f"unhandled tamper case: {case}")

                if case.startswith("receipt_"):
                    gap["imputed_intervals_sha256"] = hashlib.sha256(
                        _canonical_bytes(intervals)
                    ).hexdigest()
                liar = _publish_readdressed_manifest(
                    result.manifest_path,
                    document,
                )

                self.assertIn(
                    hashlib.sha256(liar.read_bytes()).hexdigest(),
                    liar.name,
                )
                with self.assertRaises(AutomatedResearchError):
                    discover_completed_iex_fixtures(
                        output,
                        as_of_utc=RETRIEVED_AT,
                    )
                self.assertEqual(0, market.provider_writes)
                self.assertEqual(0, market.orders_submitted)
                self.assertEqual(0, market.broker_clients_constructed)
                self.assertTrue(
                    all(method == "GET" for method, *_ in market.calls)
                )

    def test_readdressed_manifest_cannot_lie_about_chunk_receipt_coverage(
        self,
    ) -> None:
        bars, quotes = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="scalable-readdressed-lie",
        )
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            result = capture_scalable_fixture(
                request=HistoricalCaptureRequest(
                    SESSION_DATE,
                    "SPY",
                    Feed.IEX,
                    output,
                ),
                calendar_rest=_InjectedCalendar(),  # type: ignore[arg-type]
                market_data_rest=_ChunkedMarketData(bars, quotes),  # type: ignore[arg-type]
            )
            document = json.loads(result.manifest_path.read_bytes())
            transport = document["capture_transport"]
            fixed_bounds = document["fixed_bounds"]
            receipts = transport["quote_chunks"][:-1]
            transport["quote_chunk_count"] = len(receipts)
            transport["quote_chunks"] = receipts
            transport["quote_chunks_sha256"] = hashlib.sha256(
                _canonical_bytes(receipts)
            ).hexdigest()
            transport["raw_provider_pages_read"] = sum(
                receipt["pages_read"] for receipt in receipts
            )
            fixed_bounds["quote_chunk_count"] = len(receipts)
            fixed_bounds["quotes_pages_read"] = transport["raw_provider_pages_read"]
            liar = _publish_readdressed_manifest(result.manifest_path, document)

            self.assertNotEqual(result.manifest_path, liar)
            self.assertIn(
                hashlib.sha256(liar.read_bytes()).hexdigest(),
                liar.name,
            )
            with self.assertRaisesRegex(
                AutomatedResearchError,
                "chunk coverage",
            ):
                discover_completed_iex_fixtures(
                    output,
                    as_of_utc=RETRIEVED_AT,
                )

    def test_legitimate_raw_lineage_aliases_collapse_to_one_fixture(self) -> None:
        bars, quotes = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="scalable-alias",
        )
        session_open = _calendar().require_session(SESSION_DATE).open_utc
        extra_same_bucket_quote = _quote(
            "unselected_same_bucket_quote",
            session_open + timedelta(milliseconds=500),
            10_000,
        )
        denser_quotes = EventBatch(
            (
                quotes.events[0],
                extra_same_bucket_quote,
                *quotes.events[1:],
            ),
            pages_read=quotes.pages_read,
            complete=True,
            next_page_token=None,
            endpoint=quotes.endpoint,
        )

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            first = capture_scalable_fixture(
                request=HistoricalCaptureRequest(
                    SESSION_DATE,
                    "SPY",
                    Feed.IEX,
                    output,
                ),
                calendar_rest=_InjectedCalendar(),  # type: ignore[arg-type]
                market_data_rest=_ChunkedMarketData(bars, quotes),  # type: ignore[arg-type]
            )
            second = capture_scalable_fixture(
                request=HistoricalCaptureRequest(
                    SESSION_DATE,
                    "SPY",
                    Feed.IEX,
                    output,
                ),
                calendar_rest=_InjectedCalendar(),  # type: ignore[arg-type]
                market_data_rest=_ChunkedMarketData(  # type: ignore[arg-type]
                    bars,
                    denser_quotes,
                ),
            )
            first_manifest = json.loads(first.manifest_path.read_bytes())
            second_manifest = json.loads(second.manifest_path.read_bytes())
            first_inventory = discover_completed_iex_fixtures(
                output,
                as_of_utc=RETRIEVED_AT,
            )
            second_inventory = discover_completed_iex_fixtures(
                output,
                as_of_utc=RETRIEVED_AT,
            )

            self.assertEqual(3, len(tuple(output.iterdir())))

        self.assertEqual(first.fixture_path, second.fixture_path)
        self.assertEqual(first.fixture_sha256, second.fixture_sha256)
        self.assertEqual(first.selected_quote_count, second.selected_quote_count)
        self.assertEqual(first.source_quote_count + 1, second.source_quote_count)
        self.assertNotEqual(first.manifest_path, second.manifest_path)
        self.assertNotEqual(first.manifest_sha256, second.manifest_sha256)
        self.assertNotEqual(
            first_manifest["capture_transport"]["raw_record_hashes_sha256"],
            second_manifest["capture_transport"]["raw_record_hashes_sha256"],
        )
        self.assertEqual(first_inventory, second_inventory)
        self.assertEqual((first.fixture_path,), first_inventory.fixture_paths)
        self.assertEqual((first.fixture_sha256,), first_inventory.fixture_sha256s)
        self.assertEqual(1, len(first_inventory.fixtures))
        self.assertEqual(
            min(first.manifest_path.name, second.manifest_path.name),
            first_inventory.fixtures[0].manifest_path.name,
        )

    def test_adjacent_inclusive_chunks_deduplicate_the_boundary_quote(self) -> None:
        start = _calendar().require_session(SESSION_DATE).open_utc
        boundary = start + timedelta(seconds=QUOTE_CHUNK_SECONDS)
        end = start + timedelta(seconds=2 * QUOTE_CHUNK_SECONDS)
        quotes = EventBatch(
            (
                _quote("before_boundary", start + timedelta(seconds=1), 0),
                _quote("shared_boundary", boundary, 1),
                _quote("after_boundary", boundary + timedelta(seconds=6), 2),
            ),
            pages_read=1,
            complete=True,
            next_page_token=None,
            endpoint="stock_quotes",
        )
        market = _ChunkedMarketData(
            EventBatch((), 1, True, None, "stock_bars"),
            quotes,
        )
        adapter = ChunkedQuoteMarketDataAdapter(market)  # type: ignore[arg-type]

        batch = adapter.historical_quote_batch(
            "SPY",
            feed=Feed.IEX,
            start_at_utc=start,
            end_at_utc=end,
            context=_context(),
        )

        self.assertEqual(
            [
                ("before_boundary", "shared_boundary"),
                ("shared_boundary", "after_boundary"),
            ],
            market.quote_returned_event_ids,
        )
        self.assertEqual(
            ["before_boundary", "shared_boundary", "after_boundary"],
            [event.event_id for event in batch.require_complete()],
        )
        self.assertIsNotNone(adapter.evidence)
        assert adapter.evidence is not None
        self.assertEqual(2, adapter.evidence.chunk_count)
        self.assertEqual(2, adapter.evidence.provider_pages_read)
        self.assertEqual(3, adapter.evidence.raw_regular_hours_quote_count)
        self.assertEqual(3, adapter.evidence.selected_quote_count)
        self.assertEqual(0, market.provider_writes)

    def test_incomplete_quote_chunk_fails_closed_before_publication(self) -> None:
        bars, quotes = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="scalable-incomplete",
        )
        market = _ChunkedMarketData(
            bars,
            quotes,
            incomplete_quote_call=1,
        )

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            with self.assertRaisesRegex(
                ScalableHistoricalCaptureError,
                "did not paginate completely",
            ):
                capture_scalable_fixture(
                    request=HistoricalCaptureRequest(
                        SESSION_DATE,
                        "SPY",
                        Feed.IEX,
                        output,
                    ),
                    calendar_rest=_InjectedCalendar(),  # type: ignore[arg-type]
                    market_data_rest=market,  # type: ignore[arg-type]
                )
            self.assertEqual([], list(output.iterdir()))

        self.assertEqual(2, len(market.quote_returned_event_ids))
        self.assertEqual(0, market.provider_writes)
        self.assertEqual(0, market.orders_submitted)
        self.assertTrue(all(method == "GET" for method, *_ in market.calls))

    def test_incomplete_bar_pagination_fails_closed_before_publication(self) -> None:
        bars, quotes = _source_batches(
            received_at=RETRIEVED_AT,
            retrieval_marker="scalable-incomplete-bars",
        )
        incomplete_bars = EventBatch(
            events=bars.events,
            pages_read=bars.pages_read,
            complete=False,
            next_page_token="more",
            endpoint=bars.endpoint,
        )
        market = _ChunkedMarketData(incomplete_bars, quotes)

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            with self.assertRaisesRegex(
                ScalableHistoricalCaptureError,
                "historical bar pagination did not complete",
            ):
                capture_scalable_fixture(
                    request=HistoricalCaptureRequest(
                        SESSION_DATE,
                        "SPY",
                        Feed.IEX,
                        output,
                    ),
                    calendar_rest=_InjectedCalendar(),  # type: ignore[arg-type]
                    market_data_rest=market,  # type: ignore[arg-type]
                )
            self.assertEqual([], list(output.iterdir()))

        self.assertEqual(1, len(market.calls))
        self.assertEqual(0, len(market.quote_returned_event_ids))
        self.assertEqual(0, market.provider_writes)
        self.assertEqual(0, market.orders_submitted)
        self.assertEqual(0, market.broker_clients_constructed)
        self.assertTrue(all(method == "GET" for method, *_ in market.calls))


if __name__ == "__main__":
    unittest.main()
