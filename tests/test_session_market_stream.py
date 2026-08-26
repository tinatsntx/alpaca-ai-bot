from __future__ import annotations

import asyncio
import sqlite3
import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, cast

from alpaca_bot.data import (
    EventEnvelope,
    Feed,
    MarketBar,
    MarketQuote,
    StaleDataError,
    TimestampIntegrityError,
    canonical_sha256,
)
from alpaca_bot.market_calendar import (
    OfficialSessionCalendar,
    session_from_eastern,
)
from alpaca_bot.market_data_adapter import EventBatch
from alpaca_bot.live_bar_gap_normalization import (
    bar_is_imputed,
    normalize_live_closed_bars,
)
from alpaca_bot.session_market_stream import (
    BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION,
    BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION,
    BarEvidenceSource,
    IngestDisposition,
    PersistentIexEventBuffer,
    RestBatchStatus,
    SessionMarketConflict,
    SessionMarketLineage,
    SessionMarketStreamError,
    StreamFirstSessionDataSource,
)


UTC = timezone.utc
SESSION_DATE = date(2026, 7, 21)
SESSION = session_from_eastern(
    SESSION_DATE,
    calendar_version="test-calendar-v1",
    source="unit_test",
)
OPEN = SESSION.open_utc
SPECIFICATION_SHA256 = "a" * 64
RISK_POLICY_SHA256 = "b" * 64
MANIFEST_BYTE_SHA256 = "c" * 64
LINEAGE = SessionMarketLineage(
    session_date=SESSION_DATE,
    session_checksum=SESSION.checksum,
    specification_sha256=SPECIFICATION_SHA256,
    manifest_byte_sha256=MANIFEST_BYTE_SHA256,
    risk_policy_sha256=RISK_POLICY_SHA256,
    strategy_id="opening_range_v1",
    model_id="deterministic_rules_v1",
)


def bar_evidence_state_lineage(
    sources: tuple[dict[str, str], ...],
) -> str:
    lineage = canonical_sha256(
        {
            "schema_version": BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION,
            "source_count": 0,
        }
    )
    for source in sources:
        lineage = canonical_sha256(
            {
                "schema_version": BAR_EVIDENCE_LINEAGE_SCHEMA_VERSION,
                "previous_lineage_sha256": lineage,
                "source_identity_sha256": canonical_sha256(source),
            }
        )
    return lineage


class MutableClock:
    def __init__(self, value: datetime) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value


class ScriptedClock(MutableClock):
    def __init__(self, value: datetime) -> None:
        super().__init__(value)
        self._script: list[datetime] = []

    def set_script(self, *values: datetime) -> None:
        self._script = list(values)

    def __call__(self) -> datetime:
        if self._script:
            return self._script.pop(0)
        return super().__call__()


def make_bar(
    index: int,
    *,
    symbol: str = "SPY",
    sequence: int | None = None,
) -> MarketBar:
    start = OPEN + timedelta(minutes=index)
    return MarketBar(
        event_id=f"bar-{symbol}-{index}",
        symbol=symbol,
        start_at=start,
        end_at=start + timedelta(minutes=1),
        available_at=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("101"),
        low=Decimal("99"),
        close=Decimal("100.5"),
        volume=Decimal("1000"),
        feed=Feed.IEX,
        sequence=index if sequence is None else sequence,
    )


def make_quote(
    offset_seconds: int,
    *,
    symbol: str = "SPY",
    sequence: int | None = None,
    ask: str = "100.10",
) -> MarketQuote:
    observed = OPEN + timedelta(seconds=offset_seconds)
    return MarketQuote(
        event_id=f"quote-{symbol}-{offset_seconds}",
        symbol=symbol,
        event_at=observed,
        available_at=observed,
        bid=Decimal("100"),
        ask=Decimal(ask),
        bid_size=Decimal("10"),
        ask_size=Decimal("12"),
        feed=Feed.IEX,
        sequence=offset_seconds if sequence is None else sequence,
    )


class FakeCalendarRest:
    def __init__(self) -> None:
        self.calls: list[tuple[date, date, datetime]] = []
        self.value = OfficialSessionCalendar(
            (SESSION,),
            covered_dates=(SESSION_DATE,),
            calendar_name="XNYS",
            calendar_version="test-calendar-v1",
            source="unit_test",
        )

    def calendar(
        self,
        start_date: date,
        end_date: date,
        *,
        deadline_at_utc: datetime,
    ) -> OfficialSessionCalendar:
        self.calls.append((start_date, end_date, deadline_at_utc))
        return self.value


class FakeMarketDataRest:
    def __init__(
        self,
        *,
        bars: tuple[MarketBar, ...] = (),
        quotes: tuple[MarketQuote, ...] = (),
        latest: MarketQuote | None = None,
    ) -> None:
        self.bars = bars
        self.quotes = quotes
        self.latest = latest
        self.bar_calls: list[tuple[str, datetime, datetime]] = []
        self.quote_calls: list[tuple[str, datetime, datetime]] = []
        self.latest_calls: list[str] = []
        self.fail_bars = False

    @staticmethod
    def _batch(
        events: tuple[MarketBar | MarketQuote, ...], endpoint: str
    ) -> EventBatch:
        return EventBatch(
            events=cast(tuple[EventEnvelope, ...], events),
            pages_read=1,
            complete=True,
            next_page_token=None,
            endpoint=endpoint,
        )

    def historical_bar_batch(
        self,
        symbol: str,
        *,
        start_at_utc: datetime,
        end_at_utc: datetime,
        **_kwargs: Any,
    ) -> EventBatch:
        self.bar_calls.append((symbol, start_at_utc, end_at_utc))
        if self.fail_bars:
            raise RuntimeError("bounded fake REST failure")
        events = tuple(
            bar
            for bar in self.bars
            if bar.symbol == symbol
            and start_at_utc <= bar.start_at
            and bar.end_at <= end_at_utc
        )
        return self._batch(events, "fake-bars")

    def historical_quote_batch(
        self,
        symbol: str,
        *,
        start_at_utc: datetime,
        end_at_utc: datetime,
        **_kwargs: Any,
    ) -> EventBatch:
        self.quote_calls.append((symbol, start_at_utc, end_at_utc))
        events = tuple(
            quote
            for quote in self.quotes
            if quote.symbol == symbol and start_at_utc <= quote.event_at <= end_at_utc
        )
        return self._batch(events, "fake-quotes")

    def latest_quote(self, symbol: str, **_kwargs: Any) -> MarketQuote:
        self.latest_calls.append(symbol)
        if self.latest is None:
            raise RuntimeError("latest quote unavailable")
        return self.latest


class PostFetchAvailabilityMarketDataRest(FakeMarketDataRest):
    """Stamp REST bars at the post-read observation time, as the real adapter does."""

    def __init__(
        self,
        *,
        clock: MutableClock,
        bars: tuple[MarketBar, ...],
    ) -> None:
        super().__init__(bars=bars)
        self._clock = clock

    def historical_bar_batch(
        self,
        symbol: str,
        *,
        start_at_utc: datetime,
        end_at_utc: datetime,
        **_kwargs: Any,
    ) -> EventBatch:
        self.bar_calls.append((symbol, start_at_utc, end_at_utc))
        self._clock.value += timedelta(milliseconds=1)
        observed_at = self._clock()
        events = tuple(
            replace(bar, available_at=observed_at)
            for bar in self.bars
            if bar.symbol == symbol
            and start_at_utc <= bar.start_at
            and bar.end_at <= end_at_utc
        )
        return self._batch(events, "post-fetch-bars")


def make_source(
    buffer: PersistentIexEventBuffer,
    clock: MutableClock,
    market: FakeMarketDataRest,
    calendar: FakeCalendarRest | None = None,
) -> StreamFirstSessionDataSource:
    return StreamFirstSessionDataSource(
        buffer=buffer,
        calendar_rest=cast(Any, calendar or FakeCalendarRest()),
        market_data_rest=cast(Any, market),
        specification_sha256=SPECIFICATION_SHA256,
        manifest_byte_sha256=MANIFEST_BYTE_SHA256,
        risk_policy_sha256=RISK_POLICY_SHA256,
        strategy_id="opening_range_v1",
        model_id="deterministic_rules_v1",
        clock=clock,
    )


class PersistentIexEventBufferTests(unittest.TestCase):
    def test_v3_delta_store_is_incremental_repairable_and_restart_safe(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=8))
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "session.sqlite3"
            buffer = PersistentIexEventBuffer(
                path,
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            observed_bars = tuple(make_bar(index) for index in (0, 1, 2, 3, 5, 6))
            for bar in observed_bars:
                buffer.ingest_bar(bar)
            normalized = normalize_live_closed_bars(
                observed_bars,
                symbol="SPY",
                session=SESSION,
                as_of_utc=clock(),
                expected_feed=Feed.IEX,
            ).bars
            plan = buffer.plan_bar_evidence_delta_v3(
                run_id="v3-head-run",
                symbol="SPY",
                prior_head=None,
                bars=normalized,
            )
            self.assertEqual(7, len(plan.appended_bars))
            self.assertEqual(
                (6, 1, 1),
                (
                    plan.observed_bar_count,
                    plan.imputed_bar_count,
                    plan.maximum_consecutive_imputed_bars,
                ),
            )

            appended = tuple(
                (
                    {
                        "source_kind": "DERIVED",
                        "event_id": bar.event_id,
                        "record_sha256": bar.checksum,
                        "evidence_sha256": "e" * 64,
                    }
                    if bar_is_imputed(bar)
                    else {
                        "source_kind": "OBSERVED",
                        "event_id": bar.event_id,
                        "record_sha256": bar.checksum,
                    }
                )
                for bar in plan.appended_bars
            )
            empty = canonical_sha256(
                {
                    "schema_version": BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION,
                    "revision": 0,
                    "source_count": 0,
                }
            )
            lineage_material: dict[str, object] = {
                "schema_version": BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION,
                "previous_lineage_sha256": empty,
                "previous_bar_batch_sha256": None,
                "run_id": "v3-head-run",
                "session_date": SESSION_DATE.isoformat(),
                "session_checksum": SESSION.checksum,
                "calendar_sha256": "d" * 64,
                "specification_sha256": SPECIFICATION_SHA256,
                "manifest_byte_sha256": MANIFEST_BYTE_SHA256,
                "risk_policy_sha256": RISK_POLICY_SHA256,
                "strategy_id": LINEAGE.strategy_id,
                "strategy_version": "1.0.0",
                "model_id": LINEAGE.model_id,
                "symbol": "SPY",
                "feed": "iex",
                "buffer_relative_path": "buffers/session.sqlite3",
                "revision": 1,
                "base_bar_count": 0,
                "replacements": (),
                "appended_sources": appended,
                "result_bar_count": 7,
            }
            first_lineage = canonical_sha256(lineage_material)
            first = buffer.compare_and_swap_bar_evidence_head_v3(
                run_id="v3-head-run",
                symbol="SPY",
                expected_revision=0,
                expected_head_sha256=None,
                head_sha256="a" * 64,
                state_lineage_sha256=first_lineage,
                observed_rowid_cursor=plan.observed_rowid_cursor,
                replacements=(),
                appended_sources=appended,
                observed_bar_count=6,
                imputed_bar_count=1,
                maximum_consecutive_imputed_bars=1,
                lineage_material=lineage_material,
            )
            self.assertIsNone(first.state)

            bar_four = make_bar(4)
            buffer.ingest_bar(bar_four)
            repaired = tuple(make_bar(index) for index in range(7))
            repair_plan = buffer.plan_bar_evidence_delta_v3(
                run_id="v3-head-run",
                symbol="SPY",
                prior_head=first,
                bars=repaired,
            )
            self.assertEqual(
                (4,),
                tuple(replacement.index for replacement in repair_plan.replacements),
            )
            replacement_source = {
                "source_kind": "OBSERVED",
                "event_id": bar_four.event_id,
                "record_sha256": bar_four.checksum,
            }
            replacements = (
                {
                    "index": 4,
                    "prior_source_sha256": (
                        repair_plan.replacements[0].prior_source_sha256
                    ),
                    "new_source": replacement_source,
                },
            )
            successor_material = {
                **lineage_material,
                "previous_lineage_sha256": first_lineage,
                "previous_bar_batch_sha256": first.head_sha256,
                "revision": 2,
                "base_bar_count": 7,
                "replacements": replacements,
                "appended_sources": (),
            }
            second_lineage = canonical_sha256(successor_material)
            second = buffer.compare_and_swap_bar_evidence_head_v3(
                run_id="v3-head-run",
                symbol="SPY",
                expected_revision=1,
                expected_head_sha256=first.head_sha256,
                head_sha256="b" * 64,
                state_lineage_sha256=second_lineage,
                observed_rowid_cursor=repair_plan.observed_rowid_cursor,
                replacements=replacements,
                appended_sources=(),
                observed_bar_count=7,
                imputed_bar_count=0,
                maximum_consecutive_imputed_bars=0,
                lineage_material=successor_material,
            )
            unchanged = buffer.plan_bar_evidence_delta_v3(
                run_id="v3-head-run",
                symbol="SPY",
                prior_head=second,
                bars=repaired,
            )
            self.assertTrue(unchanged.unchanged)
            buffer.ingest_bar(make_bar(9))
            unchanged_before_future_cutoff = buffer.plan_bar_evidence_delta_v3(
                run_id="v3-head-run",
                symbol="SPY",
                prior_head=second,
                bars=repaired,
            )
            self.assertTrue(unchanged_before_future_cutoff.unchanged)
            self.assertEqual(
                second.observed_rowid_cursor,
                unchanged_before_future_cutoff.observed_rowid_cursor,
            )
            terminal = buffer.bar_evidence_heads_v3(run_id="v3-head-run")
            self.assertEqual(7, len(terminal[0].state or ()))
            buffer.close()

            reopened = PersistentIexEventBuffer(
                path,
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            reopened_head = reopened.load_bar_evidence_head_v3(
                run_id="v3-head-run",
                symbol="SPY",
            )
            self.assertEqual(second, reopened_head)
            reopened_unchanged = reopened.plan_bar_evidence_delta_v3(
                run_id="v3-head-run",
                symbol="SPY",
                prior_head=reopened_head,
                bars=repaired,
            )
            self.assertTrue(reopened_unchanged.unchanged)
            reopened.close()

    def test_v3_observed_cursor_index_rejects_restart_tamper(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=3))
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "session.sqlite3"
            buffer = PersistentIexEventBuffer(
                path,
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            buffer.ingest_bar(make_bar(0))
            buffer.ingest_bar(make_bar(1))
            buffer.close()

            connection = sqlite3.connect(path)
            try:
                connection.execute(
                    "UPDATE bar_observed_cursors_v3 "
                    "SET cursor_record_sha256=? WHERE cutoff_start_at=?",
                    (
                        "f" * 64,
                        make_bar(1).start_at.isoformat().replace("+00:00", "Z"),
                    ),
                )
                connection.commit()
            finally:
                connection.close()

            with self.assertRaisesRegex(
                SessionMarketConflict,
                "observed cursor index integrity differs",
            ):
                PersistentIexEventBuffer(
                    path,
                    symbols=("SPY",),
                    lineage=LINEAGE,
                    clock=clock,
                )

    def test_bar_evidence_head_cas_is_bounded_canonical_and_restart_safe(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=3))
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "session.sqlite3"
            buffer = PersistentIexEventBuffer(
                path,
                symbols=("SPY", "QQQ"),
                lineage=LINEAGE,
                clock=clock,
            )
            observed = BarEvidenceSource(
                source_kind="OBSERVED",
                event_id="bar-SPY-0",
                record_sha256="1" * 64,
            )
            first_state = (observed,)
            first_sources = tuple(item.material() for item in first_state)
            first = buffer.compare_and_swap_bar_evidence_head(
                run_id="head-run",
                symbol="SPY",
                expected_revision=0,
                expected_head_sha256=None,
                head_sha256="a" * 64,
                state_count=1,
                state_lineage_sha256=bar_evidence_state_lineage(first_sources),
                state=first_state,
            )
            self.assertEqual(1, first.revision)
            self.assertEqual(first_sources, first.state)
            self.assertEqual(
                first, buffer.load_bar_evidence_head(run_id="head-run", symbol="SPY")
            )

            derived = BarEvidenceSource(
                source_kind="DERIVED",
                event_id="imputed-SPY-1",
                record_sha256="2" * 64,
                evidence_sha256="3" * 64,
            )
            second_state = (observed, derived)
            second_sources = tuple(item.material() for item in second_state)
            second = buffer.compare_and_swap_bar_evidence_head(
                run_id="head-run",
                symbol="SPY",
                expected_revision=1,
                expected_head_sha256=first.head_sha256,
                head_sha256="b" * 64,
                state_count=2,
                state_lineage_sha256=bar_evidence_state_lineage(second_sources),
                state=second_state,
            )
            self.assertEqual(2, second.revision)
            with self.assertRaisesRegex(SessionMarketConflict, "predecessor"):
                buffer.compare_and_swap_bar_evidence_head(
                    run_id="head-run",
                    symbol="SPY",
                    expected_revision=1,
                    expected_head_sha256=first.head_sha256,
                    head_sha256="c" * 64,
                    state_count=2,
                    state_lineage_sha256=bar_evidence_state_lineage(second_sources),
                    state=second_state,
                )
            self.assertEqual((second,), buffer.bar_evidence_heads(run_id="head-run"))
            buffer.close()

            reopened = PersistentIexEventBuffer(
                path,
                symbols=("SPY", "QQQ"),
                lineage=LINEAGE,
                clock=clock,
            )
            self.assertEqual(
                second, reopened.load_bar_evidence_head(run_id="head-run", symbol="SPY")
            )
            with self.assertRaisesRegex(ValueError, "500 sources"):
                reopened.compare_and_swap_bar_evidence_head(
                    run_id="head-run",
                    symbol="QQQ",
                    expected_revision=0,
                    expected_head_sha256=None,
                    head_sha256="d" * 64,
                    state_count=501,
                    state_lineage_sha256="e" * 64,
                    state=tuple(
                        {
                            "source_kind": "OBSERVED",
                            "event_id": f"event-{index}",
                            "record_sha256": "f" * 64,
                        }
                        for index in range(501)
                    ),
                )
            reopened.close()

    def test_bar_evidence_head_rejects_tampered_canonical_state_on_read(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=3))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            source = BarEvidenceSource(
                source_kind="OBSERVED",
                event_id="bar-SPY-0",
                record_sha256="1" * 64,
            )
            buffer.compare_and_swap_bar_evidence_head(
                run_id="tamper-run",
                symbol="SPY",
                expected_revision=0,
                expected_head_sha256=None,
                head_sha256="a" * 64,
                state_count=1,
                state_lineage_sha256=bar_evidence_state_lineage((source.material(),)),
                state=(source,),
            )
            with buffer._connection:  # noqa: SLF001
                buffer._connection.execute(  # noqa: SLF001
                    "UPDATE bar_evidence_heads SET state_count=0"
                )
            with self.assertRaisesRegex(SessionMarketConflict, "head is invalid"):
                buffer.load_bar_evidence_head(run_id="tamper-run", symbol="SPY")
            buffer.close()

    def test_exact_bar_reference_rehashes_ordered_retained_rows(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=3))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            bars = (make_bar(0), make_bar(1))
            for bar in bars:
                buffer.ingest_bar(bar)

            reference = buffer.exact_bar_reference("SPY", bars)
            material = {
                key: value
                for key, value in reference.items()
                if key != "reference_sha256"
            }
            self.assertEqual(
                "persistent_iex_bar_reference_v1", reference["schema_version"]
            )
            self.assertEqual(SESSION_DATE.isoformat(), reference["session_date"])
            self.assertEqual(SESSION.checksum, reference["session_checksum"])
            self.assertEqual(
                tuple(bar.event_id for bar in bars), reference["event_ids"]
            )
            self.assertEqual(
                tuple(bar.checksum for bar in bars),
                reference["record_sha256s"],
            )
            self.assertEqual(canonical_sha256(material), reference["reference_sha256"])

            with self.assertRaisesRegex(SessionMarketConflict, "order"):
                buffer.exact_bar_reference("SPY", tuple(reversed(bars)))
            with self.assertRaisesRegex(SessionMarketConflict, "differs"):
                buffer.exact_bar_reference(
                    "SPY",
                    (bars[0], replace(bars[1], close=Decimal("100.6"))),
                )
            buffer.close()

    def test_multi_symbol_cache_is_bounded_deduplicated_and_persistent(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=1))
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "session.sqlite3"
            buffer = PersistentIexEventBuffer(
                path,
                symbols=("SPY", "QQQ"),
                lineage=LINEAGE,
                max_quotes_per_symbol=2,
                clock=clock,
            )
            spy_quotes = tuple(make_quote(index, symbol="SPY") for index in range(3))
            for quote in spy_quotes:
                self.assertIs(IngestDisposition.INSERTED, buffer.ingest_quote(quote))
            qqq_quote = make_quote(0, symbol="QQQ")
            buffer.ingest_quote(qqq_quote)
            self.assertIs(
                IngestDisposition.DUPLICATE,
                buffer.ingest_quote(spy_quotes[-1]),
            )

            evidence = buffer.evidence(as_of_utc=clock())
            self.assertEqual(3, evidence.retained_quote_count)
            self.assertEqual(1, evidence.duplicate_quote_count)
            self.assertEqual(1, evidence.evicted_quote_count)
            self.assertEqual(
                spy_quotes[-1], buffer.latest_quote("SPY", as_of_utc=clock())
            )
            snapshot = evidence.snapshot_sha256
            buffer.close()

            with self.assertRaisesRegex(SessionMarketConflict, "scope differs"):
                PersistentIexEventBuffer(
                    path,
                    symbols=("SPY", "QQQ"),
                    lineage=replace(LINEAGE, manifest_byte_sha256="d" * 64),
                    max_quotes_per_symbol=2,
                    clock=clock,
                )

            reopened = PersistentIexEventBuffer(
                path,
                symbols=("SPY", "QQQ"),
                lineage=LINEAGE,
                max_quotes_per_symbol=2,
                clock=clock,
            )
            self.assertEqual(
                snapshot,
                reopened.evidence(as_of_utc=clock()).snapshot_sha256,
            )
            reopened.close()

    def test_conflicting_identity_and_non_iex_feed_fail_closed(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=1))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            original = make_quote(1)
            buffer.ingest_quote(original)
            with self.assertRaises(SessionMarketConflict):
                buffer.ingest_quote(replace(original, ask=Decimal("100.20")))
            with self.assertRaisesRegex(ValueError, "IEX only"):
                buffer.ingest_quote(replace(make_quote(2), feed=Feed.SIP))
            buffer.close()

    def test_distinct_provider_quotes_can_share_a_python_microsecond(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=1))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            first = replace(make_quote(1), event_id="raw-nanosecond-1", sequence=10)
            second = replace(make_quote(1), event_id="raw-nanosecond-2", sequence=11)

            buffer.ingest_quote(first)
            buffer.ingest_quote(second)

            self.assertEqual(2, buffer.evidence(as_of_utc=clock()).retained_quote_count)
            self.assertEqual(second, buffer.latest_quote("SPY", as_of_utc=clock()))
            buffer.close()

    def test_temporal_gap_is_durable_and_resolves_when_missing_bar_arrives(
        self,
    ) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=3, seconds=2))
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "session.sqlite3"
            buffer = PersistentIexEventBuffer(
                path, symbols=("SPY",), lineage=LINEAGE, clock=clock
            )
            buffer.ingest_bar(make_bar(0))
            buffer.ingest_bar(make_bar(2))
            gaps = buffer.open_gaps(symbol="SPY", event_type="bar")
            self.assertEqual(1, len(gaps))
            self.assertEqual(OPEN + timedelta(minutes=1), gaps[0].start_at_utc)

            market = FakeMarketDataRest(bars=tuple(make_bar(i) for i in range(3)))
            source = make_source(buffer, clock, market)
            bars = source.closed_bars(
                "SPY", session=SESSION, as_of_utc=clock(), run_id="test_run"
            )

            self.assertEqual((0, 1, 2), tuple(bar.sequence for bar in bars))
            self.assertEqual(OPEN + timedelta(minutes=1), market.bar_calls[0][1])
            self.assertEqual((), buffer.open_gaps(symbol="SPY", event_type="bar"))
            self.assertEqual(1, source.evidence().resolved_gap_count)
            batch = buffer.last_batch()
            self.assertIsNotNone(batch)
            assert batch is not None
            self.assertIs(RestBatchStatus.COMPLETED, batch.status)
            round_tripped = buffer.last_batch()
            assert round_tripped is not None
            self.assertEqual(batch.checksum, round_tripped.checksum)
            buffer.close()

    def test_cross_transport_bar_identity_uses_semantic_market_values(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            streamed = make_bar(0)
            rest_copy = replace(
                streamed,
                event_id="rest-transport-id",
                available_at=streamed.available_at + timedelta(seconds=10),
                sequence=None,
            )

            self.assertIs(IngestDisposition.INSERTED, buffer.ingest_bar(streamed))
            self.assertIs(
                IngestDisposition.DUPLICATE,
                buffer.ingest_bar(rest_copy, origin="rest_backfill"),
            )
            with self.assertRaisesRegex(SessionMarketConflict, "semantic"):
                buffer.ingest_bar(
                    replace(
                        rest_copy,
                        close=Decimal("100.6"),
                    ),
                    origin="rest_backfill",
                )
            buffer.close()

    def test_cross_transport_decimal_scale_preserves_first_observation(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2))
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "session.sqlite3"
            buffer = PersistentIexEventBuffer(
                path,
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            first = replace(
                make_bar(0),
                open=Decimal("340.0"),
                high=Decimal("341.0"),
                low=Decimal("339.0"),
                close=Decimal("340.5"),
                volume=Decimal("1000.0"),
            )
            scale_only_copy = replace(
                first,
                event_id="rest-scale-only-copy",
                available_at=first.available_at + timedelta(seconds=10),
                open=Decimal("340"),
                high=Decimal("341"),
                low=Decimal("339"),
                close=Decimal("340.50"),
                volume=Decimal("1000"),
                sequence=None,
            )

            self.assertIs(IngestDisposition.INSERTED, buffer.ingest_bar(first))
            stored_before = buffer._connection.execute(  # noqa: SLF001
                "SELECT event_id,record_sha256,semantic_sha256 FROM bars"
            ).fetchone()
            assert stored_before is not None

            self.assertIs(
                IngestDisposition.DUPLICATE,
                buffer.ingest_bar(scale_only_copy, origin="rest_backfill"),
            )
            stored_after = buffer._connection.execute(  # noqa: SLF001
                "SELECT event_id,record_sha256,semantic_sha256 FROM bars"
            ).fetchone()
            assert stored_after is not None
            self.assertEqual(tuple(stored_before), tuple(stored_after))
            self.assertEqual(first.event_id, stored_after["event_id"])
            self.assertEqual(first.checksum, stored_after["record_sha256"])

            with self.assertRaisesRegex(SessionMarketConflict, "semantic"):
                buffer.ingest_bar(
                    replace(scale_only_copy, high=Decimal("341.01")),
                    origin="rest_backfill",
                )
            with self.assertRaisesRegex(SessionMarketConflict, "semantic"):
                buffer.ingest_bar(
                    replace(
                        scale_only_copy,
                        event_id=first.event_id,
                        start_at=scale_only_copy.start_at + timedelta(seconds=1),
                    ),
                    origin="rest_backfill",
                )
            with self.assertRaisesRegex(ValueError, "IEX only"):
                buffer.ingest_bar(replace(scale_only_copy, feed=Feed.SIP))
            buffer.close()

    def test_bootstrap_accepts_stream_rest_decimal_scale_duplicate(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            streamed = replace(
                make_bar(0),
                open=Decimal("340.0"),
                high=Decimal("341.0"),
                low=Decimal("339.0"),
                close=Decimal("340.5"),
            )
            rest_copy = replace(
                streamed,
                event_id="rest-bootstrap-scale-copy",
                available_at=streamed.available_at + timedelta(seconds=10),
                open=Decimal("340"),
                sequence=None,
            )

            class ConcurrentStreamMarketDataRest(FakeMarketDataRest):
                def historical_bar_batch(
                    self,
                    symbol: str,
                    *,
                    start_at_utc: datetime,
                    end_at_utc: datetime,
                    **_kwargs: Any,
                ) -> EventBatch:
                    self.bar_calls.append((symbol, start_at_utc, end_at_utc))
                    buffer.ingest_bar(streamed)
                    return self._batch((rest_copy,), "concurrent-stream-rest-bars")

            source = make_source(
                buffer,
                clock,
                ConcurrentStreamMarketDataRest(),
            )

            batch = source.bootstrap(
                session=SESSION,
                run_id="scale_duplicate_bootstrap",
                deadline_at_utc=clock() + timedelta(seconds=10),
            )

            self.assertIs(RestBatchStatus.COMPLETED, batch.status)
            self.assertEqual(0, batch.inserted_bars)
            self.assertEqual(1, batch.duplicate_bars)
            retained = buffer.bars("SPY", as_of_utc=clock())
            self.assertEqual(
                (streamed.event_id,), tuple(bar.event_id for bar in retained)
            )
            self.assertEqual(streamed.checksum, retained[0].checksum)
            buffer.close()

    def test_bar_arrival_grace_is_half_open_at_minute_boundary(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            buffer.ingest_bar(make_bar(0))
            buffer.ingest_bar(make_bar(1))
            source = make_source(buffer, clock, FakeMarketDataRest())

            inside_grace = source.closed_bars(
                "SPY", session=SESSION, as_of_utc=clock(), run_id="grace_run"
            )
            clock.value = OPEN + timedelta(minutes=2, seconds=2)
            exact_expiry = source.closed_bars(
                "SPY", session=SESSION, as_of_utc=clock(), run_id="grace_run"
            )

            self.assertEqual((make_bar(0),), inside_grace)
            self.assertEqual((make_bar(0), make_bar(1)), exact_expiry)
            buffer.close()


class StreamFirstSessionDataSourceTests(unittest.TestCase):
    def test_rest_bars_are_re_read_at_the_post_fetch_causal_observation_time(
        self,
    ) -> None:
        """REST receipts arrive after the scan clock and must not be backdated."""

        requested_at = OPEN + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            market = PostFetchAvailabilityMarketDataRest(
                clock=clock,
                bars=tuple(make_bar(index) for index in range(32)),
            )
            source = make_source(buffer, clock, market)

            bars = source.closed_bars(
                "SPY",
                session=SESSION,
                as_of_utc=requested_at,
                run_id="post_fetch_causality",
            )

            self.assertEqual(tuple(range(32)), tuple(bar.sequence for bar in bars))
            self.assertGreater(clock(), requested_at)
            self.assertEqual(1, len(market.bar_calls))
            self.assertEqual(32, buffer.evidence(as_of_utc=clock()).retained_bar_count)
            buffer.close()

    def test_rest_batch_fails_closed_when_completion_clock_regresses(self) -> None:
        requested_at = OPEN + timedelta(minutes=1, seconds=2)
        post_fetch = requested_at + timedelta(milliseconds=3)
        regressed = requested_at - timedelta(seconds=1)
        clock = ScriptedClock(regressed)
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            delayed = replace(make_bar(0), available_at=post_fetch)
            source = make_source(
                buffer,
                clock,
                FakeMarketDataRest(bars=(delayed,)),
            )
            clock.set_script(
                requested_at,  # incremental-repair deadline anchor
                requested_at,  # batch start
                post_fetch,  # buffer ingestion
                post_fetch,  # gap refresh
                regressed,  # batch completion wall-clock sample
            )

            with self.assertRaisesRegex(
                SessionMarketStreamError,
                "incremental_backfill failed",
            ):
                source.closed_bars(
                    "SPY",
                    session=SESSION,
                    as_of_utc=requested_at,
                    run_id="regressing_clock_repair",
                )

            batch = buffer.last_batch()
            self.assertIsNotNone(batch)
            assert batch is not None
            self.assertIs(RestBatchStatus.FAILED, batch.status)
            self.assertEqual("SessionMarketStreamError", batch.error_code)
            self.assertEqual(requested_at, batch.completed_at_utc)
            self.assertEqual(regressed, clock())
            self.assertFalse(hasattr(source, "submit_order"))
            self.assertFalse(hasattr(source, "cancel_order"))
            buffer.close()

    def test_rest_repair_rejects_malformed_and_far_future_availability(self) -> None:
        requested_at = OPEN + timedelta(minutes=1, seconds=2)
        with self.assertRaises(TimestampIntegrityError):
            replace(
                make_bar(0),
                available_at=OPEN + timedelta(seconds=59),
            )

        clock = MutableClock(requested_at)
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            future = replace(
                make_bar(0),
                available_at=requested_at + timedelta(hours=1),
            )
            source = make_source(
                buffer,
                clock,
                FakeMarketDataRest(bars=(future,)),
            )

            with self.assertRaises(SessionMarketStreamError):
                source.closed_bars(
                    "SPY",
                    session=SESSION,
                    as_of_utc=requested_at,
                    run_id="future_availability_repair",
                )
            batch = buffer.last_batch()
            self.assertIsNotNone(batch)
            assert batch is not None
            self.assertIs(RestBatchStatus.FAILED, batch.status)
            self.assertFalse(hasattr(source, "submit_order"))
            self.assertFalse(hasattr(source, "cancel_order"))
            buffer.close()

    def test_fresh_stream_quote_wins_then_stale_cache_uses_rest_fallback(self) -> None:
        clock = MutableClock(OPEN + timedelta(seconds=20))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            stream_quote = make_quote(18)
            fallback_quote = make_quote(30)
            market = FakeMarketDataRest(latest=fallback_quote)
            source = make_source(buffer, clock, market)
            asyncio.run(source.on_stream_quote(stream_quote))

            self.assertEqual(
                stream_quote,
                source.latest_quote(
                    "SPY", deadline_at_utc=clock() + timedelta(seconds=10)
                ),
            )
            self.assertEqual([], market.latest_calls)

            clock.value = OPEN + timedelta(seconds=30)
            self.assertEqual(
                fallback_quote,
                source.latest_quote(
                    "SPY", deadline_at_utc=clock() + timedelta(seconds=10)
                ),
            )
            self.assertEqual(["SPY"], market.latest_calls)
            buffer.close()

    def test_stale_rest_fallback_is_rejected(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=1))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            market = FakeMarketDataRest(latest=make_quote(1))
            source = make_source(buffer, clock, market)
            with self.assertRaises(StaleDataError):
                source.latest_quote(
                    "SPY", deadline_at_utc=clock() + timedelta(seconds=10)
                )
            buffer.close()

    def test_bootstrap_records_reconnects_and_round_trips_batch_evidence(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=2))
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "session.sqlite3"
            buffer = PersistentIexEventBuffer(
                path, symbols=("SPY",), lineage=LINEAGE, clock=clock
            )
            market = FakeMarketDataRest(
                bars=(make_bar(0), make_bar(1)),
                quotes=(make_quote(110), make_quote(115)),
            )
            calendar = FakeCalendarRest()
            source = make_source(buffer, clock, market, calendar)

            source.note_stream_connected()
            clock.value += timedelta(seconds=1)
            source.note_stream_disconnected("test_disconnect")
            clock.value += timedelta(seconds=1)
            source.note_stream_connected()
            observed_calendar = source.calendar(
                SESSION_DATE,
                SESSION_DATE,
                deadline_at_utc=clock() + timedelta(seconds=10),
            )
            self.assertIs(calendar.value, observed_calendar)

            batch = source.bootstrap(
                session=SESSION,
                run_id="bootstrap_run",
                deadline_at_utc=clock() + timedelta(seconds=10),
            )
            self.assertIs(RestBatchStatus.COMPLETED, batch.status)
            self.assertEqual(2, batch.inserted_bars)
            self.assertEqual(2, batch.inserted_quotes)
            round_tripped = buffer.last_batch()
            assert round_tripped is not None
            self.assertEqual(batch.checksum, round_tripped.checksum)
            evidence = source.evidence()
            self.assertEqual(2, evidence.connection_count)
            self.assertEqual(1, evidence.disconnect_count)
            self.assertEqual(1, evidence.reconnect_count)
            self.assertEqual(1, evidence.completed_batch_count)
            buffer.close()

            reopened = PersistentIexEventBuffer(
                path, symbols=("SPY",), lineage=LINEAGE, clock=clock
            )
            reopened_batch = reopened.last_batch()
            assert reopened_batch is not None
            self.assertEqual(batch.checksum, reopened_batch.checksum)
            reopened.close()

    def test_failed_bounded_backfill_persists_failure_evidence(self) -> None:
        clock = MutableClock(OPEN + timedelta(minutes=1))
        with TemporaryDirectory() as temporary:
            buffer = PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
                clock=clock,
            )
            market = FakeMarketDataRest()
            market.fail_bars = True
            source = make_source(buffer, clock, market)

            with self.assertRaises(SessionMarketStreamError):
                source.bootstrap(
                    session=SESSION,
                    run_id="failed_run",
                    deadline_at_utc=clock() + timedelta(seconds=10),
                )
            batch = buffer.last_batch()
            self.assertIsNotNone(batch)
            assert batch is not None
            self.assertIs(RestBatchStatus.FAILED, batch.status)
            self.assertEqual("RuntimeError", batch.error_code)
            self.assertEqual(1, source.evidence().failed_batch_count)
            buffer.close()


if __name__ == "__main__":
    unittest.main()
