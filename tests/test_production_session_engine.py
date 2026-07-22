from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any

from alpaca_bot.autonomous_session import (
    FROZEN_UNIVERSE,
    SessionEngineError,
    SessionStatus,
)
from alpaca_bot.broker import FakeBroker
from alpaca_bot.data import DataIntegrityError, Feed, MarketBar
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.production_session_engine import ProductionCausalSessionEngine
from alpaca_bot.strategy import OpeningRangeConfig, OpeningRangeMomentumStrategy
from tests.test_autonomous_session import (
    ACCOUNT_ID,
    MANIFEST_BYTE_SHA256,
    SPECIFICATION_SHA256,
    FakeRiskSnapshotSource,
    FakeSessionData,
    FakeTradeUpdates,
    PersistentFakeStackFactory,
    ready_controller,
)


UTC = timezone.utc
SESSION_DATE = date(2026, 7, 21)
SESSION = session_from_eastern(
    SESSION_DATE,
    calendar_version="production-causal-test-v1",
    source="unit_test",
)
CALENDAR = OfficialSessionCalendar(
    (SESSION,),
    covered_dates=(SESSION_DATE,),
    calendar_name=SESSION.calendar_name,
    calendar_version=SESSION.calendar_version,
    source=SESSION.source,
)


class MutableClock:
    def __init__(self, value: datetime) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value

    def advance(self, duration: timedelta) -> None:
        self.value += duration

    def sleep(self, seconds: float) -> None:
        self.value += timedelta(seconds=seconds)


class ReceiptStampedSource:
    def __init__(self, clock: MutableClock) -> None:
        self.clock = clock
        self.calls: list[tuple[str, datetime]] = []
        self.breakout_index = 30
        self.regress_on_last_read = False
        self.future_availability = False
        self.gap_symbols: set[str] = set()
        self.duplicate_symbols: set[str] = set()

    def closed_bars(
        self,
        symbol: str,
        *,
        session: Any,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]:
        del run_id
        self.calls.append((symbol, as_of_utc))
        self.clock.advance(timedelta(milliseconds=1))
        if self.regress_on_last_read and symbol == FROZEN_UNIVERSE[-1]:
            self.clock.value = as_of_utc - timedelta(milliseconds=1)
        available_at = self.clock()
        if self.future_availability:
            available_at += timedelta(seconds=1)
        bars = []
        for index in range(32):
            start = session.open_utc + timedelta(minutes=index)
            breakout = index == self.breakout_index
            bars.append(
                MarketBar(
                    event_id=f"{symbol}-bar-{index}",
                    symbol=symbol,
                    start_at=start,
                    end_at=start + timedelta(minutes=1),
                    available_at=available_at,
                    open=Decimal("100"),
                    high=Decimal("100.50") if breakout else Decimal("100"),
                    low=Decimal("99.90"),
                    close=Decimal("100.50") if breakout else Decimal("100"),
                    volume=Decimal("1000"),
                    feed=Feed.IEX,
                    sequence=index,
                )
            )
        if symbol in self.gap_symbols:
            bars.pop(10)
        if symbol in self.duplicate_symbols:
            bars[11] = replace(bars[11], event_id=bars[10].event_id)
        return tuple(bars)


class CapturingEvidence:
    def __init__(self) -> None:
        self.rows: list[tuple[str, dict[str, object]]] = []

    def append(self, kind: str, payload: object) -> str:
        assert isinstance(payload, dict)
        self.rows.append((kind, payload))
        return f"evidence-{len(self.rows)}"


class CapturingSessions:
    def __init__(self, run_id: str) -> None:
        self.record = SimpleNamespace(run_id=run_id)
        self.lock_calls: list[dict[str, object]] = []

    def get(self, _session_date: str) -> object:
        return self.record

    def lock_candidate(self, _record: object, **kwargs: object) -> object:
        self.lock_calls.append(kwargs)
        return self.record


class AdvancingSessionData(FakeSessionData):
    def closed_bars(
        self,
        symbol: str,
        *,
        session: Any,
        as_of_utc: datetime,
        run_id: str,
    ) -> tuple[MarketBar, ...]:
        bars = super().closed_bars(
            symbol,
            session=session,
            as_of_utc=as_of_utc,
            run_id=run_id,
        )
        self.clock.advance(timedelta(milliseconds=1))
        return tuple(replace(bar, available_at=self.clock()) for bar in bars)


def make_engine(
    clock: MutableClock,
    source: ReceiptStampedSource,
    evidence: CapturingEvidence,
) -> ProductionCausalSessionEngine:
    engine = object.__new__(ProductionCausalSessionEngine)
    engine._now = clock
    engine.data_source = source
    engine.evidence = evidence
    engine.sessions = CapturingSessions("causal-production-run")
    return engine


def make_strategy() -> OpeningRangeMomentumStrategy:
    return OpeningRangeMomentumStrategy(
        OpeningRangeConfig(expected_feed=Feed.IEX),
        CALENDAR,
        use_context_gates=False,
    )


class ProductionCausalSessionEngineTests(unittest.TestCase):
    def test_rest_receipt_time_is_used_for_immediate_candidate_lock_handoff(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        decision_at = clock()
        self.assertEqual(4, len(source.calls))
        self.assertTrue(all(call[1] == requested_at for call in source.calls))
        self.assertEqual(5, len(hashes))
        self.assertTrue(
            all(
                row[1]["requested_as_of_utc"] == requested_at
                for row in evidence.rows[:4]
            )
        )
        self.assertTrue(
            all(
                row[1]["observed_at_utc"] == decision_at
                for row in evidence.rows[:4]
            )
        )

        self.assertEqual(4, len(source.calls))
        self.assertEqual("SPY-bar-30", selections["SPY"].signal.event_id)
        self.assertEqual(decision_at, selections["SPY"].evaluated_at_utc)
        self.assertEqual(
            decision_at,
            engine.sessions.lock_calls[0]["now_utc"],
        )

    def test_exact_and_crossing_entry_cutoff_never_lock_or_submit(self) -> None:
        for offset in (timedelta(0), -timedelta(milliseconds=1)):
            with self.subTest(offset=offset), TemporaryDirectory() as temporary:
                root = Path(temporary)
                early_close = SESSION.open_utc + timedelta(hours=3, minutes=30)
                cutoff = early_close - timedelta(minutes=5)
                clock = MutableClock(cutoff + offset)
                controller = ready_controller(root / "autonomy.sqlite3", clock)
                broker = FakeBroker(account_id=ACCOUNT_ID, clock=clock)
                data = AdvancingSessionData(clock)
                data.broker = broker
                data.early_close = True
                data.breakouts = {symbol: None for symbol in FROZEN_UNIVERSE}
                data.breakouts["SPY"] = 204
                risk = FakeRiskSnapshotSource(clock, broker)
                factory = PersistentFakeStackFactory(
                    clock=clock,
                    controller=controller,
                    root=root,
                    broker=broker,
                )
                try:
                    engine = ProductionCausalSessionEngine(
                        state_root=root,
                        controller=controller,
                        data_source=data,
                        risk_snapshot_source=risk,
                        stack_factory=factory,
                        trade_updates=FakeTradeUpdates(clock, broker),
                        specification_sha256=SPECIFICATION_SHA256,
                        manifest_byte_sha256=MANIFEST_BYTE_SHA256,
                        now=clock,
                        sleeper=clock.sleep,
                    )

                    result = engine.run()

                    self.assertEqual(SessionStatus.NO_TRADE, result.status)
                    self.assertEqual([], broker.submission_history)
                    record = engine.sessions.get(SESSION_DATE.isoformat())
                    self.assertIsNotNone(record)
                    self.assertIsNone(record.selected_symbol)
                finally:
                    factory.close()

    def test_post_read_clock_regression_fails_closed(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.regress_on_last_read = True
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaisesRegex(SessionEngineError, "clock regressed"):
            engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="regressing-clock-run",
                now=requested_at,
            )

    def test_bar_unavailable_at_post_read_clock_fails_closed(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.future_availability = True
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaisesRegex(SessionEngineError, "data unavailable"):
            engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="future-availability-run",
                now=requested_at,
            )

    def test_one_symbol_bar_gap_is_explicit_no_trade_not_universe_failure(
        self,
    ) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.gap_symbols.add("DIA")
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertEqual("SPY-bar-30", selections["SPY"].signal.event_id)
        self.assertIsNone(selections["DIA"].signal)
        self.assertEqual("bar_gap_no_trade", selections["DIA"].reason_code)
        self.assertEqual("SPY", engine.sessions.lock_calls[0]["symbol"])
        self.assertEqual(6, len(hashes))
        gap_rows = [row for row in evidence.rows if row[0] == "symbol_data_no_trade"]
        self.assertEqual(1, len(gap_rows))
        self.assertEqual("DIA", gap_rows[0][1]["symbol"])
        self.assertEqual("bar_gap_no_trade", gap_rows[0][1]["reason_code"])
        self.assertEqual("evidence-4", gap_rows[0][1]["bar_batch_sha256"])

    def test_gapped_tie_break_winner_cannot_hide_clean_candidate(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.gap_symbols.add("SPY")
        engine = make_engine(clock, source, CapturingEvidence())

        selections, _hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertIsNone(selections["SPY"].signal)
        self.assertEqual("bar_gap_no_trade", selections["SPY"].reason_code)
        self.assertEqual("QQQ", engine.sessions.lock_calls[0]["symbol"])

    def test_all_gapped_symbols_produce_no_candidates_or_broker_stack(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.gap_symbols.update(FROZEN_UNIVERSE)
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)

        selections, hashes = engine._scan_universe(
            session=SESSION,
            strategy=make_strategy(),
            run_id="causal-production-run",
            now=requested_at,
        )

        self.assertTrue(all(item.signal is None for item in selections.values()))
        self.assertTrue(
            all(item.reason_code == "bar_gap_no_trade" for item in selections.values())
        )
        self.assertEqual([], engine.sessions.lock_calls)
        self.assertEqual(8, len(hashes))

    def test_duplicate_events_remain_global_data_integrity_failure(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.duplicate_symbols.add("QQQ")
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaisesRegex(DataIntegrityError, "duplicate bar events"):
            engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="causal-production-run",
                now=requested_at,
            )


if __name__ == "__main__":
    unittest.main()
