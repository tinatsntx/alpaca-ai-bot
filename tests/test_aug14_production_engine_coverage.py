"""Focused regression coverage for the Aug. 14 causal-engine repair."""

from __future__ import annotations

import unittest
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast

from alpaca_bot.data import Feed, TimestampIntegrityError
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.production_session_engine import SanitizedTimestampFailure
from alpaca_bot.strategy import OpeningRangeMomentumStrategy, registered_v1r2_config
from alpaca_bot.timestamp_diagnostics import TimestampFailureStage, TimestampRelation
from tests.test_production_session_engine import (
    CapturingEvidence,
    MutableClock,
    ReceiptStampedSource,
    SESSION,
    make_engine,
)


UTC = timezone.utc


class _TimestampRejectingStrategy:
    """Minimal strategy double that proves timestamp failures are sanitized."""

    config = SimpleNamespace(expected_feed=Feed.IEX)

    def select_qualifying_signal(self, **_kwargs: object) -> object:
        raise TimestampIntegrityError("private strategy timestamp detail")


class Aug14ProductionEngineCoverageTests(unittest.TestCase):
    def test_expired_aug14_signal_never_requests_a_quote(self) -> None:
        session = session_from_eastern(
            date(2026, 8, 14),
            calendar_version="aug14-coverage-regression-v1",
            source="unit_test",
        )
        calendar = OfficialSessionCalendar(
            (session,),
            covered_dates=(session.session_date,),
            calendar_name=session.calendar_name,
            calendar_version=session.calendar_version,
            source=session.source,
        )
        requested_at = datetime(2026, 8, 14, 14, 38, 7, tzinfo=UTC)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        source.bar_count = 68
        source.breakout_indices = {
            "SPY": None,
            "QQQ": None,
            "IWM": 41,
            "DIA": None,
        }
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)
        sessions = cast(Any, engine.sessions)
        sessions.record.session_date = session.session_date.isoformat()
        strategy = OpeningRangeMomentumStrategy(
            registered_v1r2_config(expected_feed=Feed.IEX),
            calendar,
        )

        selections, _ = engine._scan_universe(
            session=session,
            strategy=strategy,
            run_id="causal-production-run",
            now=requested_at,
        )

        signal = selections["IWM"].signal
        assert signal is not None
        self.assertEqual("IWM-bar-41", signal.event_id)
        self.assertEqual([], source.quote_calls)
        self.assertEqual([], sessions.lock_calls)
        admission = next(
            payload
            for kind, payload in evidence.rows
            if kind == "candidate_quote_admission"
        )
        self.assertFalse(admission["quote_request_performed"])
        self.assertEqual(
            "admission_signal_expired_before_quote_request",
            admission["reason_code"],
        )

    def test_quote_observed_at_returns_local_clock_without_a_quote(self) -> None:
        requested_at = datetime(2026, 8, 14, 14, 20, tzinfo=UTC)
        clock = MutableClock(requested_at + timedelta(milliseconds=1))
        engine = make_engine(clock, ReceiptStampedSource(clock), CapturingEvidence())

        observed_at = engine._quote_admission_observed_at(
            quote_requested_at=requested_at,
            quote=None,
        )

        self.assertEqual(clock(), observed_at)

    def test_quote_observed_at_rejects_a_regressing_post_read_clock(self) -> None:
        requested_at = datetime(2026, 8, 14, 14, 20, tzinfo=UTC)
        clock = MutableClock(requested_at - timedelta(microseconds=1))
        engine = make_engine(clock, ReceiptStampedSource(clock), CapturingEvidence())

        with self.assertRaises(SanitizedTimestampFailure) as captured:
            engine._quote_admission_observed_at(
                quote_requested_at=requested_at,
                quote=None,
            )

        self.assertEqual(
            TimestampFailureStage.DECISION_CLOCK,
            captured.exception.stage_code,
        )
        self.assertEqual(
            TimestampRelation.CLOCK_REGRESSED_DURING_READ,
            captured.exception.relation_code,
        )

    def test_invalid_scan_clock_is_sanitized_before_any_market_read(self) -> None:
        clock = MutableClock(SESSION.open_utc + timedelta(minutes=32))
        source = ReceiptStampedSource(clock)
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaises(SanitizedTimestampFailure) as captured:
            engine._scan_universe(
                session=SESSION,
                strategy=cast(OpeningRangeMomentumStrategy, _TimestampRejectingStrategy()),
                run_id="invalid-request-clock",
                now=datetime(2026, 8, 14, 14, 20),
            )

        self.assertEqual([], source.calls)
        self.assertEqual(TimestampFailureStage.REQUEST_CLOCK, captured.exception.stage_code)
        self.assertEqual(
            TimestampRelation.REQUEST_CLOCK_INVALID,
            captured.exception.relation_code,
        )

    def test_strategy_timestamp_failure_is_sanitized_after_causal_read(self) -> None:
        requested_at = SESSION.open_utc + timedelta(minutes=32, seconds=2)
        clock = MutableClock(requested_at)
        source = ReceiptStampedSource(clock)
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaises(SanitizedTimestampFailure) as captured:
            engine._scan_universe(
                session=SESSION,
                strategy=cast(OpeningRangeMomentumStrategy, _TimestampRejectingStrategy()),
                run_id="strategy-timestamp-failure",
                now=requested_at,
            )

        self.assertEqual(4, len(source.calls))
        self.assertEqual([], source.quote_calls)
        self.assertEqual(
            TimestampFailureStage.STRATEGY_EVALUATION,
            captured.exception.stage_code,
        )
        self.assertEqual(
            TimestampRelation.EVALUATION_CLOCK_REJECTED_CLOSED_BAR,
            captured.exception.relation_code,
        )


if __name__ == "__main__":
    unittest.main()
