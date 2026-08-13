from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import unittest

from alpaca_bot.eod_catalyst_swing import (
    CatalystEvidence,
    DailyObservation,
    StockSessionEvidence,
    advancement_gate,
    counterfactual_entry,
    counterfactual_exit,
    evaluate_session,
    macro_exclusion_shadow_comparison,
    research_due,
)
from alpaca_bot.market_calendar import session_from_eastern


UTC = timezone.utc
SESSION_DATE = date(2026, 8, 13)
HASH = "a" * 64


def _session(*, early: bool = False):
    return session_from_eastern(
        SESSION_DATE,
        close_time=time(13, 0) if early else time(16, 0),
        calendar_version="test-calendar-v1",
        source="TEST_OFFICIAL_EXCHANGE_CALENDAR",
        is_early_close=early,
    )


def _history(session, *, passing: bool = True):
    start = session.session_date - timedelta(days=200)
    records = []
    for index in range(201):
        current = start + timedelta(days=index)
        price = Decimal("60") + Decimal(index) / Decimal(100)
        volume = Decimal("2000000")
        records.append(
            DailyObservation(
                current,
                price,
                price * Decimal("1.02"),
                price * Decimal("0.98"),
                price,
                volume,
                session.close_utc + timedelta(minutes=1),
                f"{index:064x}"[-64:],
            )
        )
    previous = records[-2]
    final_close = previous.close_price * (
        Decimal("1.05") if passing else Decimal("1.01")
    )
    records[-1] = DailyObservation(
        session.session_date,
        previous.close_price,
        final_close * Decimal("1.01"),
        previous.close_price * Decimal("0.99"),
        final_close,
        Decimal("5000000"),
        session.close_utc + timedelta(minutes=1),
        "f" * 64,
    )
    return tuple(records)


def _catalyst(
    *, filing: bool = False, sec: bool = True, adverse=None, corrected="ORIGINAL"
):
    return CatalystEvidence(
        "article_1",
        "PROFESSIONAL_ALPACA_NEWS",
        1,
        90,
        datetime(2026, 8, 13, 18, tzinfo=UTC),
        datetime(2026, 8, 13, 18, tzinfo=UTC),
        datetime(2026, 8, 13, 18, 0, 1, tzinfo=UTC),
        "SEC_FILING" if filing else "EARNINGS",
        corrected,
        filing,
        sec if filing else False,
        datetime(2026, 8, 13, 18, 1, tzinfo=UTC) if filing and sec else None,
        adverse,
        (HASH,),
    )


def _stock(symbol: str, session, **overrides):
    values = {
        "asset_status": "ACTIVE",
        "asset_classification": "US_COMMON_STOCK",
        "exchange": "NASDAQ",
        "tradable": True,
        "symbol_change_status": "CLEAR",
        "corporate_action_status": "CLEAR",
        "history": _history(session),
        "catalysts": (_catalyst(),),
        "sector": "TECHNOLOGY",
        "source_sha256s": ("b" * 64,),
    }
    values.update(overrides)
    return StockSessionEvidence(symbol=symbol, session=session, **values)


class EodCatalystSwingTests(unittest.TestCase):
    def test_calendar_due_boundary_normal_early_close_and_dst(self) -> None:
        regular = _session()
        early = _session(early=True)
        self.assertFalse(
            research_due(regular, regular.close_utc + timedelta(minutes=19, seconds=59))
        )
        self.assertTrue(
            research_due(regular, regular.close_utc + timedelta(minutes=20))
        )
        self.assertTrue(research_due(early, early.close_utc + timedelta(minutes=20)))
        winter = session_from_eastern(
            date(2026, 1, 5),
            calendar_version="winter",
            source="TEST",
        )
        summer = session_from_eastern(
            date(2026, 7, 6),
            calendar_version="summer",
            source="TEST",
        )
        self.assertNotEqual(winter.open_utc.hour, summer.open_utc.hour)

    def test_every_symbol_has_a_denominator_row_and_ranking_is_bounded(self) -> None:
        session = _session()
        observations = [_stock(f"A{index}", session) for index in range(1, 7)]
        result = evaluate_session(
            observations,
            session=session,
            evaluated_at_utc=session.close_utc + timedelta(minutes=20),
        )
        self.assertEqual(len(result.denominator_rows), 6)
        self.assertEqual(len(result.candidates), 5)
        self.assertFalse(result.evidence_capacity_reached)
        self.assertEqual(result.execution_authority["orders_submitted"], 0)
        self.assertEqual(result.authority, "SHADOW_ONLY")

    def test_controls_are_distinct_and_price_only_ignores_only_catalyst(self) -> None:
        session = _session()
        observations = (
            _stock("PRIMARY", session),
            _stock("SECTOR", session, catalysts=()),
            _stock("RANDOM", session, catalysts=(), sector="FINANCIALS"),
        )
        result = evaluate_session(
            observations,
            session=session,
            evaluated_at_utc=session.close_utc + timedelta(minutes=20),
        )
        self.assertEqual(["PRIMARY"], [item.symbol for item in result.candidates])
        self.assertEqual(
            ["PRIMARY", "RANDOM", "SECTOR"], result.controls["price_only_arm"]
        )
        self.assertIn(
            result.controls["matched_random_liquid_stock"], {"RANDOM", "SECTOR"}
        )
        self.assertEqual(
            {"PRIMARY": "SECTOR"}, result.controls["sector_matched_hold"]
        )

    def test_all_filter_and_catalyst_failures_are_retained(self) -> None:
        session = _session()
        result = evaluate_session(
            (
                _stock(
                    "FAIL",
                    session,
                    asset_status="INACTIVE",
                    asset_classification="ETF",
                    exchange="OTC",
                    tradable=False,
                    symbol_change_status="UNRESOLVED",
                    corporate_action_status="UNRESOLVED",
                    history=_history(session, passing=False),
                    catalysts=(
                        _catalyst(filing=True, sec=False, corrected="UNRESOLVED"),
                    ),
                ),
            ),
            session=session,
            evaluated_at_utc=session.close_utc + timedelta(minutes=20),
        )
        row = result.denominator_rows[0]
        self.assertFalse(row.accepted)
        self.assertIn("ASSET_NOT_ACTIVE", row.rejection_reasons)
        self.assertIn("SECURITY_TYPE_NOT_US_COMMON_STOCK", row.rejection_reasons)
        self.assertIn("CATALYST_CORRECTION_UNRESOLVED", row.rejection_reasons)
        self.assertIn("QUALIFIED_CAUSAL_CATALYST_ABSENT", row.rejection_reasons)

    def test_adverse_or_unresolved_article_vetoes_other_positive_news(self) -> None:
        session = _session()
        result = evaluate_session(
            (
                _stock(
                    "VETO",
                    session,
                    catalysts=(
                        _catalyst(),
                        _catalyst(adverse="DILUTION", corrected="UNRESOLVED"),
                    ),
                ),
            ),
            session=session,
            evaluated_at_utc=session.close_utc + timedelta(minutes=20),
        )
        row = result.denominator_rows[0]
        self.assertFalse(row.accepted)
        self.assertIn("CATALYST_VETO_PRESENT", row.rejection_reasons)
        self.assertIn("CATALYST_CORRECTION_UNRESOLVED", row.rejection_reasons)

    def test_entry_spread_and_exit_paths(self) -> None:
        session = _session()
        result = evaluate_session(
            (_stock("ENTRY", session),),
            session=session,
            evaluated_at_utc=session.close_utc + timedelta(minutes=20),
        )
        next_session = session_from_eastern(
            date(2026, 8, 14), calendar_version="next", source="TEST"
        )
        entry = counterfactual_entry(
            candidate=result.candidates[0],
            next_session=next_session,
            quote_event_at_utc=next_session.open_utc + timedelta(minutes=5),
            quote_available_at_utc=next_session.open_utc
            + timedelta(minutes=5, seconds=1),
            bid=Decimal("100"),
            ask=Decimal("100.10"),
            trading_status="ACTIVE_TRADABLE",
            corporate_action_status="CLEAR",
        )
        self.assertTrue(entry["accepted"])
        rejected = counterfactual_entry(
            candidate=result.candidates[0],
            next_session=next_session,
            quote_event_at_utc=next_session.open_utc + timedelta(minutes=5),
            quote_available_at_utc=next_session.open_utc
            + timedelta(minutes=5, seconds=1),
            bid=Decimal("100"),
            ask=Decimal("100.10"),
            trading_status="ACTIVE_TRADABLE",
            corporate_action_status="CLEAR",
            feed="sip",
            quote_fresh=False,
            first_eligible_quote_proven=False,
        )
        self.assertFalse(rejected["accepted"])
        self.assertEqual(
            {
                "ENTRY_FEED_NOT_IEX",
                "ENTRY_QUOTE_NOT_FRESH",
                "FIRST_ELIGIBLE_QUOTE_NOT_PROVEN",
            },
            set(rejected["reason_codes"]),
        )
        bar = DailyObservation(
            next_session.session_date,
            Decimal("100"),
            Decimal("103"),
            Decimal("98"),
            Decimal("102"),
            Decimal("1"),
            next_session.close_utc,
            "d" * 64,
        )
        exit_result = counterfactual_exit(
            entry_price=Decimal("100"), atr20=Decimal("1"), subsequent_sessions=(bar,)
        )
        self.assertEqual(exit_result["exit_reason"], "ONE_ATR_STOP")

    def test_advancement_and_macro_are_fail_closed_shadow_comparisons(self) -> None:
        passed, reasons = advancement_gate(
            chronological_oos_sessions=59,
            chronological_folds=3,
            untouched_final_sessions=20,
            denominator_rows=500,
            closed_primary_trades=50,
            base_expectancy=Decimal("0.1"),
            stressed_expectancy=Decimal("0.1"),
            severe_expectancy=Decimal("0.1"),
            bootstrap_passed=True,
            concentration_passed=True,
            sensitivity_passed=True,
            multiple_testing_passed=True,
            dsr_passed=None,
            pbo_passed=True,
            causal_leakage_count=0,
        )
        self.assertFalse(passed)
        self.assertIn("OOS_SESSIONS_BELOW_60", reasons)
        self.assertIn("DSR_GATE_UNAVAILABLE_OR_FAILED", reasons)
        comparison = macro_exclusion_shadow_comparison(
            decision_at_utc=datetime(2026, 8, 13, 14, 35, tzinfo=UTC),
            authoritative_event_times_utc=(datetime(2026, 8, 13, 14, 30, tzinfo=UTC),),
        )
        self.assertTrue(comparison["within_5_minutes"])
        self.assertTrue(comparison["within_60_minutes"])


if __name__ == "__main__":
    unittest.main()
