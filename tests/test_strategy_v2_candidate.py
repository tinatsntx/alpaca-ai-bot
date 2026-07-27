from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import ast
from pathlib import Path
import unittest

from alpaca_bot.data import MarketBar, MarketQuote
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.replay import BASE
from alpaca_bot.strategy import StrategyContext
from alpaca_bot.strategy_evaluation import evaluate_v2_candidate_arm
from alpaca_bot.strategy_v2_candidate import (
    EDGE_CLAIM,
    EXECUTION_AUTHORITY,
    STRATEGY_ID,
    StrategyV2Config,
    default_strategy_v2,
)
from alpaca_bot.fixture_io import load_replay_fixture


UTC = timezone.utc
OPEN = datetime(2026, 7, 20, 13, 30, tzinfo=UTC)
ROOT = Path(__file__).resolve().parents[1]


def calendar() -> OfficialSessionCalendar:
    session = session_from_eastern(
        date(2026, 7, 20),
        calendar_version="v2_unit_test",
        source="offline_test",
    )
    return OfficialSessionCalendar(
        (session,),
        covered_dates=(date(2026, 7, 20),),
        calendar_name="XNYS",
        calendar_version="v2_unit_test",
        source="offline_test",
    )


def inputs() -> tuple[tuple[MarketBar, ...], MarketQuote]:
    opening = tuple(
        MarketBar(
            event_id=f"bar_open_{index:02d}",
            symbol="SPY",
            start_at=OPEN + timedelta(minutes=index),
            end_at=OPEN + timedelta(minutes=index + 1),
            available_at=OPEN + timedelta(minutes=index + 1),
            open=Decimal("99"),
            high=Decimal("100"),
            low=Decimal("98.5"),
            close=Decimal("99.8"),
            volume=Decimal("1000"),
            feed="iex",
            sequence=index,
        )
        for index in range(30)
    )
    signal = MarketBar(
        event_id="bar_signal",
        symbol="SPY",
        start_at=OPEN + timedelta(minutes=30),
        end_at=OPEN + timedelta(minutes=31),
        available_at=OPEN + timedelta(minutes=31),
        open=Decimal("99.8"),
        high=Decimal("101.2"),
        low=Decimal("99.7"),
        close=Decimal("101"),
        volume=Decimal("3000"),
        feed="iex",
        sequence=30,
    )
    decision_at = OPEN + timedelta(minutes=31, seconds=1)
    quote = MarketQuote(
        event_id="quote_decision",
        symbol="SPY",
        event_at=decision_at - timedelta(milliseconds=100),
        available_at=decision_at,
        bid=Decimal("100.95"),
        ask=Decimal("101.05"),
        bid_size=Decimal("100"),
        ask_size=Decimal("100"),
        feed="iex",
        sequence=0,
    )
    return (*opening, signal), quote


def evaluate(
    *,
    bars: tuple[MarketBar, ...] | None = None,
    quote: MarketQuote | None = None,
):
    default_bars, default_quote = inputs()
    selected_quote = quote or default_quote
    strategy = default_strategy_v2(expected_feed="iex", calendar=calendar())
    return strategy.evaluate(
        context=StrategyContext("run_v2_unit", "corr_v2_unit", "v2_research_model"),
        symbol="SPY",
        bars=default_bars if bars is None else bars,
        quote=selected_quote,
        decision_event_id=selected_quote.event_id,
        decision_event_available_at=selected_quote.available_at,
        as_of_utc=selected_quote.available_at,
    )


class StrategyV2CandidateTests(unittest.TestCase):
    def test_identity_parameters_and_authority_are_fixed(self) -> None:
        config = StrategyV2Config(expected_feed="iex")
        self.assertEqual(STRATEGY_ID, config.strategy_id)
        self.assertEqual(14, config.atr_lookback)
        self.assertEqual(Decimal("1"), config.atr_stop_multiple)
        self.assertEqual(Decimal("2"), config.atr_target_multiple)
        self.assertEqual("RESEARCH_ONLY_NO_ORDER_AUTHORITY", EXECUTION_AUTHORITY)
        self.assertEqual("NO_EDGE_CLAIM", EDGE_CLAIM)

    def test_same_synthetic_session_is_deterministic(self) -> None:
        first = evaluate()
        second = evaluate()
        self.assertEqual(first, second)
        self.assertIsNotNone(first.candidate)
        assert first.candidate is not None
        self.assertEqual(STRATEGY_ID, first.candidate.strategy_id)
        self.assertEqual(Decimal("99.55"), first.candidate.stop_price)
        self.assertEqual(Decimal("104.05"), first.candidate.take_profit)
        self.assertIn("causal_atr_exit_distances", first.candidate.reason_codes)

    def test_anchor_and_atr_do_not_refresh_on_a_later_bar(self) -> None:
        bars, quote = inputs()
        original = evaluate(bars=bars, quote=quote)
        later_bar = MarketBar(
            event_id="bar_later_extreme",
            symbol="SPY",
            start_at=OPEN + timedelta(minutes=31),
            end_at=OPEN + timedelta(minutes=32),
            available_at=OPEN + timedelta(minutes=32),
            open=Decimal("101"),
            high=Decimal("120"),
            low=Decimal("80"),
            close=Decimal("110"),
            volume=Decimal("9000"),
            feed="iex",
            sequence=31,
        )
        later_quote = replace(
            quote,
            event_id="quote_after_later_bar",
            event_at=OPEN + timedelta(minutes=32, seconds=1),
            available_at=OPEN + timedelta(minutes=32, seconds=1),
            sequence=1,
        )
        observed = evaluate(bars=(*bars, later_bar), quote=later_quote)
        self.assertEqual("bar_signal", observed.signal_event_id)
        self.assertIsNotNone(original.candidate)
        self.assertIsNotNone(observed.candidate)
        assert original.candidate is not None and observed.candidate is not None
        self.assertEqual(original.candidate.stable_id, observed.candidate.stable_id)
        self.assertEqual(original.candidate.stop_price, observed.candidate.stop_price)
        self.assertEqual(
            original.candidate.take_profit,
            observed.candidate.take_profit,
        )

    def test_missing_stale_and_late_inputs_are_explicit_no_trade(self) -> None:
        bars, quote = inputs()
        self.assertEqual(("missing_closed_bars",), evaluate(bars=()).reason_codes)
        stale = replace(
            quote,
            event_id="quote_stale",
            event_at=quote.event_at,
            available_at=OPEN + timedelta(minutes=31, seconds=7),
            sequence=1,
        )
        self.assertEqual(("stale_decision_quote",), evaluate(quote=stale).reason_codes)
        late = replace(
            quote,
            event_id="quote_at_expiry",
            event_at=OPEN + timedelta(minutes=36),
            available_at=OPEN + timedelta(minutes=36),
            sequence=2,
        )
        self.assertEqual(("signal_expired",), evaluate(quote=late).reason_codes)
        self.assertIsNone(evaluate(bars=bars[:13], quote=quote).candidate)

    def test_replay_emits_at_most_one_candidate_for_the_symbol_session(self) -> None:
        loaded = load_replay_fixture(ROOT / "tests" / "fixtures" / "replay_session.json")
        replay = evaluate_v2_candidate_arm(loaded, BASE)
        self.assertLessEqual(len(replay.result.candidates), 1)
        self.assertEqual(
            len(replay.identity.opportunity_ids),
            len(set(replay.identity.opportunity_ids)),
        )

    def test_candidate_is_absent_from_executor_and_session_import_graph(self) -> None:
        protected = (
            "alpaca_bot/autonomous_session.py",
            "alpaca_bot/autonomous_canary.py",
            "alpaca_bot/autonomy_runtime.py",
            "alpaca_bot/production_session_engine.py",
            "alpaca_bot/production_session_market_data.py",
            "alpaca_bot/execution.py",
        )
        for relative in protected:
            path = ROOT / relative
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            imports = {
                (node.module or "").rsplit(".", 1)[-1]
                for node in ast.walk(tree)
                if isinstance(node, ast.ImportFrom)
            }
            imports.update(
                alias.name.rsplit(".", 1)[-1]
                for node in ast.walk(tree)
                if isinstance(node, ast.Import)
                for alias in node.names
            )
            self.assertNotIn("strategy_v2_candidate", imports, relative)

    def test_candidate_source_declares_no_order_authority_and_imports_no_authority(self) -> None:
        path = ROOT / "alpaca_bot" / "strategy_v2_candidate.py"
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        declarations = {
            target.id: statement.value.value
            for statement in tree.body
            if isinstance(statement, ast.Assign)
            and isinstance(statement.value, ast.Constant)
            for target in statement.targets
            if isinstance(target, ast.Name)
        }
        self.assertEqual(
            "RESEARCH_ONLY_NO_ORDER_AUTHORITY",
            declarations.get("EXECUTION_AUTHORITY"),
        )
        imports = {
            (node.module or "").rsplit(".", 1)[-1]
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
        }
        self.assertTrue(
            {
                "broker",
                "execution",
                "safety",
                "storage",
                "autonomous_canary",
                "autonomous_session",
                "autonomy_runtime",
                "production_session_engine",
            }.isdisjoint(imports)
        )


if __name__ == "__main__":
    unittest.main()
