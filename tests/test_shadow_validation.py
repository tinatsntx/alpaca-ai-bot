from __future__ import annotations

import ast
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot.data import EventEnvelope, canonical_sha256
from alpaca_bot.live_shadow import BoundedRestShadowSource, LiveShadowSession
from alpaca_bot.market_data_adapter import AlpacaEventContext
from alpaca_bot.replay import ReplayRiskSnapshot
from alpaca_bot.safety import AccountEnrollmentManager, ArmTokenService, FixedRiskEngine
from alpaca_bot.shadow_evidence import (
    ConservativeShadowAssumptions,
    HypotheticalDisposition,
    ShadowConfidenceStatus,
    ShadowDecisionJournal,
    ShadowEventCheckpoint,
    ShadowEvidenceError,
    ShadowSignal,
    score_shadow_round_trip,
)
from alpaca_bot.storage import CoreStore
from alpaca_bot.strategy import OpeningRangeMomentumStrategy, StrategyContext
from tests.test_live_shadow import (
    HASH_A,
    HASH_B,
    OPEN,
    RUN_ID,
    _bar_events,
    _event,
    _quote,
)
from tests.test_replay_strategy import config, official_calendar


UTC = timezone.utc
DEADLINE = OPEN + timedelta(minutes=45)
TOKEN = "shadow_validation_counterfactual_token"


def _run_shadow(
    events,
    *,
    event_checkpoint: ShadowEventCheckpoint | None = None,
    decision_journal: ShadowDecisionJournal | None = None,
):
    snapshot = ReplayRiskSnapshot()
    runtime_config = snapshot.runtime_config("iex")
    issued = OPEN - timedelta(minutes=1)
    with CoreStore(":memory:") as store:
        binding = store.enroll_account(
            snapshot.account_id,
            dedicated=True,
            enrollment_process_nonce="shadow_validation_enrollment",
            enrolled_at_utc=issued,
        )
        store.store_arm_token(
            TOKEN,
            run_id=RUN_ID,
            account_hash=binding.account_hash,
            profile=snapshot.profile.value,
            issued_at_utc=issued,
            expires_at_utc=DEADLINE,
        )
        enrollment = AccountEnrollmentManager(
            store, process_nonce="shadow_validation_runtime"
        )
        risk_engine = FixedRiskEngine(
            runtime_config,
            store,
            ArmTokenService(store, enrollment, clock=lambda: issued),
            enrollment,
        )

        def risk_context_factory(candidate, quote, now, run_deadline, state):
            base = snapshot.risk_context(
                config=runtime_config,
                run_id=RUN_ID,
                now_utc=now,
                run_deadline_at_utc=run_deadline,
                quote=quote,
                market_open=True,
                regular_hours=True,
                current_gross_notional=state.current_gross_notional,
                current_positions=state.current_positions,
                submissions_today=state.counterfactual_order_plans_today,
            )
            return replace(base, owned_quantity=state.owned_quantity)

        return LiveShadowSession(
            strategy=OpeningRangeMomentumStrategy(config(), official_calendar()),
            strategy_context=StrategyContext(
                RUN_ID, "corr_shadow_validation", "CONTEXT_GATED_ORB_FROZEN_V1"
            ),
            risk_engine=risk_engine,
            risk_context_factory=risk_context_factory,
            arm_token=TOKEN,
            symbol="SPY",
            expected_feed="iex",
            deadline_at_utc=DEADLINE,
            clock=lambda: OPEN + timedelta(minutes=32),
            event_checkpoint=event_checkpoint,
            decision_journal=decision_journal,
        ).run(events)


def _lifecycle_events():
    return [
        *_bar_events(),
        _quote(
            "quote_entry",
            OPEN + timedelta(minutes=31, seconds=1),
            "100.95",
            "101.05",
            0,
        ),
        _quote(
            "quote_stop",
            OPEN + timedelta(minutes=31, seconds=2),
            "100.60",
            "100.61",
            1,
        ),
    ]


def _continuation_bar(
    index: int,
    *,
    close: Decimal = Decimal("101"),
    volume: Decimal = Decimal("1000"),
) -> EventEnvelope:
    start = OPEN + timedelta(minutes=index)
    end = start + timedelta(minutes=1)
    return _event(
        f"bar_{index}",
        "bar",
        start,
        end,
        {
            "symbol": "SPY",
            "start_at": start,
            "end_at": end,
            "open": Decimal("101"),
            "high": max(Decimal("101.2"), close),
            "low": Decimal("100.8"),
            "close": close,
            "volume": volume,
            "feed": "iex",
        },
        index,
    )


class ShadowDecisionEvidenceTests(unittest.TestCase):
    def test_deterministic_snapshots_record_inputs_reasons_and_unscored_confidence(self) -> None:
        first = _run_shadow(_lifecycle_events())
        second = _run_shadow(_lifecycle_events())

        self.assertEqual(
            canonical_sha256(first.decision_snapshots),
            canonical_sha256(second.decision_snapshots),
        )
        self.assertEqual(
            (ShadowSignal.ENTRY, ShadowSignal.EXIT, ShadowSignal.NO_TRADE),
            tuple(item.signal for item in first.decision_snapshots),
        )
        self.assertEqual(1, first.no_trade_decision_count)
        for decision in first.decision_snapshots:
            self.assertIsNone(decision.confidence)
            self.assertIs(
                ShadowConfidenceStatus.UNSCORED_RULE_BASED,
                decision.confidence_status,
            )
            self.assertEqual("NO_TRADE", decision.active_order_authority)
            self.assertTrue(decision.input_references)
            self.assertEqual(
                decision.available_input_sha256,
                canonical_sha256(decision.input_references),
            )
            self.assertTrue(
                all(
                    item.available_at_utc <= decision.decided_at_utc
                    for item in decision.input_references
                )
            )
        self.assertEqual("stop_loss", first.decision_snapshots[1].feature_snapshot["exit_reason"])
        self.assertEqual(
            first.decision_snapshots[0].decision_id,
            first.decision_snapshots[1].prior_entry_decision_id,
        )
        self.assertNotIn(
            "client_order_id", first.decision_snapshots[0].to_dict()["intended_order"]
        )
        self.assertIn(
            "duplicate_signal_suppressed",
            first.decision_snapshots[-1].no_trade_reason_codes,
        )

    def test_shadow_never_constructs_execution_intents_or_client_order_ids(self) -> None:
        with patch(
            "alpaca_bot.domain.build_order_intent",
            side_effect=AssertionError("shadow constructed an execution intent"),
        ), patch(
            "alpaca_bot.domain.deterministic_client_order_id",
            side_effect=AssertionError("shadow constructed a client order ID"),
        ):
            result = _run_shadow(_lifecycle_events())
        self.assertEqual(2, len(result.counterfactual_orders))
        self.assertTrue(
            all(
                not hasattr(order, "client_order_id")
                for order in result.counterfactual_orders
            )
        )
        self.assertTrue(
            all(order.submit_authority == "NONE" for order in result.counterfactual_orders)
        )
    def test_missing_and_stale_data_are_explicit_no_trade_decisions(self) -> None:
        missing = _run_shadow(
            [_quote("quote_missing", OPEN + timedelta(seconds=1), "99", "99.1", 0)]
        )
        self.assertEqual(1, missing.decision_count)
        self.assertIs(ShadowSignal.NO_TRADE, missing.decision_snapshots[0].signal)
        self.assertIn(
            "missing_closed_bars",
            missing.decision_snapshots[0].no_trade_reason_codes,
        )

        at = OPEN + timedelta(minutes=31, seconds=11)
        exchange = at - timedelta(seconds=10)
        stale_quote = _event(
            "quote_stale",
            "quote",
            exchange,
            at,
            {
                "symbol": "SPY",
                "event_at": exchange,
                "bid": Decimal("100.95"),
                "ask": Decimal("101.05"),
                "bid_size": Decimal("100"),
                "ask_size": Decimal("100"),
                "feed": "iex",
            },
            0,
        )
        stale = _run_shadow([*_bar_events(), stale_quote])
        self.assertEqual(1, stale.stale_quotes)
        self.assertEqual(2, stale.decision_count)
        self.assertIn("stale_quote", stale.decision_snapshots[0].no_trade_reason_codes)
        self.assertIn(
            "source_exhausted_before_entry",
            stale.decision_snapshots[-1].no_trade_reason_codes,
        )
        self.assertIn(
            "terminal_no_trade", stale.decision_snapshots[-1].no_trade_reason_codes
        )
        self.assertEqual(0, stale.counterfactual_order_plan_count)

    def test_identical_events_and_duplicate_strategy_signals_are_suppressed(self) -> None:
        entry = _quote(
            "quote_entry",
            OPEN + timedelta(minutes=31, seconds=1),
            "100.95",
            "101.05",
            0,
        )
        result = _run_shadow(
            [
                *_bar_events(),
                entry,
                entry,
                _quote(
                    "quote_same_signal",
                    OPEN + timedelta(minutes=31, seconds=2),
                    "100.96",
                    "101.06",
                    1,
                ),
            ]
        )
        self.assertEqual(1, result.strategy_reason_counts["duplicate_event_suppressed"])
        self.assertEqual(1, result.strategy_reason_counts["duplicate_signal_suppressed"])
        self.assertEqual(1, result.counterfactual_order_plan_count)
        self.assertIn(
            "duplicate_signal_suppressed",
            result.decision_snapshots[-1].no_trade_reason_codes,
        )

    def test_later_bar_cannot_replace_anchor_or_refresh_frozen_features(self) -> None:
        wide_quote = _quote(
            "quote_wide",
            OPEN + timedelta(minutes=31, seconds=1),
            "100.00",
            "101.00",
            0,
        )
        later_bar = _continuation_bar(
            31, close=Decimal("150"), volume=Decimal("999999")
        )
        valid_quote = _quote(
            "quote_valid",
            OPEN + timedelta(minutes=32, seconds=1),
            "100.95",
            "101.05",
            1,
        )
        result = _run_shadow(
            [*_bar_events(), wide_quote, later_bar, valid_quote]
        )

        self.assertEqual(
            (ShadowSignal.NO_TRADE, ShadowSignal.ENTRY),
            tuple(item.signal for item in result.decision_snapshots),
        )
        first, second = result.decision_snapshots
        self.assertIn("spread_too_wide", first.no_trade_reason_codes)
        self.assertEqual("bar_30", first.signal_event_id)
        self.assertEqual(first.signal_event_id, second.signal_event_id)
        self.assertEqual(
            first.feature_snapshot["relative_volume_feature_id"],
            second.feature_snapshot["relative_volume_feature_id"],
        )
        self.assertEqual(
            first.feature_snapshot["regime_feature_id"],
            second.feature_snapshot["regime_feature_id"],
        )
        self.assertNotIn(
            later_bar.event_id,
            second.feature_snapshot["relative_volume_source_event_ids"],
        )
        self.assertNotIn(
            later_bar.event_id,
            second.feature_snapshot["regime_source_event_ids"],
        )

    def test_exact_signal_expiry_without_quote_terminalizes_no_trade(self) -> None:
        events = [
            *_bar_events(),
            *(_continuation_bar(index) for index in range(31, 36)),
        ]
        result = _run_shadow(events)

        self.assertEqual(1, result.decision_count)
        terminal = result.decision_snapshots[0]
        self.assertIs(ShadowSignal.NO_TRADE, terminal.signal)
        self.assertEqual("bar_30", terminal.signal_event_id)
        self.assertIn("signal_expired", terminal.no_trade_reason_codes)
        self.assertIn("terminal_no_trade", terminal.no_trade_reason_codes)
        self.assertEqual(0, result.counterfactual_order_plan_count)

    def test_restart_replays_checkpoint_and_decision_journal_idempotently(self) -> None:
        events = _lifecycle_events()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            checkpoint = ShadowEventCheckpoint(
                root / "events.json",
                run_id=RUN_ID,
                session_id="session_shadow_1",
                symbol="SPY",
                feed="iex",
                max_events=100,
            )
            decisions = ShadowDecisionJournal(root / "decisions.json", run_id=RUN_ID)

            first_slice = _run_shadow(
                events[:10],
                event_checkpoint=checkpoint,
                decision_journal=decisions,
            )
            self.assertEqual(0, first_slice.decision_count)

            restarted = _run_shadow(
                events[10:],
                event_checkpoint=checkpoint,
                decision_journal=decisions,
            )
            uninterrupted = _run_shadow(events)
            self.assertEqual(
                canonical_sha256(uninterrupted.decision_snapshots),
                canonical_sha256(restarted.decision_snapshots),
            )
            self.assertEqual(len(events), len(checkpoint.load()))
            self.assertEqual(
                len(restarted.decision_snapshots), len(decisions.load_documents())
            )

            replayed = _run_shadow(
                events,
                event_checkpoint=checkpoint,
                decision_journal=decisions,
            )
            self.assertEqual(
                len(restarted.decision_snapshots), len(decisions.load_documents())
            )
            self.assertEqual(
                canonical_sha256(restarted.decision_snapshots),
                canonical_sha256(replayed.decision_snapshots),
            )

    def test_repolled_quote_ignores_request_provenance_but_rejects_changed_prices(self) -> None:
        exchange = OPEN + timedelta(minutes=31)

        def observed(request_id: str, available: datetime, bid: str = "100") -> EventEnvelope:
            return EventEnvelope(
                event_id="quote_repolled",
                event_type="quote",
                schema_version="1",
                provider="alpaca_market_data",
                feed="iex",
                exchange_timestamp=exchange,
                provider_received_at=available,
                ingested_at=available,
                available_at=available,
                run_id=RUN_ID,
                session_id="session_shadow_1",
                code_version="v4-test",
                config_hash=HASH_A,
                risk_policy_hash=HASH_B,
                payload={
                    "symbol": "SPY",
                    "event_at": exchange,
                    "bid": Decimal(bid),
                    "ask": Decimal("100.1"),
                    "bid_size": Decimal("10"),
                    "ask_size": Decimal("11"),
                    "feed": "iex",
                    "source_endpoint": "v2_single_latest_quote",
                    "provider_request_id": request_id,
                },
                symbol="SPY",
                sequence=0,
                deduplication_key="quote_repolled",
                strategy_id="ORB_30M_EXPIRY_5M_V1",
                model_id="CONTEXT_GATED_ORB_FROZEN_V1",
            )

        with tempfile.TemporaryDirectory() as temporary:
            checkpoint = ShadowEventCheckpoint(
                Path(temporary) / "events.json",
                run_id=RUN_ID,
                session_id="session_shadow_1",
                symbol="SPY",
                feed="iex",
                max_events=10,
            )
            checkpoint.merge((observed("request_a", exchange + timedelta(milliseconds=100)),))
            merged = checkpoint.merge(
                (observed("request_b", exchange + timedelta(milliseconds=500)),)
            )
            self.assertEqual(1, merged.duplicates_suppressed)
            self.assertEqual(1, len(merged.events))
            with self.assertRaises(ShadowEvidenceError):
                checkpoint.merge(
                    (
                        observed(
                            "request_c",
                            exchange + timedelta(milliseconds=600),
                            bid="99.9",
                        ),
                    )
                )

    def test_conservative_later_scoring_includes_spread_slippage_fees_and_fractional_fill(self) -> None:
        result = _run_shadow(_lifecycle_events())
        entry = next(item for item in result.decision_snapshots if item.signal is ShadowSignal.ENTRY)
        exit_decision = next(
            item for item in result.decision_snapshots if item.signal is ShadowSignal.EXIT
        )
        entry_execution = _quote(
            "quote_entry_execution",
            entry.decided_at_utc + timedelta(milliseconds=500),
            "100.94",
            "101.06",
            10,
        )
        exit_execution = _quote(
            "quote_exit_execution",
            exit_decision.decided_at_utc + timedelta(milliseconds=500),
            "100.58",
            "100.62",
            11,
        )
        later_favorable_entry = _quote(
            "quote_later_favorable_entry",
            entry.decided_at_utc + timedelta(milliseconds=700),
            "100.80",
            "100.90",
            12,
        )
        lifecycle = _lifecycle_events()
        observed = [
            *lifecycle[:-2],
            lifecycle[-2],
            entry_execution,
            later_favorable_entry,
            lifecycle[-1],
            exit_execution,
        ]
        score = score_shadow_round_trip(
            entry,
            exit_decision,
            observed_events=observed,
            assumptions=ConservativeShadowAssumptions(
                latency=timedelta(milliseconds=500),
                slippage_bps_each_side=Decimal("5"),
                fee_bps_each_side=Decimal("1"),
                entry_fill_fraction=Decimal("0.5"),
                entry_disposition=HypotheticalDisposition.PARTIALLY_FILLED,
                exit_fill_fraction=Decimal("1"),
            ),
            market_session=official_calendar().session_for_timestamp(OPEN),
        )
        self.assertEqual("CLOSED", score.terminal_status)
        self.assertGreater(score.filled_quantity, 0)
        self.assertGreater(score.spread_cost, 0)
        self.assertGreater(score.slippage_cost, 0)
        self.assertGreater(score.fees, 0)
        self.assertEqual("quote_entry_execution", score.entry_observation_id)
        self.assertEqual(
            Decimal("0"), score.filled_quantity % score.fractional_quantity_step
        )
        self.assertLess(score.net_pnl, score.gross_pnl)
        self.assertEqual(
            score.gross_pnl - score.spread_cost - score.slippage_cost - score.fees,
            score.net_pnl,
        )

        rounded_to_zero = score_shadow_round_trip(
            entry,
            exit_decision,
            observed_events=observed,
            assumptions=ConservativeShadowAssumptions(
                latency=timedelta(milliseconds=500),
                fractional_quantity_step=Decimal("100"),
            ),
            market_session=official_calendar().session_for_timestamp(OPEN),
        )
        self.assertEqual("NO_POSITION", rounded_to_zero.terminal_status)
        self.assertIs(
            HypotheticalDisposition.UNFILLED,
            rounded_to_zero.entry_disposition,
        )
        self.assertIs(
            HypotheticalDisposition.NOT_APPLICABLE,
            rounded_to_zero.exit_disposition,
        )
        self.assertEqual(Decimal("0"), rounded_to_zero.filled_quantity)
        self.assertEqual(Decimal("0"), rounded_to_zero.net_pnl)


class RollingShadowCaptureTests(unittest.TestCase):
    def test_polling_ingests_each_newly_closed_bar_before_the_next_quote(self) -> None:
        class Clock:
            def __init__(self) -> None:
                self.now = OPEN + timedelta(minutes=16, seconds=10)

            def __call__(self) -> datetime:
                return self.now

            def sleep(self, seconds: float) -> None:
                self.now += timedelta(seconds=seconds)

        class Adapter:
            def __init__(self, clock: Clock) -> None:
                self.clock = clock
                self.bar_calls: list[dict[str, object]] = []
                self.quote_count = 0

            def historical_bar_batch(self, symbol, **kwargs):
                self.bar_calls.append(kwargs)
                start = kwargs["end_at_utc"].replace(second=0, microsecond=0)
                end = start + timedelta(minutes=1)
                event = _event(
                    f"rolling_bar_{len(self.bar_calls)}",
                    "bar",
                    start,
                    self.clock.now,
                    {
                        "symbol": symbol,
                        "start_at": start,
                        "end_at": end,
                        "open": Decimal("100"),
                        "high": Decimal("101"),
                        "low": Decimal("99"),
                        "close": Decimal("100"),
                        "volume": Decimal("1000"),
                        "feed": "iex",
                    },
                    len(self.bar_calls),
                )
                return SimpleNamespace(require_complete=lambda: (event,))

            def latest_quote_event(self, symbol, **kwargs):
                self.quote_count += 1
                return _quote(
                    f"rolling_quote_{self.quote_count}",
                    self.clock.now,
                    "100",
                    "100.1",
                    self.quote_count,
                )

        clock = Clock()
        adapter = Adapter(clock)
        source = BoundedRestShadowSource(
            adapter,
            poll_interval=timedelta(seconds=60),
            max_polls=2,
            clock=clock,
            sleeper=clock.sleep,
        )
        context = AlpacaEventContext(
            run_id=RUN_ID,
            session_id="session_shadow_1",
            code_version="v4-test",
            config_hash=HASH_A,
            risk_policy_hash=HASH_B,
            strategy_id="ORB_30M_EXPIRY_5M_V1",
            model_id="CONTEXT_GATED_ORB_FROZEN_V1",
        )
        session = official_calendar().session_for_timestamp(OPEN)
        assert session is not None
        capture = source.collect(
            session=session,
            context=context,
            symbol="SPY",
            feed="iex",
            deadline_at_utc=clock.now + timedelta(minutes=5),
            max_events=20,
        )
        self.assertEqual(2, capture.polls)
        self.assertEqual(2, len(adapter.bar_calls))
        self.assertGreater(
            adapter.bar_calls[1]["start_at_utc"],
            adapter.bar_calls[0]["start_at_utc"],
        )
        event_types = tuple(event.event_type for event in capture.events)
        self.assertEqual(("bar", "quote", "bar", "quote"), event_types)


class ShadowStructuralProhibitionTests(unittest.TestCase):
    def test_cli_shadow_paths_cannot_call_replay_execution_or_broker_mutations(self) -> None:
        repository = Path(__file__).resolve().parents[1]
        path = repository / "alpaca_bot" / "cli.py"
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        shadow_functions = {
            "_inactive_live_shadow_payload",
            "_run_live_shadow_after_rotation",
            "_run_fixture_shadow",
            "_command_shadow",
        }
        forbidden_calls = {
            "build_order_intent",
            "deterministic_client_order_id",
            "submit_order",
            "cancel_order",
            "replace_order",
            "close_position",
            "close_all_positions",
            "create_armed_paper_broker",
            "AlpacaPaperExecutionAdapter",
        }
        violations: list[str] = []
        for function in (
            node
            for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name in shadow_functions
        ):
            for node in ast.walk(function):
                if isinstance(node, ast.Call):
                    called = (
                        node.func.id
                        if isinstance(node.func, ast.Name)
                        else node.func.attr
                        if isinstance(node.func, ast.Attribute)
                        else ""
                    )
                    if called in forbidden_calls:
                        violations.append(f"{function.name}:{node.lineno}:{called}")
                    if (
                        called == "run"
                        and isinstance(node.func, ast.Attribute)
                        and isinstance(node.func.value, ast.Attribute)
                        and node.func.value.attr == "engine"
                    ):
                        violations.append(
                            f"{function.name}:{node.lineno}:ReplayEngine.run"
                        )
        self.assertEqual([], violations)

    def test_strategy_research_shadow_modules_have_no_execution_authority(self) -> None:
        repository = Path(__file__).resolve().parents[1]
        modules = (
            "strategy.py",
            "replay.py",
            "research.py",
            "live_shadow.py",
            "shadow_evidence.py",
        )
        forbidden_modules = {"broker", "execution"}
        forbidden_calls = {
            "submit_order",
            "cancel_order",
            "close_position",
            "close_all_positions",
            "create_armed_paper_broker",
            "AlpacaPaperExecutionAdapter",
        }
        violations: list[str] = []
        for name in modules:
            path = repository / "alpaca_bot" / name
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name.split(".")[-1] in forbidden_modules:
                            violations.append(f"{name}:{node.lineno}:import:{alias.name}")
                elif isinstance(node, ast.ImportFrom):
                    module = node.module or ""
                    if module.split(".")[-1] in forbidden_modules:
                        violations.append(f"{name}:{node.lineno}:from:{module}")
                elif isinstance(node, ast.Call):
                    called = (
                        node.func.id
                        if isinstance(node.func, ast.Name)
                        else node.func.attr
                        if isinstance(node.func, ast.Attribute)
                        else ""
                    )
                    if called in forbidden_calls:
                        violations.append(f"{name}:{node.lineno}:call:{called}")
            if name in {"live_shadow.py", "shadow_evidence.py"}:
                source = path.read_text(encoding="utf-8")
                for forbidden_text in (
                    "OrderIntent",
                    "build_order_intent",
                    "client_order_id",
                    "deterministic_client_order_id",
                ):
                    if forbidden_text in source:
                        violations.append(f"{name}:shadow-symbol:{forbidden_text}")
        self.assertEqual([], violations)


if __name__ == "__main__":
    unittest.main()
