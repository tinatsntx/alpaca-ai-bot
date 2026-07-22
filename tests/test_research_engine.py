from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from alpaca_bot.fixture_io import load_replay_fixture
from alpaca_bot.learning import (
    AppendOnlyTrialRegistry,
    MetaAction,
    ResearchPlan,
    TrialSpec,
)
from alpaca_bot.replay import BASE, SCENARIOS
from alpaca_bot.research import (
    IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE,
    IMPUTED_OUTCOME_MARK_FORBIDDEN,
    OfflineResearchEngine,
    REGULAR_SESSION_OUTCOME_UNAVAILABLE,
    ResearchSentimentDecision,
    load_research_report,
)
from alpaca_bot.strategy_evaluation import (
    CONTEXT_EVALUATION_ARM_ID,
    PRICE_ONLY_EVALUATION_ARM_ID,
    evaluate_context_arm,
)


UTC = timezone.utc
FIXTURE = Path(__file__).parent / "fixtures" / "replay_session.json"
NOW = datetime(2026, 9, 1, 12, tzinfo=UTC)


def plan(cycle_id: str) -> ResearchPlan:
    return ResearchPlan(
        cycle_id=cycle_id,
        strategy_id="opening_range_momentum",
        research_question="Does the fixed price candidate survive declared costs?",
        single_change="Evaluate the predeclared execution scenarios",
        changed_dimensions=("execution_scenarios",),
        training_window=(
            datetime(2026, 1, 1, tzinfo=UTC),
            datetime(2026, 1, 10, tzinfo=UTC),
        ),
        validation_windows=((
            datetime(2026, 2, 1, tzinfo=UTC),
            datetime(2026, 2, 10, tzinfo=UTC),
        ),),
        test_window=(
            datetime(2026, 7, 1, tzinfo=UTC),
            datetime(2026, 8, 1, tzinfo=UTC),
        ),
        purge=timedelta(days=1),
        embargo=timedelta(days=1),
        feature_schema=("closed_bar_opening_range",),
        allowed_model_families=("no_model",),
        search_space={"execution_scenarios": ("all_v1",)},
        max_trials=1,
        max_compute_minutes=5,
        max_provider_calls=0,
        max_budget_usd=Decimal("0"),
        primary_metric="net_pnl_proxy",
        blocking_metrics=("max_drawdown_pnl_proxy",),
        baselines=("price_only_opening_range",),
        acceptance_thresholds={"minimum_sessions": 60},
        random_seeds=(17,),
        cost_scenarios=tuple(SCENARIOS),
    )


def trial(cycle_id: str, trial_id: str) -> TrialSpec:
    return TrialSpec(
        trial_id=trial_id,
        cycle_id=cycle_id,
        strategy_id="opening_range_momentum",
        parent_artifact_id="PRICE_ONLY_CONTROL_V1",
        model_family="no_model",
        hypothesis="The fixed price candidate remains measurable after costs.",
        changed_dimensions=("execution_scenarios",),
        hyperparameters={"execution_scenarios": "all_v1"},
        random_seed=17,
    )


def rich_fixture(directory: Path, name: str, *, outcome: str) -> Path:
    document = json.loads(FIXTURE.read_text(encoding="utf-8"))
    document["run_id"] = f"run_{name}"
    document["correlation_id"] = f"corr_{name}"
    document["model_id"] = "CONTEXT_GATED_ORB_FROZEN_V1"
    if outcome == "winner":
        low, high, close = "100.8", "102.1", "101.9"
    elif outcome == "loser":
        low, high, close = "99.0", "101.3", "99.4"
    elif outcome == "both":
        low, high, close = "99.0", "102.1", "101.0"
    else:
        raise AssertionError(outcome)
    document["events"].extend(
        [
            {
                "event_id": "bar_outcome",
                "event_type": "bar",
                "symbol": "SPY",
                "available_at": "2026-07-20T15:01:02Z",
                "sequence": 31,
                "payload": {
                    "start_at": "2026-07-20T15:00:00Z",
                    "end_at": "2026-07-20T15:01:00Z",
                    "open": "101.0",
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": "5000",
                },
            },
            {
                "event_id": "heartbeat_exit_0",
                "event_type": "heartbeat",
                "symbol": None,
                "available_at": "2026-07-20T15:01:03Z",
                "sequence": 4,
                "payload": {},
            },
            {
                "event_id": "heartbeat_exit_1",
                "event_type": "heartbeat",
                "symbol": None,
                "available_at": "2026-07-20T15:01:04Z",
                "sequence": 5,
                "payload": {},
            },
            {
                "event_id": "heartbeat_exit_2",
                "event_type": "heartbeat",
                "symbol": None,
                "available_at": "2026-07-20T15:01:05Z",
                "sequence": 6,
                "payload": {},
            },
        ]
    )
    path = directory / f"{name}.json"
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


def mark_imputed_bar(path: Path, event_id: str) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    event = next(
        item for item in document["events"] if item["event_id"] == event_id
    )
    event["payload"]["bar_origin"] = "IMPUTED_NO_PROVIDER_BAR"
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def move_outcome_after_regular_close(path: Path) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    outcome = next(
        event for event in document["events"] if event["event_id"] == "bar_outcome"
    )
    outcome["available_at"] = "2026-07-20T20:01:02Z"
    outcome["payload"].update(
        {
            "start_at": "2026-07-20T20:00:00Z",
            "end_at": "2026-07-20T20:01:00Z",
        }
    )
    for index, event_id in enumerate(
        ("heartbeat_exit_0", "heartbeat_exit_1", "heartbeat_exit_2"),
        start=3,
    ):
        heartbeat = next(
            event for event in document["events"] if event["event_id"] == event_id
        )
        heartbeat["available_at"] = f"2026-07-20T20:01:0{index}Z"
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def sentiment(action: MetaAction, factor: Decimal) -> ResearchSentimentDecision:
    return ResearchSentimentDecision(
        decision_id=f"sentiment_{action.value.lower()}",
        session_id="2026-07-20",
        symbol="SPY",
        observed_at_utc=datetime(2026, 7, 20, 13, 45, 59, tzinfo=UTC),
        available_at_utc=datetime(2026, 7, 20, 13, 46, 0, tzinfo=UTC),
        action=action,
        participation_factor=factor,
        source_record_sha256=hashlib.sha256(action.value.encode()).hexdigest(),
    )


class OfflineResearchEngineTests(unittest.TestCase):
    def run_trial(
        self,
        root: Path,
        fixture: Path,
        *,
        trial_id: str,
        decisions: tuple[ResearchSentimentDecision, ...] | None = None,
    ):
        cycle_id = f"cycle_{trial_id}"
        registry = AppendOnlyTrialRegistry(
            root / f"{trial_id}.jsonl", now=lambda: NOW
        )
        report = OfflineResearchEngine(now=lambda: NOW).run(
            fixture_paths=(fixture,),
            plan=plan(cycle_id),
            trial=trial(cycle_id, trial_id),
            registry=registry,
            sentiment_decisions=decisions,
            output_path=root / f"{trial_id}.report.json",
        )
        return report, registry

    def test_all_cost_scenarios_close_trades_and_hash_report(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = rich_fixture(root, "winner", outcome="winner")
            report, registry = self.run_trial(root, fixture, trial_id="trial_winner")

            self.assertEqual("completed", report.status)
            self.assertEqual(tuple(SCENARIOS), tuple(item.scenario for item in report.scenarios))
            self.assertEqual(
                tuple(SCENARIOS),
                tuple(item.scenario for item in report.baseline_scenarios),
            )
            for scenario in report.scenarios:
                self.assertEqual(CONTEXT_EVALUATION_ARM_ID, scenario.evaluation_arm_id)
                self.assertEqual(1, scenario.aggregate.candidate_count)
                self.assertEqual(1, scenario.aggregate.closed_trade_count)
                self.assertGreater(scenario.aggregate.net_pnl_proxy, Decimal("0"))
                self.assertEqual("take_profit", scenario.sessions[0].trades[0].exit_reason)
            self.assertEqual("NO_EDGE_CLAIM", report.evidence.edge_claim)
            self.assertFalse(report.paper_fills_used_as_alpha_labels)
            loaded = load_research_report(root / "trial_winner.report.json")
            self.assertEqual(report.report_sha256, loaded["report_sha256"])
            self.assertEqual(
                ["trial_registered", "trial_result"],
                [event["event_type"] for event in registry.events()],
            )

    def test_imputed_candidate_dependency_is_explicit_no_trade_without_economics(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = mark_imputed_bar(
                rich_fixture(root, "imputed_candidate", outcome="winner"),
                "bar_signal",
            )

            report, _ = self.run_trial(
                root,
                fixture,
                trial_id="trial_imputed_candidate_dependency",
            )

            for scenario in (*report.scenarios, *report.baseline_scenarios):
                self.assertEqual(1, scenario.aggregate.candidate_count)
                self.assertEqual(0, scenario.aggregate.filled_entry_count)
                self.assertEqual(0, scenario.aggregate.closed_trade_count)
                self.assertEqual(
                    Decimal("0"), scenario.aggregate.closed_trade_net_pnl_proxy
                )
                self.assertIsNone(scenario.aggregate.net_pnl_proxy)
                trade = scenario.sessions[0].trades[0]
                self.assertEqual("risk_rejected", trade.entry_status)
                self.assertIn(
                    IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE,
                    trade.reason_codes,
                )
                self.assertIsNone(trade.entry_fill_price)
                self.assertIsNone(trade.exit_reason)
                self.assertIsNone(trade.gross_pnl_proxy)
                self.assertIsNone(trade.net_pnl_proxy)
                self.assertEqual(Decimal("0"), trade.turnover_notional_proxy)

    def test_imputed_outcome_bar_cannot_drive_stop_target_or_time_exit_economics(self) -> None:
        cases = (
            ("take_profit", "winner", None),
            ("stop_loss", "loser", None),
            (
                "time_exit",
                "winner",
                {"low": "100.8", "high": "101.2", "close": "101.0"},
            ),
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for expected_exit, outcome, flat_prices in cases:
                with self.subTest(exit_reason=expected_exit):
                    fixture = rich_fixture(
                        root,
                        f"observed_{expected_exit}",
                        outcome=outcome,
                    )
                    if flat_prices is not None:
                        document = json.loads(fixture.read_text(encoding="utf-8"))
                        outcome_bar = next(
                            event
                            for event in document["events"]
                            if event["event_id"] == "bar_outcome"
                        )
                        outcome_bar["payload"].update(flat_prices)
                        for offset in range(1, 5):
                            document["events"].append(
                                {
                                    "event_id": f"bar_time_exit_fill_{offset}",
                                    "event_type": "bar",
                                    "symbol": "SPY",
                                    "available_at": (
                                        f"2026-07-20T15:0{offset + 1}:02Z"
                                    ),
                                    "sequence": 31 + offset,
                                    "payload": {
                                        "start_at": (
                                            f"2026-07-20T15:0{offset}:00Z"
                                        ),
                                        "end_at": (
                                            f"2026-07-20T15:0{offset + 1}:00Z"
                                        ),
                                        "open": "100.7",
                                        "high": "100.8",
                                        "low": "100.6",
                                        "close": "100.7",
                                        "volume": "1000",
                                    },
                                }
                            )
                        fixture.write_text(
                            json.dumps(document, indent=2) + "\n",
                            encoding="utf-8",
                        )

                    control, _ = self.run_trial(
                        root,
                        fixture,
                        trial_id=f"trial_observed_{expected_exit}",
                    )
                    control_trade = control.scenarios[0].sessions[0].trades[0]
                    self.assertEqual(expected_exit, control_trade.exit_reason)
                    self.assertIsNotNone(control_trade.net_pnl_proxy)
                    if expected_exit == "time_exit":
                        self.assertEqual(
                            Decimal("100.7"),
                            control_trade.raw_exit_price,
                        )

                    mark_imputed_bar(fixture, "bar_outcome")
                    if expected_exit == "time_exit":
                        imputed_document = json.loads(
                            fixture.read_text(encoding="utf-8")
                        )
                        imputed_document["events"] = [
                            event
                            for event in imputed_document["events"]
                            if not event["event_id"].startswith(
                                "bar_time_exit_fill_"
                            )
                        ]
                        fixture.write_text(
                            json.dumps(imputed_document, indent=2) + "\n",
                            encoding="utf-8",
                        )
                    report, _ = self.run_trial(
                        root,
                        fixture,
                        trial_id=f"trial_imputed_{expected_exit}",
                    )
                    for scenario in (
                        *report.scenarios,
                        *report.baseline_scenarios,
                    ):
                        self.assertEqual(0, scenario.aggregate.closed_trade_count)
                        self.assertEqual(
                            Decimal("0"),
                            scenario.aggregate.closed_trade_gross_pnl_proxy,
                        )
                        self.assertEqual(
                            Decimal("0"),
                            scenario.aggregate.closed_trade_net_pnl_proxy,
                        )
                        self.assertIsNone(scenario.aggregate.gross_pnl_proxy)
                        self.assertIsNone(scenario.aggregate.net_pnl_proxy)
                        trade = scenario.sessions[0].trades[0]
                        self.assertIn(
                            IMPUTED_OUTCOME_MARK_FORBIDDEN,
                            trade.reason_codes,
                        )
                        self.assertIsNone(trade.exit_reason)
                        self.assertIsNone(trade.raw_exit_price)
                        self.assertIsNone(trade.exit_fill_price)
                        self.assertIsNone(trade.gross_pnl_proxy)
                        self.assertIsNone(trade.net_pnl_proxy)

    def test_after_hours_market_events_cannot_close_research_trades(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = move_outcome_after_regular_close(
                rich_fixture(root, "after_close", outcome="winner")
            )

            report, _ = self.run_trial(
                root,
                fixture,
                trial_id="trial_after_close_forbidden",
            )

            for scenario in (*report.scenarios, *report.baseline_scenarios):
                self.assertEqual(0, scenario.aggregate.closed_trade_count)
                trade = scenario.sessions[0].trades[0]
                self.assertIn(
                    REGULAR_SESSION_OUTCOME_UNAVAILABLE,
                    trade.reason_codes,
                )
                self.assertIsNone(trade.exited_at_utc)
                self.assertIsNone(trade.raw_exit_price)
                self.assertIsNone(trade.net_pnl_proxy)

    def test_context_and_price_only_arms_have_explicit_hash_bound_parity(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = rich_fixture(root, "parity", outcome="winner")
            report, _ = self.run_trial(root, fixture, trial_id="trial_parity")

            self.assertEqual(4, len(report.scenarios))
            self.assertEqual(4, len(report.baseline_scenarios))
            self.assertTrue(
                all(
                    item.evaluation_arm_id == CONTEXT_EVALUATION_ARM_ID
                    for item in report.scenarios
                )
            )
            self.assertTrue(
                all(
                    item.evaluation_arm_id == PRICE_ONLY_EVALUATION_ARM_ID
                    for item in report.baseline_scenarios
                )
            )
            context_sessions = tuple(item.sessions[0] for item in report.scenarios)
            baseline_sessions = tuple(
                item.sessions[0] for item in report.baseline_scenarios
            )
            self.assertEqual(1, len({item.journal_sha256 for item in context_sessions}))
            self.assertEqual(1, len({item.opportunity_set_sha256 for item in context_sessions}))
            self.assertEqual(
                context_sessions[0].journal_sha256,
                baseline_sessions[0].journal_sha256,
            )
            self.assertEqual(
                context_sessions[0].source_config_sha256,
                baseline_sessions[0].source_config_sha256,
            )
            self.assertNotEqual(
                context_sessions[0].strategy_config_sha256,
                baseline_sessions[0].strategy_config_sha256,
            )
            direct = evaluate_context_arm(load_replay_fixture(fixture), BASE).identity
            self.assertEqual(direct, report.strategy_parity[0])
            self.assertEqual(
                direct.opportunity_sha256s,
                context_sessions[0].opportunity_sha256s,
            )

    def test_same_day_symbols_are_distinct_opportunities_and_one_day_block(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            qqq = set_symbol_and_fixed_universe(
                rich_fixture(root, "same_day_qqq", outcome="winner"),
                "QQQ",
            )
            spy = set_symbol_and_fixed_universe(
                rich_fixture(root, "same_day_spy", outcome="winner"),
                "SPY",
            )
            cycle_id = "cycle_same_day_symbols"
            registry = AppendOnlyTrialRegistry(
                root / "same-day.jsonl", now=lambda: NOW
            )
            report = OfflineResearchEngine(now=lambda: NOW).run(
                fixture_paths=(qqq, spy),
                plan=plan(cycle_id),
                trial=trial(cycle_id, "trial_same_day_symbols"),
                registry=registry,
            )

            self.assertEqual("completed", report.status)
            self.assertEqual(2, len(report.fixtures))
            self.assertEqual(1, report.evidence.observed_sessions)
            self.assertEqual(("QQQ", "SPY"), tuple(item.symbol for item in report.fixtures))
            for scenario in report.scenarios:
                self.assertEqual(1, scenario.aggregate.session_count)
                self.assertEqual(2, scenario.aggregate.candidate_count)
                self.assertEqual(2, len(scenario.sessions))

    def test_context_filters_do_not_disappear_into_price_only_results(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = rich_fixture(root, "low_volume", outcome="winner")
            document = json.loads(fixture.read_text(encoding="utf-8"))
            signal = next(
                event for event in document["events"] if event["event_id"] == "bar_signal"
            )
            signal["payload"]["volume"] = "1000"
            fixture.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")

            report, _ = self.run_trial(
                root,
                fixture,
                trial_id="trial_low_volume_separate_arms",
            )
            for context, baseline in zip(
                report.scenarios, report.baseline_scenarios, strict=True
            ):
                self.assertEqual(0, context.aggregate.candidate_count)
                self.assertEqual(1, baseline.aggregate.candidate_count)

    def test_sentiment_veto_improves_loss_and_harms_win_without_originating(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            loser = rich_fixture(root, "loser", outcome="loser")
            losing, _ = self.run_trial(
                root,
                loser,
                trial_id="trial_loser_veto",
                decisions=(sentiment(MetaAction.VETO, Decimal("0")),),
            )
            loser_base = next(item for item in losing.scenarios if item.scenario == "base")
            self.assertLess(loser_base.aggregate.net_pnl_proxy, Decimal("0"))
            self.assertGreater(
                loser_base.aggregate.sentiment_incremental_net_pnl_proxy,
                Decimal("0"),
            )
            self.assertEqual(0, loser_base.aggregate.sentiment_net_pnl_proxy)

            winner = rich_fixture(root, "winner2", outcome="winner")
            winning, _ = self.run_trial(
                root,
                winner,
                trial_id="trial_winner_veto",
                decisions=(sentiment(MetaAction.VETO, Decimal("0")),),
            )
            winner_base = next(item for item in winning.scenarios if item.scenario == "base")
            self.assertGreater(winner_base.aggregate.net_pnl_proxy, Decimal("0"))
            self.assertLess(
                winner_base.aggregate.sentiment_incremental_net_pnl_proxy,
                Decimal("0"),
            )
            self.assertEqual(
                winner_base.aggregate.candidate_count,
                winner_base.aggregate.sentiment_action_counts["VETO"],
            )

    def test_absent_sentiment_is_neutral_and_same_bar_is_adverse(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = rich_fixture(root, "both", outcome="both")
            report, _ = self.run_trial(
                root,
                fixture,
                trial_id="trial_absent",
                decisions=(),
            )
            for scenario in report.scenarios:
                trade = scenario.sessions[0].trades[0]
                self.assertEqual("stop_loss", trade.exit_reason)
                self.assertTrue(trade.adverse_same_bar_ordering_applied)
                self.assertEqual("missing", trade.sentiment_coverage)
                self.assertEqual(Decimal("1"), trade.sentiment_participation_factor)
                self.assertEqual(
                    Decimal("0"),
                    scenario.aggregate.sentiment_incremental_net_pnl_proxy,
                )

    def test_failed_fixture_is_accounted_after_registration(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            invalid = root / "invalid.json"
            invalid.write_text("{not strict json", encoding="utf-8")
            cycle_id = "cycle_failed"
            registry = AppendOnlyTrialRegistry(root / "failed.jsonl", now=lambda: NOW)
            report = OfflineResearchEngine(now=lambda: NOW).run(
                fixture_paths=(invalid,),
                plan=plan(cycle_id),
                trial=trial(cycle_id, "trial_failed"),
                registry=registry,
            )

            self.assertEqual("failed", report.status)
            events = registry.events()
            self.assertEqual("trial_registered", events[0]["event_type"])
            self.assertEqual("trial_result", events[1]["event_type"])
            self.assertEqual("failed", events[1]["status"])
            self.assertFalse(events[1]["metrics"]["paper_fills_used_as_alpha_labels"])


if __name__ == "__main__":
    unittest.main()
