from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot.evaluation_bundle import (
    BUY_HOLD_ARM_ID,
    ClauseStatus,
    CONTEXT_EVALUATION_ARM_ID,
    CONTEXT_STRATEGY_ID,
    DEFAULT_CRITERIA_PATH,
    DEFAULT_PROTOCOL_PATH,
    EvaluationBundleError,
    IMPUTED_BAR_NO_TRADE_REASON,
    IMPUTED_BAR_ORIGIN,
    MEAN_REVERSION_ARM_ID,
    NO_TRADE_ARM_ID,
    ParameterVariantLedgerEvidence,
    PRICE_ONLY_EVALUATION_ARM_ID,
    QualificationEvidence,
    RANDOM_SEED_COUNT,
    REQUIRED_SENSITIVITY_PARAMETERS,
    RegisteredParameterVariant,
    V2_EVALUATION_ARM_ID,
    _buy_hold_signal,
    _decision_row,
    _first_mark,
    _first_quote,
    _latency_index,
    _latest_mark,
    _latest_quote,
    _market_events,
    _mean_reversion_signal,
    _scenario_policies,
    _signal_from_strategy_arm,
    _simulate_outcome,
    _strategy_arm_no_trade_reason,
    build_evaluation_bundle,
    parameter_variant_registration_sha256,
)
from alpaca_bot.fixture_io import load_replay_fixture
from alpaca_bot.replay import BASE, SCENARIOS
from alpaca_bot.strategy_evaluation import evaluate_context_arm


UTC = timezone.utc
SOURCE_FIXTURE = Path(__file__).parent / "fixtures" / "replay_session.json"


def mature_fixture(root: Path, name: str, *, symbol: str = "SPY") -> Path:
    document = json.loads(SOURCE_FIXTURE.read_text(encoding="utf-8"))
    if symbol != "SPY":
        document = json.loads(
            json.dumps(document).replace('"SPY"', f'"{symbol}"')
        )
    document["run_id"] = f"run_bundle_{name}"
    document["correlation_id"] = f"corr_bundle_{name}"
    document["events"].extend(
        [
            {
                "event_id": f"bar_outcome_{name}",
                "event_type": "bar",
                "symbol": symbol,
                "available_at": "2026-07-20T15:01:02Z",
                "sequence": 31,
                "payload": {
                    "start_at": "2026-07-20T15:00:00Z",
                    "end_at": "2026-07-20T15:01:00Z",
                    "open": "101.0",
                    "high": "102.1",
                    "low": "100.8",
                    "close": "101.9",
                    "volume": "5000",
                },
            },
            {
                "event_id": f"heartbeat_exit_0_{name}",
                "event_type": "heartbeat",
                "symbol": None,
                "available_at": "2026-07-20T15:01:03Z",
                "sequence": 4,
                "payload": {},
            },
            {
                "event_id": f"heartbeat_exit_1_{name}",
                "event_type": "heartbeat",
                "symbol": None,
                "available_at": "2026-07-20T15:01:04Z",
                "sequence": 5,
                "payload": {},
            },
            {
                "event_id": f"heartbeat_exit_2_{name}",
                "event_type": "heartbeat",
                "symbol": None,
                "available_at": "2026-07-20T15:01:05Z",
                "sequence": 6,
                "payload": {},
            },
        ]
    )
    path = root / f"{name}.json"
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def mean_reversion_fixture(root: Path) -> Path:
    document = json.loads(SOURCE_FIXTURE.read_text(encoding="utf-8"))
    document["run_id"] = "run_bundle_mean_reversion"
    document["correlation_id"] = "corr_bundle_mean_reversion"
    for index in range(25, 30):
        event = next(
            item
            for item in document["events"]
            if item["event_id"] == f"bar_open_{index:02d}"
        )
        if index == 25:
            event["payload"].update(
                {"open": "99.9", "high": "100.1", "low": "99.8", "close": "100"}
            )
        else:
            event["payload"].update(
                {"open": "100.5", "high": "101.1", "low": "100.4", "close": "101"}
            )
    signal = next(
        item for item in document["events"] if item["event_id"] == "bar_signal"
    )
    signal["payload"].update(
        {
            "open": "100.5",
            "high": "100.6",
            "low": "99.9",
            "close": "100.04",
            "volume": "1000",
        }
    )
    quote = next(
        item for item in document["events"] if item["event_id"] == "quote_decision"
    )
    quote["payload"].update({"bid": "100.00", "ask": "100.02"})
    path = root / "mean-reversion.json"
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def mark_imputed_bar(path: Path, event_id: str) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    target = next(
        item for item in document["events"] if item["event_id"] == event_id
    )
    if target["event_type"] != "bar":
        raise AssertionError("test helper can only mark bar events")
    target["payload"]["bar_origin"] = IMPUTED_BAR_ORIGIN
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def add_exit_quote(path: Path, name: str) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    outcome_index = next(
        index
        for index, item in enumerate(document["events"])
        if item["event_id"] == f"bar_outcome_{name}"
    )
    document["events"].insert(
        outcome_index,
        {
            "event_id": f"quote_exit_{name}",
            "event_type": "quote",
            "symbol": "SPY",
            "available_at": "2026-07-20T15:01:01Z",
            "sequence": 1,
            "payload": {
                "event_at": "2026-07-20T15:01:00.900000Z",
                "bid": "101.88",
                "ask": "101.92",
                "bid_size": "100",
                "ask_size": "100",
            },
        },
    )
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def add_close_boundary_quotes(path: Path) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    document["events"].extend(
        (
            {
                "event_id": "quote_immediately_before_close",
                "event_type": "quote",
                "symbol": "SPY",
                "available_at": "2026-07-20T19:59:59.900000Z",
                "sequence": 1,
                "payload": {
                    "event_at": "2026-07-20T19:59:59.800000Z",
                    "bid": "100",
                    "ask": "102",
                    "bid_size": "100",
                    "ask_size": "100",
                },
            },
            {
                "event_id": "quote_at_close",
                "event_type": "quote",
                "symbol": "SPY",
                "available_at": "2026-07-20T20:00:00Z",
                "sequence": 2,
                "payload": {
                    "event_at": "2026-07-20T20:00:00Z",
                    "bid": "101",
                    "ask": "101.02",
                    "bid_size": "100",
                    "ask_size": "100",
                },
            },
            {
                "event_id": "quote_after_close",
                "event_type": "quote",
                "symbol": "SPY",
                "available_at": "2026-07-20T20:00:01Z",
                "sequence": 3,
                "payload": {
                    "event_at": "2026-07-20T20:00:00.900000Z",
                    "bid": "101.01",
                    "ask": "101.03",
                    "bid_size": "100",
                    "ask_size": "100",
                },
            },
        )
    )
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def add_stop_recovery_quotes(path: Path) -> Path:
    document = json.loads(path.read_text(encoding="utf-8"))
    insert_at = next(
        index
        for index, event in enumerate(document["events"])
        if event["available_at"] > "2026-07-20T14:01:09Z"
    )
    document["events"][insert_at:insert_at] = [
            {
                "event_id": "quote_entry_after_latency",
                "event_type": "quote",
                "symbol": "SPY",
                "available_at": "2026-07-20T14:01:06Z",
                "sequence": 1,
                "payload": {
                    "event_at": "2026-07-20T14:01:05.900000Z",
                    "bid": "100.90",
                    "ask": "101.00",
                    "bid_size": "100",
                    "ask_size": "100",
                },
            },
            {
                "event_id": "quote_stop_trigger",
                "event_type": "quote",
                "symbol": "SPY",
                "available_at": "2026-07-20T14:01:07Z",
                "sequence": 2,
                "payload": {
                    "event_at": "2026-07-20T14:01:06.900000Z",
                    "bid": "100.40",
                    "ask": "100.50",
                    "bid_size": "100",
                    "ask_size": "100",
                },
            },
            {
                "event_id": "quote_recovered_after_stop_latency",
                "event_type": "quote",
                "symbol": "SPY",
                "available_at": "2026-07-20T14:01:08Z",
                "sequence": 3,
                "payload": {
                    "event_at": "2026-07-20T14:01:07.900000Z",
                    "bid": "101.00",
                    "ask": "101.10",
                    "bid_size": "100",
                    "ask_size": "100",
                },
            },
        ]
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def registered_variant() -> RegisteredParameterVariant:
    values = {
        "variant_id": "max_spread_plus_10_v1",
        "parameter_name": "max_spread_bps",
        "direction": "plus_10_percent",
        "registered_at_utc": datetime(2026, 7, 21, 12, tzinfo=UTC),
    }
    return RegisteredParameterVariant(
        **values,
        ledger_entry_sha256=parameter_variant_registration_sha256(**values),
    )


def complete_registered_variant_grid() -> tuple[RegisteredParameterVariant, ...]:
    registrations: list[RegisteredParameterVariant] = []
    for parameter_name in REQUIRED_SENSITIVITY_PARAMETERS:
        for direction in ("minus_10_percent", "plus_10_percent"):
            values = {
                "variant_id": f"{parameter_name}_{direction}_v1",
                "parameter_name": parameter_name,
                "direction": direction,
                "registered_at_utc": datetime(2026, 7, 21, 12, tzinfo=UTC),
            }
            registrations.append(
                RegisteredParameterVariant(
                    **values,
                    ledger_entry_sha256=parameter_variant_registration_sha256(
                        **values
                    ),
                )
            )
    return tuple(registrations)


def forged_variant_ledger_evidence(
    registrations: tuple[RegisteredParameterVariant, ...],
) -> tuple[ParameterVariantLedgerEvidence, ...]:
    ledger_sha256 = hashlib.sha256(b"caller-forged-ledger").hexdigest()
    return tuple(
        ParameterVariantLedgerEvidence(
            variant_id=registration.variant_id,
            ledger_sha256=ledger_sha256,
            ledger_record_sha256=hashlib.sha256(
                f"caller-forged:{registration.variant_id}".encode("utf-8")
            ).hexdigest(),
            ledger_sequence=index,
            validation_status="RUNNER_VALIDATED_PRE_ACCESS_PREREGISTRATION",
            population_accessed_before_registration=False,
            split_accessed_before_registration=False,
            results_observed_before_registration=False,
            result_status="NOT_EVALUATED",
        )
        for index, registration in enumerate(registrations, start=1)
    )


class EvaluationBundleTests(unittest.TestCase):
    def test_quote_targets_use_bid_and_regular_close_is_half_open(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = add_close_boundary_quotes(mature_fixture(root, "close-boundary"))
            loaded = load_replay_fixture(path)
            bars, quotes = _market_events(loaded)
            session = loaded.engine.strategy.calendar.require_session(
                datetime(2026, 7, 20, tzinfo=UTC).date()
            )
            by_id = {quote.event.event_id: quote for quote in quotes}
            before = by_id["quote_immediately_before_close"]
            at_close = by_id["quote_at_close"]

            mark = _latest_mark(
                bars,
                quotes,
                maximum_index=before.index,
                minimum_index=before.index - 1,
                before_utc=session.close_utc,
            )
            self.assertIsNotNone(mark)
            assert mark is not None
            _, low, high, _, _, kind = mark
            self.assertEqual("quote", kind)
            self.assertEqual(before.quote.bid, low)
            self.assertEqual(before.quote.bid, high)
            ask_only_target = Decimal("101")
            self.assertGreaterEqual(before.quote.ask, ask_only_target)
            self.assertLess(high, ask_only_target)

            self.assertIs(
                before,
                _first_quote(
                    quotes,
                    minimum_index=before.index,
                    minimum_available_at=before.event.available_at,
                    before_utc=session.close_utc,
                ),
            )
            self.assertIsNone(
                _first_quote(
                    quotes,
                    minimum_index=at_close.index,
                    minimum_available_at=at_close.event.available_at,
                    before_utc=session.close_utc,
                )
            )
            self.assertIsNone(
                _first_mark(
                    bars,
                    quotes,
                    minimum_index=at_close.index,
                    minimum_available_at=at_close.event.available_at,
                    before_utc=session.close_utc,
                )
            )
            self.assertEqual(
                before.index,
                _latency_index(
                    loaded.events,
                    start_index=before.index,
                    latency_events=0,
                    not_before_utc=before.event.available_at,
                    before_utc=session.close_utc,
                ),
            )
            self.assertIsNone(
                _latency_index(
                    loaded.events,
                    start_index=at_close.index,
                    latency_events=0,
                    not_before_utc=at_close.event.available_at,
                    before_utc=session.close_utc,
                )
            )

    def test_buy_hold_decision_binds_entry_only_and_schedules_close(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            loaded = load_replay_fixture(
                add_close_boundary_quotes(
                    mature_fixture(Path(temporary), "buy-hold-lineage")
                )
            )
            signal = _buy_hold_signal(loaded)
            self.assertIsNotNone(signal)
            assert signal is not None
            session = loaded.engine.strategy.calendar.require_session(signal.session_date)
            self.assertEqual((signal.decision_quote.event.event_id,), signal.source_event_ids)
            self.assertEqual(session.close_utc, signal.exit_at_utc)
            self.assertTrue(signal.session_close_exit)
            self.assertIsNone(signal.forced_exit_event_id)

    def test_candidate_regime_uses_decision_availability_timestamp(self) -> None:
        loaded = load_replay_fixture(SOURCE_FIXTURE)
        arm = evaluate_context_arm(loaded, BASE)
        candidate = arm.result.candidates[0]
        with patch(
            "alpaca_bot.evaluation_bundle._regime_for_candidate",
            return_value="risk_on",
        ) as regime:
            signal = _signal_from_strategy_arm(
                loaded,
                arm,
                required_baseline_id=None,
            )
        self.assertIsNotNone(signal)
        regime.assert_called_once_with(loaded, candidate.available_at_utc)

    def test_imputed_opening_high_that_suppresses_breakout_is_explicit(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = mature_fixture(Path(temporary), "imputed-suppressed-breakout")
            document = json.loads(path.read_text(encoding="utf-8"))
            opening = next(
                event for event in document["events"]
                if event["event_id"] == "bar_open_10"
            )
            opening["payload"]["high"] = "200"
            opening["payload"]["bar_origin"] = IMPUTED_BAR_ORIGIN
            path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
            loaded = load_replay_fixture(path)
            arm = evaluate_context_arm(loaded, BASE)

            self.assertEqual((), arm.result.candidates)
            self.assertEqual(
                IMPUTED_BAR_NO_TRADE_REASON,
                _strategy_arm_no_trade_reason(
                    loaded,
                    arm,
                    "context_no_qualifying_candidate",
                ),
            )

    def test_stop_trigger_then_recovery_uses_one_consistent_exit_quote(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            loaded = load_replay_fixture(
                add_stop_recovery_quotes(
                    mature_fixture(Path(temporary), "stop-recovery")
                )
            )
            arm = evaluate_context_arm(loaded, BASE)
            signal = _signal_from_strategy_arm(
                loaded,
                arm,
                required_baseline_id=None,
            )
            self.assertIsNotNone(signal)
            assert signal is not None
            protocol = json.loads(DEFAULT_PROTOCOL_PATH.read_text(encoding="utf-8"))
            policy = _scenario_policies(protocol)["optimistic"]
            decision = _decision_row(
                loaded,
                arm_id=CONTEXT_EVALUATION_ARM_ID,
                required_baseline_id=None,
                strategy_id=CONTEXT_STRATEGY_ID,
                policy=policy,
                signal=signal,
                no_trade_reason="unused",
                parameter_set_sha256=signal.parameter_set_sha256,
            )
            outcome = _simulate_outcome(
                loaded,
                dataset_sha256=hashlib.sha256(b"stop-recovery").hexdigest(),
                decision=decision,
                signal=signal,
                policy=policy,
            )
            self.assertEqual("filled", outcome.status.value)
            self.assertIsNotNone(outcome.execution_cost_usd)
            assert outcome.execution_cost_usd is not None
            self.assertGreaterEqual(outcome.execution_cost_usd, Decimal("0"))
            self.assertIn(
                "quote_recovered_after_stop_latency",
                outcome.source_event_ids,
            )

    def test_multi_session_trade_and_no_trade_allow_observed_spread_variation(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trade_path = mature_fixture(root, "mixed-trade")
            no_trade_path = mature_fixture(root, "mixed-no-trade")
            no_trade_document = json.loads(no_trade_path.read_text(encoding="utf-8"))
            no_trade_path.write_text(
                json.dumps(no_trade_document).replace("2026-07-20", "2026-07-21")
                + "\n",
                encoding="utf-8",
            )
            mark_imputed_bar(no_trade_path, "bar_open_10")

            bundle = build_evaluation_bundle(
                (
                    load_replay_fixture(trade_path),
                    load_replay_fixture(no_trade_path),
                )
            )
            context = next(
                item
                for item in bundle.arm_evaluations
                if item.evaluation_arm_id == CONTEXT_EVALUATION_ARM_ID
                and item.scenario_id == "base"
            )

            self.assertEqual(2, context.summary.independent_opportunities)
            self.assertEqual(2, context.summary.unique_sessions)
            self.assertEqual(1, context.summary.trade_count)
            self.assertEqual(1, context.summary.no_trade_count)

    def test_registered_latency_floor_cannot_reuse_a_pre_floor_quote(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            loaded = load_replay_fixture(mature_fixture(root, "latency-floor"))
            _, quotes = _market_events(loaded)
            decision_quote = next(
                item for item in quotes if item.event.event_id == "quote_decision"
            )
            not_before = decision_quote.event.available_at + timedelta(
                milliseconds=100
            )
            eligible_index = _latency_index(
                loaded.events,
                start_index=decision_quote.index,
                latency_events=0,
                not_before_utc=not_before,
            )

            self.assertIsNotNone(eligible_index)
            assert eligible_index is not None
            self.assertGreater(eligible_index, decision_quote.index)
            self.assertGreaterEqual(
                loaded.events[eligible_index].available_at,
                not_before,
            )
            self.assertIsNone(
                _latest_quote(
                    quotes,
                    maximum_index=eligible_index,
                    minimum_available_at=not_before,
                )
            )

    def test_imputed_strategy_sources_are_explicit_no_trade_but_quote_arms_remain(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = mature_fixture(root, "imputed-source")
            add_exit_quote(path, "imputed-source")
            mark_imputed_bar(path, "bar_open_10")
            bundle = build_evaluation_bundle(
                (load_replay_fixture(path),),
                registered_parameter_variants=(registered_variant(),),
            )

            by_arm = {
                item.evaluation_arm_id: item
                for item in bundle.arm_evaluations
                if item.scenario_id == "base"
            }
            for arm_id in (
                CONTEXT_EVALUATION_ARM_ID,
                PRICE_ONLY_EVALUATION_ARM_ID,
            ):
                with self.subTest(arm_id=arm_id):
                    evaluation = by_arm[arm_id]
                    self.assertEqual(0, evaluation.summary.trade_count)
                    self.assertEqual(1, evaluation.summary.no_trade_count)
                    self.assertEqual(
                        ((IMPUTED_BAR_NO_TRADE_REASON,),),
                        evaluation.decision_no_trade_reason_codes,
                    )

            buy_hold = by_arm[BUY_HOLD_ARM_ID]
            self.assertEqual(1, buy_hold.summary.trade_count)
            self.assertEqual(((),), buy_hold.decision_no_trade_reason_codes)
            base_random = next(
                item
                for item in bundle.random_distributions
                if item.scenario_id == "base"
            )
            self.assertTrue(
                all(
                    seed.evaluation.summary.trade_count == 1
                    for seed in base_random.seed_evaluations
                )
            )
            variant = bundle.parameter_sensitivity[0].stressed_evaluation
            self.assertEqual(0, variant.summary.trade_count)
            self.assertEqual(
                ((IMPUTED_BAR_NO_TRADE_REASON,),),
                variant.decision_no_trade_reason_codes,
            )
            self.assertIn(
                "imputed_bars_excluded_from_bar_dependent_decisions",
                bundle.limitations,
            )

    def test_mean_reversion_skips_imputed_dependency_and_retains_reason(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = mark_imputed_bar(
                mean_reversion_fixture(root),
                "bar_open_27",
            )
            loaded = load_replay_fixture(path)
            signal, reason = _mean_reversion_signal(loaded)
            self.assertIsNone(signal)
            self.assertEqual(IMPUTED_BAR_NO_TRADE_REASON, reason)

            bundle = build_evaluation_bundle((loaded,))
            evaluation = next(
                item
                for item in bundle.arm_evaluations
                if item.evaluation_arm_id == MEAN_REVERSION_ARM_ID
                and item.scenario_id == "base"
            )
            self.assertEqual(0, evaluation.summary.trade_count)
            self.assertEqual(
                ((IMPUTED_BAR_NO_TRADE_REASON,),),
                evaluation.decision_no_trade_reason_codes,
            )

    def test_imputed_outcome_bar_cannot_be_used_as_an_execution_mark(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = mature_fixture(root, "imputed-mark")
            mark_imputed_bar(path, "bar_outcome_imputed-mark")
            bundle = build_evaluation_bundle((load_replay_fixture(path),))
            evaluation = next(
                item
                for item in bundle.arm_evaluations
                if item.evaluation_arm_id == CONTEXT_EVALUATION_ARM_ID
                and item.scenario_id == "base"
            )
            self.assertEqual(1, evaluation.summary.trade_count)
            self.assertEqual(1, evaluation.summary.unscored_count)

    def test_four_symbol_transport_projections_share_one_population_identity(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            sessions = tuple(
                load_replay_fixture(
                    mature_fixture(root, symbol.lower(), symbol=symbol)
                )
                for symbol in ("SPY", "QQQ", "IWM", "DIA")
            )

            bundle = build_evaluation_bundle(
                sessions,
                registered_parameter_variants=(registered_variant(),),
            )

            context = next(
                item
                for item in bundle.arm_evaluations
                if item.evaluation_arm_id == CONTEXT_EVALUATION_ARM_ID
                and item.scenario_id == "base"
            )
            self.assertEqual(4, context.summary.independent_opportunities)
            self.assertEqual(1, context.summary.unique_sessions)
            self.assertEqual(4, len(context.decision_sha256s))
            self.assertEqual(4, len(set(context.decision_sha256s)))
            self.assertEqual(4, len(bundle.fixture_sha256s))
            self.assertEqual(1, len(bundle.parameter_sensitivity))
            self.assertFalse(bundle.parameter_sensitivity[0].selected_for_strategy)

    def test_transport_projection_does_not_hide_non_universe_parameter_change(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            spy = load_replay_fixture(mature_fixture(root, "spy", symbol="SPY"))
            qqq_path = mature_fixture(root, "qqq", symbol="QQQ")
            qqq_document = json.loads(qqq_path.read_text(encoding="utf-8"))
            qqq_document["feed"] = "sip"
            qqq_path.write_text(
                json.dumps(qqq_document, sort_keys=True, separators=(",", ":"))
                + "\n",
                encoding="utf-8",
            )
            qqq = load_replay_fixture(qqq_path)

            with self.assertRaisesRegex(
                EvaluationBundleError,
                "non-universe frozen strategy parameters differ",
            ):
                build_evaluation_bundle((spy, qqq))

    def test_complete_bundle_is_deterministic_broker_free_and_separately_labeled(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            loaded = load_replay_fixture(mature_fixture(root, "deterministic"))
            first = build_evaluation_bundle((loaded,))
            second = build_evaluation_bundle((loaded,))

            self.assertEqual(first.bundle_sha256, second.bundle_sha256)
            self.assertEqual(24, len(first.arm_evaluations))
            self.assertEqual(
                tuple(SCENARIOS),
                tuple(
                    item.scenario_id
                    for item in first.arm_evaluations
                    if item.evaluation_arm_id == V2_EVALUATION_ARM_ID
                ),
            )
            self.assertEqual(tuple(SCENARIOS), tuple(
                item.scenario_id for item in first.random_distributions
            ))
            self.assertTrue(
                all(item.seed_count == RANDOM_SEED_COUNT for item in first.random_distributions)
            )
            self.assertTrue(
                all(
                    tuple(seed.seed_index for seed in item.seed_evaluations)
                    == tuple(range(RANDOM_SEED_COUNT))
                    for item in first.random_distributions
                )
            )
            base_random = next(
                item for item in first.random_distributions if item.scenario_id == "base"
            )
            self.assertGreater(base_random.scored_seed_count, 0)
            self.assertGreater(base_random.unscored_seed_count, 0)
            self.assertEqual(
                RANDOM_SEED_COUNT,
                base_random.scored_seed_count + base_random.unscored_seed_count,
            )
            self.assertEqual(
                "NOT_EVALUABLE_UNSCORED_SEEDS",
                base_random.quantile_status,
            )
            self.assertIsNone(base_random.net_expectancy_p05_usd)
            self.assertIsNone(base_random.net_expectancy_median_usd)
            self.assertIsNone(base_random.net_expectancy_p95_usd)
            arm_ids = {item.evaluation_arm_id for item in first.arm_evaluations}
            self.assertEqual(
                {
                    CONTEXT_EVALUATION_ARM_ID,
                    NO_TRADE_ARM_ID,
                    BUY_HOLD_ARM_ID,
                    PRICE_ONLY_EVALUATION_ARM_ID,
                    V2_EVALUATION_ARM_ID,
                    MEAN_REVERSION_ARM_ID,
                },
                arm_ids,
            )
            self.assertNotEqual(
                CONTEXT_EVALUATION_ARM_ID,
                PRICE_ONLY_EVALUATION_ARM_ID,
            )
            self.assertTrue(
                all(
                    item.summary.independent_opportunities == 1
                    for item in first.arm_evaluations
                )
            )
            gate_0 = {
                clause.clause_id: clause for clause in first.gate_evaluation.gate_0_clauses
            }
            for clause_id in (
                "G0.1_frozen_strategy_parity",
                "G0.3_required_baselines",
                "G0.7_executor_isolation",
                "G0.8_shadow_only_safety",
            ):
                self.assertEqual(ClauseStatus.NOT_EVALUABLE, gate_0[clause_id].status)
            gate_1 = {
                clause.clause_id: clause for clause in first.gate_evaluation.gate_1_clauses
            }
            self.assertEqual(
                ClauseStatus.NOT_EVALUABLE,
                gate_1["G1.10_random_distribution"].status,
            )
            self.assertIn(
                "random_matched_hold_realized_vector_not_bound",
                gate_1["G1.10_random_distribution"].reason_codes,
            )
            self.assertEqual("FAIL_TO_ADVANCE", first.gate_evaluation.result)
            self.assertEqual("NO_EDGE_CLAIM", first.edge_status)
            self.assertFalse(first.automatic_promotion)
            self.assertEqual("SHADOW_ONLY", first.adaptive_model_authority)
            self.assertEqual("FORBIDDEN", first.live_money_execution)
            self.assertEqual(
                (0, 0, 0, 0, 0, 0, 0),
                (
                    first.broker_clients_constructed,
                    first.order_intents_created,
                    first.client_order_ids_created,
                    first.submissions,
                    first.cancellations,
                    first.replacements,
                    first.position_mutations,
                ),
            )

    def test_mean_reversion_is_an_implemented_causal_baseline(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            bundle = build_evaluation_bundle(
                (load_replay_fixture(mean_reversion_fixture(root)),)
            )
            mean_reversion = next(
                item
                for item in bundle.arm_evaluations
                if item.evaluation_arm_id == MEAN_REVERSION_ARM_ID
                and item.scenario_id == "base"
            )
            context = next(
                item
                for item in bundle.arm_evaluations
                if item.evaluation_arm_id == CONTEXT_EVALUATION_ARM_ID
                and item.scenario_id == "base"
            )
            self.assertEqual(1, mean_reversion.summary.trade_count)
            self.assertEqual(0, mean_reversion.summary.no_trade_count)
            self.assertEqual(0, context.summary.trade_count)
            self.assertEqual(1, context.summary.no_trade_count)

    def test_only_content_addressed_preregistered_variants_are_evaluated(self) -> None:
        with self.assertRaises(EvaluationBundleError):
            RegisteredParameterVariant(
                variant_id="tampered",
                parameter_name="max_spread_bps",
                direction="plus_10_percent",
                registered_at_utc=datetime(2026, 7, 21, 12, tzinfo=UTC),
                ledger_entry_sha256="0" * 64,
            )

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            bundle = build_evaluation_bundle(
                (load_replay_fixture(mature_fixture(root, "variant")),),
                registered_parameter_variants=(registered_variant(),),
            )
            self.assertEqual(1, len(bundle.parameter_sensitivity))
            result = bundle.parameter_sensitivity[0]
            self.assertEqual("20", result.center_value)
            self.assertEqual("22.0", result.variant_value)
            self.assertFalse(result.selected_for_strategy)
            clause = next(
                item
                for item in bundle.gate_evaluation.gate_1_clauses
                if item.clause_id == "G1.19_parameter_sensitivity"
            )
            self.assertEqual(ClauseStatus.NOT_EVALUABLE, clause.status)
            gate_0 = next(
                item
                for item in bundle.gate_evaluation.gate_0_clauses
                if item.clause_id == "G0.5_population_splits_seeds_sensitivity"
            )
            self.assertEqual(ClauseStatus.NOT_EVALUABLE, gate_0.status)
            self.assertIn(
                "bundle_variant_ledger_bytes_not_verified",
                gate_0.reason_codes,
            )

    def test_forged_variant_provenance_cannot_pass_preregistration_gate(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            loaded = load_replay_fixture(mature_fixture(root, "forged-ledger"))
            registrations = complete_registered_variant_grid()
            fixture_sha256 = loaded.fixture_sha256
            qualification = QualificationEvidence(
                population_manifest_sha256=hashlib.sha256(
                    b"forged-population-manifest"
                ).hexdigest(),
                split_manifest_sha256=hashlib.sha256(
                    b"forged-split-manifest"
                ).hexdigest(),
                criteria_sha256=hashlib.sha256(
                    DEFAULT_CRITERIA_PATH.read_bytes()
                ).hexdigest(),
                denominator_fixture_sha256s=(fixture_sha256,),
                oos_fixture_sha256s=(fixture_sha256,),
                untouched_fixture_sha256s=(fixture_sha256,),
                fold_assignments=((fixture_sha256, "fold_1"),),
            )

            missing_provenance_bundle = build_evaluation_bundle(
                (loaded,),
                registered_parameter_variants=registrations,
                qualification_evidence=qualification,
            )
            missing_provenance_gate = next(
                item
                for item in missing_provenance_bundle.gate_evaluation.gate_0_clauses
                if item.clause_id == "G0.5_population_splits_seeds_sensitivity"
            )
            self.assertEqual(
                ClauseStatus.NOT_EVALUABLE,
                missing_provenance_gate.status,
            )
            self.assertIn(
                "retained_ledger_provenance_complete=False",
                str(missing_provenance_gate.observed),
            )

            bundle = build_evaluation_bundle(
                (loaded,),
                registered_parameter_variants=registrations,
                parameter_variant_ledger_evidence=forged_variant_ledger_evidence(
                    registrations
                ),
                qualification_evidence=qualification,
            )

            gate_0 = next(
                item
                for item in bundle.gate_evaluation.gate_0_clauses
                if item.clause_id == "G0.5_population_splits_seeds_sensitivity"
            )
            self.assertEqual(ClauseStatus.NOT_EVALUABLE, gate_0.status)
            self.assertIn("population_bound=True", str(gate_0.observed))
            self.assertIn("registered_grid_complete=True", str(gate_0.observed))
            self.assertIn(
                "retained_ledger_provenance_complete=True",
                str(gate_0.observed),
            )
            self.assertIn("bundle_ledger_bytes_verified=False", str(gate_0.observed))
            self.assertIn(
                "bundle_variant_ledger_bytes_not_verified",
                gate_0.reason_codes,
            )
            gate_1 = next(
                item
                for item in bundle.gate_evaluation.gate_1_clauses
                if item.clause_id == "G1.19_parameter_sensitivity"
            )
            self.assertEqual(ClauseStatus.NOT_EVALUABLE, gate_1.status)
            self.assertIn("sensitivity_grid_complete=False", str(gate_1.observed))

    def test_authoritative_criteria_bytes_are_mandatory(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = load_replay_fixture(mature_fixture(root, "criteria"))
            criteria = root / "ADVANCEMENT_CRITERIA.md"
            criteria.write_bytes(DEFAULT_CRITERIA_PATH.read_bytes() + b"\nchanged\n")
            with self.assertRaisesRegex(
                EvaluationBundleError,
                "authoritative advancement criteria hash mismatch",
            ):
                build_evaluation_bundle((fixture,), criteria_path=criteria)

    def test_module_has_no_execution_or_network_imports(self) -> None:
        source = (
            Path(__file__).parents[1] / "alpaca_bot" / "evaluation_bundle.py"
        ).read_bytes()
        digest = hashlib.sha256(source).hexdigest()
        self.assertEqual(64, len(digest))
        text = source.decode("utf-8")
        for forbidden in (
            "from .broker import",
            "from .alpaca_paper_execution_adapter import",
            "TradingClient",
            "requests.",
            "urllib.",
        ):
            self.assertNotIn(forbidden, text)


if __name__ == "__main__":
    unittest.main()
