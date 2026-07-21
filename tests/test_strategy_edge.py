from __future__ import annotations

from dataclasses import FrozenInstanceError, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import unittest

from alpaca_bot.strategy_edge import (
    BASELINE_ARM_ALIASES,
    CANONICAL_BASELINE_ARM_IDS,
    DecisionAction,
    DecisionRow,
    ExecutionAssumptions,
    IntendedOrderEconomics,
    OutcomeRow,
    OutcomeStatus,
    REQUIRED_BASELINE_IDS,
    SensitivityPoint,
    StrategyEdgeError,
    ValueStatus,
    canonical_row_sha256,
    evaluate_strategy_edge,
    protocol_document_sha256,
    validate_protocol_document,
)


ROOT = Path(__file__).resolve().parents[1]
PROTOCOL = ROOT / "artifacts" / "research" / "strategy_edge_preregistration_v1.json"
ZERO_HASH = "0" * 64
ONE_HASH = "1" * 64


def assumptions() -> ExecutionAssumptions:
    return ExecutionAssumptions(
        scenario_id="stressed",
        quoted_spread_bps=Decimal("4"),
        slippage_bps_per_side=Decimal("3"),
        latency_ms=1000,
        modeled_fill_fraction=Decimal("0.80"),
        rejection_probability=Decimal("0.02"),
        cancellation_probability=Decimal("0.02"),
        fees_bps_round_trip=Decimal("0.20"),
        fractional_share_increment=Decimal("0.000001"),
    )


def order() -> IntendedOrderEconomics:
    return IntendedOrderEconomics(
        symbol="SPY",
        side="buy",
        order_type="market",
        time_in_force="day",
        quantity=None,
        notional_usd=Decimal("100"),
        reference_bid=Decimal("499.99"),
        reference_ask=Decimal("500.01"),
        limit_price=None,
        estimated_gross_notional_usd=Decimal("100"),
        maximum_holding_seconds=3600,
    )


def decision(
    index: int,
    *,
    action: DecisionAction = DecisionAction.TRADE,
    opportunity_id: str | None = None,
    session: date | None = None,
    regime: str = "risk_on",
    duplicate_of: str | None = None,
) -> DecisionRow:
    decided = datetime(2026, 1, 2 + index, 14, 31, tzinfo=timezone.utc)
    is_trade = action is DecisionAction.TRADE
    reasons = ("signal_confirmed",) if is_trade else (("duplicate_signal",) if duplicate_of else ("missing_quote",))
    return DecisionRow(
        decision_id=f"decision_{index}",
        opportunity_id=opportunity_id or f"opportunity_{index}",
        evaluation_arm_id="CONTEXT_GATED_ORB_DRAFT_V1",
        required_baseline_id=None,
        strategy_id="ORB_30M_EXPIRY_5M_V1",
        symbol="SPY",
        session_date=session or decided.date(),
        regime=regime,
        observed_at_utc=decided - timedelta(seconds=1),
        available_at_utc=decided - timedelta(milliseconds=100),
        decided_at_utc=decided,
        information_cutoff_at_utc=decided,
        signal="long_entry" if is_trade else None,
        signal_status=ValueStatus.PRESENT if is_trade else ValueStatus.NOT_APPLICABLE,
        confidence=None,
        confidence_status=ValueStatus.UNSCORED_RULE_BASED,
        confidence_semantics="unscored_rule_based",
        action=action,
        reason_codes=reasons,
        no_trade_reason_codes=() if is_trade else reasons,
        intended_order=order() if is_trade else None,
        execution_assumptions=assumptions(),
        source_event_ids=(f"event_{index}",),
        source_record_sha256s=(ZERO_HASH,),
        input_snapshot_sha256=ZERO_HASH,
        parameter_set_sha256=ONE_HASH,
        duplicate_of_decision_id=duplicate_of,
    )


def outcome(
    row: DecisionRow,
    status: OutcomeStatus,
    *,
    gross: str = "0",
    cost: str = "0",
    gross_bps: str = "0",
    net_bps: str = "0",
) -> OutcomeRow:
    end = row.decided_at_utc + timedelta(minutes=60)
    if status is OutcomeStatus.UNAVAILABLE:
        values = dict(
            fill_fraction=None,
            gross_pnl_usd=None,
            execution_cost_usd=None,
            net_pnl_usd=None,
            gross_return_bps=None,
            net_return_bps=None,
            unavailable_reason_codes=("missing_exit_quote",),
        )
    else:
        fill = "1" if status is OutcomeStatus.FILLED else ("0.5" if status is OutcomeStatus.PARTIAL else "0")
        gross_value = Decimal(gross)
        cost_value = Decimal(cost)
        values = dict(
            fill_fraction=Decimal(fill),
            gross_pnl_usd=gross_value,
            execution_cost_usd=cost_value,
            net_pnl_usd=gross_value - cost_value,
            gross_return_bps=Decimal(gross_bps),
            net_return_bps=Decimal(net_bps),
            unavailable_reason_codes=(),
        )
    return OutcomeRow(
        outcome_id=f"outcome_{row.decision_id}",
        decision_id=row.decision_id,
        opportunity_id=row.opportunity_id,
        evaluation_arm_id=row.evaluation_arm_id,
        symbol=row.symbol,
        regime=row.regime,
        decision_at_utc=row.decided_at_utc,
        holding_end_at_utc=end,
        outcome_observed_at_utc=end,
        outcome_available_at_utc=end + timedelta(milliseconds=100),
        scored_at_utc=end + timedelta(seconds=1),
        status=status,
        execution_scenario_id=row.execution_assumptions.scenario_id,
        source_event_ids=(f"outcome_event_{row.decision_id}",),
        source_record_sha256s=(ONE_HASH,),
        **values,
    )


def evaluate(rows: list[DecisionRow], results: list[OutcomeRow]):
    return evaluate_strategy_edge(
        rows,
        results,
        latency_unavailable_reason="not_run",
        parameter_unavailable_reason="not_run",
    )


class StrategyEdgeProtocolTests(unittest.TestCase):
    def test_protocol_hash_and_frozen_baseline_aliases(self) -> None:
        document = json.loads(PROTOCOL.read_text(encoding="utf-8"))
        validate_protocol_document(document)
        self.assertEqual(tuple(document["required_baseline_ids"]), REQUIRED_BASELINE_IDS)
        self.assertEqual(tuple(document["canonical_baseline_arm_ids"]), CANONICAL_BASELINE_ARM_IDS)
        self.assertEqual(document["baseline_aliases"], dict(BASELINE_ARM_ALIASES))
        self.assertEqual(document["integrity"]["sha256"], protocol_document_sha256(document))
        self.assertEqual("PRE_REGISTERED_EXPERIMENT", document["status"])
        self.assertEqual("FROZEN_V1", document["specification_status"])
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", document["strategy_id"])
        self.assertEqual("NO_EDGE_CLAIM", document["edge_status"])
        self.assertEqual("HUMAN_PRE_REGISTERED", document["registration_origin"])
        self.assertTrue(document["preregistration_effective"])
        self.assertEqual(document["registered_at_utc"], document["human_frozen_at_utc"])
        self.assertEqual([], document["unresolved_strategy_choices"])
        self.assertEqual(4, len(document["resolved_strategy_choices"]))
        self.assertEqual(
            "BLOCKED_REMAINING_FRAMEWORK_REQUIREMENTS",
            document["implementation_scope"]["gate_0_framework_parity"],
        )
        self.assertTrue(document["implementation_scope"]["immutable_row_schemas"].startswith("PARTIAL_CORE_ROWS_ONLY"))
        self.assertIn("NOT_IMPLEMENTED", {row["generator_status"] for row in document["baselines"]})
        for row in document["authoritative_documents"]:
            payload = (ROOT / row["path"]).read_bytes()
            self.assertEqual(row["length_bytes"], len(payload))
            self.assertEqual(row["sha256"], hashlib.sha256(payload).hexdigest())

    def test_criteria_summary_cannot_authorize_advancement(self) -> None:
        document = json.loads(PROTOCOL.read_text(encoding="utf-8"))
        authority = document["advancement_criteria_authority"]
        self.assertEqual("NON_AUTHORITATIVE_SUMMARY_ONLY", authority["json_advancement_criteria_status"])
        self.assertFalse(authority["summary_may_produce_a_pass"])
        self.assertEqual("docs/ADVANCEMENT_CRITERIA.md", authority["authoritative_path"])
        authority["summary_may_produce_a_pass"] = True
        with self.assertRaisesRegex(StrategyEdgeError, "safely subordinate"):
            validate_protocol_document(document)

    def test_unresolved_draft_cannot_claim_effective_preregistration(self) -> None:
        document = json.loads(PROTOCOL.read_text(encoding="utf-8"))
        document["unresolved_strategy_choices"] = [
            {"field": "signal_to_decision_expiry", "status": "UNRESOLVED"}
        ]
        with self.assertRaisesRegex(StrategyEdgeError, "unresolved choices"):
            validate_protocol_document(document)

    def test_registration_requires_human_timestamp_and_freeze_binding(self) -> None:
        document = json.loads(PROTOCOL.read_text(encoding="utf-8"))
        document["human_frozen_at_utc"] = None
        with self.assertRaisesRegex(StrategyEdgeError, "human preregistration"):
            validate_protocol_document(document)
        document = json.loads(PROTOCOL.read_text(encoding="utf-8"))
        document["strategy_specification_freeze"]["specification_sha256"] = "bad"
        with self.assertRaisesRegex(StrategyEdgeError, "freeze binding"):
            validate_protocol_document(document)

    def test_rows_are_immutable_and_reject_noncausal_timestamps(self) -> None:
        row = decision(0)
        with self.assertRaises(FrozenInstanceError):
            row.signal = None  # type: ignore[misc]
        with self.assertRaises(StrategyEdgeError):
            DecisionRow(
                **{
                    **{field: getattr(row, field) for field in row.__dataclass_fields__},
                    "available_at_utc": row.decided_at_utc + timedelta(seconds=1),
                }
            )
        with self.assertRaises(StrategyEdgeError):
            replace(assumptions(), quoted_spread_bps=1.5)  # type: ignore[arg-type]

    def test_registered_orb_cannot_claim_unbacked_calibrated_confidence(self) -> None:
        row = decision(0)
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", row.strategy_id)
        self.assertIsNone(row.confidence)
        self.assertEqual(ValueStatus.UNSCORED_RULE_BASED, row.confidence_status)
        with self.assertRaisesRegex(StrategyEdgeError, "no calibrated confidence"):
            replace(
                row,
                confidence=Decimal("0.70"),
                confidence_status=ValueStatus.PRESENT,
                confidence_semantics="calibrated_probability",
            )

    def test_explicit_no_trade_has_zero_opportunity_expectancy(self) -> None:
        row = decision(0, action=DecisionAction.NO_TRADE)
        result = evaluate([row], [outcome(row, OutcomeStatus.NO_TRADE)])
        self.assertEqual(1, result.independent_opportunities)
        self.assertEqual(0, result.trade_count)
        self.assertEqual(1, result.no_trade_count)
        self.assertEqual(Decimal("0"), result.gross_expectancy_usd)
        self.assertEqual(Decimal("0"), result.net_expectancy_usd)
        self.assertEqual(Decimal("0"), result.maximum_drawdown_fraction)
        self.assertIsNone(result.win_rate)

    def test_metrics_are_all_opportunity_deterministic_and_regime_sliced(self) -> None:
        winner = decision(0, regime="risk_on")
        loser = decision(1, regime="range_bound")
        flat = decision(2, action=DecisionAction.NO_TRADE, regime="risk_off")
        results = [
            outcome(winner, OutcomeStatus.FILLED, gross="2", cost="0.5", gross_bps="200", net_bps="150"),
            outcome(loser, OutcomeStatus.FILLED, gross="-1", cost="0.5", gross_bps="-100", net_bps="-150"),
            outcome(flat, OutcomeStatus.NO_TRADE),
        ]
        first = evaluate([winner, loser, flat], results)
        second = evaluate([flat, winner, loser], list(reversed(results)))
        self.assertEqual(first.to_dict(), second.to_dict())
        self.assertEqual(Decimal("1") / Decimal("3"), first.gross_expectancy_usd)
        self.assertEqual(Decimal("0"), first.net_expectancy_usd)
        self.assertEqual(Decimal("0.5"), first.win_rate)
        self.assertEqual(Decimal("1"), first.profit_factor)
        self.assertEqual(Decimal("0.5"), first.false_positive_rate)
        self.assertEqual(Decimal("0.015"), first.maximum_drawdown_fraction)
        self.assertEqual(("range_bound", "risk_off", "risk_on"), tuple(row.regime for row in first.regime_slices))
        self.assertEqual(canonical_row_sha256(first), canonical_row_sha256(second))

    def test_nonfill_affects_opportunity_expectancy_but_not_closed_trade_win_rate(self) -> None:
        filled = decision(0)
        rejected = decision(1)
        result = evaluate(
            [filled, rejected],
            [
                outcome(filled, OutcomeStatus.FILLED, gross="1.2", cost="0.2", gross_bps="120", net_bps="100"),
                outcome(rejected, OutcomeStatus.REJECTED),
            ],
        )
        self.assertEqual(2, result.trade_count)
        self.assertEqual(1, result.rejected_count)
        self.assertEqual(Decimal("0.5"), result.net_expectancy_usd)
        self.assertEqual(Decimal("1"), result.closed_trade_net_expectancy_usd)
        self.assertEqual(Decimal("1"), result.win_rate)
        self.assertIsNone(result.profit_factor)

    def test_unavailable_outcome_never_silently_drops_from_denominator(self) -> None:
        row = decision(0)
        result = evaluate([row], [outcome(row, OutcomeStatus.UNAVAILABLE)])
        self.assertEqual(1, result.independent_opportunities)
        self.assertEqual(1, result.unscored_count)
        self.assertIsNone(result.net_expectancy_usd)
        self.assertIn(("net_expectancy_usd", "unscored_opportunities"), result.unavailable_metrics)

    def test_duplicate_signal_is_suppressed_without_a_second_opportunity(self) -> None:
        primary = decision(0, opportunity_id="stable_opportunity")
        duplicate = decision(
            1,
            action=DecisionAction.NO_TRADE,
            opportunity_id="stable_opportunity",
            session=primary.session_date,
            duplicate_of=primary.decision_id,
        )
        result = evaluate(
            [duplicate, primary],
            [
                outcome(primary, OutcomeStatus.FILLED, gross="1.1", cost="0.1", gross_bps="110", net_bps="100"),
                outcome(duplicate, OutcomeStatus.NO_TRADE),
            ],
        )
        self.assertEqual(1, result.decision_count)
        self.assertEqual(2, result.evaluation_row_count)
        self.assertEqual(1, result.duplicate_suppression_count)
        self.assertEqual(1, result.independent_opportunities)
        self.assertEqual(1, result.trade_count)
        self.assertEqual(0, result.no_trade_count)

    def test_latest_terminal_no_trade_is_selected_and_opportunity_identity_is_strict(self) -> None:
        first = decision(0, action=DecisionAction.NO_TRADE, opportunity_id="stable_no_trade")
        latest = replace(
            first,
            decision_id="decision_latest",
            observed_at_utc=first.observed_at_utc + timedelta(seconds=1),
            available_at_utc=first.available_at_utc + timedelta(seconds=1),
            decided_at_utc=first.decided_at_utc + timedelta(seconds=1),
            information_cutoff_at_utc=first.information_cutoff_at_utc + timedelta(seconds=1),
            source_event_ids=("event_latest",),
        )
        result = evaluate(
            [first, latest],
            [outcome(first, OutcomeStatus.NO_TRADE), outcome(latest, OutcomeStatus.NO_TRADE)],
        )
        self.assertEqual(1, result.decision_count)
        self.assertEqual(2, result.evaluation_row_count)
        self.assertEqual(1, result.no_trade_count)
        with self.assertRaisesRegex(StrategyEdgeError, "stable identity"):
            evaluate(
                [first, replace(latest, symbol="QQQ")],
                [outcome(first, OutcomeStatus.NO_TRADE), outcome(replace(latest, symbol="QQQ"), OutcomeStatus.NO_TRADE)],
            )

    def test_returns_reconcile_to_intended_notional_and_policy_is_uniform(self) -> None:
        row = decision(0)
        bad_return = outcome(
            row,
            OutcomeStatus.FILLED,
            gross="1.2",
            cost="0.2",
            gross_bps="120",
            net_bps="99",
        )
        with self.assertRaisesRegex(StrategyEdgeError, "net return bps"):
            evaluate([row], [bad_return])
        other = replace(
            decision(1),
            execution_assumptions=replace(assumptions(), latency_ms=1001),
        )
        with self.assertRaisesRegex(StrategyEdgeError, "complete cost policy"):
            evaluate(
                [row, other],
                [
                    outcome(row, OutcomeStatus.REJECTED),
                    outcome(other, OutcomeStatus.REJECTED),
                ],
            )

    def test_drawdown_compounds_official_day_blocks_and_summary_cannot_gain_authority(self) -> None:
        session = date(2026, 1, 2)
        winner = decision(0, session=session)
        loser = decision(1, session=session)
        summary = evaluate(
            [winner, loser],
            [
                outcome(winner, OutcomeStatus.FILLED, gross="1.1", cost="0.1", gross_bps="110", net_bps="100"),
                outcome(loser, OutcomeStatus.FILLED, gross="-0.9", cost="0.1", gross_bps="-90", net_bps="-100"),
            ],
        )
        self.assertEqual(Decimal("0"), summary.maximum_drawdown_fraction)
        with self.assertRaisesRegex(StrategyEdgeError, "order authority"):
            replace(summary, active_order_authority="PAPER")

    def test_partial_fill_return_and_drawdown_use_fixed_intended_notional(self) -> None:
        row = decision(0)
        partial = outcome(
            row,
            OutcomeStatus.PARTIAL,
            gross="-0.9",
            cost="0.1",
            gross_bps="-90",
            net_bps="-100",
        )
        summary = evaluate([row], [partial])
        self.assertEqual(1, summary.partial_count)
        self.assertEqual(Decimal("-1"), summary.net_expectancy_usd)
        self.assertEqual(Decimal("0.01"), summary.maximum_drawdown_fraction)
        overstated = replace(partial, gross_return_bps=Decimal("-180"), net_return_bps=Decimal("-200"))
        with self.assertRaisesRegex(StrategyEdgeError, "intended notional"):
            evaluate([row], [overstated])

    def test_sensitivity_requires_evidence_or_explicit_reason(self) -> None:
        row = decision(0, action=DecisionAction.NO_TRADE)
        result_row = outcome(row, OutcomeStatus.NO_TRADE)
        with self.assertRaises(StrategyEdgeError):
            evaluate_strategy_edge([row], [result_row])
        point = SensitivityPoint("latency_2_events", Decimal("0.01"), ZERO_HASH)
        summary = evaluate_strategy_edge(
            [row],
            [result_row],
            latency_sensitivity=(point,),
            parameter_unavailable_reason="not_run",
        )
        self.assertEqual((point,), summary.latency_sensitivity)
        self.assertIn(("parameter_sensitivity", "not_run"), summary.unavailable_metrics)


if __name__ == "__main__":
    unittest.main()
