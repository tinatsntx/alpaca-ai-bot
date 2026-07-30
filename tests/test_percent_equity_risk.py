from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import unittest

from alpaca_bot.domain import canonical_json
from alpaca_bot.paper_execution_validation import MAX_VALIDATION_NOTIONAL
from alpaca_bot.percent_equity_risk import (
    CanaryStageEvidence,
    IntentRiskReservation,
    PercentEquityRiskError,
    PercentEquitySizeRequest,
    RiskBudgetSnapshot,
    RiskEntryAction,
    RiskStage,
    _exposure_headroom_capacities,
    can_promote_canary_to_standard,
    evaluate_percent_equity_controls,
    paper_canary_policy,
    paper_standard_policy,
    size_percent_equity_entry,
    swing_v1_status,
)


UTC = timezone.utc
NOW = datetime(2026, 7, 21, 14, 0, tzinfo=UTC)


def risk_snapshot(
    *, stage: RiskStage = RiskStage.PAPER_CANARY, **overrides: object
) -> RiskBudgetSnapshot:
    policy = (
        paper_canary_policy()
        if stage is RiskStage.PAPER_CANARY
        else paper_standard_policy()
    )
    values: dict[str, object] = {
        "account_identity_fingerprint": "a" * 32,
        "session_date": date(2026, 7, 21),
        "observed_at_utc": NOW,
        "start_of_day_equity": Decimal("100000"),
        "current_equity": Decimal("100000"),
        "buying_power": Decimal("200000"),
        "cash": Decimal("100000"),
        "owned_gross_exposure": Decimal("0"),
        "total_account_gross_exposure": Decimal("0"),
        "symbol_gross_exposure": Decimal("0"),
        "cluster_gross_exposure": Decimal("0"),
        "owned_open_risk": Decimal("0"),
        "total_account_open_risk": Decimal("0"),
        "symbol_open_risk": Decimal("0"),
        "cluster_open_risk": Decimal("0"),
        "pending_entry_notional": Decimal("0"),
        "pending_symbol_notional": Decimal("0"),
        "pending_cluster_notional": Decimal("0"),
        "pending_order_risk": Decimal("0"),
        "pending_symbol_risk": Decimal("0"),
        "pending_cluster_risk": Decimal("0"),
        "realized_session_pnl": Decimal("0"),
        "unrealized_session_pnl": Decimal("0"),
        "execution_cost_reserve": Decimal("0"),
        "high_water_equity": Decimal("100000"),
        "policy": policy,
        "account_reconciled": True,
        "broker_state_consistent": True,
        "trading_blocked": False,
        "account_blocked": False,
    }
    values.update(overrides)
    return RiskBudgetSnapshot(**values)  # type: ignore[arg-type]


def size_request(**overrides: object) -> PercentEquitySizeRequest:
    values: dict[str, object] = {
        "symbol": "SPY",
        "planned_limit_price": Decimal("10"),
        "current_ask": Decimal("10"),
        "strategy_entry_reference": Decimal("10"),
        "protective_stop_price": Decimal("9.50"),
        "spread_and_slippage_buffer_per_share": Decimal("0.05"),
        "estimated_fees_per_share": Decimal("0"),
        "liquidity_quantity_cap": Decimal("100000"),
        "decision_at_utc": NOW,
        "quantity_step": Decimal("0.001"),
        "minimum_tradable_quantity": Decimal("0.001"),
    }
    values.update(overrides)
    return PercentEquitySizeRequest(**values)  # type: ignore[arg-type]


def size(
    snapshot: RiskBudgetSnapshot | None = None,
    request: PercentEquitySizeRequest | None = None,
):
    return size_percent_equity_entry(
        snapshot=snapshot or risk_snapshot(), request=request or size_request()
    )


class PercentEquityRiskTests(unittest.TestCase):
    def test_management_control_assessment_uses_open_and_pending_risk(self) -> None:
        snapshot = risk_snapshot(
            stage=RiskStage.PAPER_STANDARD,
            realized_session_pnl=Decimal("-500"),
            unrealized_session_pnl=Decimal("-100"),
            total_account_open_risk=Decimal("250"),
            owned_open_risk=Decimal("250"),
            pending_order_risk=Decimal("100"),
            pending_symbol_risk=Decimal("100"),
            pending_cluster_risk=Decimal("100"),
            execution_cost_reserve=Decimal("50"),
        )
        assessment = evaluate_percent_equity_controls(snapshot)
        self.assertEqual(RiskEntryAction.HARD_STOP_OWNER_SCOPED_EXIT, assessment.action)
        self.assertTrue(assessment.owner_scoped_safe_exit_required)
        self.assertEqual(Decimal("1000"), assessment.projected_daily_loss)

    def test_management_control_hard_stops_on_every_post_state_cap_breach(
        self,
    ) -> None:
        scenarios = (
            (
                {
                    "pending_entry_notional": Decimal("5001"),
                    "pending_symbol_notional": Decimal("5001"),
                    "pending_cluster_notional": Decimal("5001"),
                },
                "POSITION_NOTIONAL_LIMIT_BREACH",
            ),
            (
                {
                    "owned_gross_exposure": Decimal("10001"),
                    "total_account_gross_exposure": Decimal("10001"),
                    "cluster_gross_exposure": Decimal("10001"),
                },
                "TOTAL_GROSS_EXPOSURE_LIMIT_BREACH",
            ),
            (
                {
                    "owned_gross_exposure": Decimal("10001"),
                    "total_account_gross_exposure": Decimal("10001"),
                    "cluster_gross_exposure": Decimal("10001"),
                },
                "CLUSTER_GROSS_EXPOSURE_LIMIT_BREACH",
            ),
            (
                {
                    "owned_gross_exposure": Decimal("100001"),
                    "total_account_gross_exposure": Decimal("100001"),
                    "cluster_gross_exposure": Decimal("100001"),
                },
                "LEVERAGE_LIMIT_BREACH",
            ),
            (
                {
                    "pending_order_risk": Decimal("501"),
                    "pending_cluster_risk": Decimal("501"),
                },
                "TOTAL_OPEN_RISK_LIMIT_BREACH",
            ),
            (
                {
                    "pending_order_risk": Decimal("501"),
                    "pending_cluster_risk": Decimal("501"),
                },
                "CLUSTER_OPEN_RISK_LIMIT_BREACH",
            ),
            (
                {"current_positions": 3},
                "CONCURRENT_POSITION_LIMIT_BREACH",
            ),
        )
        for overrides, expected_reason in scenarios:
            with self.subTest(expected_reason=expected_reason):
                assessment = evaluate_percent_equity_controls(
                    risk_snapshot(stage=RiskStage.PAPER_STANDARD, **overrides)
                )
                self.assertEqual(
                    RiskEntryAction.HARD_STOP_OWNER_SCOPED_EXIT,
                    assessment.action,
                )
                self.assertIn(expected_reason, assessment.reason_codes)
                self.assertTrue(assessment.owner_scoped_safe_exit_required)

    def test_management_control_allows_values_exactly_at_post_state_caps(
        self,
    ) -> None:
        assessment = evaluate_percent_equity_controls(
            risk_snapshot(
                stage=RiskStage.PAPER_STANDARD,
                owned_gross_exposure=Decimal("10000"),
                total_account_gross_exposure=Decimal("10000"),
                symbol_gross_exposure=Decimal("5000"),
                cluster_gross_exposure=Decimal("10000"),
                owned_open_risk=Decimal("500"),
                total_account_open_risk=Decimal("500"),
                symbol_open_risk=Decimal("250"),
                cluster_open_risk=Decimal("500"),
                current_positions=2,
            )
        )
        self.assertEqual(RiskEntryAction.APPROVED, assessment.action)

    def test_drawdown_states_take_precedence_over_post_state_cap_breaches(
        self,
    ) -> None:
        cap_breach = {
            "owned_gross_exposure": Decimal("10001"),
            "total_account_gross_exposure": Decimal("10001"),
            "cluster_gross_exposure": Decimal("10001"),
        }
        locked = evaluate_percent_equity_controls(
            risk_snapshot(
                stage=RiskStage.PAPER_STANDARD,
                current_equity=Decimal("97000"),
                **cap_breach,
            )
        )
        self.assertEqual(RiskEntryAction.BLOCK_NEW_ENTRIES, locked.action)
        self.assertEqual(
            ("DRAWDOWN_AT_OR_ABOVE_THREE_PERCENT",),
            locked.reason_codes,
        )
        disabled = evaluate_percent_equity_controls(
            risk_snapshot(
                stage=RiskStage.PAPER_STANDARD,
                current_equity=Decimal("95000"),
                **cap_breach,
            )
        )
        self.assertEqual(
            RiskEntryAction.SAFE_DISABLED_RESEARCH_ONLY,
            disabled.action,
        )
        self.assertEqual(
            ("DRAWDOWN_AT_OR_ABOVE_FIVE_PERCENT",),
            disabled.reason_codes,
        )

    def test_v8_manifest_matches_exact_code_policies_and_content_hash(self) -> None:
        path = (
            Path(__file__).resolve().parents[1]
            / "artifacts"
            / "research"
            / "percentage_equity_risk_policy_v8_manifest.json"
        )
        manifest = json.loads(path.read_text(encoding="utf-8"))
        claimed = manifest.pop("manifest_sha256")
        actual = hashlib.sha256(canonical_json(manifest).encode("utf-8")).hexdigest()
        self.assertEqual(claimed, actual)
        self.assertEqual(
            paper_canary_policy().policy_sha256,
            manifest["stage_policy_sha256"]["PAPER_CANARY"],
        )
        self.assertEqual(
            paper_standard_policy().policy_sha256,
            manifest["stage_policy_sha256"]["PAPER_STANDARD"],
        )

    def test_exact_registered_profiles_are_content_addressed(self) -> None:
        canary = paper_canary_policy()
        standard = paper_standard_policy()
        self.assertEqual(Decimal("0.0010"), canary.risk_per_trade_pct)
        self.assertEqual(Decimal("0.02"), canary.max_position_notional_pct)
        self.assertEqual(Decimal("0.0025"), canary.hard_daily_loss_pct)
        self.assertIsNone(canary.soft_daily_loss_pct)
        self.assertEqual(Decimal("0.0025"), standard.risk_per_trade_pct)
        self.assertEqual(Decimal("0.05"), standard.max_position_notional_pct)
        self.assertEqual(Decimal("0.0075"), standard.soft_daily_loss_pct)
        self.assertEqual(Decimal("0.0100"), standard.hard_daily_loss_pct)
        self.assertEqual(canary.policy_sha256, paper_canary_policy().policy_sha256)
        self.assertNotEqual(canary.policy_sha256, standard.policy_sha256)

    def test_position_size_decreases_when_stop_distance_increases(self) -> None:
        narrow = size(request=size_request(protective_stop_price=Decimal("9.50")))
        wide = size(request=size_request(protective_stop_price=Decimal("8.00")))
        self.assertTrue(narrow.approved)
        self.assertTrue(wide.approved)
        self.assertLess(wide.approved_quantity, narrow.approved_quantity)

    def test_position_size_and_risk_equity_decrease_when_equity_falls(self) -> None:
        full = size()
        reduced = size(
            risk_snapshot(
                current_equity=Decimal("99000"), high_water_equity=Decimal("100000")
            )
        )
        self.assertEqual(Decimal("100000"), full.risk_equity)
        self.assertEqual(Decimal("99000"), reduced.risk_equity)
        self.assertLess(reduced.approved_quantity, full.approved_quantity)

    def test_intraday_profit_does_not_increase_same_day_risk_equity(self) -> None:
        gained = size(
            risk_snapshot(
                current_equity=Decimal("110000"), high_water_equity=Decimal("110000")
            )
        )
        baseline = size()
        self.assertEqual(Decimal("100000"), gained.risk_equity)
        self.assertEqual(baseline.approved_quantity, gained.approved_quantity)

    def test_optional_paper_capital_ceiling_only_reduces_risk_base(self) -> None:
        capped = size(risk_snapshot(paper_risk_capital_ceiling=Decimal("10000")))
        self.assertEqual(Decimal("10000"), capped.risk_equity)
        self.assertLess(capped.approved_quantity, size().approved_quantity)

    def test_buying_power_above_equity_does_not_inflate_percentage_budget(self) -> None:
        normal = size(risk_snapshot(buying_power=Decimal("100000")))
        inflated = size(risk_snapshot(buying_power=Decimal("1000000")))
        self.assertEqual(normal.approved_quantity, inflated.approved_quantity)
        self.assertEqual(normal.trade_risk_budget, inflated.trade_risk_budget)
        self.assertTrue(inflated.buying_power_used_only_as_final_constraint)

    def test_low_buying_power_is_a_final_constraint_with_ten_percent_reserve(
        self,
    ) -> None:
        decision = size(risk_snapshot(buying_power=Decimal("100")))
        self.assertTrue(decision.approved)
        self.assertIn("buying_power", decision.binding_caps)
        self.assertLessEqual(decision.approved_notional, Decimal("90"))

    def test_standard_five_percent_position_cap_binds_tight_stop(self) -> None:
        decision = size(
            risk_snapshot(stage=RiskStage.PAPER_STANDARD),
            size_request(
                planned_limit_price=Decimal("100"),
                current_ask=Decimal("100"),
                strategy_entry_reference=Decimal("100"),
                protective_stop_price=Decimal("99.99"),
                spread_and_slippage_buffer_per_share=Decimal("0"),
            ),
        )
        self.assertTrue(decision.approved)
        self.assertIn("position_notional", decision.binding_caps)
        self.assertEqual(Decimal("4975.000"), decision.approved_notional)

    def test_sizing_headroom_survives_post_fill_mark_drift(self) -> None:
        decision = size(
            risk_snapshot(stage=RiskStage.PAPER_STANDARD),
            size_request(
                planned_limit_price=Decimal("100"),
                current_ask=Decimal("100"),
                strategy_entry_reference=Decimal("100"),
                protective_stop_price=Decimal("99.99"),
                spread_and_slippage_buffer_per_share=Decimal("0"),
            ),
        )
        self.assertTrue(decision.approved)
        assert decision.approved_notional is not None
        notional_cap = (
            Decimal("100000") * paper_standard_policy().max_position_notional_pct
        )
        self.assertLess(decision.approved_notional * Decimal("1.003"), notional_cap)

    def test_headroom_applies_to_all_six_exposure_capacities(self) -> None:
        capacities = _exposure_headroom_capacities(
            risk_snapshot(
                symbol_gross_exposure=Decimal("10"),
                pending_symbol_notional=Decimal("20"),
                total_account_gross_exposure=Decimal("30"),
                pending_entry_notional=Decimal("40"),
                cluster_gross_exposure=Decimal("50"),
                pending_cluster_notional=Decimal("60"),
                total_account_open_risk=Decimal("1"),
                pending_order_risk=Decimal("2"),
                cluster_open_risk=Decimal("4"),
                pending_cluster_risk=Decimal("5"),
                execution_cost_reserve=Decimal("3"),
            )
        )
        self.assertEqual(
            {
                "position_notional": Decimal("1960.00000"),
                "gross_exposure": Decimal("1920.00000"),
                "leverage": Decimal("99430.0000"),
                "cluster_exposure": Decimal("1880.00000"),
                "total_open_risk": Decimal("93.500000"),
                "cluster_open_risk": Decimal("87.500000"),
            },
            capacities,
        )

    def test_existing_total_gross_and_open_risk_reduce_capacity(self) -> None:
        baseline = size()
        constrained = size(
            risk_snapshot(
                owned_gross_exposure=Decimal("1500"),
                total_account_gross_exposure=Decimal("1500"),
                cluster_gross_exposure=Decimal("1500"),
                owned_open_risk=Decimal("60"),
                total_account_open_risk=Decimal("60"),
                cluster_open_risk=Decimal("60"),
            )
        )
        self.assertTrue(constrained.approved)
        self.assertLess(constrained.approved_quantity, baseline.approved_quantity)

    def test_execution_reserve_reduces_open_risk_capacity(self) -> None:
        baseline = size()
        constrained = size(risk_snapshot(execution_cost_reserve=Decimal("60")))
        self.assertTrue(constrained.approved)
        self.assertLess(constrained.approved_quantity, baseline.approved_quantity)
        self.assertIn("cluster_open_risk", constrained.binding_caps)

    def test_pending_orders_reserve_notional_risk_and_cluster_capacity(self) -> None:
        baseline = size()
        constrained = size(
            risk_snapshot(
                pending_entry_notional=Decimal("1500"),
                pending_symbol_notional=Decimal("1500"),
                pending_cluster_notional=Decimal("1500"),
                pending_order_risk=Decimal("60"),
                pending_symbol_risk=Decimal("60"),
                pending_cluster_risk=Decimal("60"),
            )
        )
        self.assertTrue(constrained.approved)
        self.assertLess(constrained.approved_quantity, baseline.approved_quantity)

    def test_cancel_releases_reservation_only_after_broker_confirmation(self) -> None:
        reservation = IntentRiskReservation(
            intent_id="intent-1",
            original_quantity=Decimal("10"),
            remaining_quantity=Decimal("10"),
            filled_quantity=Decimal("0"),
            worst_case_entry_price=Decimal("100"),
            risk_per_share=Decimal("2"),
        )
        requested = reservation.request_cancel()
        self.assertEqual(Decimal("1000"), requested.reserved_notional)
        self.assertEqual(Decimal("20"), requested.reserved_risk)
        confirmed = requested.confirm_cancel()
        self.assertEqual(Decimal("0"), confirmed.reserved_notional)
        self.assertEqual(Decimal("0"), confirmed.reserved_risk)

    def test_spy_and_qqq_share_the_same_cluster_caps(self) -> None:
        constrained = risk_snapshot(
            cluster_gross_exposure=Decimal("1900"),
            cluster_open_risk=Decimal("90"),
        )
        spy = size(constrained, size_request(symbol="SPY"))
        qqq = size(constrained, size_request(symbol="QQQ"))
        self.assertEqual(spy.approved_quantity, qqq.approved_quantity)
        self.assertIn("cluster_exposure", spy.binding_caps)

    def test_soft_daily_loss_blocks_entries_but_preserves_exit_management(self) -> None:
        decision = size(
            risk_snapshot(
                stage=RiskStage.PAPER_STANDARD,
                realized_session_pnl=Decimal("-600"),
                owned_open_risk=Decimal("100"),
                total_account_open_risk=Decimal("100"),
                pending_order_risk=Decimal("50"),
            )
        )
        self.assertEqual(RiskEntryAction.BLOCK_NEW_ENTRIES, decision.action)
        self.assertEqual(("SOFT_DAILY_LOSS_LIMIT",), decision.reason_codes)
        self.assertTrue(decision.owner_scoped_management_permitted)
        self.assertFalse(decision.owner_scoped_safe_exit_required)

    def test_hard_daily_loss_invokes_owner_scoped_safe_exit_policy(self) -> None:
        decision = size(
            risk_snapshot(
                realized_session_pnl=Decimal("-200"),
                owned_open_risk=Decimal("50"),
                total_account_open_risk=Decimal("50"),
            )
        )
        self.assertEqual(RiskEntryAction.HARD_STOP_OWNER_SCOPED_EXIT, decision.action)
        self.assertTrue(decision.owner_scoped_safe_exit_required)
        self.assertTrue(decision.owner_scoped_management_permitted)

    def test_partial_fills_reduce_remaining_quantity_and_preserve_original_risk(
        self,
    ) -> None:
        reservation = IntentRiskReservation(
            intent_id="intent-2",
            original_quantity=Decimal("10"),
            remaining_quantity=Decimal("10"),
            filled_quantity=Decimal("0"),
            worst_case_entry_price=Decimal("100"),
            risk_per_share=Decimal("2"),
        )
        filled = reservation.apply_partial_fill(
            fill_quantity=Decimal("4"), actual_risk_per_share=Decimal("3")
        )
        self.assertEqual(Decimal("4"), filled.remaining_quantity)
        self.assertEqual(Decimal("20"), filled.filled_risk + filled.reserved_risk)

    def test_replacement_orders_cannot_increase_quantity_risk_or_notional(self) -> None:
        reservation = IntentRiskReservation(
            intent_id="intent-3",
            original_quantity=Decimal("10"),
            remaining_quantity=Decimal("10"),
            filled_quantity=Decimal("0"),
            worst_case_entry_price=Decimal("100"),
            risk_per_share=Decimal("2"),
        )
        with self.assertRaises(PercentEquityRiskError):
            reservation.replace_remaining(
                new_remaining_quantity=Decimal("11"),
                new_worst_case_entry_price=Decimal("100"),
                new_risk_per_share=Decimal("2"),
            )
        with self.assertRaises(PercentEquityRiskError):
            reservation.replace_remaining(
                new_remaining_quantity=Decimal("10"),
                new_worst_case_entry_price=Decimal("100"),
                new_risk_per_share=Decimal("3"),
            )
        reduced = reservation.replace_remaining(
            new_remaining_quantity=Decimal("8"),
            new_worst_case_entry_price=Decimal("99"),
            new_risk_per_share=Decimal("2"),
        )
        self.assertEqual(Decimal("16"), reduced.reserved_risk)

    def test_invalid_missing_nonfinite_or_stale_inputs_fail_closed(self) -> None:
        with self.assertRaises((PercentEquityRiskError, TypeError, ValueError)):
            risk_snapshot(current_equity=Decimal("0"))
        with self.assertRaises((PercentEquityRiskError, TypeError, ValueError)):
            risk_snapshot(buying_power=None)
        with self.assertRaises((PercentEquityRiskError, TypeError, ValueError)):
            size_request(protective_stop_price=Decimal("10"))
        with self.assertRaises((PercentEquityRiskError, TypeError, ValueError)):
            size_request(current_ask=Decimal("NaN"))
        stale = size(request=size_request(decision_at_utc=NOW + timedelta(seconds=6)))
        self.assertFalse(stale.approved)
        self.assertEqual(("RISK_SNAPSHOT_STALE_OR_FUTURE",), stale.reason_codes)

    def test_fractional_or_whole_share_minimum_never_rounds_up(self) -> None:
        decision = size(
            request=size_request(
                protective_stop_price=Decimal("0.10"),
                spread_and_slippage_buffer_per_share=Decimal("50"),
                quantity_step=Decimal("1"),
                minimum_tradable_quantity=Decimal("1"),
            )
        )
        self.assertTrue(decision.approved)
        self.assertEqual(decision.approved_quantity % Decimal("1"), Decimal("0"))
        self.assertLessEqual(decision.approved_stop_risk, decision.trade_risk_budget)

    def test_drawdown_halves_then_blocks_then_safe_disables(self) -> None:
        half = size(
            risk_snapshot(
                current_equity=Decimal("98000"), high_water_equity=Decimal("100000")
            )
        )
        self.assertEqual(Decimal("0.50"), half.drawdown_multiplier)
        blocked = size(
            risk_snapshot(
                current_equity=Decimal("97000"), high_water_equity=Decimal("100000")
            )
        )
        self.assertEqual(RiskEntryAction.BLOCK_NEW_ENTRIES, blocked.action)
        disabled = size(
            risk_snapshot(
                current_equity=Decimal("95000"), high_water_equity=Decimal("100000")
            )
        )
        self.assertEqual(RiskEntryAction.SAFE_DISABLED_RESEARCH_ONLY, disabled.action)

    def test_twenty_five_dollar_lifecycle_is_isolated_from_strategy_sizing(
        self,
    ) -> None:
        self.assertEqual(Decimal("25"), MAX_VALIDATION_NOTIONAL)
        strategy = size()
        self.assertTrue(strategy.approved)
        self.assertGreater(strategy.approved_notional, Decimal("25"))
        self.assertNotIn("25", strategy.policy_sha256)

    def test_swing_execution_is_registered_paper_only(self) -> None:
        status = swing_v1_status()
        self.assertEqual("REGISTERED_PAPER_ONLY", status["execution_authority"])
        self.assertEqual(
            "DAILY_CLOSE_NEXT_RTH_MARKET_EXIT",
            status["overnight_gap_model"],
        )
        self.assertEqual("STRUCTURALLY_FORBIDDEN", status["live_money_authority"])

    def test_restart_reconciliation_reconstructs_exact_risk_reservation(self) -> None:
        rebuilt = IntentRiskReservation.from_reconciled_state(
            intent_id="intent-4",
            original_quantity=Decimal("10"),
            local_remaining_quantity=Decimal("6"),
            broker_remaining_quantity=Decimal("6"),
            local_filled_quantity=Decimal("4"),
            broker_filled_quantity=Decimal("4"),
            worst_case_entry_price=Decimal("100"),
            risk_per_share=Decimal("2"),
            filled_risk=Decimal("8"),
            owner_identity_matches=True,
            reconciliation_complete=True,
        )
        self.assertEqual(Decimal("12"), rebuilt.reserved_risk)
        with self.assertRaises(PercentEquityRiskError):
            IntentRiskReservation.from_reconciled_state(
                intent_id="intent-4",
                original_quantity=Decimal("10"),
                local_remaining_quantity=Decimal("6"),
                broker_remaining_quantity=Decimal("5"),
                local_filled_quantity=Decimal("4"),
                broker_filled_quantity=Decimal("4"),
                worst_case_entry_price=Decimal("100"),
                risk_per_share=Decimal("2"),
                filled_risk=Decimal("8"),
                owner_identity_matches=True,
                reconciliation_complete=True,
            )

    def test_canary_to_standard_requires_every_fixed_evidence_gate(self) -> None:
        complete = CanaryStageEvidence(
            clean_regular_sessions=20,
            closed_owner_scoped_trades=20,
            retained_no_trade_sessions=10,
            unresolved_integrity_violations=0,
            complete_session_reports=True,
            canary_hard_daily_limit_breaches=0,
            strategy_specification_unchanged=True,
            separate_paper_and_stressed_shadow_results=True,
            live_endpoint_reachable=False,
            paper_lifecycle_validated=True,
        )
        self.assertTrue(can_promote_canary_to_standard(complete))
        self.assertFalse(
            can_promote_canary_to_standard(replace(complete, clean_regular_sessions=19))
        )


if __name__ == "__main__":
    unittest.main()
