from __future__ import annotations

import dataclasses
import hashlib
import inspect
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal, Inexact, localcontext
from typing import cast

import alpaca_bot.autonomy_ladder as ladder_module
from alpaca_bot.autonomy_ladder import (
    ADJACENT_PROMOTION,
    AUTONOMY_LADDER_V1_POLICY_SHA256,
    AutonomyLadderError,
    AutonomyStage,
    ContinuityMode,
    Decision,
    ExitRecommendation,
    LadderEvidence,
    RISK_CEILINGS,
    RuntimePosture,
    STAGE_ORDER,
    TransitionReceipt,
    ZERO_SHA256,
    canonical_sha256,
    evaluate_autonomy_ladder,
)


UTC = timezone.utc
NOW = datetime(2026, 7, 23, 23, 30, tzinfo=UTC)


def digest(label: str) -> str:
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


def passing_values(
    stage: AutonomyStage = AutonomyStage.NO_TRADE,
) -> dict[str, object]:
    return {
        "evidence_authority_verified": True,
        "evidence_authority_receipt_sha256": digest("evidence-authority"),
        "continuity_mode": ContinuityMode.TRUSTED_GENESIS,
        "continuity_attestation_verified": True,
        "continuity_attestation_sha256": digest("continuity:genesis"),
        "chain_id": "autonomy-ladder-test-chain",
        "chain_sequence": 0,
        "authoritative_head_receipt_sha256": ZERO_SHA256,
        "continuity_checkpoint_sha256": digest("checkpoint:genesis"),
        "calendar_evidence_sha256": digest("official-calendar"),
        "operational_health_attestation_sha256": digest(
            f"operational-health:{stage.value}"
        ),
        "operational_health_observed_at_utc": NOW - timedelta(minutes=2),
        "operational_health_stage": stage,
        "stage_activation_sha256": digest(f"stage-activation:{stage.value}"),
        "stage_activation_stage": stage,
        "count_lineage_sha256": digest(f"count-lineage:{stage.value}"),
        "count_lineage_stage": stage,
        "source_evidence_valid_until_utc": NOW + timedelta(minutes=30),
        "latest_planned_session_verified": True,
        "latest_planned_session_id": "2026-07-23",
        "latest_session_report_sha256": digest("latest-session-report"),
        "latest_reconciliation_sha256": digest("latest-reconciliation"),
        "observed_through_utc": NOW - timedelta(hours=3),
        "official_session_close_utc": NOW - timedelta(hours=3, minutes=30),
        "evaluation_session_id": "2026-07-23",
        "evaluation_session_close_utc": NOW + timedelta(minutes=30),
        "daily_loss_state_sha256": digest("daily-loss-state"),
        "daily_loss_lock_session_id": None,
        "daily_loss_lock_evidence_sha256": None,
        "realized_loss_amount": Decimal("0"),
        "unrealized_loss_amount": Decimal("0"),
        "total_account_open_risk_amount": Decimal("0"),
        "pending_order_risk_amount": Decimal("0"),
        "execution_cost_reserve_amount": Decimal("0"),
        "projected_daily_loss_before_entry": Decimal("0"),
        "daily_loss_risk_equity": Decimal("100000"),
        "paper_drawdown_recovery_active": False,
        "paper_drawdown_recovery_trigger_session_id": None,
        "paper_drawdown_recovery_trigger_evidence_sha256": None,
        "paper_drawdown_recovery_session_ids": (),
        "paper_drawdown_recovery_evidence_sha256": digest(
            "paper-drawdown-recovery:empty"
        ),
        "gate_zero_verified": True,
        "historical_gate_passed": True,
        "gate_one_integrity_verified": True,
        "historical_oos_sessions": 60,
        "historical_untouched_sessions": 20,
        "historical_chronological_folds": 3,
        "historical_distinct_symbols": 3,
        "historical_opportunities": 120,
        "random_baseline_seed_count": 1000,
        "positive_regime_slice_count": 2,
        "base_trade_count": 30,
        "stressed_trade_count": 30,
        "severe_trade_count": 30,
        "base_expectancy": Decimal("0.01"),
        "stressed_expectancy": Decimal("0.01"),
        "severe_expectancy": Decimal("0.01"),
        "expectancy_lower_95": Decimal("0.0001"),
        "paired_stressed_lower_95": Decimal("0.0001"),
        "base_profit_factor": Decimal("1.20"),
        "stressed_profit_factor": Decimal("1.10"),
        "severe_profit_factor": Decimal("1.0001"),
        "historical_max_drawdown_fraction": Decimal("0.05"),
        "max_single_session_positive_contribution": Decimal("0.20"),
        "top_five_sessions_positive_contribution": Decimal("0.60"),
        "max_single_symbol_positive_contribution": Decimal("0.60"),
        "minimum_populated_slice_profit_factor": Decimal("0.80"),
        "parameter_perturbation_positive_ratio": Decimal("0.80"),
        "historical_baselines_passed": True,
        "random_baseline_percentile_exceeded": True,
        "historical_not_dominated": True,
        "positive_without_best_session": True,
        "false_positive_bound_passed": True,
        "median_parameter_perturbation_positive": True,
        "latency_sensitivity_passed": True,
        "frozen_specification_untuned": True,
        "documented_anomaly_veto": False,
        "anomaly_report_sha256": None,
        "gate_two_integrity_verified": True,
        "shadow_consecutive_sessions": 20,
        "shadow_distinct_symbols": 3,
        "shadow_terminal_decisions": 100,
        "deterministic_replay_ratio": Decimal("1"),
        "fresh_quote_ratio": Decimal("0.995"),
        "planned_minute_coverage_ratio": Decimal("0.99"),
        "decision_latency_p95_seconds": Decimal("2"),
        "decision_latency_p99_seconds": Decimal("5"),
        "shadow_restart_drills": 3,
        "shadow_stressed_expectancy": Decimal("0.001"),
        "shadow_severe_expectancy": Decimal("0.001"),
        "shadow_paired_stressed_expectancy": Decimal("0.001"),
        "shadow_minimum_populated_slice_profit_factor": Decimal("0.80"),
        "shadow_concentration_retained": True,
        "shadow_missing_decisions": 0,
        "shadow_duplicate_opportunities": 0,
        "shadow_unresolved_data_gaps": 0,
        "credential_disclosures": 0,
        "shadow_broker_clients": 0,
        "shadow_broker_order_ids": 0,
        "shadow_order_submissions": 0,
        "shadow_cancellations": 0,
        "shadow_replacements": 0,
        "shadow_position_mutations": 0,
        "paper_gate_integrity_verified": True,
        "paper_canary_clean_sessions": 20,
        "paper_standard_clean_sessions": 20,
        "paper_total_clean_sessions": 40,
        "paper_closed_owner_scoped_trades": 20,
        "paper_retained_no_trade_sessions": 10,
        "paper_reconciled_lifecycles": 100,
        "paper_mid_position_restart_drills": 3,
        "paper_unresolved_integrity_violations": 0,
        "paper_canary_hard_daily_limit_breaches": 0,
        "complete_session_reports": True,
        "strategy_specification_unchanged": True,
        "separate_paper_and_stressed_shadow_results": True,
        "paper_lifecycle_validated": True,
        "live_endpoint_reachable": False,
        "owner_scoped_exit_ratio": Decimal("1"),
        "single_symbol_positive_contribution": Decimal("0.40"),
        "positive_without_best_three_sessions": True,
        "execution_violations": 0,
        "dedicated_live_account_manually_enrolled": True,
        "live_enrollment_attestation_sha256": digest("enrollment"),
        "live_account_unrestricted": True,
        "live_account_flat": True,
        "live_open_orders": 0,
        "live_unresolved_intents": 0,
        "live_exact_reconciliation": True,
        "fixed_future_endpoint_verified": True,
        "fixed_future_endpoint_proof_sha256": digest("future-endpoint"),
        "live_buying_power_positive": True,
        "live_intraday_margin_positive": True,
        "live_paper_account_isolated": True,
        "live_credentials_isolated": True,
        "live_credentials_minimum_scope": True,
        "live_database_isolated": True,
        "live_lease_isolated": True,
        "live_process_isolated": True,
        "live_lease_healthy": True,
        "live_preflight_verified": True,
        "live_preflight_attestation_sha256": digest("preflight"),
        "live_preflight_observed_at_utc": NOW - timedelta(minutes=2),
        "live_clean_sessions": 120,
        "live_reconciled_lifecycles": 170,
        "live_stressed_expectancy": Decimal("0.001"),
        "live_severe_expectancy": Decimal("0.001"),
        "live_expectancy_lower_95": Decimal("0.0001"),
        "live_stressed_profit_factor": Decimal("1.20"),
        "live_max_single_session_positive_contribution": Decimal("0.20"),
        "live_top_five_sessions_positive_contribution": Decimal("0.60"),
        "live_max_single_symbol_positive_contribution": Decimal("0.40"),
        "rolling_live_matured_lifecycles": 30,
        "rolling_window_lifecycles": 30,
        "rolling_window_is_most_recent": True,
        "rolling_stressed_expectancy": Decimal("0.001"),
        "rolling_stressed_profit_factor": Decimal("1.20"),
        "rolling_gross_profit": Decimal("1.20"),
        "rolling_gross_loss": Decimal("1"),
        "stage_drawdown_fraction": Decimal("0.004"),
        "live_positive_without_best_three_sessions": True,
        "live_owner_scoped_exit_ratio": Decimal("1"),
        "live_terminal_agreement_exact": True,
        "live_slippage_within_severe_envelope": True,
        "live_latency_within_severe_envelope": True,
        "live_reject_within_severe_envelope": True,
        "live_cancel_within_severe_envelope": True,
        "live_partial_fill_within_severe_envelope": True,
        "account_status_healthy": True,
        "buying_power_healthy": True,
        "intraday_margin_healthy": True,
        "credential_scope_isolated": True,
        "integrity_passed": True,
        "data_feed_healthy": True,
        "material_causal_feed_failure": False,
        "endpoint_certain": True,
        "live_route_present": False,
        "duplicate_orders": 0,
        "unowned_orders_or_positions": 0,
        "unresolved_intents": 0,
        "reconciliation_discrepancies": 0,
        "risk_limit_violations": 0,
        "endpoint_violations": 0,
        "unknown_orders": 0,
        "hard_safety_violations": 0,
        "daily_loss_limit_breached": False,
        "proven_owned_exposure": False,
        "consecutive_degraded_sessions": 0,
        "paper_clean_reconciled_sessions_since_drawdown": 0,
    }


def evidence(
    *,
    stage: AutonomyStage = AutonomyStage.NO_TRADE,
    **overrides: object,
) -> LadderEvidence:
    values = passing_values(stage)
    values.update(overrides)
    stage_drawdown = values.get("stage_drawdown_fraction")
    if (
        stage in (AutonomyStage.PAPER_CANARY, AutonomyStage.PAPER_STANDARD)
        and isinstance(stage_drawdown, Decimal)
        and stage_drawdown >= Decimal("0.03")
        and "paper_drawdown_recovery_active" not in overrides
    ):
        trigger_hash = digest(
            f"paper-drawdown-trigger:{values['evaluation_session_id']}"
        )
        values.update(
            {
                "paper_drawdown_recovery_active": True,
                "paper_drawdown_recovery_trigger_session_id": values[
                    "evaluation_session_id"
                ],
                "paper_drawdown_recovery_trigger_evidence_sha256": trigger_hash,
                "paper_drawdown_recovery_session_ids": (),
                "paper_clean_reconciled_sessions_since_drawdown": 0,
            }
        )
    source_sha256s = {
        digest("source-a"),
        digest("source-b"),
        digest("evidence-authority"),
        digest("continuity:genesis"),
        digest("checkpoint:genesis"),
        digest("official-calendar"),
        digest(f"operational-health:{stage.value}"),
        digest("daily-loss-state"),
        digest("paper-drawdown-recovery:empty"),
        digest(f"stage-activation:{stage.value}"),
        digest(f"count-lineage:{stage.value}"),
        digest("latest-session-report"),
        digest("latest-reconciliation"),
        digest("enrollment"),
        digest("preflight"),
        digest("future-endpoint"),
    }
    for name in (
        "evidence_authority_receipt_sha256",
        "continuity_attestation_sha256",
        "authoritative_head_receipt_sha256",
        "continuity_checkpoint_sha256",
        "calendar_evidence_sha256",
        "operational_health_attestation_sha256",
        "daily_loss_state_sha256",
        "stage_activation_sha256",
        "count_lineage_sha256",
        "latest_session_report_sha256",
        "latest_reconciliation_sha256",
        "daily_loss_lock_evidence_sha256",
        "paper_drawdown_recovery_trigger_evidence_sha256",
        "paper_drawdown_recovery_evidence_sha256",
        "fixed_future_endpoint_proof_sha256",
        "live_enrollment_attestation_sha256",
        "live_preflight_attestation_sha256",
        "anomaly_report_sha256",
    ):
        value = values.get(name)
        if isinstance(value, str) and value != ZERO_SHA256:
            source_sha256s.add(value)
    return LadderEvidence.create(
        evidence_id="earned-autonomy-evidence-v1",
        captured_at_utc=NOW - timedelta(minutes=2),
        valid_until_utc=NOW + timedelta(hours=1),
        source_sha256s=tuple(source_sha256s),
        **values,
    )


def reseal(item: LadderEvidence, **overrides: object) -> LadderEvidence:
    values = item.canonical_payload()
    values.update(overrides)
    source_sha256s = set(
        cast(tuple[str, ...], values["source_sha256s"])
    )
    for name in (
        "evidence_authority_receipt_sha256",
        "continuity_attestation_sha256",
        "authoritative_head_receipt_sha256",
        "continuity_checkpoint_sha256",
        "calendar_evidence_sha256",
        "operational_health_attestation_sha256",
        "daily_loss_state_sha256",
        "stage_activation_sha256",
        "count_lineage_sha256",
        "latest_session_report_sha256",
        "latest_reconciliation_sha256",
        "daily_loss_lock_evidence_sha256",
        "paper_drawdown_recovery_trigger_evidence_sha256",
        "paper_drawdown_recovery_evidence_sha256",
        "fixed_future_endpoint_proof_sha256",
        "live_enrollment_attestation_sha256",
        "live_preflight_attestation_sha256",
        "anomaly_report_sha256",
    ):
        if name not in overrides:
            continue
        value = values.get(name)
        if isinstance(value, str) and value != ZERO_SHA256:
            source_sha256s.add(value)
    values["source_sha256s"] = tuple(source_sha256s)
    return LadderEvidence.create(**values)


def bind_chain(
    item: LadderEvidence,
    previous: TransitionReceipt | None,
    *,
    now_utc: datetime = NOW,
) -> LadderEvidence:
    evidence_was_tampered = (
        item.evidence_sha256
        != canonical_sha256(item.canonical_payload())
    )
    values = item.canonical_payload()
    source_sha256s = set(
        cast(tuple[str, ...], values["source_sha256s"])
    )
    if previous is None:
        mode = ContinuityMode.TRUSTED_GENESIS
        chain_id = str(values["chain_id"])
        sequence = 0
        head = ZERO_SHA256
        attestation = digest(f"continuity:{chain_id}:genesis")
        checkpoint = digest(f"checkpoint:{chain_id}:genesis")
    else:
        mode = ContinuityMode.VERIFIED_PRIOR_RECEIPT
        chain_id = previous.chain_id
        sequence = previous.chain_sequence + 1
        head = previous.receipt_sha256
        attestation = digest(f"continuity:{chain_id}:{sequence}:{head}")
        checkpoint = digest(f"checkpoint:{chain_id}:{sequence}:{head}")
        source_sha256s.add(head)
        starts_new_episode = (
            previous.paper_drawdown_recovery_active is False
            and item.stage_activation_stage
            in (AutonomyStage.PAPER_CANARY, AutonomyStage.PAPER_STANDARD)
            and item.stage_drawdown_fraction is not None
            and item.stage_drawdown_fraction >= Decimal("0.03")
        )
        extends_existing_episode = (
            previous.paper_drawdown_recovery_active
            and item.paper_drawdown_recovery_trigger_session_id
            == previous.paper_drawdown_recovery_trigger_session_id
            and item.paper_drawdown_recovery_trigger_evidence_sha256
            == previous.paper_drawdown_recovery_trigger_evidence_sha256
            and item.paper_drawdown_recovery_session_ids[
                : len(previous.paper_drawdown_recovery_session_ids)
            ]
            == previous.paper_drawdown_recovery_session_ids
        )
        if not starts_new_episode and not extends_existing_episode:
            values.update(
                {
                    "paper_drawdown_recovery_active": (
                        previous.paper_drawdown_recovery_active
                    ),
                    "paper_drawdown_recovery_trigger_session_id": (
                        previous.paper_drawdown_recovery_trigger_session_id
                    ),
                    "paper_drawdown_recovery_trigger_evidence_sha256": (
                        previous.paper_drawdown_recovery_trigger_evidence_sha256
                    ),
                    "paper_drawdown_recovery_session_ids": (
                        previous.paper_drawdown_recovery_session_ids
                    ),
                    "paper_clean_reconciled_sessions_since_drawdown": len(
                        previous.paper_drawdown_recovery_session_ids
                    ),
                }
            )
            if (
                previous.paper_drawdown_recovery_trigger_evidence_sha256
                is not None
            ):
                source_sha256s.add(
                    previous.paper_drawdown_recovery_trigger_evidence_sha256
                )
    values.update(
        {
            "continuity_mode": mode,
            "continuity_attestation_verified": True,
            "continuity_attestation_sha256": attestation,
            "chain_id": chain_id,
            "chain_sequence": sequence,
            "authoritative_head_receipt_sha256": head,
            "continuity_checkpoint_sha256": checkpoint,
        }
    )
    source_sha256s.update((attestation, checkpoint))
    values["source_sha256s"] = tuple(source_sha256s)
    bound = LadderEvidence.create(**values)
    if evidence_was_tampered:
        return dataclasses.replace(
            bound,
            evidence_sha256=item.evidence_sha256,
        )
    return bound


def remove_source_binding(
    item: LadderEvidence,
    source_sha256: str,
) -> LadderEvidence:
    values = item.canonical_payload()
    values["source_sha256s"] = tuple(
        value
        for value in item.source_sha256s
        if value != source_sha256
    )
    return LadderEvidence.create(**values)


class AutonomyLadderTests(unittest.TestCase):
    def evaluate(
        self,
        stage: AutonomyStage,
        item: LadderEvidence | None = None,
        *,
        requested_target: AutonomyStage | None = None,
        previous_receipt_sha256: str | None = None,
        previous_receipt: TransitionReceipt | None = None,
        now_utc: datetime = NOW,
    ):
        generated_item = item is None
        item = evidence(stage=stage) if item is None else item
        if (
            generated_item
            and previous_receipt is not None
            and item.captured_at_utc < previous_receipt.evaluated_at_utc
        ):
            item = reseal(
                item,
                captured_at_utc=previous_receipt.evaluated_at_utc,
                operational_health_observed_at_utc=(
                    previous_receipt.evaluated_at_utc
                    - timedelta(minutes=1)
                ),
                live_preflight_observed_at_utc=(
                    previous_receipt.evaluated_at_utc
                    - timedelta(minutes=1)
                ),
            )
        if previous_receipt is None and previous_receipt_sha256 is None:
            if stage is AutonomyStage.NO_TRADE:
                item = bind_chain(item, None, now_utc=now_utc)
            else:
                chain_previous: TransitionReceipt | None = None
                chain_now = min(now_utc, item.captured_at_utc)
                for chain_stage in STAGE_ORDER:
                    if chain_stage is stage:
                        break
                    chain_evidence = reseal(
                        evidence(stage=chain_stage),
                        captured_at_utc=chain_now,
                        operational_health_observed_at_utc=(
                            chain_now - timedelta(minutes=2)
                        ),
                        live_preflight_observed_at_utc=(
                            chain_now - timedelta(minutes=2)
                        ),
                    )
                    chain_item = bind_chain(
                        chain_evidence,
                        chain_previous,
                        now_utc=chain_now,
                    )
                    chain_previous = evaluate_autonomy_ladder(
                        current_stage=chain_stage,
                        evidence=chain_item,
                        now_utc=chain_now,
                        previous_receipt=chain_previous,
                    )
                    if chain_previous.to_stage is not ADJACENT_PROMOTION[
                        chain_stage
                    ]:
                        raise AssertionError(
                            f"test chain failed at {chain_stage.value}: "
                            f"{chain_previous.reasons}"
                        )
                previous_receipt = chain_previous
        item = bind_chain(item, previous_receipt, now_utc=now_utc)
        return evaluate_autonomy_ladder(
            current_stage=stage,
            evidence=item,
            now_utc=now_utc,
            requested_target=requested_target,
            previous_receipt_sha256=previous_receipt_sha256,
            previous_receipt=previous_receipt,
        )

    def test_exact_stage_order_and_adjacent_progression(self) -> None:
        self.assertEqual(
            [stage.value for stage in STAGE_ORDER],
            [
                "NO_TRADE",
                "LIVE_SHADOW",
                "PAPER_CANARY",
                "PAPER_STANDARD",
                "LIVE_CANARY_ELIGIBLE",
                "LIVE_MICRO",
                "LIVE_CANARY",
                "LIVE_BOUNDED",
                "LIVE_AUTONOMOUS_CEILING",
            ],
        )
        for current, target in zip(STAGE_ORDER[:-1], STAGE_ORDER[1:], strict=True):
            self.assertIs(ADJACENT_PROMOTION[current], target)

    def test_every_adjacent_promotion_passes_at_exact_boundaries(self) -> None:
        previous: TransitionReceipt | None = None
        for current, target in zip(STAGE_ORDER[:-1], STAGE_ORDER[1:], strict=True):
            receipt = self.evaluate(
                current,
                previous_receipt=previous,
            )
            self.assertIs(receipt.decision, Decision.PROMOTED)
            self.assertIs(receipt.from_stage, current)
            self.assertIs(receipt.to_stage, target)
            self.assertTrue(receipt.verify_hash())
            self.assertEqual(
                receipt.previous_receipt_sha256,
                ZERO_SHA256 if previous is None else previous.receipt_sha256,
            )
            self.assertFalse(receipt.runtime_activation_authorized)
            self.assertFalse(receipt.broker_writes_authorized)
            self.assertFalse(receipt.order_submission_authorized)
            self.assertFalse(receipt.live_route_authorized)
            previous = receipt

    def test_historical_boundaries_fail_immediately_below_threshold(self) -> None:
        cases = {
            "gate_zero_verified": False,
            "gate_one_integrity_verified": False,
            "historical_oos_sessions": 59,
            "historical_untouched_sessions": 19,
            "historical_chronological_folds": 2,
            "historical_distinct_symbols": 2,
            "historical_opportunities": 119,
            "random_baseline_seed_count": 999,
            "positive_regime_slice_count": 1,
            "base_trade_count": 29,
            "stressed_trade_count": 29,
            "severe_trade_count": 29,
            "base_expectancy": Decimal("0"),
            "stressed_expectancy": Decimal("0"),
            "severe_expectancy": Decimal("0"),
            "expectancy_lower_95": Decimal("0"),
            "paired_stressed_lower_95": Decimal("0"),
            "base_profit_factor": Decimal("1.1999"),
            "stressed_profit_factor": Decimal("1.0999"),
            "severe_profit_factor": Decimal("1"),
            "historical_max_drawdown_fraction": Decimal("0.050001"),
            "max_single_session_positive_contribution": Decimal("0.200001"),
            "top_five_sessions_positive_contribution": Decimal("0.600001"),
            "max_single_symbol_positive_contribution": Decimal("0.600001"),
            "minimum_populated_slice_profit_factor": Decimal("0.799999"),
            "parameter_perturbation_positive_ratio": Decimal("0.799999"),
            "historical_baselines_passed": False,
            "random_baseline_percentile_exceeded": False,
            "historical_not_dominated": False,
            "positive_without_best_session": False,
            "false_positive_bound_passed": False,
            "median_parameter_perturbation_positive": False,
            "latency_sensitivity_passed": False,
            "frozen_specification_untuned": False,
        }
        for name, value in cases.items():
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.NO_TRADE,
                    evidence(stage=AutonomyStage.NO_TRADE, **{name: value}),
                )
                self.assertIsNot(receipt.decision, Decision.PROMOTED)
                self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)

        too_many_seeds = self.evaluate(
            AutonomyStage.NO_TRADE,
            evidence(
                stage=AutonomyStage.NO_TRADE,
                random_baseline_seed_count=1001,
            ),
        )
        self.assertIsNot(too_many_seeds.decision, Decision.PROMOTED)
        self.assertIn("RANDOM_BASELINE_SEED_COUNT", too_many_seeds.reasons)

    def test_shadow_boundaries_fail_immediately_below_threshold(self) -> None:
        cases = {
            "gate_two_integrity_verified": False,
            "shadow_consecutive_sessions": 19,
            "shadow_distinct_symbols": 2,
            "shadow_terminal_decisions": 99,
            "deterministic_replay_ratio": Decimal("0.999999"),
            "fresh_quote_ratio": Decimal("0.994999"),
            "planned_minute_coverage_ratio": Decimal("0.989999"),
            "decision_latency_p95_seconds": Decimal("2.000001"),
            "decision_latency_p99_seconds": Decimal("5.000001"),
            "shadow_restart_drills": 2,
            "shadow_stressed_expectancy": Decimal("0"),
            "shadow_severe_expectancy": Decimal("0"),
            "shadow_paired_stressed_expectancy": Decimal("0"),
            "shadow_minimum_populated_slice_profit_factor": Decimal("0.799999"),
            "shadow_concentration_retained": False,
            "shadow_missing_decisions": 1,
            "shadow_duplicate_opportunities": 1,
            "shadow_unresolved_data_gaps": 1,
            "shadow_broker_clients": 1,
            "shadow_broker_order_ids": 1,
            "shadow_order_submissions": 1,
            "shadow_cancellations": 1,
            "shadow_replacements": 1,
            "shadow_position_mutations": 1,
        }
        for name, value in cases.items():
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.LIVE_SHADOW,
                    evidence(stage=AutonomyStage.LIVE_SHADOW, **{name: value}),
                )
                self.assertIs(receipt.decision, Decision.HELD)
                self.assertIs(receipt.to_stage, AutonomyStage.LIVE_SHADOW)

    def test_paper_canary_boundaries(self) -> None:
        for name, value in {
            "paper_canary_clean_sessions": 19,
            "paper_closed_owner_scoped_trades": 19,
            "paper_retained_no_trade_sessions": 9,
            "paper_unresolved_integrity_violations": 1,
            "complete_session_reports": False,
            "paper_canary_hard_daily_limit_breaches": 1,
            "strategy_specification_unchanged": False,
            "separate_paper_and_stressed_shadow_results": False,
            "paper_lifecycle_validated": False,
            "live_endpoint_reachable": True,
            "execution_violations": 1,
        }.items():
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.PAPER_CANARY,
                    evidence(stage=AutonomyStage.PAPER_CANARY, **{name: value}),
                )
                self.assertIsNot(receipt.decision, Decision.PROMOTED)

    def test_paper_eligibility_boundaries(self) -> None:
        cases = {
            "paper_gate_integrity_verified": False,
            "paper_canary_clean_sessions": 19,
            "paper_standard_clean_sessions": 19,
            "paper_total_clean_sessions": 39,
            "paper_reconciled_lifecycles": 99,
            "paper_mid_position_restart_drills": 2,
            "owner_scoped_exit_ratio": Decimal("0.999999"),
            "single_symbol_positive_contribution": Decimal("0.400001"),
            "positive_without_best_three_sessions": False,
            "duplicate_orders": 1,
            "unresolved_intents": 1,
            "reconciliation_discrepancies": 1,
            "risk_limit_violations": 1,
            "endpoint_violations": 1,
        }
        for name, value in cases.items():
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.PAPER_STANDARD,
                    evidence(stage=AutonomyStage.PAPER_STANDARD, **{name: value}),
                )
                self.assertIsNot(receipt.decision, Decision.PROMOTED)

    def test_live_enrollment_is_attested_input_not_credential_access(self) -> None:
        for name, value in (
            ("dedicated_live_account_manually_enrolled", False),
            ("live_enrollment_attestation_sha256", None),
        ):
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.LIVE_CANARY_ELIGIBLE,
                    evidence(
                        stage=AutonomyStage.LIVE_CANARY_ELIGIBLE,
                        **{name: value},
                    ),
                )
                self.assertIs(
                    receipt.decision,
                    Decision.DEMOTED if value is None else Decision.HELD,
                )
                self.assertFalse(receipt.runtime_activation_authorized)

    def test_live_micro_uses_enrollment_and_fresh_preflight_not_live_results(self) -> None:
        item = evidence(
            stage=AutonomyStage.LIVE_CANARY_ELIGIBLE,
            live_stressed_expectancy=None,
            live_severe_expectancy=None,
            live_expectancy_lower_95=None,
            live_stressed_profit_factor=None,
            live_max_single_session_positive_contribution=None,
            live_top_five_sessions_positive_contribution=None,
            live_max_single_symbol_positive_contribution=None,
            rolling_live_matured_lifecycles=None,
            rolling_window_lifecycles=None,
            rolling_window_is_most_recent=None,
            rolling_stressed_expectancy=None,
            rolling_stressed_profit_factor=None,
            rolling_gross_profit=None,
            rolling_gross_loss=None,
            stage_drawdown_fraction=None,
        )
        receipt = self.evaluate(AutonomyStage.LIVE_CANARY_ELIGIBLE, item)
        self.assertIs(receipt.decision, Decision.PROMOTED)
        self.assertIs(receipt.to_stage, AutonomyStage.LIVE_MICRO)
        self.assertFalse(receipt.runtime_activation_authorized)

    def test_live_micro_preflight_is_half_open_at_fifteen_minutes(self) -> None:
        base = evidence(stage=AutonomyStage.LIVE_CANARY_ELIGIBLE)
        exact = reseal(
            base,
            live_preflight_observed_at_utc=NOW - timedelta(minutes=15),
        )
        exact_receipt = self.evaluate(
            AutonomyStage.LIVE_CANARY_ELIGIBLE, exact
        )
        self.assertIs(exact_receipt.decision, Decision.PROMOTED)

        late = reseal(
            base,
            live_preflight_observed_at_utc=(
                NOW - timedelta(minutes=15, microseconds=1)
            ),
        )
        late_receipt = self.evaluate(
            AutonomyStage.LIVE_CANARY_ELIGIBLE, late
        )
        self.assertIs(late_receipt.decision, Decision.HELD)
        self.assertIn("LIVE_PREFLIGHT_STALE", late_receipt.reasons)

    def test_live_sample_boundaries(self) -> None:
        cases = (
            (AutonomyStage.LIVE_MICRO, "live_clean_sessions", 19),
            (AutonomyStage.LIVE_MICRO, "live_reconciled_lifecycles", 19),
            (AutonomyStage.LIVE_CANARY, "live_clean_sessions", 59),
            (AutonomyStage.LIVE_CANARY, "live_reconciled_lifecycles", 69),
            (AutonomyStage.LIVE_BOUNDED, "live_clean_sessions", 119),
            (AutonomyStage.LIVE_BOUNDED, "live_reconciled_lifecycles", 169),
        )
        for stage, name, value in cases:
            with self.subTest(stage=stage, name=name):
                receipt = self.evaluate(
                    stage,
                    evidence(stage=stage, **{name: value}),
                )
                self.assertIs(receipt.decision, Decision.HELD)

    def test_live_statistical_boundaries(self) -> None:
        common_cases = {
            "live_stressed_expectancy": Decimal("0"),
            "live_severe_expectancy": Decimal("0"),
            "live_expectancy_lower_95": Decimal("0"),
            "live_positive_without_best_three_sessions": False,
            "live_max_single_session_positive_contribution": Decimal("0.200001"),
            "live_top_five_sessions_positive_contribution": Decimal("0.600001"),
            "live_max_single_symbol_positive_contribution": Decimal("0.400001"),
            "live_owner_scoped_exit_ratio": Decimal("0.999999"),
            "live_terminal_agreement_exact": False,
            "live_slippage_within_severe_envelope": False,
            "live_latency_within_severe_envelope": False,
            "live_reject_within_severe_envelope": False,
            "live_cancel_within_severe_envelope": False,
            "live_partial_fill_within_severe_envelope": False,
        }
        for name, value in common_cases.items():
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.LIVE_MICRO,
                    evidence(stage=AutonomyStage.LIVE_MICRO, **{name: value}),
                )
                self.assertIsNot(receipt.decision, Decision.PROMOTED)

        bounded = self.evaluate(
            AutonomyStage.LIVE_CANARY,
            evidence(
                stage=AutonomyStage.LIVE_CANARY,
                live_stressed_profit_factor=Decimal("1.0999"),
            ),
        )
        self.assertIs(bounded.decision, Decision.DEMOTED)
        self.assertIs(bounded.to_stage, AutonomyStage.NO_TRADE)
        final = self.evaluate(
            AutonomyStage.LIVE_BOUNDED,
            evidence(
                stage=AutonomyStage.LIVE_BOUNDED,
                live_stressed_profit_factor=Decimal("1.1999"),
            ),
        )
        self.assertIs(final.decision, Decision.HELD)
        final_drawdown = self.evaluate(
            AutonomyStage.LIVE_BOUNDED,
            evidence(
                stage=AutonomyStage.LIVE_BOUNDED,
                stage_drawdown_fraction=Decimal("0.020001"),
            ),
        )
        self.assertIs(final_drawdown.decision, Decision.DEMOTED)

    def test_non_adjacent_transition_is_rejected(self) -> None:
        receipt = self.evaluate(
            AutonomyStage.NO_TRADE,
            requested_target=AutonomyStage.PAPER_CANARY,
        )
        self.assertIs(receipt.decision, Decision.REJECTED)
        self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
        self.assertEqual(receipt.reasons, ("NON_ADJACENT_TRANSITION_REJECTED",))
        self.assertIs(receipt.requested_target, AutonomyStage.PAPER_CANARY)
        self.assertIs(receipt.proposed_target, AutonomyStage.LIVE_SHADOW)

    def test_safety_and_drawdown_precedence_outrank_requests_and_holds(self) -> None:
        ownership = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                unknown_orders=1,
                proven_owned_exposure=True,
            ),
            requested_target=AutonomyStage.LIVE_MICRO,
        )
        self.assertIs(ownership.decision, Decision.DEMOTED)
        self.assertIs(ownership.runtime_posture, RuntimePosture.EXIT_ONLY_RECOVERY)
        self.assertIn("UNKNOWN_ORDER", ownership.reasons)
        self.assertNotIn("NON_ADJACENT_TRANSITION_REJECTED", ownership.reasons)

        drawdown = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                stage_drawdown_fraction=Decimal("0.05"),
                realized_loss_amount=Decimal("1000"),
                projected_daily_loss_before_entry=Decimal("1000"),
                daily_loss_limit_breached=True,
            ),
        )
        self.assertEqual(drawdown.reasons, ("PAPER_DRAWDOWN_SAFE_DISABLED",))

        hard_safety = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                hard_safety_violations=1,
                data_feed_healthy=False,
                consecutive_degraded_sessions=2,
            ),
        )
        self.assertIn("HARD_SAFETY_VIOLATIONS", hard_safety.reasons)
        self.assertNotIn("DATA_FEED_DEGRADED", hard_safety.reasons)

    def test_exact_live_micro_preflight_fields_are_independently_required(self) -> None:
        cases = {
            "dedicated_live_account_manually_enrolled": False,
            "live_account_unrestricted": False,
            "live_account_flat": False,
            "live_open_orders": 1,
            "live_unresolved_intents": 1,
            "live_exact_reconciliation": False,
            "fixed_future_endpoint_verified": False,
            "live_buying_power_positive": False,
            "live_intraday_margin_positive": False,
            "live_paper_account_isolated": False,
            "live_credentials_isolated": False,
            "live_credentials_minimum_scope": False,
            "live_database_isolated": False,
            "live_lease_isolated": False,
            "live_process_isolated": False,
            "live_lease_healthy": False,
            "live_preflight_verified": False,
        }
        for name, value in cases.items():
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.LIVE_CANARY_ELIGIBLE,
                    evidence(
                        stage=AutonomyStage.LIVE_CANARY_ELIGIBLE,
                        **{name: value},
                    ),
                )
                self.assertIs(receipt.decision, Decision.HELD)
                self.assertIs(
                    receipt.to_stage,
                    AutonomyStage.LIVE_CANARY_ELIGIBLE,
                )

    def test_role_bound_parent_and_latest_session_evidence_fail_closed(self) -> None:
        cases = {
            "strategy_id": "OTHER_STRATEGY",
            "strategy_manifest_sha256": digest("wrong-strategy-manifest"),
            "strategy_specification_sha256": digest("wrong-strategy-spec"),
            "v8_risk_manifest_sha256": digest("wrong-risk-manifest"),
            "v8_risk_policy_sha256": digest("wrong-risk-policy"),
            "universe_binding_sha256": digest("wrong-universe"),
            "cost_policy_id": "wrong-cost-policy",
            "cost_binding_sha256": digest("wrong-cost"),
            "feed_policy_id": "wrong-feed-policy",
            "feed_binding_sha256": digest("wrong-feed"),
            "evidence_authority_verified": False,
            "latest_planned_session_verified": False,
            "stage_activation_stage": AutonomyStage.LIVE_SHADOW,
            "count_lineage_stage": AutonomyStage.LIVE_SHADOW,
        }
        for name, value in cases.items():
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.PAPER_STANDARD,
                    evidence(
                        stage=AutonomyStage.PAPER_STANDARD,
                        **{name: value},
                    ),
                )
                self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
                self.assertIs(receipt.runtime_posture, RuntimePosture.NO_TRADE)

        incomplete_latest = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                observed_through_utc=NOW - timedelta(hours=4),
                official_session_close_utc=NOW - timedelta(hours=3),
            ),
        )
        self.assertIn(
            "LATEST_SESSION_NOT_OBSERVED_THROUGH_CLOSE",
            incomplete_latest.reasons,
        )

    def test_source_expiry_and_source_binding_cannot_be_refreshed_away(self) -> None:
        stale_source = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                source_evidence_valid_until_utc=NOW,
            ),
        )
        self.assertIs(stale_source.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn("SOURCE_EVIDENCE_STALE_OR_MISSING", stale_source.reasons)

        item = evidence(stage=AutonomyStage.PAPER_STANDARD)
        unbound = reseal(
            item,
            source_sha256s=tuple(
                value
                for value in item.source_sha256s
                if value != item.stage_activation_sha256
            ),
        )
        receipt = self.evaluate(AutonomyStage.PAPER_STANDARD, unbound)
        self.assertIn("STAGE_ACTIVATION_SHA256_NOT_SOURCE_BOUND", receipt.reasons)

    def test_live_preflight_and_latest_observations_are_causal_to_capture(self) -> None:
        for name in ("live_preflight_observed_at_utc", "observed_through_utc"):
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.LIVE_CANARY_ELIGIBLE,
                    evidence(
                        stage=AutonomyStage.LIVE_CANARY_ELIGIBLE,
                        **{name: NOW - timedelta(minutes=1)},
                    ),
                )
                self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
                self.assertTrue(
                    any(reason.endswith("AFTER_CAPTURE") for reason in receipt.reasons)
                )

    def test_paper_gate_integrity_is_required_for_canary_to_standard(self) -> None:
        receipt = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                paper_gate_integrity_verified=False,
            ),
        )
        self.assertIs(receipt.decision, Decision.HELD)
        self.assertIn("PAPER_GATE_INTEGRITY", receipt.reasons)

    def test_documented_ai_anomaly_veto_can_block_but_never_promote(self) -> None:
        receipt = self.evaluate(
            AutonomyStage.NO_TRADE,
            evidence(
                stage=AutonomyStage.NO_TRADE,
                documented_anomaly_veto=True,
                anomaly_report_sha256=digest("documented-anomaly"),
            ),
        )
        self.assertIs(receipt.decision, Decision.HELD)
        self.assertIn("DOCUMENTED_ANOMALY_VETO_NOT_CLEARED", receipt.reasons)
        self.assertFalse(receipt.runtime_activation_authorized)

    def test_missing_evidence_fails_closed(self) -> None:
        receipt = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.PAPER_STANDARD,
            evidence=None,
            now_utc=NOW,
        )
        self.assertIs(receipt.decision, Decision.DEMOTED)
        self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
        self.assertIs(receipt.runtime_posture, RuntimePosture.NO_TRADE)

    def test_stale_evidence_fails_closed_at_exact_expiry(self) -> None:
        item = evidence(stage=AutonomyStage.PAPER_CANARY)
        item = LadderEvidence.create(
            **{
                **item.canonical_payload(),
                "evidence_sha256": "",
                "captured_at_utc": NOW - timedelta(hours=1),
                "valid_until_utc": NOW,
            }
        )
        receipt = self.evaluate(AutonomyStage.PAPER_CANARY, item)
        self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn("EVIDENCE_STALE", receipt.reasons)

    def test_future_evidence_fails_closed(self) -> None:
        item = evidence(stage=AutonomyStage.LIVE_SHADOW)
        item = LadderEvidence.create(
            **{
                **item.canonical_payload(),
                "evidence_sha256": "",
                "captured_at_utc": NOW + timedelta(seconds=1),
                "valid_until_utc": NOW + timedelta(hours=1),
            }
        )
        receipt = self.evaluate(AutonomyStage.LIVE_SHADOW, item)
        self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn("EVIDENCE_FROM_FUTURE", receipt.reasons)

    def test_tampered_evidence_hash_fails_closed(self) -> None:
        item = evidence(stage=AutonomyStage.PAPER_STANDARD)
        tampered = dataclasses.replace(item, historical_oos_sessions=61)
        receipt = self.evaluate(AutonomyStage.PAPER_STANDARD, tampered)
        self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn("EVIDENCE_HASH_MISMATCH", receipt.reasons)

    def test_wrong_policy_hash_fails_closed(self) -> None:
        item = evidence(stage=AutonomyStage.LIVE_SHADOW)
        tampered = dataclasses.replace(
            item,
            policy_sha256=digest("wrong-policy"),
            evidence_sha256="",
        )
        tampered = dataclasses.replace(
            tampered,
            evidence_sha256=canonical_sha256(tampered.canonical_payload()),
        )
        receipt = self.evaluate(AutonomyStage.LIVE_SHADOW, tampered)
        self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn("POLICY_HASH_MISMATCH", receipt.reasons)

    def test_empty_source_lineage_fails_closed(self) -> None:
        item = evidence(stage=AutonomyStage.LIVE_SHADOW)
        missing = LadderEvidence.create(
            **{
                **item.canonical_payload(),
                "evidence_sha256": "",
                "source_sha256s": (),
            }
        )
        receipt = self.evaluate(AutonomyStage.LIVE_SHADOW, missing)
        self.assertIn(
            "EVIDENCE_AUTHORITY_RECEIPT_SHA256_NOT_SOURCE_BOUND",
            receipt.reasons,
        )

    def test_integrity_and_endpoint_failures_demote_to_no_trade(self) -> None:
        for name, value in (
            ("integrity_passed", False),
            ("endpoint_certain", False),
            ("live_route_present", True),
            ("hard_safety_violations", 1),
            ("risk_limit_violations", 1),
        ):
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.LIVE_BOUNDED,
                    evidence(stage=AutonomyStage.LIVE_BOUNDED, **{name: value}),
                )
                self.assertIs(receipt.decision, Decision.DEMOTED)
                self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)

    def test_ownership_failures_enter_exit_only_recovery(self) -> None:
        for name in (
            "unknown_orders",
            "unowned_orders_or_positions",
            "reconciliation_discrepancies",
        ):
            with self.subTest(name=name):
                receipt = self.evaluate(
                    AutonomyStage.PAPER_STANDARD,
                    evidence(
                        stage=AutonomyStage.PAPER_STANDARD,
                        proven_owned_exposure=True,
                        **{name: 1},
                    ),
                )
                self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
                self.assertIs(
                    receipt.runtime_posture, RuntimePosture.EXIT_ONLY_RECOVERY
                )
                self.assertIs(
                    receipt.exit_recommendation,
                    ExitRecommendation.EXIT_PROVEN_OWNED_EXPOSURE_ONLY,
                )

    def test_generic_operational_health_fails_closed_at_every_stage(self) -> None:
        criteria = {
            "account_status_healthy": "HARD_SAFETY::ACCOUNT_STATUS_HEALTHY",
            "buying_power_healthy": "HARD_SAFETY::BUYING_POWER_HEALTHY",
            "intraday_margin_healthy": (
                "HARD_SAFETY::INTRADAY_MARGIN_HEALTHY"
            ),
            "credential_scope_isolated": (
                "HARD_SAFETY::CREDENTIAL_SCOPE_ISOLATED"
            ),
        }
        for stage in STAGE_ORDER:
            for name, criterion in criteria.items():
                for value in (False, None):
                    with self.subTest(
                        stage=stage.value,
                        name=name,
                        value=value,
                    ):
                        receipt = self.evaluate(
                            stage,
                            evidence(stage=stage, **{name: value}),
                        )
                        self.assertIs(
                            receipt.to_stage,
                            AutonomyStage.NO_TRADE,
                        )
                        self.assertIs(
                            receipt.runtime_posture,
                            RuntimePosture.NO_TRADE,
                        )
                        results = {
                            result.criterion: result
                            for result in receipt.criterion_results
                        }
                        self.assertIn(criterion, results)
                        self.assertFalse(results[criterion].passed)

    def test_exit_recommendation_requires_proven_owned_exposure(self) -> None:
        anomaly_cases = (
            {"unknown_orders": 1},
            {"hard_safety_violations": 1},
            {"material_causal_feed_failure": True},
        )
        for anomaly in anomaly_cases:
            for proven_owned in (True, False, None):
                with self.subTest(
                    anomaly=anomaly,
                    proven_owned=proven_owned,
                ):
                    receipt = self.evaluate(
                        AutonomyStage.PAPER_STANDARD,
                        evidence(
                            stage=AutonomyStage.PAPER_STANDARD,
                            proven_owned_exposure=proven_owned,
                            **anomaly,
                        ),
                    )
                    expected = (
                        ExitRecommendation.EXIT_PROVEN_OWNED_EXPOSURE_ONLY
                        if proven_owned is True
                        else ExitRecommendation.NONE
                    )
                    self.assertIs(receipt.exit_recommendation, expected)
                    self.assertIs(
                        receipt.runtime_posture,
                        (
                            RuntimePosture.EXIT_ONLY_RECOVERY
                            if proven_owned is True
                            else RuntimePosture.NO_TRADE
                        ),
                    )
                    self.assertFalse(receipt.runtime_activation_authorized)
                    self.assertFalse(receipt.broker_writes_authorized)
                    self.assertFalse(receipt.order_submission_authorized)
                    self.assertFalse(receipt.live_route_authorized)

        clean = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                proven_owned_exposure=True,
            ),
        )
        self.assertIs(clean.exit_recommendation, ExitRecommendation.NONE)

    def test_daily_loss_holds_stage_and_stops_entries(self) -> None:
        receipt = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                realized_loss_amount=Decimal("250"),
                projected_daily_loss_before_entry=Decimal("250"),
                daily_loss_limit_breached=True,
            ),
        )
        self.assertIs(receipt.decision, Decision.HELD)
        self.assertIs(receipt.to_stage, AutonomyStage.PAPER_CANARY)
        self.assertIs(receipt.runtime_posture, RuntimePosture.NO_TRADE)

    def test_data_degradation_holds_then_demotes_adjacent(self) -> None:
        held = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                data_feed_healthy=False,
                consecutive_degraded_sessions=2,
            ),
        )
        self.assertIs(held.decision, Decision.HELD)
        self.assertIs(held.to_stage, AutonomyStage.PAPER_STANDARD)
        demoted = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                data_feed_healthy=False,
                consecutive_degraded_sessions=3,
            ),
        )
        self.assertIs(demoted.decision, Decision.DEMOTED)
        self.assertIs(demoted.to_stage, AutonomyStage.PAPER_CANARY)

    def test_nonpositive_performance_demotes_directly_to_shadow(self) -> None:
        for name, value in (
            ("rolling_stressed_expectancy", Decimal("0")),
            ("rolling_stressed_expectancy", Decimal("-0.0001")),
            ("rolling_stressed_profit_factor", Decimal("0.9999")),
        ):
            with self.subTest(name=name, value=value):
                receipt = self.evaluate(
                    AutonomyStage.LIVE_BOUNDED,
                    evidence(
                        stage=AutonomyStage.LIVE_BOUNDED,
                        **(
                            {
                                "rolling_gross_profit": Decimal("0.9999"),
                                "rolling_gross_loss": Decimal("1"),
                                name: value,
                            }
                            if name == "rolling_stressed_profit_factor"
                            else {name: value}
                        ),
                    ),
                )
                self.assertIs(receipt.decision, Decision.DEMOTED)
                self.assertIs(receipt.to_stage, AutonomyStage.LIVE_SHADOW)

    def test_rolling_window_starts_at_ten_and_is_exact(self) -> None:
        under = self.evaluate(
            AutonomyStage.LIVE_MICRO,
            evidence(
                stage=AutonomyStage.LIVE_MICRO,
                live_clean_sessions=9,
                live_reconciled_lifecycles=9,
                rolling_live_matured_lifecycles=9,
                rolling_window_lifecycles=None,
                rolling_window_is_most_recent=None,
                rolling_stressed_expectancy=None,
                rolling_stressed_profit_factor=None,
                rolling_gross_profit=None,
                rolling_gross_loss=None,
            ),
        )
        self.assertIs(under.decision, Decision.HELD)
        self.assertNotIn("ROLLING_WINDOW_EVIDENCE_INVALID", under.reasons)

        for matured, expected_window in ((10, 10), (29, 29), (30, 30), (80, 30)):
            with self.subTest(matured=matured):
                receipt = self.evaluate(
                    AutonomyStage.LIVE_MICRO,
                    evidence(
                        stage=AutonomyStage.LIVE_MICRO,
                        rolling_live_matured_lifecycles=matured,
                        rolling_window_lifecycles=expected_window,
                    ),
                )
                self.assertNotIn(
                    "ROLLING_WINDOW_EVIDENCE_INVALID", receipt.reasons
                )

        invalid = self.evaluate(
            AutonomyStage.LIVE_MICRO,
            evidence(
                stage=AutonomyStage.LIVE_MICRO,
                rolling_live_matured_lifecycles=30,
                rolling_window_lifecycles=29,
            ),
        )
        self.assertIs(invalid.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn("ROLLING_WINDOW_COUNT_INVALID", invalid.reasons)

    def test_rolling_profit_factor_zero_loss_exception_is_exact(self) -> None:
        positive_without_loss = self.evaluate(
            AutonomyStage.LIVE_MICRO,
            evidence(
                stage=AutonomyStage.LIVE_MICRO,
                rolling_gross_profit=Decimal("1"),
                rolling_gross_loss=Decimal("0"),
                rolling_stressed_profit_factor=None,
            ),
        )
        self.assertIs(positive_without_loss.decision, Decision.PROMOTED)

        zero_over_zero = self.evaluate(
            AutonomyStage.LIVE_MICRO,
            evidence(
                stage=AutonomyStage.LIVE_MICRO,
                rolling_gross_profit=Decimal("0"),
                rolling_gross_loss=Decimal("0"),
                rolling_stressed_profit_factor=None,
            ),
        )
        self.assertIs(zero_over_zero.decision, Decision.DEMOTED)
        self.assertIs(zero_over_zero.to_stage, AutonomyStage.LIVE_SHADOW)

        contradictory_pf = self.evaluate(
            AutonomyStage.LIVE_MICRO,
            evidence(
                stage=AutonomyStage.LIVE_MICRO,
                rolling_gross_profit=Decimal("1"),
                rolling_gross_loss=Decimal("0"),
                rolling_stressed_profit_factor=Decimal("1"),
            ),
        )
        self.assertIs(contradictory_pf.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn(
            "ZERO_LOSS_PROFIT_FACTOR_MUST_BE_NULL",
            contradictory_pf.reasons,
        )

        one_third = Decimal("0.3333333333333333333333333333333333")
        receipts = []
        for precision, hostile_context in ((6, True), (50, False)):
            with localcontext() as context:
                context.prec = precision
                if hostile_context:
                    context.Emin = -2
                    context.Emax = 2
                    context.clamp = 1
                    context.traps[Inexact] = True
                receipts.append(
                    self.evaluate(
                        AutonomyStage.LIVE_MICRO,
                        evidence(
                            stage=AutonomyStage.LIVE_MICRO,
                            rolling_gross_profit=Decimal("1"),
                            rolling_gross_loss=Decimal("3"),
                            rolling_stressed_profit_factor=one_third,
                        ),
                    )
                )
        self.assertEqual(receipts[0].decision, receipts[1].decision)
        self.assertEqual(receipts[0].receipt_sha256, receipts[1].receipt_sha256)

    def test_missing_inherited_gate_fails_closed_but_new_threshold_holds(self) -> None:
        missing_inherited = self.evaluate(
            AutonomyStage.LIVE_MICRO,
            evidence(
                stage=AutonomyStage.LIVE_MICRO,
                historical_oos_sessions=None,
            ),
        )
        self.assertIs(missing_inherited.decision, Decision.DEMOTED)
        self.assertIs(missing_inherited.to_stage, AutonomyStage.NO_TRADE)

        below_new_threshold = self.evaluate(
            AutonomyStage.LIVE_MICRO,
            evidence(
                stage=AutonomyStage.LIVE_MICRO,
                live_clean_sessions=19,
            ),
        )
        self.assertIs(below_new_threshold.decision, Decision.HELD)
        self.assertIs(below_new_threshold.to_stage, AutonomyStage.LIVE_MICRO)

    def test_daily_loss_lock_is_carried_by_verified_receipt_for_session(self) -> None:
        first = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                realized_loss_amount=Decimal("250"),
                projected_daily_loss_before_entry=Decimal("250"),
                daily_loss_limit_breached=True,
            ),
        )
        self.assertEqual(first.entry_lock_session_id, "2026-07-23")
        self.assertIsNotNone(first.entry_lock_evidence_sha256)

        second_item = reseal(
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                daily_loss_limit_breached=False,
                daily_loss_lock_session_id=None,
                daily_loss_lock_evidence_sha256=None,
            ),
            captured_at_utc=NOW,
            operational_health_observed_at_utc=NOW - timedelta(minutes=1),
            live_preflight_observed_at_utc=NOW - timedelta(minutes=1),
        )
        second = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            second_item,
            previous_receipt=first,
        )
        self.assertIs(second.decision, Decision.HELD)
        self.assertEqual(second.reasons, ("DAILY_LOSS_SESSION_LOCK_ACTIVE",))
        self.assertEqual(second.entry_lock_session_id, "2026-07-23")
        self.assertEqual(second.previous_receipt_sha256, first.receipt_sha256)

        later_now = NOW + timedelta(days=1)
        later = reseal(
            evidence(stage=AutonomyStage.PAPER_CANARY),
            captured_at_utc=later_now - timedelta(minutes=2),
            valid_until_utc=later_now + timedelta(hours=1),
            source_evidence_valid_until_utc=later_now + timedelta(minutes=30),
            latest_planned_session_id="2026-07-24",
            observed_through_utc=later_now - timedelta(hours=3),
            official_session_close_utc=later_now - timedelta(hours=3, minutes=30),
            evaluation_session_id="2026-07-24",
            evaluation_session_close_utc=later_now + timedelta(minutes=30),
            operational_health_observed_at_utc=later_now - timedelta(minutes=2),
            live_preflight_observed_at_utc=later_now - timedelta(minutes=2),
        )
        later = bind_chain(later, second, now_utc=later_now)
        cleared = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.PAPER_CANARY,
            evidence=later,
            now_utc=later_now,
            previous_receipt=second,
        )
        self.assertIs(cleared.decision, Decision.PROMOTED)
        self.assertIsNone(cleared.entry_lock_session_id)

    def test_v8_projected_loss_boundaries_and_paper_soft_limit(self) -> None:
        below = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                realized_loss_amount=Decimal("249.999"),
                projected_daily_loss_before_entry=Decimal("249.999"),
                daily_loss_limit_breached=False,
            ),
        )
        self.assertIs(below.decision, Decision.PROMOTED)

        exact = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                realized_loss_amount=Decimal("100"),
                unrealized_loss_amount=Decimal("50"),
                total_account_open_risk_amount=Decimal("50"),
                pending_order_risk_amount=Decimal("25"),
                execution_cost_reserve_amount=Decimal("25"),
                projected_daily_loss_before_entry=Decimal("250"),
                daily_loss_limit_breached=True,
            ),
        )
        self.assertEqual(exact.reasons, ("DAILY_LOSS_LIMIT_REACHED",))
        self.assertEqual(
            exact.daily_hard_loss_threshold_amount,
            Decimal("250"),
        )
        self.assertEqual(exact.entry_lock_session_id, "2026-07-23")

        soft = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                realized_loss_amount=Decimal("750"),
                projected_daily_loss_before_entry=Decimal("750"),
                daily_loss_limit_breached=False,
            ),
        )
        self.assertEqual(
            soft.reasons,
            ("PAPER_STANDARD_SOFT_DAILY_LOSS_REACHED",),
        )
        self.assertTrue(soft.daily_soft_limit_breached)
        self.assertFalse(soft.daily_hard_limit_breached)
        self.assertIsNone(soft.entry_lock_session_id)

        hard = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                realized_loss_amount=Decimal("1000"),
                projected_daily_loss_before_entry=Decimal("1000"),
                daily_loss_limit_breached=True,
            ),
        )
        self.assertEqual(hard.reasons, ("DAILY_LOSS_LIMIT_REACHED",))
        self.assertEqual(
            hard.daily_hard_loss_threshold_amount,
            Decimal("1000"),
        )

        for stage, threshold in (
            (AutonomyStage.LIVE_MICRO, Decimal("50")),
            (AutonomyStage.LIVE_CANARY, Decimal("100")),
            (AutonomyStage.LIVE_BOUNDED, Decimal("250")),
            (
                AutonomyStage.LIVE_AUTONOMOUS_CEILING,
                Decimal("500"),
            ),
        ):
            with self.subTest(stage=stage.value):
                live_hard = self.evaluate(
                    stage,
                    evidence(
                        stage=stage,
                        realized_loss_amount=threshold,
                        projected_daily_loss_before_entry=threshold,
                        daily_loss_limit_breached=True,
                    ),
                )
                self.assertEqual(
                    live_hard.reasons,
                    ("DAILY_LOSS_LIMIT_REACHED",),
                )
                self.assertEqual(
                    live_hard.daily_hard_loss_threshold_amount,
                    threshold,
                )

        mismatched_components = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                realized_loss_amount=Decimal("10"),
                projected_daily_loss_before_entry=Decimal("9"),
            ),
        )
        self.assertIs(
            mismatched_components.to_stage,
            AutonomyStage.NO_TRADE,
        )
        self.assertIn(
            "PROJECTED_DAILY_LOSS_COMPONENT_MISMATCH",
            mismatched_components.reasons,
        )

    def test_daily_lock_rejects_hash_only_omission_and_session_swap(self) -> None:
        first = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                realized_loss_amount=Decimal("250"),
                projected_daily_loss_before_entry=Decimal("250"),
                daily_loss_limit_breached=True,
            ),
        )
        continuation = reseal(
            evidence(stage=AutonomyStage.PAPER_CANARY),
            captured_at_utc=NOW,
            operational_health_observed_at_utc=NOW - timedelta(minutes=1),
            live_preflight_observed_at_utc=NOW - timedelta(minutes=1),
        )
        continuation = bind_chain(continuation, first)
        omitted_object = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.PAPER_CANARY,
            evidence=continuation,
            now_utc=NOW,
            previous_receipt_sha256=first.receipt_sha256,
        )
        self.assertIs(omitted_object.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn(
            "VERIFIED_PREVIOUS_RECEIPT_OBJECT_MISSING",
            omitted_object.reasons,
        )

        swapped = reseal(
            evidence(stage=AutonomyStage.PAPER_CANARY),
            captured_at_utc=NOW + timedelta(minutes=1),
            valid_until_utc=NOW + timedelta(hours=2),
            operational_health_observed_at_utc=NOW,
            live_preflight_observed_at_utc=NOW,
            evaluation_session_id="2026-07-24",
            evaluation_session_close_utc=NOW + timedelta(days=1),
        )
        swapped = bind_chain(swapped, first)
        rejected_swap = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.PAPER_CANARY,
            evidence=swapped,
            now_utc=NOW + timedelta(minutes=1),
            previous_receipt=first,
        )
        self.assertIs(rejected_swap.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn(
            "DAILY_LOSS_SESSION_SWAP_BEFORE_CLOSE",
            rejected_swap.reasons,
        )
        self.assertEqual(
            rejected_swap.entry_lock_session_id,
            first.entry_lock_session_id,
        )

        close = first.entry_lock_until_utc
        self.assertIsNotNone(close)
        assert close is not None
        at_close = reseal(
            evidence(stage=AutonomyStage.PAPER_CANARY),
            captured_at_utc=close,
            valid_until_utc=close + timedelta(hours=1),
            source_evidence_valid_until_utc=(
                close + timedelta(minutes=30)
            ),
            operational_health_observed_at_utc=(
                close - timedelta(minutes=1)
            ),
            live_preflight_observed_at_utc=(
                close - timedelta(minutes=1)
            ),
            evaluation_session_close_utc=close,
        )
        at_close = bind_chain(at_close, first, now_utc=close)
        cleared = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.PAPER_CANARY,
            evidence=at_close,
            now_utc=close,
            previous_receipt=first,
        )
        self.assertIs(cleared.decision, Decision.PROMOTED)
        self.assertIsNone(cleared.entry_lock_session_id)

    def test_receipt_contains_complete_metric_and_criterion_accounting(self) -> None:
        promoted = self.evaluate(
            AutonomyStage.NO_TRADE,
            requested_target=AutonomyStage.LIVE_SHADOW,
        )
        metric_names = {name for name, _ in promoted.evaluated_metrics}
        self.assertIn("historical_oos_sessions", metric_names)
        self.assertIn("evidence_authority_receipt_sha256", metric_names)
        criterion_names = {
            result.criterion for result in promoted.criterion_results
        }
        self.assertIn("EVIDENCE_INTEGRITY", criterion_names)
        self.assertIn(
            "REQUIRED_FIELD::historical_oos_sessions",
            criterion_names,
        )
        self.assertTrue(
            next(
                result
                for result in promoted.criterion_results
                if result.criterion
                == "DECISION_OUTCOME::ALL_FROZEN_GATES_PASSED"
            ).passed
        )

        failed = self.evaluate(
            AutonomyStage.NO_TRADE,
            evidence(
                stage=AutonomyStage.NO_TRADE,
                historical_oos_sessions=59,
            ),
        )
        failed_results = {
            result.criterion: result for result in failed.criterion_results
        }
        self.assertFalse(
            failed_results["FROZEN_GATE::HISTORICAL_OOS_SESSIONS"].passed
        )
        self.assertNotIn("secret", " ".join(metric_names).lower())

    def test_every_role_specific_attestation_must_be_source_bound(self) -> None:
        first = self.evaluate(AutonomyStage.NO_TRADE)
        item = reseal(
            evidence(
                stage=AutonomyStage.LIVE_SHADOW,
                documented_anomaly_veto=True,
                anomaly_report_sha256=digest("bound-anomaly-report"),
            ),
            captured_at_utc=NOW,
            operational_health_observed_at_utc=NOW - timedelta(minutes=1),
            live_preflight_observed_at_utc=NOW - timedelta(minutes=1),
        )
        item = bind_chain(item, first)
        cases = {
            "evidence_authority_receipt_sha256": (
                "EVIDENCE_AUTHORITY_RECEIPT_SHA256_NOT_SOURCE_BOUND"
            ),
            "continuity_attestation_sha256": (
                "CONTINUITY_ATTESTATION_SHA256_NOT_SOURCE_BOUND"
            ),
            "authoritative_head_receipt_sha256": (
                "AUTHORITATIVE_HEAD_RECEIPT_SHA256_NOT_SOURCE_BOUND"
            ),
            "continuity_checkpoint_sha256": (
                "CONTINUITY_CHECKPOINT_SHA256_NOT_SOURCE_BOUND"
            ),
            "calendar_evidence_sha256": (
                "CALENDAR_EVIDENCE_SHA256_NOT_SOURCE_BOUND"
            ),
            "operational_health_attestation_sha256": (
                "OPERATIONAL_HEALTH_ATTESTATION_SHA256_NOT_SOURCE_BOUND"
            ),
            "daily_loss_state_sha256": (
                "DAILY_LOSS_STATE_SHA256_NOT_SOURCE_BOUND"
            ),
            "paper_drawdown_recovery_evidence_sha256": (
                "PAPER_DRAWDOWN_RECOVERY_EVIDENCE_SHA256_NOT_SOURCE_BOUND"
            ),
            "live_enrollment_attestation_sha256": (
                "LIVE_ENROLLMENT_ATTESTATION_SHA256_NOT_SOURCE_BOUND"
            ),
            "live_preflight_attestation_sha256": (
                "LIVE_PREFLIGHT_ATTESTATION_SHA256_NOT_SOURCE_BOUND"
            ),
            "fixed_future_endpoint_proof_sha256": (
                "FIXED_FUTURE_ENDPOINT_PROOF_SHA256_NOT_SOURCE_BOUND"
            ),
            "anomaly_report_sha256": (
                "ANOMALY_REPORT_SHA256_NOT_SOURCE_BOUND"
            ),
        }
        for field, expected_reason in cases.items():
            with self.subTest(field=field):
                value = getattr(item, field)
                self.assertIsInstance(value, str)
                unbound = remove_source_binding(item, value)
                receipt = evaluate_autonomy_ladder(
                    current_stage=AutonomyStage.LIVE_SHADOW,
                    evidence=unbound,
                    now_utc=NOW,
                    previous_receipt=first,
                )
                self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
                self.assertIn(expected_reason, receipt.reasons)

    def test_compound_receipt_accounts_for_all_triggered_rules(self) -> None:
        item = evidence(
            stage=AutonomyStage.PAPER_STANDARD,
            hard_safety_violations=1,
            stage_drawdown_fraction=Decimal("0.06"),
            realized_loss_amount=Decimal("1000"),
            projected_daily_loss_before_entry=Decimal("1000"),
            daily_loss_limit_breached=True,
            data_feed_healthy=False,
            consecutive_degraded_sessions=3,
            documented_anomaly_veto=True,
            anomaly_report_sha256=digest("compound-anomaly-report"),
        )
        first = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            item,
            requested_target=AutonomyStage.LIVE_MICRO,
        )
        second = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            item,
            requested_target=AutonomyStage.LIVE_MICRO,
        )
        self.assertEqual(first.receipt_sha256, second.receipt_sha256)
        self.assertIn("HARD_SAFETY_VIOLATIONS", first.reasons)
        self.assertNotIn("PAPER_DRAWDOWN_SAFE_DISABLED", first.reasons)
        names = [result.criterion for result in first.criterion_results]
        self.assertEqual(len(names), len(set(names)))
        results = {
            result.criterion: result for result in first.criterion_results
        }
        for criterion in (
            "HARD_SAFETY::HARD_SAFETY_VIOLATIONS_ZERO",
            "PAPER_DRAWDOWN_5_PERCENT_SAFE_DISABLE",
            "THREE_CONSECUTIVE_DEGRADED_SESSIONS",
            "PAPER_DRAWDOWN_RECOVERY_LATCH",
            "DAILY_HARD_LOSS_LOCK",
            "ORDINARY_DATA_DEGRADATION",
            "PAPER_DRAWDOWN_2_PERCENT_RISK_REDUCTION",
            "ADJACENT_TRANSITION_REQUEST",
            "DOCUMENTED_ANOMALY_VETO",
        ):
            with self.subTest(criterion=criterion):
                self.assertIn(criterion, results)
                self.assertFalse(results[criterion].passed)

    def test_zero_sha_is_reserved_for_receipt_chain_sentinel(self) -> None:
        with self.assertRaises(AutonomyLadderError):
            evidence(
                stage=AutonomyStage.NO_TRADE,
                stage_activation_sha256=ZERO_SHA256,
            )
        with self.assertRaises(AutonomyLadderError):
            LadderEvidence.create(
                evidence_id="zero-source",
                captured_at_utc=NOW - timedelta(minutes=2),
                valid_until_utc=NOW + timedelta(minutes=2),
                source_sha256s=(ZERO_SHA256,),
            )

    def test_stage_drawdown_limit_demotes_one_stage_at_exact_limit(self) -> None:
        cases = (
            (
                AutonomyStage.LIVE_MICRO,
                Decimal("0.005"),
                AutonomyStage.LIVE_CANARY_ELIGIBLE,
            ),
            (
                AutonomyStage.LIVE_CANARY,
                Decimal("0.01"),
                AutonomyStage.LIVE_MICRO,
            ),
            (
                AutonomyStage.LIVE_AUTONOMOUS_CEILING,
                Decimal("0.02"),
                AutonomyStage.LIVE_BOUNDED,
            ),
        )
        for stage, drawdown, target in cases:
            with self.subTest(stage=stage):
                receipt = self.evaluate(
                    stage,
                    evidence(stage=stage, stage_drawdown_fraction=drawdown),
                )
                self.assertIs(receipt.decision, Decision.DEMOTED)
                self.assertIs(receipt.to_stage, target)

    def test_paper_v8_drawdown_boundaries(self) -> None:
        half = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                stage_drawdown_fraction=Decimal("0.02"),
            ),
        )
        self.assertIs(half.decision, Decision.PROMOTED)
        self.assertEqual(half.risk_multiplier, Decimal("0.50"))

        blocked = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                stage_drawdown_fraction=Decimal("0.03"),
            ),
        )
        self.assertIs(blocked.decision, Decision.HELD)
        self.assertEqual(blocked.risk_multiplier, Decimal("0"))
        self.assertTrue(blocked.paper_drawdown_recovery_active)

        fell_below_threshold_item = reseal(
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                stage_drawdown_fraction=Decimal("0.01"),
            ),
            captured_at_utc=NOW,
            operational_health_observed_at_utc=NOW - timedelta(minutes=1),
            live_preflight_observed_at_utc=NOW - timedelta(minutes=1),
        )
        fell_below_threshold = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            fell_below_threshold_item,
            previous_receipt=blocked,
        )
        self.assertIs(fell_below_threshold.decision, Decision.HELD)
        self.assertTrue(fell_below_threshold.paper_drawdown_recovery_active)

        disabled = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                stage_drawdown_fraction=Decimal("0.05"),
            ),
        )
        self.assertIs(disabled.decision, Decision.DEMOTED)
        self.assertIs(disabled.to_stage, AutonomyStage.NO_TRADE)

    def test_paper_drawdown_latch_needs_five_later_distinct_sessions(self) -> None:
        receipt = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                stage_drawdown_fraction=Decimal("0.03"),
            ),
        )
        trigger_session = receipt.paper_drawdown_recovery_trigger_session_id
        trigger_evidence = (
            receipt.paper_drawdown_recovery_trigger_evidence_sha256
        )
        self.assertEqual(trigger_session, "2026-07-23")
        self.assertIsNotNone(trigger_evidence)

        for index in range(1, 6):
            session_now = datetime(
                2026,
                7,
                23 + index,
                22,
                tzinfo=UTC,
            )
            session_id = session_now.date().isoformat()
            session_ids = (
                *receipt.paper_drawdown_recovery_session_ids,
                session_id,
            )
            item = evidence(
                stage=AutonomyStage.PAPER_CANARY,
                stage_drawdown_fraction=Decimal("0.01"),
                paper_drawdown_recovery_active=index < 5,
                paper_drawdown_recovery_trigger_session_id=trigger_session,
                paper_drawdown_recovery_trigger_evidence_sha256=(
                    trigger_evidence
                ),
                paper_drawdown_recovery_session_ids=session_ids,
                paper_drawdown_recovery_evidence_sha256=digest(
                    f"recovery-state:{index}"
                ),
                paper_clean_reconciled_sessions_since_drawdown=index,
            )
            item = reseal(
                item,
                captured_at_utc=session_now,
                valid_until_utc=session_now + timedelta(hours=1),
                source_evidence_valid_until_utc=(
                    session_now + timedelta(minutes=30)
                ),
                latest_planned_session_id=session_id,
                observed_through_utc=session_now,
                official_session_close_utc=session_now - timedelta(hours=1),
                evaluation_session_id=session_id,
                evaluation_session_close_utc=(
                    session_now - timedelta(hours=1)
                ),
                operational_health_observed_at_utc=(
                    session_now - timedelta(minutes=1)
                ),
                live_preflight_observed_at_utc=(
                    session_now - timedelta(minutes=1)
                ),
            )
            item = bind_chain(item, receipt, now_utc=session_now)
            receipt = evaluate_autonomy_ladder(
                current_stage=AutonomyStage.PAPER_CANARY,
                evidence=item,
                now_utc=session_now,
                previous_receipt=receipt,
            )
            if index < 5:
                self.assertIs(receipt.decision, Decision.HELD)
                self.assertTrue(receipt.paper_drawdown_recovery_active)
            else:
                self.assertIs(receipt.decision, Decision.PROMOTED)
                self.assertFalse(receipt.paper_drawdown_recovery_active)
        self.assertEqual(
            len(receipt.paper_drawdown_recovery_session_ids),
            5,
        )

    def test_paper_drawdown_history_cannot_reset_duplicate_or_reorder(self) -> None:
        trigger = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                stage_drawdown_fraction=Decimal("0.03"),
            ),
        )
        continuation = reseal(
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                stage_drawdown_fraction=Decimal("0.01"),
            ),
            captured_at_utc=NOW,
            operational_health_observed_at_utc=NOW - timedelta(minutes=1),
            live_preflight_observed_at_utc=NOW - timedelta(minutes=1),
        )
        continuation = bind_chain(continuation, trigger)
        reset = reseal(
            continuation,
            paper_drawdown_recovery_active=False,
            paper_drawdown_recovery_trigger_session_id=None,
            paper_drawdown_recovery_trigger_evidence_sha256=None,
            paper_drawdown_recovery_session_ids=(),
            paper_clean_reconciled_sessions_since_drawdown=0,
        )
        rejected = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.PAPER_CANARY,
            evidence=reset,
            now_utc=NOW,
            previous_receipt=trigger,
        )
        self.assertIs(rejected.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn(
            "PAPER_DRAWDOWN_TRIGGER_STATE_CHANGED",
            rejected.reasons,
        )

        for session_ids in (
            ("2026-07-24", "2026-07-24"),
            ("2026-07-25", "2026-07-24"),
        ):
            with self.subTest(session_ids=session_ids):
                with self.assertRaises(AutonomyLadderError):
                    evidence(
                        stage=AutonomyStage.PAPER_CANARY,
                        paper_drawdown_recovery_session_ids=session_ids,
                        paper_clean_reconciled_sessions_since_drawdown=2,
                    )

        not_later = reseal(
            continuation,
            paper_drawdown_recovery_active=True,
            paper_drawdown_recovery_trigger_session_id="2026-07-23",
            paper_drawdown_recovery_trigger_evidence_sha256=(
                trigger.paper_drawdown_recovery_trigger_evidence_sha256
            ),
            paper_drawdown_recovery_session_ids=("2026-07-23",),
            paper_clean_reconciled_sessions_since_drawdown=1,
        )
        rejected_not_later = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.PAPER_CANARY,
            evidence=not_later,
            now_utc=NOW,
            previous_receipt=trigger,
        )
        self.assertIn(
            "PAPER_DRAWDOWN_RECOVERY_SESSION_NOT_LATER_THAN_TRIGGER",
            rejected_not_later.reasons,
        )

    def test_historical_canary_daily_breach_fails_promotion_without_hard_demotion(self) -> None:
        receipt = self.evaluate(
            AutonomyStage.PAPER_CANARY,
            evidence(
                stage=AutonomyStage.PAPER_CANARY,
                paper_canary_hard_daily_limit_breaches=1,
            ),
        )
        self.assertIs(receipt.decision, Decision.HELD)
        self.assertIs(receipt.to_stage, AutonomyStage.PAPER_CANARY)

    def test_material_feed_failure_and_ordinary_degradation_are_distinct(self) -> None:
        material = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                material_causal_feed_failure=True,
            ),
        )
        self.assertIs(material.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn(
            "MATERIAL_CAUSAL_FEED_FAILURE_OR_UNVERIFIED", material.reasons
        )
        ordinary = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                data_feed_healthy=False,
                material_causal_feed_failure=False,
                consecutive_degraded_sessions=1,
            ),
        )
        self.assertIs(ordinary.decision, Decision.HELD)
        self.assertIs(ordinary.to_stage, AutonomyStage.PAPER_STANDARD)

    def test_ordinary_degradation_precedence_survives_coverage_failures(self) -> None:
        for count in (1, 2):
            with self.subTest(count=count):
                held = self.evaluate(
                    AutonomyStage.PAPER_STANDARD,
                    evidence(
                        stage=AutonomyStage.PAPER_STANDARD,
                        data_feed_healthy=False,
                        material_causal_feed_failure=False,
                        consecutive_degraded_sessions=count,
                        fresh_quote_ratio=Decimal("0.90"),
                        planned_minute_coverage_ratio=Decimal("0.90"),
                        decision_latency_p99_seconds=Decimal("10"),
                    ),
                )
                self.assertIs(held.decision, Decision.HELD)
                self.assertIs(
                    held.to_stage,
                    AutonomyStage.PAPER_STANDARD,
                )
                self.assertEqual(held.reasons, ("DATA_FEED_DEGRADED",))

        demoted = self.evaluate(
            AutonomyStage.PAPER_STANDARD,
            evidence(
                stage=AutonomyStage.PAPER_STANDARD,
                data_feed_healthy=False,
                material_causal_feed_failure=False,
                consecutive_degraded_sessions=3,
                fresh_quote_ratio=Decimal("0.90"),
            ),
        )
        self.assertIs(demoted.decision, Decision.DEMOTED)
        self.assertIs(demoted.to_stage, AutonomyStage.PAPER_CANARY)
        self.assertEqual(
            demoted.reasons,
            ("THREE_CONSECUTIVE_DEGRADED_SESSIONS",),
        )

    def test_policy_and_evidence_hashes_are_deterministic(self) -> None:
        first = evidence()
        second = evidence()
        self.assertEqual(first.evidence_sha256, second.evidence_sha256)
        self.assertEqual(
            first.source_sha256s, tuple(sorted(first.source_sha256s))
        )
        self.assertEqual(len(AUTONOMY_LADDER_V1_POLICY_SHA256), 64)
        self.assertEqual(
            AUTONOMY_LADDER_V1_POLICY_SHA256,
            ladder_module.AUTONOMY_LADDER_V1_POLICY_SHA256,
        )

    def test_decimal_scale_does_not_change_canonical_hash(self) -> None:
        self.assertEqual(
            canonical_sha256({"value": Decimal("0.10")}),
            canonical_sha256({"value": Decimal("0.1")}),
        )
        with self.assertRaises(AutonomyLadderError):
            evidence(base_expectancy=0.01)
        with self.assertRaises(AutonomyLadderError):
            evidence(base_expectancy=Decimal("NaN"))
        self.assertEqual(
            canonical_sha256({"values": {"SPY", "QQQ", "IWM", "DIA"}}),
            canonical_sha256({"values": {"DIA", "IWM", "QQQ", "SPY"}}),
        )
        precise = Decimal("1.23456789012345678901234567890123456789")
        with localcontext() as context:
            context.prec = 10
            low_precision_json = ladder_module.canonical_json(precise)
            low_precision_hash = canonical_sha256(precise)
        with localcontext() as context:
            context.prec = 50
            high_precision_json = ladder_module.canonical_json(precise)
            high_precision_hash = canonical_sha256(precise)
        self.assertEqual(low_precision_json, high_precision_json)
        self.assertEqual(low_precision_hash, high_precision_hash)
        self.assertIn("12345678901234567890123456789", low_precision_json)

    def test_receipt_chain_is_deterministic_and_tamper_evident(self) -> None:
        first = self.evaluate(AutonomyStage.NO_TRADE)
        repeated = self.evaluate(AutonomyStage.NO_TRADE)
        self.assertEqual(first.receipt_sha256, repeated.receipt_sha256)
        second = self.evaluate(
            AutonomyStage.LIVE_SHADOW,
            previous_receipt_sha256=first.receipt_sha256,
        )
        self.assertEqual(second.previous_receipt_sha256, first.receipt_sha256)
        self.assertTrue(second.verify_hash())
        self.assertFalse(
            dataclasses.replace(second, reasons=("tampered",)).verify_hash()
        )

    def test_non_genesis_requires_verified_prior_object_and_exact_head(self) -> None:
        first = self.evaluate(AutonomyStage.NO_TRADE)
        next_item = reseal(
            evidence(stage=AutonomyStage.LIVE_SHADOW),
            captured_at_utc=NOW,
            operational_health_observed_at_utc=NOW - timedelta(minutes=1),
            live_preflight_observed_at_utc=NOW - timedelta(minutes=1),
        )
        next_item = bind_chain(next_item, first)

        hash_only = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.LIVE_SHADOW,
            evidence=next_item,
            now_utc=NOW,
            previous_receipt_sha256=first.receipt_sha256,
        )
        self.assertIs(hash_only.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn(
            "VERIFIED_PREVIOUS_RECEIPT_OBJECT_MISSING",
            hash_only.reasons,
        )
        self.assertIn("HASH_ONLY_CONTINUITY_FORBIDDEN", hash_only.reasons)
        self.assertFalse(hash_only.chain_continuity_verified)

        wrong_head = reseal(
            next_item,
            authoritative_head_receipt_sha256=digest("stale-fork-head"),
        )
        rejected_fork = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.LIVE_SHADOW,
            evidence=wrong_head,
            now_utc=NOW,
            previous_receipt=first,
        )
        self.assertIs(rejected_fork.to_stage, AutonomyStage.NO_TRADE)
        self.assertIn(
            "AUTHORITATIVE_HEAD_RECEIPT_MISMATCH",
            rejected_fork.reasons,
        )

        wrong_sequence = reseal(
            next_item,
            chain_sequence=first.chain_sequence + 2,
        )
        rejected_sequence = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.LIVE_SHADOW,
            evidence=wrong_sequence,
            now_utc=NOW,
            previous_receipt=first,
        )
        self.assertIn(
            "PREVIOUS_RECEIPT_SEQUENCE_MISMATCH",
            rejected_sequence.reasons,
        )

    def test_failed_continuity_receipt_cannot_become_authoritative_head(self) -> None:
        first = self.evaluate(AutonomyStage.NO_TRADE)
        bad_item = reseal(
            evidence(stage=AutonomyStage.LIVE_SHADOW),
            captured_at_utc=NOW,
            operational_health_observed_at_utc=NOW - timedelta(minutes=1),
            live_preflight_observed_at_utc=NOW - timedelta(minutes=1),
        )
        bad_item = bind_chain(bad_item, first)
        failed = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.LIVE_SHADOW,
            evidence=bad_item,
            now_utc=NOW,
            previous_receipt_sha256=first.receipt_sha256,
        )
        self.assertFalse(failed.chain_continuity_verified)

        next_item = reseal(
            evidence(stage=AutonomyStage.NO_TRADE),
            captured_at_utc=NOW,
            operational_health_observed_at_utc=NOW - timedelta(minutes=1),
            live_preflight_observed_at_utc=NOW - timedelta(minutes=1),
        )
        next_item = bind_chain(next_item, failed)
        rejected = evaluate_autonomy_ladder(
            current_stage=AutonomyStage.NO_TRADE,
            evidence=next_item,
            now_utc=NOW,
            previous_receipt=failed,
        )
        self.assertIn(
            "PREVIOUS_RECEIPT_CONTINUITY_NOT_VERIFIED",
            rejected.reasons,
        )

    def test_receipt_construction_rejects_every_capability_flag(self) -> None:
        receipt = self.evaluate(AutonomyStage.NO_TRADE)
        for name in (
            "runtime_activation_authorized",
            "broker_writes_authorized",
            "order_submission_authorized",
            "live_route_authorized",
        ):
            with self.subTest(name=name):
                with self.assertRaises(AutonomyLadderError):
                    dataclasses.replace(receipt, **{name: True})

    def test_exact_risk_ceilings(self) -> None:
        expected = {
            AutonomyStage.NO_TRADE: ("0", "0", "0", "0", None, 0, None),
            AutonomyStage.LIVE_SHADOW: ("0", "0", "0", "0", None, 0, None),
            AutonomyStage.PAPER_CANARY: (
                "0.0010", "0.0200", "0.0200", "0.0010", "0.0025", 1, None
            ),
            AutonomyStage.PAPER_STANDARD: (
                "0.0025", "0.0500", "0.1000", "0.0050", "0.0100", 2, None
            ),
            AutonomyStage.LIVE_CANARY_ELIGIBLE: (
                "0", "0", "0", "0", None, 0, None
            ),
            AutonomyStage.LIVE_MICRO: (
                "0.0001", "0.0025", "0.0025", "0.0001", "0.0005", 1, 1
            ),
            AutonomyStage.LIVE_CANARY: (
                "0.00025", "0.005", "0.005", "0.00025", "0.001", 1, 1
            ),
            AutonomyStage.LIVE_BOUNDED: (
                "0.0005", "0.01", "0.02", "0.001", "0.0025", 2, 2
            ),
            AutonomyStage.LIVE_AUTONOMOUS_CEILING: (
                "0.001", "0.02", "0.04", "0.002", "0.005", 2, 3
            ),
        }
        for stage, values in expected.items():
            (
                risk,
                position_notional,
                exposure,
                open_risk,
                daily_loss,
                positions,
                round_trips,
            ) = values
            ceiling = RISK_CEILINGS[stage]
            self.assertEqual(ceiling.risk_per_trade_pct, Decimal(risk))
            self.assertEqual(
                ceiling.max_position_notional_pct,
                Decimal(position_notional),
            )
            self.assertEqual(ceiling.gross_exposure_pct, Decimal(exposure))
            self.assertEqual(
                ceiling.max_total_open_risk_pct, Decimal(open_risk)
            )
            self.assertEqual(ceiling.max_open_positions, positions)
            self.assertEqual(
                ceiling.hard_daily_loss_pct,
                None if daily_loss is None else Decimal(daily_loss),
            )
            self.assertEqual(
                ceiling.max_round_trips_per_session, round_trips
            )
            self.assertEqual(
                ceiling.buying_power_reserve_factor,
                Decimal("0.90"),
            )
            self.assertEqual(ceiling.cluster_id, "US_EQUITY_INDEX")
            self.assertEqual(
                ceiling.max_cluster_notional_pct,
                Decimal(exposure),
            )
            self.assertEqual(
                ceiling.max_cluster_open_risk_pct,
                Decimal(open_risk),
            )
            self.assertEqual(
                ceiling.risk_denominator,
                "ACCOUNT_EQUITY_NOT_BUYING_POWER",
            )
            self.assertEqual(
                ceiling.sizing_method,
                "FIXED_FRACTIONAL_STOP_RISK",
            )
            self.assertIsNone(ceiling.risk_capital_ceiling)
            self.assertEqual(
                ceiling.risk_capital_ceiling_semantics,
                "OPTIONAL_ONE_TIME_CEILING_MAY_ONLY_REDUCE_RISK_EQUITY",
            )
            self.assertEqual(ceiling.leverage_cap, Decimal("1.0"))
            self.assertFalse(ceiling.overnight_allowed)
            self.assertFalse(ceiling.leverage_allowed)
            self.assertFalse(ceiling.shorting_allowed)
        self.assertEqual(
            RISK_CEILINGS[
                AutonomyStage.PAPER_STANDARD
            ].soft_daily_loss_pct,
            Decimal("0.0075"),
        )
        for stage in STAGE_ORDER:
            if stage is not AutonomyStage.PAPER_STANDARD:
                self.assertIsNone(RISK_CEILINGS[stage].soft_daily_loss_pct)
        micro = RISK_CEILINGS[AutonomyStage.LIVE_MICRO]
        self.assertEqual(micro.max_order_notional_usd, Decimal("25"))
        self.assertEqual(micro.hard_daily_loss_pct, Decimal("0.0005"))
        self.assertEqual(micro.max_round_trips_per_session, 1)
        self.assertEqual(
            RISK_CEILINGS[AutonomyStage.LIVE_CANARY].hard_daily_loss_pct,
            Decimal("0.001"),
        )
        self.assertEqual(
            RISK_CEILINGS[AutonomyStage.LIVE_BOUNDED].max_round_trips_per_session,
            2,
        )
        self.assertEqual(
            RISK_CEILINGS[
                AutonomyStage.LIVE_AUTONOMOUS_CEILING
            ].max_round_trips_per_session,
            3,
        )
        self.assertEqual(
            ladder_module.FIXED_EXECUTION_UNIVERSE,
            ("DIA", "IWM", "QQQ", "SPY"),
        )

    def test_effective_live_order_caps_and_micro_crossover(self) -> None:
        expected_equity_caps = {
            AutonomyStage.LIVE_MICRO: Decimal("0.0025"),
            AutonomyStage.LIVE_CANARY: Decimal("0.005"),
            AutonomyStage.LIVE_BOUNDED: Decimal("0.010"),
            AutonomyStage.LIVE_AUTONOMOUS_CEILING: Decimal("0.020"),
        }
        for stage, expected in expected_equity_caps.items():
            ceiling = RISK_CEILINGS[stage]
            self.assertEqual(
                ceiling.max_order_notional_equity_pct,
                expected,
            )
            self.assertLessEqual(
                expected,
                ceiling.max_position_notional_pct,
            )
            self.assertLessEqual(expected, ceiling.gross_exposure_pct)
            expected_semantics = (
                "LESSER_OF_USD_AND_EQUITY_CAP"
                if stage is AutonomyStage.LIVE_MICRO
                else "EQUITY_CAP_ONLY"
            )
            self.assertEqual(
                ceiling.max_order_notional_semantics,
                expected_semantics,
            )
            equity = Decimal("12345")
            effective = ceiling.effective_max_order_notional(equity)
            self.assertLessEqual(
                effective,
                equity * ceiling.max_position_notional_pct,
            )
            self.assertLessEqual(
                effective,
                equity * ceiling.gross_exposure_pct,
            )

        micro = RISK_CEILINGS[AutonomyStage.LIVE_MICRO]
        self.assertEqual(
            micro.effective_max_order_notional(Decimal("5000")),
            Decimal("12.5000"),
        )
        self.assertEqual(
            micro.effective_max_order_notional(Decimal("10000")),
            Decimal("25"),
        )
        self.assertEqual(
            micro.effective_max_order_notional(Decimal("100000")),
            Decimal("25"),
        )
        self.assertEqual(
            RISK_CEILINGS[
                AutonomyStage.LIVE_CANARY
            ].effective_max_order_notional(Decimal("10000")),
            Decimal("50"),
        )
        self.assertEqual(
            RISK_CEILINGS[
                AutonomyStage.LIVE_BOUNDED
            ].effective_max_order_notional(Decimal("10000")),
            Decimal("100"),
        )
        self.assertEqual(
            RISK_CEILINGS[
                AutonomyStage.LIVE_AUTONOMOUS_CEILING
            ].effective_max_order_notional(Decimal("10000")),
            Decimal("200"),
        )
        with self.assertRaises(AutonomyLadderError):
            micro.effective_max_order_notional(Decimal("0"))

    def test_immutable_policy_objects(self) -> None:
        with self.assertRaises(dataclasses.FrozenInstanceError):
            RISK_CEILINGS[AutonomyStage.PAPER_CANARY].max_open_positions = 2  # type: ignore[misc]
        with self.assertRaises(TypeError):
            RISK_CEILINGS[AutonomyStage.PAPER_CANARY] = RISK_CEILINGS[  # type: ignore[index]
                AutonomyStage.PAPER_STANDARD
            ]

    def test_ceiling_cannot_promote_further(self) -> None:
        receipt = self.evaluate(AutonomyStage.LIVE_AUTONOMOUS_CEILING)
        self.assertIs(receipt.decision, Decision.HELD)
        self.assertEqual(receipt.reasons, ("AUTONOMOUS_CEILING_REACHED",))

    def test_module_has_no_live_route_broker_network_or_credential_access(self) -> None:
        source = inspect.getsource(ladder_module)
        forbidden_imports = (
            "alpaca.",
            "import requests",
            "urllib",
            "httpx",
            "socket",
            "websockets",
            "dotenv",
            "os.environ",
            "TradingClient",
            "submit_order",
            "cancel_order",
        )
        for token in forbidden_imports:
            with self.subTest(token=token):
                self.assertNotIn(token, source)
        for stage in STAGE_ORDER:
            receipt = self.evaluate(stage)
            self.assertFalse(receipt.runtime_activation_authorized)
            self.assertFalse(receipt.broker_writes_authorized)
            self.assertFalse(receipt.order_submission_authorized)
            self.assertFalse(receipt.live_route_authorized)


if __name__ == "__main__":
    unittest.main()
