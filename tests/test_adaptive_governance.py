from __future__ import annotations

import dataclasses
import hashlib
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from alpaca_bot.adaptive_governance import (
    AdaptiveModelOutput,
    AdaptiveStage,
    ArtifactDisposition,
    AutomaticAdaptiveGovernance,
    DeterministicCandidateEnvelope,
    EvidenceKind,
    EvidencePurpose,
    EvidenceRejected,
    EvaluationOutcome,
    GovernedArtifact,
    GovernanceIntegrityError,
    MachineEvidenceAttestation,
    MachineEvidenceReport,
    MandatoryGate,
    MetaAction,
    ResearchTrialAttempt,
    ResearchTrialOutcome,
    STRATEGY_ID,
    apply_adaptive_overlay,
)


UTC = timezone.utc


def digest(label: str) -> str:
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


class MutableClock:
    def __init__(self, value: datetime) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value


class AllowlistedMachineAuthority:
    authority_id = "fixed_gate_pipeline_v1"

    def __init__(self) -> None:
        self.accepted: set[tuple[str, str]] = set()

    def allow(self, report: MachineEvidenceReport) -> None:
        self.accepted.add((report.evidence_id, report.evidence_sha256))

    def verify(
        self, report: MachineEvidenceReport, *, now_utc: datetime
    ) -> MachineEvidenceAttestation:
        if (report.evidence_id, report.evidence_sha256) not in self.accepted:
            raise RuntimeError("evidence was not independently allowlisted")
        return MachineEvidenceAttestation.create(
            report,
            authority_id=self.authority_id,
            attested_at_utc=now_utc,
        )


def artifact(artifact_id: str = "artifact_v1") -> GovernedArtifact:
    return GovernedArtifact(
        artifact_id=artifact_id,
        artifact_sha256=digest(artifact_id + ":bytes"),
        parent_artifact_sha256=digest("NO_MODEL"),
        lineage_sha256=digest(artifact_id + ":lineage"),
        feature_schema_sha256=digest("causal-feature-schema-v1"),
        code_revision_sha256=digest("source-revision-v1"),
        strategy_specification_sha256=digest("ORB_30M_EXPIRY_5M_V1"),
        created_at_utc=datetime(2026, 7, 21, 11, 30, tzinfo=UTC),
    )


def gate_results(*, failed: MandatoryGate | None = None) -> dict[str, bool]:
    return {gate.value: gate is not failed for gate in MandatoryGate}


def gate_hashes(label: str) -> dict[str, str]:
    return {gate.value: digest(f"{label}:{gate.value}") for gate in MandatoryGate}


def advancement_report(
    governed: GovernedArtifact,
    current: AdaptiveStage,
    *,
    now: datetime,
    failed: MandatoryGate | None = None,
    sessions: int | None = None,
    opportunities: int | None = None,
    folds: int | None = None,
) -> MachineEvidenceReport:
    target = {
        AdaptiveStage.RESEARCH: AdaptiveStage.OFFLINE_ELIGIBLE,
        AdaptiveStage.OFFLINE_ELIGIBLE: AdaptiveStage.LIVE_SHADOW,
        AdaptiveStage.LIVE_SHADOW: AdaptiveStage.TINY_PAPER_CANARY,
        AdaptiveStage.TINY_PAPER_CANARY: AdaptiveStage.BOUNDED_PAPER_CHAMPION,
    }[current]
    kind, default_sessions, default_opportunities, default_folds = {
        AdaptiveStage.RESEARCH: (EvidenceKind.OFFLINE_WALK_FORWARD, 60, 100, 2),
        AdaptiveStage.OFFLINE_ELIGIBLE: (
            EvidenceKind.LIVE_SHADOW_READINESS,
            1,
            1,
            1,
        ),
        AdaptiveStage.LIVE_SHADOW: (EvidenceKind.LIVE_SHADOW, 20, 100, 1),
        AdaptiveStage.TINY_PAPER_CANARY: (EvidenceKind.PAPER_CANARY, 10, 1, 1),
    }[current]
    label = f"{governed.artifact_id}:{current.value}:{failed}"
    run_count = max(1, sessions if sessions is not None else default_sessions)
    run_ids = tuple(f"run_{index:03d}" for index in range(run_count))
    return MachineEvidenceReport.create(
        artifact_id=governed.artifact_id,
        artifact_sha256=governed.artifact_sha256,
        purpose=EvidencePurpose.ADVANCE,
        evidence_kind=kind,
        current_stage=current,
        target_stage=target,
        window_start_utc=now - timedelta(days=90),
        window_end_utc=now - timedelta(minutes=2),
        created_at_utc=now - timedelta(minutes=1),
        valid_until_utc=now + timedelta(hours=1),
        independent_sessions=(
            default_sessions if sessions is None else sessions
        ),
        independent_opportunities=(
            default_opportunities if opportunities is None else opportunities
        ),
        chronological_folds=default_folds if folds is None else folds,
        source_run_ids=run_ids,
        source_report_sha256s=tuple(digest(label + run_id) for run_id in run_ids),
        gate_results=gate_results(failed=failed),
        gate_report_sha256s=gate_hashes(label),
        producer_id="automated_evaluation_pipeline_v1",
    )


def health_report(
    governed: GovernedArtifact,
    stage: AdaptiveStage,
    *,
    now: datetime,
    failed: MandatoryGate | None = None,
) -> MachineEvidenceReport:
    return MachineEvidenceReport.create(
        artifact_id=governed.artifact_id,
        artifact_sha256=governed.artifact_sha256,
        purpose=EvidencePurpose.HEALTH,
        evidence_kind=EvidenceKind.CONTINUOUS_HEALTH,
        current_stage=stage,
        target_stage=stage,
        window_start_utc=now - timedelta(minutes=10),
        window_end_utc=now - timedelta(minutes=2),
        created_at_utc=now - timedelta(minutes=1),
        valid_until_utc=now + timedelta(minutes=15),
        independent_sessions=1,
        independent_opportunities=1,
        chronological_folds=0,
        source_run_ids=("health_run_001",),
        source_report_sha256s=(digest(f"health:{stage.value}:{failed}"),),
        gate_results=gate_results(failed=failed),
        gate_report_sha256s=gate_hashes(f"health:{stage.value}:{failed}"),
        producer_id="continuous_health_pipeline_v1",
    )


class AdaptiveGovernanceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.now = datetime(2026, 7, 21, 12, 0, tzinfo=UTC)
        self.clock = MutableClock(self.now)
        self.authority = AllowlistedMachineAuthority()
        self.database = Path(self.temp.name) / "governance.sqlite3"
        self.governance = AutomaticAdaptiveGovernance(
            self.database,
            evidence_authority=self.authority,
            now=self.clock,
        )
        self.artifact = artifact()
        self.governance.register_artifact(self.artifact)

    def _advance(self, stage: AdaptiveStage) -> None:
        report = advancement_report(self.artifact, stage, now=self.clock.value)
        self.authority.allow(report)
        result = self.governance.evaluate_advancement(report)
        self.assertEqual(EvaluationOutcome.ADVANCED, result.outcome)

    def _advance_to(self, target: AdaptiveStage) -> None:
        while self.governance.status(self.artifact.artifact_id).stage is not target:
            self._advance(self.governance.status(self.artifact.artifact_id).stage)

    def test_default_is_shadow_only_and_unverified_boolean_claims_cannot_advance(self) -> None:
        database = Path(self.temp.name) / "deny-by-default.sqlite3"
        controller = AutomaticAdaptiveGovernance(database, now=self.clock)
        governed = artifact("unverified_artifact")
        controller.register_artifact(governed)
        report = advancement_report(governed, AdaptiveStage.RESEARCH, now=self.now)

        result = controller.evaluate_advancement(report)
        status = controller.status(governed.artifact_id)
        authority = controller.authority_snapshot(governed.artifact_id)

        self.assertEqual(EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE, result.outcome)
        self.assertIn("MACHINE_EVIDENCE_AUTHORITY_UNAVAILABLE", result.reason_codes)
        self.assertEqual(AdaptiveStage.RESEARCH, status.stage)
        self.assertEqual("SHADOW_ONLY", authority.adaptive_model_authority)
        self.assertFalse(authority.paper_overlay_enabled)

    def test_fixed_machine_gate_progression_needs_no_recurring_approval_field(self) -> None:
        evidence_fields = {item.name for item in dataclasses.fields(MachineEvidenceReport)}
        self.assertFalse(
            {"human_approval", "operator_approval", "manual_approval"} & evidence_fields
        )

        for source, target in (
            (AdaptiveStage.RESEARCH, AdaptiveStage.OFFLINE_ELIGIBLE),
            (AdaptiveStage.OFFLINE_ELIGIBLE, AdaptiveStage.LIVE_SHADOW),
            (AdaptiveStage.LIVE_SHADOW, AdaptiveStage.TINY_PAPER_CANARY),
            (AdaptiveStage.TINY_PAPER_CANARY, AdaptiveStage.BOUNDED_PAPER_CHAMPION),
        ):
            self.assertEqual(source, self.governance.status(self.artifact.artifact_id).stage)
            self._advance(source)
            self.assertEqual(target, self.governance.status(self.artifact.artifact_id).stage)

        authority = self.governance.authority_snapshot(self.artifact.artifact_id)
        self.assertTrue(authority.paper_overlay_enabled)
        self.assertEqual("BOUNDED_PAPER_CHAMPION_OVERLAY", authority.adaptive_model_authority)
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority.live_money_authority)
        self.assertEqual("NONE", authority.strategy_edge_claim)

    def test_each_mandatory_gate_failure_is_automatically_rejected_and_recorded(self) -> None:
        for gate in MandatoryGate:
            with self.subTest(gate=gate.value):
                database = Path(self.temp.name) / f"reject-{gate.value}.sqlite3"
                authority = AllowlistedMachineAuthority()
                controller = AutomaticAdaptiveGovernance(
                    database, evidence_authority=authority, now=self.clock
                )
                governed = artifact(f"artifact_{gate.value}")
                controller.register_artifact(governed)
                report = advancement_report(
                    governed,
                    AdaptiveStage.RESEARCH,
                    now=self.now,
                    failed=gate,
                )
                authority.allow(report)

                result = controller.evaluate_advancement(report)
                status = controller.status(governed.artifact_id)

                self.assertEqual(EvaluationOutcome.REJECTED, result.outcome)
                self.assertIn(f"GATE_{gate.value.upper()}_FAILED", result.reason_codes)
                self.assertEqual(ArtifactDisposition.REJECTED, status.disposition)
                event_types = [
                    event["payload"]["event_type"]
                    for event in controller.ledger_events()
                ]
                self.assertIn("governance_evaluation_attempted", event_types)
                self.assertIn("artifact_rejected_automatically", event_types)

    def test_insufficient_sample_floor_holds_without_weakening_or_rejecting(self) -> None:
        report = advancement_report(
            self.artifact,
            AdaptiveStage.RESEARCH,
            now=self.now,
            sessions=59,
        )
        self.authority.allow(report)

        result = self.governance.evaluate_advancement(report)
        status = self.governance.status(self.artifact.artifact_id)

        self.assertEqual(EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE, result.outcome)
        self.assertIn("MINIMUM_INDEPENDENT_SESSIONS_NOT_MET", result.reason_codes)
        self.assertEqual(AdaptiveStage.RESEARCH, status.stage)
        self.assertEqual(ArtifactDisposition.ACTIVE, status.disposition)

    def test_paper_stage_health_failure_demotes_and_clears_authority(self) -> None:
        self._advance_to(AdaptiveStage.TINY_PAPER_CANARY)
        before = self.governance.authority_snapshot(self.artifact.artifact_id)
        self.assertTrue(before.paper_overlay_enabled)
        report = health_report(
            self.artifact,
            AdaptiveStage.TINY_PAPER_CANARY,
            now=self.now,
            failed=MandatoryGate.RECONCILIATION,
        )
        self.authority.allow(report)

        result = self.governance.monitor_health(report)
        status = self.governance.status(self.artifact.artifact_id)
        after = self.governance.authority_snapshot(self.artifact.artifact_id)

        self.assertEqual(EvaluationOutcome.DEMOTED_TO_SHADOW, result.outcome)
        self.assertEqual(AdaptiveStage.LIVE_SHADOW, status.stage)
        self.assertEqual(ArtifactDisposition.QUARANTINED, status.disposition)
        self.assertEqual("SHADOW_ONLY", after.adaptive_model_authority)
        self.assertFalse(after.paper_overlay_enabled)

    def test_restart_with_stale_evidence_fails_closed_and_persists_demotion(self) -> None:
        self._advance_to(AdaptiveStage.TINY_PAPER_CANARY)
        self.clock.value = self.now + timedelta(hours=2)
        restarted = AutomaticAdaptiveGovernance(
            self.database,
            evidence_authority=self.authority,
            now=self.clock,
        )

        before_recovery = restarted.authority_snapshot(self.artifact.artifact_id)
        recovered = restarted.recover_on_startup(self.artifact.artifact_id)
        status = restarted.status(self.artifact.artifact_id)

        self.assertFalse(before_recovery.paper_overlay_enabled)
        self.assertEqual("EVIDENCE_STALE_FAIL_CLOSED", before_recovery.reason_code)
        self.assertFalse(recovered.paper_overlay_enabled)
        self.assertEqual(AdaptiveStage.LIVE_SHADOW, status.stage)
        self.assertEqual(ArtifactDisposition.QUARANTINED, status.disposition)

    def test_journal_or_materialized_state_tampering_denies_authority(self) -> None:
        self._advance_to(AdaptiveStage.TINY_PAPER_CANARY)
        connection = sqlite3.connect(self.database)
        try:
            connection.execute(
                "UPDATE adaptive_governance_events_v1 SET event_json=event_json || ' ' WHERE sequence=2"
            )
            connection.commit()
        finally:
            connection.close()

        with self.assertRaises(GovernanceIntegrityError):
            self.governance.status(self.artifact.artifact_id)
        safe = self.governance.authority_snapshot(self.artifact.artifact_id)
        self.assertFalse(safe.paper_overlay_enabled)
        self.assertEqual("SHADOW_ONLY", safe.adaptive_model_authority)
        self.assertEqual("GOVERNANCE_INTEGRITY_FAILURE", safe.reason_code)

    def test_same_inputs_produce_same_hash_chained_journal_across_restart(self) -> None:
        other_database = Path(self.temp.name) / "deterministic.sqlite3"
        other_authority = AllowlistedMachineAuthority()
        other = AutomaticAdaptiveGovernance(
            other_database, evidence_authority=other_authority, now=self.clock
        )
        other.register_artifact(self.artifact)

        report_a = advancement_report(
            self.artifact, AdaptiveStage.RESEARCH, now=self.now
        )
        self.authority.allow(report_a)
        other_authority.allow(report_a)
        self.governance.evaluate_advancement(report_a)
        other.evaluate_advancement(report_a)

        self.assertEqual(
            self.governance.ledger_events(),
            other.ledger_events(),
        )
        restarted = AutomaticAdaptiveGovernance(
            other_database, evidence_authority=other_authority, now=self.clock
        )
        self.assertEqual(
            AdaptiveStage.OFFLINE_ELIGIBLE,
            restarted.status(self.artifact.artifact_id).stage,
        )

    def test_evidence_schema_requires_every_gate_and_content_hash(self) -> None:
        incomplete = gate_results()
        incomplete.pop(MandatoryGate.DRIFT.value)
        with self.assertRaises(EvidenceRejected):
            MachineEvidenceReport.create(
                artifact_id=self.artifact.artifact_id,
                artifact_sha256=self.artifact.artifact_sha256,
                purpose=EvidencePurpose.ADVANCE,
                evidence_kind=EvidenceKind.OFFLINE_WALK_FORWARD,
                current_stage=AdaptiveStage.RESEARCH,
                target_stage=AdaptiveStage.OFFLINE_ELIGIBLE,
                window_start_utc=self.now - timedelta(days=1),
                window_end_utc=self.now - timedelta(minutes=2),
                created_at_utc=self.now - timedelta(minutes=1),
                valid_until_utc=self.now + timedelta(hours=1),
                independent_sessions=60,
                independent_opportunities=100,
                chronological_folds=2,
                source_run_ids=("run_001",),
                source_report_sha256s=(digest("run_001"),),
                gate_results=incomplete,
                gate_report_sha256s=gate_hashes("incomplete"),
                producer_id="automated_evaluation_pipeline_v1",
            )

    def test_failed_and_abandoned_trials_remain_in_lifetime_hash_chain(self) -> None:
        attempt = ResearchTrialAttempt(
            trial_id="trial_001",
            cycle_id="weekly_2026w30",
            parent_artifact_sha256=digest("parent"),
            research_plan_sha256=digest("plan"),
            bounded_search_space_sha256=digest("search-space"),
            code_revision_sha256=digest("source-revision-v1"),
            model_family="logistic_regression",
            changed_dimension="meta_threshold",
            registered_at_utc=self.now - timedelta(minutes=2),
        )
        self.governance.register_research_trial(attempt)
        self.governance.record_research_trial_result(
            attempt.trial_id,
            outcome=ResearchTrialOutcome.FAILED,
            result_report_sha256=digest("failed-training-report"),
            completed_at_utc=self.now - timedelta(minutes=1),
            reason_codes=("CALIBRATION_GATE_FAILED",),
        )

        restarted = AutomaticAdaptiveGovernance(
            self.database,
            evidence_authority=self.authority,
            now=self.clock,
        )
        payloads = [event["payload"] for event in restarted.ledger_events()]
        registered = [
            item
            for item in payloads
            if item.get("event_type") == "research_trial_registered"
            and item.get("trial_id") == attempt.trial_id
        ]
        results = [
            item
            for item in payloads
            if item.get("event_type") == "research_trial_result"
            and item.get("trial_id") == attempt.trial_id
        ]
        self.assertEqual(1, len(registered))
        self.assertFalse(registered[0]["metrics_viewed"])
        self.assertEqual("FAILED", results[0]["outcome"])
        self.assertEqual(["CALIBRATION_GATE_FAILED"], results[0]["reason_codes"])

    def test_trial_result_without_preregistration_is_rejected_but_attempt_is_retained(self) -> None:
        with self.assertRaises(EvidenceRejected):
            self.governance.record_research_trial_result(
                "trial_missing",
                outcome=ResearchTrialOutcome.ABANDONED,
                result_report_sha256=digest("abandoned-report"),
                completed_at_utc=self.now - timedelta(minutes=1),
                reason_codes=("DATASET_MISSING",),
            )
        event_types = [
            event["payload"]["event_type"] for event in self.governance.ledger_events()
        ]
        self.assertIn("research_trial_result_attempted", event_types)
        self.assertIn("research_trial_result_rejected", event_types)


class AdaptiveOutputBoundaryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 7, 21, 12, 0, tzinfo=UTC)
        self.artifact = artifact()
        self.candidate = DeterministicCandidateEnvelope(
            candidate_id="candidate_001",
            session_id="session_20260721",
            symbol="SPY",
            side="BUY",
            order_notional=Decimal("25"),
            stop_price=Decimal("625.50"),
            strategy_specification_sha256=digest(STRATEGY_ID),
            risk_policy_sha256=digest("fixed-risk-policy"),
        )

    def _authority(self, *, enabled: bool) -> object:
        from alpaca_bot.adaptive_governance import AdaptiveAuthoritySnapshot

        return AdaptiveAuthoritySnapshot(
            artifact_id=self.artifact.artifact_id,
            artifact_sha256=self.artifact.artifact_sha256,
            stage=(
                AdaptiveStage.TINY_PAPER_CANARY.value
                if enabled
                else AdaptiveStage.LIVE_SHADOW.value
            ),
            adaptive_model_authority=(
                "TINY_PAPER_CANARY_OVERLAY" if enabled else "SHADOW_ONLY"
            ),
            paper_overlay_enabled=enabled,
            allowed_actions=tuple(sorted(action.value for action in MetaAction)),
            deterministic_execution_policy=STRATEGY_ID,
            strategy_edge_claim="NONE",
            live_money_authority="STRUCTURALLY_FORBIDDEN",
            reason_code="TEST_AUTHORITY",
        )

    def test_output_schema_cannot_express_symbol_side_stop_universe_or_endpoint_changes(self) -> None:
        fields = {item.name for item in dataclasses.fields(AdaptiveModelOutput)}
        forbidden = {
            "symbol",
            "side",
            "stop_price",
            "risk_limit",
            "universe",
            "shorting",
            "leverage",
            "extended_hours",
            "asset_class",
            "endpoint",
        }
        self.assertFalse(fields & forbidden)
        self.assertEqual(
            {"ACCEPT", "VETO", "REDUCE", "ABSTAIN"},
            {action.value for action in MetaAction},
        )

    def test_reduce_preserves_candidate_direction_stop_and_risk_and_never_increases(self) -> None:
        output = AdaptiveModelOutput(
            candidate_id=self.candidate.candidate_id,
            artifact_id=self.artifact.artifact_id,
            artifact_sha256=self.artifact.artifact_sha256,
            action=MetaAction.REDUCE,
            participation_factor=Decimal("0.50"),
            produced_at_utc=self.now,
        )

        overlay = apply_adaptive_overlay(
            self.candidate,
            output,
            self._authority(enabled=True),
            for_paper_execution=True,
        )

        self.assertEqual("SPY", overlay.symbol)
        self.assertEqual("BUY", overlay.side)
        self.assertEqual(Decimal("12.50"), overlay.resulting_notional)
        self.assertEqual(self.candidate.stop_price, overlay.stop_price)
        self.assertEqual(self.candidate.risk_policy_sha256, overlay.risk_policy_sha256)
        self.assertTrue(overlay.execution_authorized)

    def test_shadow_output_can_be_scored_but_cannot_receive_paper_authority(self) -> None:
        output = AdaptiveModelOutput(
            candidate_id=self.candidate.candidate_id,
            artifact_id=self.artifact.artifact_id,
            artifact_sha256=self.artifact.artifact_sha256,
            action=MetaAction.ACCEPT,
            participation_factor=Decimal("1"),
            produced_at_utc=self.now,
        )
        shadow = apply_adaptive_overlay(
            self.candidate,
            output,
            self._authority(enabled=False),
            for_paper_execution=False,
        )
        self.assertFalse(shadow.execution_authorized)
        with self.assertRaises(EvidenceRejected):
            apply_adaptive_overlay(
                self.candidate,
                output,
                self._authority(enabled=False),
                for_paper_execution=True,
            )

    def test_output_cannot_increase_size_or_replace_candidate(self) -> None:
        with self.assertRaises(EvidenceRejected):
            AdaptiveModelOutput(
                candidate_id=self.candidate.candidate_id,
                artifact_id=self.artifact.artifact_id,
                artifact_sha256=self.artifact.artifact_sha256,
                action=MetaAction.REDUCE,
                participation_factor=Decimal("1.25"),
                produced_at_utc=self.now,
            )
        output = AdaptiveModelOutput(
            candidate_id="different_candidate",
            artifact_id=self.artifact.artifact_id,
            artifact_sha256=self.artifact.artifact_sha256,
            action=MetaAction.VETO,
            participation_factor=Decimal("0"),
            produced_at_utc=self.now,
        )
        with self.assertRaises(EvidenceRejected):
            apply_adaptive_overlay(
                self.candidate,
                output,
                self._authority(enabled=True),
                for_paper_execution=True,
            )


if __name__ == "__main__":
    unittest.main()
