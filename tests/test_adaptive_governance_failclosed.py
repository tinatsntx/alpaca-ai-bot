from __future__ import annotations

import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from alpaca_bot.adaptive_governance import (
    AdaptiveModelOutput,
    AdaptiveStage,
    AutomaticAdaptiveGovernance,
    DeterministicCandidateEnvelope,
    EvidenceRejected,
    EvaluationOutcome,
    GovernanceIntegrityError,
    MandatoryGate,
    MetaAction,
    apply_adaptive_overlay,
)
from tests.test_adaptive_governance import (
    AllowlistedMachineAuthority,
    MutableClock,
    advancement_report,
    artifact,
    digest,
    health_report,
)


UTC = timezone.utc


class AdaptiveGovernanceFailClosedTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.now = datetime(2026, 7, 27, 15, 0, tzinfo=UTC)
        self.clock = MutableClock(self.now)
        self.artifact = artifact("fail_closed_artifact")

    def test_unconfigured_machine_authority_holds_registered_artifact_shadow_only(self) -> None:
        controller = AutomaticAdaptiveGovernance(
            Path(self.temporary.name) / "unconfigured.sqlite3", now=self.clock
        )
        controller.register_artifact(self.artifact)

        result = controller.evaluate_advancement(
            advancement_report(self.artifact, AdaptiveStage.RESEARCH, now=self.now)
        )
        snapshot = controller.authority_snapshot(self.artifact.artifact_id)

        self.assertEqual(EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE, result.outcome)
        self.assertIn("MACHINE_EVIDENCE_AUTHORITY_UNAVAILABLE", result.reason_codes)
        self.assertEqual("SHADOW_ONLY", snapshot.adaptive_model_authority)
        self.assertFalse(snapshot.paper_overlay_enabled)

    def test_registered_artifact_demotes_and_corrupt_or_missing_journal_fails_closed(self) -> None:
        database = Path(self.temporary.name) / "integrity.sqlite3"
        authority = AllowlistedMachineAuthority()
        controller = AutomaticAdaptiveGovernance(database, evidence_authority=authority, now=self.clock)
        controller.register_artifact(self.artifact)
        for stage in (
            AdaptiveStage.RESEARCH,
            AdaptiveStage.OFFLINE_ELIGIBLE,
            AdaptiveStage.LIVE_SHADOW,
        ):
            report = advancement_report(self.artifact, stage, now=self.now)
            authority.allow(report)
            self.assertEqual(EvaluationOutcome.ADVANCED, controller.evaluate_advancement(report).outcome)
        health = health_report(
            self.artifact,
            AdaptiveStage.TINY_PAPER_CANARY,
            now=self.now,
            failed=MandatoryGate.RECONCILIATION,
        )
        authority.allow(health)
        self.assertEqual(EvaluationOutcome.DEMOTED_TO_SHADOW, controller.monitor_health(health).outcome)
        self.assertEqual(AdaptiveStage.LIVE_SHADOW, controller.status(self.artifact.artifact_id).stage)

        connection = sqlite3.connect(database)
        try:
            connection.execute(
                "UPDATE adaptive_governance_events_v1 SET event_json=event_json || ' ' WHERE sequence=2"
            )
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(GovernanceIntegrityError):
            controller.status(self.artifact.artifact_id)

    def test_missing_journal_entry_is_an_integrity_failure(self) -> None:
        database = Path(self.temporary.name) / "missing.sqlite3"
        controller = AutomaticAdaptiveGovernance(database, now=self.clock)
        controller.register_artifact(self.artifact)
        connection = sqlite3.connect(database)
        try:
            connection.execute("DELETE FROM adaptive_governance_events_v1 WHERE sequence=1")
            connection.commit()
        finally:
            connection.close()

        with self.assertRaises(GovernanceIntegrityError):
            controller.status(self.artifact.artifact_id)

    def test_shadow_only_authority_rejects_paper_adaptive_output(self) -> None:
        controller = AutomaticAdaptiveGovernance(
            Path(self.temporary.name) / "shadow.sqlite3", now=self.clock
        )
        controller.register_artifact(self.artifact)
        candidate = DeterministicCandidateEnvelope(
            candidate_id="candidate_001",
            session_id="session_20260727",
            symbol="SPY",
            side="BUY",
            order_notional=Decimal("25"),
            stop_price=Decimal("600"),
            strategy_specification_sha256=digest("ORB_30M_EXPIRY_5M_V1"),
            risk_policy_sha256=digest("fixed-risk"),
        )
        output = AdaptiveModelOutput(
            candidate_id=candidate.candidate_id,
            artifact_id=self.artifact.artifact_id,
            artifact_sha256=self.artifact.artifact_sha256,
            action=MetaAction.ACCEPT,
            participation_factor=Decimal("1"),
            produced_at_utc=self.now,
        )

        with self.assertRaisesRegex(EvidenceRejected, "adaptive artifact remains SHADOW_ONLY"):
            apply_adaptive_overlay(
                candidate,
                output,
                controller.authority_snapshot(self.artifact.artifact_id),
                for_paper_execution=True,
            )


if __name__ == "__main__":
    unittest.main()
