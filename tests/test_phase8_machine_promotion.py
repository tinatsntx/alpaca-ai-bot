from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.adaptive_governance import (
    AdaptiveStage,
    EvaluationOutcome,
    MANDATORY_GATES,
)
from alpaca_bot.adaptive_promotion import (
    MACHINE_GATE_PRODUCER_ID,
    POLICY_CONTENT_SHA256,
    AutomaticPromotionCoordinator,
    PromotionProposalInbox,
    ProposalRejected,
    build_sealed_governance,
    load_sealed_machine_gate_policy,
    publish_arena_strategy_artifact,
    publish_content_addressed_json,
)
from alpaca_bot.evolution.domain import StrategyGenome
from alpaca_bot.evolution.grammar import GrammarGenome, default_grammar_genome


UTC = timezone.utc
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


class MutableClock:
    def __init__(self, value: datetime) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value


class MachinePromotionHarness:
    def __init__(
        self,
        root: Path,
        clock: MutableClock,
        genome: StrategyGenome | GrammarGenome | None = None,
    ) -> None:
        self.root = root
        self.clock = clock
        self.governance, self.authority = build_sealed_governance(
            state_root=root,
            repository_root=REPOSITORY_ROOT,
            now=clock,
        )
        self.policy = load_sealed_machine_gate_policy(REPOSITORY_ROOT)
        self.artifact_root = root / "evolution" / "governance" / "artifacts"
        self.inbox_root = root / "evolution" / "governance" / "inbox"
        self.receipt_root = root / "evolution" / "governance" / "receipts"
        self.artifact_path, self.artifact_sha256 = publish_arena_strategy_artifact(
            self.artifact_root, genome or StrategyGenome()
        )
        self.artifact_id = str(
            json.loads(self.artifact_path.read_text(encoding="utf-8"))["artifact_id"]
        )
        self.inbox = PromotionProposalInbox(
            self.inbox_root,
            self.artifact_root,
            policy=self.policy,
        )
        self.coordinator = AutomaticPromotionCoordinator(
            governance=self.governance,
            inbox=self.inbox,
            receipt_root=self.receipt_root,
        )

    @staticmethod
    def _utc(value: datetime) -> str:
        return value.astimezone(UTC).isoformat()

    def _metrics(self, gate: str, *, passed: bool) -> dict[str, int]:
        good: dict[str, dict[str, int]] = {
            "data_quality": {
                "holdout_score_bps": 25,
                "holdout_sample_count": 60,
                "evidence_maturity_days": 28,
            },
            "drift": {
                "live_shadow_sessions": 20,
                "live_shadow_decisions": 100,
                "shadow_realized_divergence_bps": 500,
            },
            "drawdown": {"maximum_drawdown_bps": 500},
            "execution_cost": {"turnover_bps_per_session": 1500},
        }
        metrics = dict(good.get(gate, {}))
        if passed or not metrics:
            return metrics
        if gate == "data_quality":
            metrics["holdout_score_bps"] = 24
        elif gate == "drift":
            metrics["shadow_realized_divergence_bps"] = 501
        elif gate == "drawdown":
            metrics["maximum_drawdown_bps"] = 501
        elif gate == "execution_cost":
            metrics["turnover_bps_per_session"] = 1501
        return metrics

    def proposal(
        self,
        *,
        failed_gate: str | None = None,
        health: bool = False,
    ) -> Path:
        now = self.clock.value
        sources = []
        for run_id in ("weekly_holdout_2026w31", "shadow_soak_2026w31"):
            weekly = run_id.startswith("weekly")
            ledger_sha256 = None
            if weekly:
                ledger_sha256 = publish_content_addressed_json(
                    self.authority.evidence_root,
                    {
                        "schema_version": "weekly-holdout-access-ledger-event-v1",
                        "source_run_id": run_id,
                        "artifact_id": self.artifact_id,
                        "artifact_sha256": self.artifact_sha256,
                        "accessed_at_utc": self._utc(now - timedelta(minutes=3)),
                        "access_frequency": "WEEKLY_ONLY",
                        "append_only": True,
                        "secret_values_included": False,
                    },
                ).stem
            path = publish_content_addressed_json(
                self.authority.evidence_root,
                {
                    "schema_version": "adaptive-source-evidence-v1",
                    "source_run_id": run_id,
                    "artifact_id": self.artifact_id,
                    "artifact_sha256": self.artifact_sha256,
                    "observed_at_utc": self._utc(now - timedelta(minutes=2)),
                    "evidence_class": (
                        "WEEKLY_HOLDOUT" if weekly else "LIVE_SHADOW"
                    ),
                    "weekly_holdout_access": weekly,
                    "holdout_ledger_event_sha256": ledger_sha256,
                    "paper_fills_used_as_alpha_labels": False,
                    "secret_values_included": False,
                },
            )
            sources.append(path.stem)
        gate_results: dict[str, bool] = {}
        gate_hashes: dict[str, str] = {}
        for gate in MANDATORY_GATES:
            passed = gate != failed_gate
            gate_results[gate] = passed
            path = publish_content_addressed_json(
                self.authority.evidence_root,
                {
                    "schema_version": "adaptive-machine-gate-evidence-v1",
                    "policy_content_sha256": POLICY_CONTENT_SHA256,
                    "artifact_id": self.artifact_id,
                    "artifact_sha256": self.artifact_sha256,
                    "gate": gate,
                    "observed_at_utc": self._utc(now - timedelta(minutes=1)),
                    "passed": passed,
                    "metrics": self._metrics(gate, passed=passed),
                    "source_evidence_sha256s": sources,
                    "producer_id": MACHINE_GATE_PRODUCER_ID,
                    "secret_values_included": False,
                },
            )
            gate_hashes[gate] = path.stem
        current = (
            AdaptiveStage.TINY_PAPER_CANARY if health else AdaptiveStage.LIVE_SHADOW
        )
        target = current if health else AdaptiveStage.TINY_PAPER_CANARY
        proposal = {
            "schema_version": "adaptive-machine-promotion-proposal-v1",
            "proposal_kind": "ARENA_WINNER_MACHINE_GATE",
            "policy_content_sha256": POLICY_CONTENT_SHA256,
            "artifact_id": self.artifact_id,
            "artifact_sha256": self.artifact_sha256,
            "artifact_kind": "STRATEGY_DATA",
            "purpose": "HEALTH" if health else "ADVANCE",
            "evidence_kind": "CONTINUOUS_HEALTH" if health else "LIVE_SHADOW",
            "current_stage": current.value,
            "target_stage": target.value,
            "window_start_utc": self._utc(now - timedelta(days=30)),
            "window_end_utc": self._utc(now - timedelta(minutes=2)),
            "created_at_utc": self._utc(now - timedelta(minutes=1)),
            "valid_until_utc": self._utc(
                now + timedelta(minutes=15 if health else 60)
            ),
            "independent_sessions": 20,
            "independent_opportunities": 100,
            "chronological_folds": 1,
            "source_run_ids": ["weekly_holdout_2026w31", "shadow_soak_2026w31"],
            "source_report_sha256s": sources,
            "gate_results": gate_results,
            "gate_report_sha256s": gate_hashes,
            "producer_id": MACHINE_GATE_PRODUCER_ID,
            "secret_values_included": False,
        }
        return publish_content_addressed_json(self.inbox_root, proposal)


class Phase8MachinePromotionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.clock = MutableClock(datetime(2026, 8, 4, 20, 0, tzinfo=UTC))

    def harness(self, name: str) -> MachinePromotionHarness:
        return MachinePromotionHarness(self.root / name, self.clock)

    def test_synthetic_winner_promotes_to_paper_canary_with_zero_human_steps(self) -> None:
        harness = self.harness("promote")
        proposal = harness.proposal()
        proposed = json.loads(proposal.read_text(encoding="utf-8"))

        counts = harness.coordinator.process_pending()

        self.assertEqual(
            {"processed": 1, "rejected": 0, "already_processed": 0},
            counts,
        )
        snapshot = harness.governance.authority_snapshot(harness.artifact_id)
        self.assertEqual(AdaptiveStage.TINY_PAPER_CANARY, snapshot.stage)
        self.assertTrue(snapshot.paper_canary_registered)
        self.assertFalse(snapshot.paper_overlay_enabled)
        self.assertEqual("STRATEGY_DATA", snapshot.artifact_kind)
        receipts = list(harness.receipt_root.glob("*.json"))
        self.assertEqual(1, len(receipts))
        receipt = receipts[0]
        document = json.loads(receipt.read_text(encoding="utf-8"))
        self.assertRegex(document["governance_receipt_sha256"], r"^[0-9a-f]{64}$")
        self.assertEqual(proposal.stem, document["proposal_sha256"])
        self.assertEqual(
            proposed["source_report_sha256s"],
            document["source_report_sha256s"],
        )
        self.assertEqual(
            proposed["gate_report_sha256s"],
            document["gate_report_sha256s"],
        )
        self.assertEqual(
            {"processed": 0, "rejected": 0, "already_processed": 1},
            harness.coordinator.process_pending(),
        )

    def test_grammar_winner_uses_the_same_machine_gate_and_registration_path(self) -> None:
        harness = MachinePromotionHarness(
            self.root / "grammar-promote",
            self.clock,
            genome=default_grammar_genome(),
        )
        artifact = json.loads(harness.artifact_path.read_text(encoding="utf-8"))
        self.assertEqual(
            "SEALED_ARENA_ONLY_GRAMMAR_INTERPRETER_V1",
            artifact["interpreter_authority"],
        )

        proposal = harness.proposal()
        self.assertEqual(
            {"processed": 1, "rejected": 0, "already_processed": 0},
            harness.coordinator.process_pending(),
        )
        snapshot = harness.governance.authority_snapshot(harness.artifact_id)
        self.assertEqual(AdaptiveStage.TINY_PAPER_CANARY, snapshot.stage)
        self.assertTrue(snapshot.paper_canary_registered)
        self.assertFalse(snapshot.paper_overlay_enabled)
        self.assertEqual("STRATEGY_DATA", snapshot.artifact_kind)
        self.assertTrue(proposal.is_file())

    def test_failure_of_any_single_gate_blocks_promotion(self) -> None:
        for gate in MANDATORY_GATES:
            with self.subTest(gate=gate):
                harness = self.harness(f"failure_{gate}")
                evaluation, _ = harness.coordinator.process(
                    harness.proposal(failed_gate=gate)
                )
                self.assertNotEqual(EvaluationOutcome.ADVANCED, evaluation.outcome)
                self.assertNotEqual(
                    AdaptiveStage.TINY_PAPER_CANARY,
                    evaluation.resulting_stage,
                )

    def test_decayed_paper_champion_demotes_automatically(self) -> None:
        harness = self.harness("decay")
        promoted, _ = harness.coordinator.process(harness.proposal())
        self.assertEqual(EvaluationOutcome.ADVANCED, promoted.outcome)

        decayed, receipt = harness.coordinator.process(
            harness.proposal(failed_gate="drawdown", health=True)
        )

        self.assertEqual(EvaluationOutcome.DEMOTED_TO_SHADOW, decayed.outcome)
        self.assertEqual(AdaptiveStage.LIVE_SHADOW, decayed.resulting_stage)
        document = json.loads(receipt.read_text(encoding="utf-8"))
        self.assertEqual("DEMOTED_TO_SHADOW", document["outcome"])
        self.assertIn("drawdown", document["gate_report_sha256s"])

    def test_only_one_governed_challenger_can_hold_paper_registration(self) -> None:
        shared_root = self.root / "exclusive"
        first = MachinePromotionHarness(shared_root, self.clock)
        first.coordinator.process(first.proposal())
        second = MachinePromotionHarness(
            shared_root,
            self.clock,
            StrategyGenome(breakout_buffer_bps=11),
        )

        evaluation, _ = second.coordinator.process(second.proposal())

        self.assertNotEqual(EvaluationOutcome.ADVANCED, evaluation.outcome)
        self.assertEqual(AdaptiveStage.LIVE_SHADOW, evaluation.resulting_stage)
        self.assertTrue(
            first.governance.authority_snapshot(first.artifact_id).paper_canary_registered
        )
        self.assertFalse(
            second.governance.authority_snapshot(
                second.artifact_id
            ).paper_canary_registered
        )

    def test_tampered_proposal_is_rejected_at_inbox(self) -> None:
        harness = self.harness("tamper")
        proposal = harness.proposal()
        proposal.write_bytes(proposal.read_bytes() + b" ")

        with self.assertRaises(ProposalRejected):
            harness.inbox.load(proposal)


if __name__ == "__main__":
    unittest.main()
