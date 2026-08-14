from __future__ import annotations

import hashlib
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Mapping, Sequence
from unittest.mock import patch

from alpaca_bot.adaptive_governance import (
    AdaptiveStage,
    AutomaticAdaptiveGovernance,
    ContentAddressedMachineEvidenceAuthority,
    EvidenceKind,
    EvidencePurpose,
    EvaluationOutcome,
    GovernedArtifact,
    MACHINE_EVIDENCE_ACK_TEXT,
    MANDATORY_GATES,
    MachineEvidenceReport,
)
from alpaca_bot.automated_research import AutomatedResearchCoordinator
from alpaca_bot.cli import main
from alpaca_bot.ladder_evidence import (
    AssemblyStatus,
    MAX_SESSION_EVIDENCE_ARTIFACTS,
    assemble_ladder_evidence,
    evaluate_and_record,
    load_session_artifacts,
    report_only_nightly_hook,
)


UTC = timezone.utc
ROOT = Path(__file__).parent / "fixtures" / "ladder_evidence"
NOW = datetime(2026, 7, 24, 20, 2, tzinfo=UTC)


def digest(label: str) -> str:
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


def write_content_addressed_json(root: Path, value: object) -> str:
    raw = (
        json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        + "\n"
    ).encode("utf-8")
    sha256 = hashlib.sha256(raw).hexdigest()
    path = root / sha256[:2] / f"{sha256}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return sha256


class _Invocation:
    return_code = 0
    payload: Mapping[str, object] = {}


class _Invoker:
    def invoke(self, workflow: str, arguments: Sequence[str]) -> _Invocation:
        raise AssertionError("the nightly report-only hook must not invoke providers")


class LadderEvidenceTests(unittest.TestCase):
    def test_complete_clean_tree_derives_counts_but_stays_insufficient(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            assembled = assemble_ladder_evidence(
                ROOT / "complete_clean",
                receipts_root=Path(temporary),
                now_utc=NOW,
            )

        self.assertEqual(AssemblyStatus.INSUFFICIENT_EVIDENCE, assembled.status)
        self.assertIsNotNone(assembled.evidence)
        assert assembled.evidence is not None
        self.assertEqual(1, assembled.evidence.paper_canary_clean_sessions)
        self.assertEqual(1, assembled.evidence.paper_retained_no_trade_sessions)
        self.assertEqual(0, assembled.evidence.paper_closed_owner_scoped_trades)
        self.assertTrue(assembled.evidence.complete_session_reports)
        missing_fields = {field for field, _ in assembled.field_reasons}
        self.assertIn("historical_gate_passed", missing_fields)
        self.assertIn("operational_health_attestation_sha256", missing_fields)

    def test_missing_reference_tamper_and_empty_are_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            receipts = Path(temporary)
            missing = assemble_ladder_evidence(
                ROOT / "missing_artifact",
                receipts_root=receipts,
                now_utc=NOW,
            )
            tampered = assemble_ladder_evidence(
                ROOT / "tampered_sha256",
                receipts_root=receipts,
                now_utc=NOW,
            )
            empty = assemble_ladder_evidence(
                ROOT / "empty",
                receipts_root=receipts,
                now_utc=NOW,
            )

        self.assertEqual(AssemblyStatus.INSUFFICIENT_EVIDENCE, missing.status)
        self.assertIn(
            "REFERENCED_ARTIFACT_MISSING",
            {reason for _, reason in missing.field_reasons},
        )
        self.assertIsNone(tampered.evidence)
        self.assertTrue(
            any(
                reason.startswith("ARTIFACT_REJECTED:")
                for _, reason in tampered.field_reasons
            )
        )
        self.assertIsNone(empty.evidence)
        self.assertIn(
            "NO_VERIFIED_SESSION_ARTIFACTS",
            {reason for _, reason in empty.field_reasons},
        )

    def test_same_inputs_and_clock_produce_identical_receipt_hash(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            receipts = Path(temporary)
            first = evaluate_and_record(
                ROOT / "complete_clean",
                receipts_root=receipts,
                now_utc=NOW,
                dry_run=True,
            )
            second = evaluate_and_record(
                ROOT / "complete_clean",
                receipts_root=receipts,
                now_utc=NOW,
                dry_run=True,
            )

        self.assertEqual(first.envelope_sha256, second.envelope_sha256)
        self.assertEqual(
            first.transition.receipt_sha256,
            second.transition.receipt_sha256,
        )
        self.assertTrue(first.transition.chain_continuity_verified)
        self.assertEqual("NO_TRADE", first.transition.to_stage.value)

    def test_second_evaluation_chains_and_tampered_prior_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            receipts = Path(temporary)
            first = evaluate_and_record(
                ROOT / "complete_clean",
                receipts_root=receipts,
                now_utc=NOW,
            )
            second = evaluate_and_record(
                ROOT / "complete_clean",
                receipts_root=receipts,
                now_utc=NOW + timedelta(minutes=1),
            )
            self.assertEqual(1, second.transition.chain_sequence)
            self.assertEqual(
                first.transition.receipt_sha256,
                second.transition.previous_receipt_sha256,
            )
            assert second.persisted_path is not None
            second.persisted_path.write_bytes(second.persisted_path.read_bytes() + b" ")
            rejected = assemble_ladder_evidence(
                ROOT / "complete_clean",
                receipts_root=receipts,
                now_utc=NOW + timedelta(minutes=2),
            )

        self.assertTrue(
            any(
                reason.startswith("PRIOR_RECEIPT_REJECTED:")
                for _, reason in rejected.field_reasons
            )
        )

    def test_cli_dry_run_uses_injected_clock_and_persists_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            stdout = io.StringIO()
            with redirect_stdout(stdout):
                code = main(
                    (
                        "--state-root",
                        temporary,
                        "ladder-evaluate",
                        "--evidence-root",
                        str(ROOT / "complete_clean"),
                        "--receipts-root",
                        str(Path(temporary) / "receipts"),
                        "--evaluated-at",
                        "2026-07-24T20:02:00Z",
                        "--dry-run",
                    )
                )
            document = json.loads(stdout.getvalue())

            self.assertEqual(0, code)
            self.assertEqual(
                "INSUFFICIENT_EVIDENCE", document["assembly"]["status"]
            )
            self.assertEqual("HELD_SHADOW_ONLY", document["automatic_advancement"])
            self.assertEqual("NO_EDGE_CLAIM", document["strategy_edge_claim"])
            self.assertIsNone(document["persisted_path"])
            self.assertFalse((Path(temporary) / "receipts").exists())

    def test_nightly_hook_failure_cannot_replace_existing_verdict(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            coordinator = AutomatedResearchCoordinator(
                state_root=state,
                invoker=_Invoker(),
                now=lambda: NOW,
            )
            with patch(
                "alpaca_bot.automated_research.report_only_nightly_hook",
                side_effect=RuntimeError("synthetic hook failure"),
            ):
                coordinator._append_ladder_report_only(NOW)
            direct = report_only_nightly_hook(
                state_root=state,
                evaluated_at_utc=NOW,
                evaluator=lambda *args, **kwargs: (_ for _ in ()).throw(
                    RuntimeError("synthetic hook failure")
                ),
            )

        self.assertIsNone(direct)

    def test_report_only_inventory_fails_before_materializing_unbounded_tree(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            root = state / "autonomy" / "session_evidence"
            root.mkdir(parents=True)
            names = [
                f"{index:064x}.json"
                for index in range(MAX_SESSION_EVIDENCE_ARTIFACTS + 1)
            ]
            with patch(
                "alpaca_bot.ladder_evidence.os.walk",
                return_value=[(str(root), [], names)],
            ):
                result = report_only_nightly_hook(
                    state_root=state,
                    evaluated_at_utc=NOW,
                )

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(AssemblyStatus.INSUFFICIENT_EVIDENCE, result.assembly.status)
        self.assertTrue(
            any(
                "fixed report-only artifact bound" in reason
                for _, reason in result.assembly.field_reasons
            )
        )

    def test_session_evidence_file_byte_bound_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            digest_value = "a" * 64
            target = root / "session_receipt" / f"{digest_value}.json"
            target.parent.mkdir(parents=True)
            with target.open("wb") as handle:
                handle.truncate(1024 * 1024 + 1)
            with self.assertRaisesRegex(RuntimeError, "fixed byte bound"):
                load_session_artifacts(root)


class MachineEvidenceAuthorityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.evidence_root = self.root / "evidence"
        self.evidence_root.mkdir()
        self.now = datetime(2026, 7, 24, 18, 0, tzinfo=UTC)

    def _authority(self) -> ContentAddressedMachineEvidenceAuthority:
        document = ContentAddressedMachineEvidenceAuthority.acknowledgment_document(
            self.evidence_root,
            created_at_utc=self.now - timedelta(days=1),
        )
        self.assertEqual(MACHINE_EVIDENCE_ACK_TEXT, document["acknowledgment"])
        ack_hash = str(document["acknowledgment_sha256"])
        path = self.root / f"{ack_hash}.json"
        path.write_text(
            json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n",
            encoding="utf-8",
            newline="\n",
        )
        return ContentAddressedMachineEvidenceAuthority(
            self.evidence_root,
            path,
        )

    def _report(self, governed: GovernedArtifact) -> tuple[MachineEvidenceReport, Path]:
        source_sha = write_content_addressed_json(
            self.evidence_root, {"kind": "source", "run_id": "run_001"}
        )
        source_path = (
            self.evidence_root / source_sha[:2] / f"{source_sha}.json"
        )
        gate_hashes = {
            gate: write_content_addressed_json(
                self.evidence_root, {"gate": gate, "passed": True}
            )
            for gate in MANDATORY_GATES
        }
        report = MachineEvidenceReport.create(
            artifact_id=governed.artifact_id,
            artifact_sha256=governed.artifact_sha256,
            purpose=EvidencePurpose.ADVANCE,
            evidence_kind=EvidenceKind.OFFLINE_WALK_FORWARD,
            current_stage=AdaptiveStage.RESEARCH,
            target_stage=AdaptiveStage.OFFLINE_ELIGIBLE,
            window_start_utc=self.now - timedelta(days=2),
            window_end_utc=self.now - timedelta(minutes=2),
            created_at_utc=self.now - timedelta(minutes=1),
            valid_until_utc=self.now + timedelta(hours=1),
            independent_sessions=1,
            independent_opportunities=1,
            chronological_folds=1,
            source_run_ids=("run_001",),
            source_report_sha256s=(source_sha,),
            gate_results={gate: True for gate in MANDATORY_GATES},
            gate_report_sha256s=gate_hashes,
            producer_id="fixture_pipeline_v1",
        )
        return report, source_path

    def _artifact(self, label: str) -> GovernedArtifact:
        return GovernedArtifact(
            artifact_id=label,
            artifact_sha256=digest(label + ":artifact"),
            parent_artifact_sha256=digest("NO_MODEL"),
            lineage_sha256=digest(label + ":lineage"),
            feature_schema_sha256=digest("causal-schema"),
            code_revision_sha256=digest("revision"),
            strategy_specification_sha256=digest("strategy-spec"),
            created_at_utc=self.now - timedelta(days=3),
        )

    def test_unconfigured_remains_shadow_only_with_exact_failure(self) -> None:
        governed = self._artifact("unconfigured")
        controller = AutomaticAdaptiveGovernance(
            self.root / "unconfigured.sqlite3",
            now=lambda: self.now,
        )
        controller.register_artifact(governed)
        report, _ = self._report(governed)

        result = controller.evaluate_advancement(report)
        snapshot = controller.authority_snapshot(governed.artifact_id)

        self.assertEqual(EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE, result.outcome)
        self.assertEqual(
            ("MACHINE_EVIDENCE_AUTHORITY_UNAVAILABLE",), result.reason_codes
        )
        self.assertEqual("SHADOW_ONLY", snapshot.adaptive_model_authority)
        self.assertFalse(snapshot.paper_overlay_enabled)

    def test_valid_configured_evidence_is_verified_but_advancement_is_held(self) -> None:
        governed = self._artifact("configured")
        controller = AutomaticAdaptiveGovernance(
            self.root / "configured.sqlite3",
            evidence_authority=self._authority(),
            now=lambda: self.now,
        )
        controller.register_artifact(governed)
        report, _ = self._report(governed)

        result = controller.evaluate_advancement(report)

        self.assertEqual(EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE, result.outcome)
        self.assertEqual(
            ("AUTOMATIC_ADVANCEMENT_HELD_SHADOW_ONLY",), result.reason_codes
        )
        self.assertEqual(
            AdaptiveStage.RESEARCH,
            controller.status(governed.artifact_id).stage,
        )

    def test_tampered_lineage_is_rejected(self) -> None:
        governed = self._artifact("tampered")
        controller = AutomaticAdaptiveGovernance(
            self.root / "tampered.sqlite3",
            evidence_authority=self._authority(),
            now=lambda: self.now,
        )
        controller.register_artifact(governed)
        report, source_path = self._report(governed)
        source_path.write_bytes(source_path.read_bytes() + b" ")

        result = controller.evaluate_advancement(report)

        self.assertEqual(EvaluationOutcome.HELD_INSUFFICIENT_EVIDENCE, result.outcome)
        self.assertEqual(("MACHINE_EVIDENCE_AUTHORITY_REJECTED",), result.reason_codes)
        self.assertEqual(
            AdaptiveStage.RESEARCH,
            controller.status(governed.artifact_id).stage,
        )


if __name__ == "__main__":
    unittest.main()
