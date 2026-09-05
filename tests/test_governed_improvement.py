from __future__ import annotations

from contextlib import redirect_stdout
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from typing import cast

from alpaca_bot.adaptive_governance import (
    AdaptiveStage,
    EvaluationOutcome as AdaptiveEvaluationOutcome,
    GovernanceEvaluation,
)
from alpaca_bot.adaptive_promotion import (
    AutomaticPromotionCoordinator,
    publish_content_addressed_json,
)
from alpaca_bot.brain_operator import seal_operator_document
from alpaca_bot.governed_improvement import (
    EXISTING_GATES_REQUIRED,
    BASE_IMMUTABLE_SOURCE_HEAD_SHA256,
    OWNER_RELEASE_REQUIRED,
    REQUIRED_SANDBOX_CHECKS,
    EvaluationOutcome,
    GovernedImprovementCoordinator,
    GovernedImprovementError,
    ImprovementArchive,
    ImprovementWorkflowConsumer,
    ProposalKind,
    RollbackMetadata,
    SandboxEvaluationEvidence,
    SandboxCheckBundle,
    SandboxProposalManifest,
    SANDBOX_PROPOSAL_CONSENT,
    StoredImprovementRecord,
    WORKFLOW_RECEIPT_SCHEMA,
    authority_boundary,
    consume_workflow_receipt,
    main,
)
from alpaca_bot.model_registry import (
    ActiveModelPointer,
    ImmutableModelRegistry,
    NO_TRADE,
    PromotionLease,
)
from alpaca_bot.static_guard import scan_file


UTC = timezone.utc
NOW = datetime(2026, 9, 4, 1, 30, tzinfo=UTC)
VERIFY_NOW = datetime(2026, 9, 4, 2, 0, tzinfo=UTC)


def digest(label: str) -> str:
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


def canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def rollback() -> RollbackMetadata:
    return RollbackMetadata(
        previous_artifact_id="artifact_previous",
        previous_artifact_sha256=digest("previous-artifact"),
        previous_release_sha256=digest("previous-release"),
    )


def source_manifest(
    *,
    proposal_id: str = "source_proposal_001",
    candidate_sha256: str | None = None,
    existing_promotion_proposal_sha256: str | None = None,
) -> SandboxProposalManifest:
    return SandboxProposalManifest(
        proposal_id=proposal_id,
        proposal_kind=ProposalKind.SOURCE_CHANGE,
        candidate_sha256=(candidate_sha256 or digest("source-patch")),
        evidence_sha256s=tuple(
            sorted((digest("arena"), digest("replay"), digest("security")))
        ),
        created_at_utc=NOW,
        source_base_sha256=BASE_IMMUTABLE_SOURCE_HEAD_SHA256,
        existing_promotion_proposal_sha256=existing_promotion_proposal_sha256,
        rollback=rollback(),
    )


def artifact_manifest(gate_sha256: str) -> SandboxProposalManifest:
    return SandboxProposalManifest(
        proposal_id="model_proposal_001",
        proposal_kind=ProposalKind.MODEL_ARTIFACT,
        candidate_sha256=digest("safe-json-model"),
        evidence_sha256s=tuple(
            sorted((digest("holdout"), digest("replay"), digest("lineage")))
        ),
        created_at_utc=NOW,
        existing_promotion_proposal_sha256=gate_sha256,
        rollback=rollback(),
    )


def evaluation(
    proposal_sha256: str, *, failed: str | None = None
) -> SandboxEvaluationEvidence:
    results = {name: name != failed for name in REQUIRED_SANDBOX_CHECKS}
    reports = {name: digest(f"report:{name}") for name in REQUIRED_SANDBOX_CHECKS}
    return SandboxEvaluationEvidence(
        proposal_sha256=proposal_sha256,
        evaluator_id="credential_free_sandbox_v1",
        check_results=results,
        check_report_sha256s=reports,
        evaluated_at_utc=NOW,
    )


def publish_exact_json(
    root: Path, value: object, *, newline: bool = False
) -> Path:
    raw = canonical_bytes(value) + (b"\n" if newline else b"")
    root.mkdir(parents=True, exist_ok=True)
    path = root / f"{hashlib.sha256(raw).hexdigest()}.json"
    path.write_bytes(raw)
    return path


def _directory_link_or_skip(
    test: unittest.TestCase,
    link: Path,
    target: Path,
) -> None:
    try:
        os.symlink(target, link, target_is_directory=True)
        return
    except OSError as symlink_error:
        if os.name != "nt":
            test.skipTest(f"symlink creation is unavailable on this host: {symlink_error}")
    result = subprocess.run(
        ["cmd.exe", "/d", "/c", "mklink", "/J", os.fspath(link), os.fspath(target)],
        capture_output=True,
        check=False,
        text=True,
    )
    if result.returncode != 0:
        test.skipTest("directory links are unavailable on this host")


def framework_draft(
    root: Path,
    *,
    predecessor_sha256: str = BASE_IMMUTABLE_SOURCE_HEAD_SHA256,
) -> Path:
    document = seal_operator_document(
        {
            "schema_version": "framework-change-draft-v1",
            "draft_id": "nightly_framework_candidate_001",
            "created_at_utc": "2026-09-04T01:20:00Z",
            "summary": "Evaluate one bounded framework candidate",
            "diff": (
                "diff --git a/docs/OPERATIONS_RUNBOOK.md "
                "b/docs/OPERATIONS_RUNBOOK.md\n"
                "index 1111111..2222222 100644\n"
                "--- a/docs/OPERATIONS_RUNBOOK.md\n"
                "+++ b/docs/OPERATIONS_RUNBOOK.md\n"
                "@@ -1 +1 @@\n-old\n+new\n"
            ),
            "tests_run_transcript": [
                {
                    "command": "python -m alpaca_bot.static_guard",
                    "exit_code": 0,
                    "output_sha256": digest("static-guard-output"),
                    "output_tail": "STATIC_GUARD_PASSED",
                }
            ],
            "amendment_prep": {
                "proposed_revision": "r41",
                "predecessor_manifest_sha256": predecessor_sha256,
                "candidate_manifest_sha256": digest("r41-candidate"),
                "authority_changes_declared": True,
            },
            "authority": {
                "auto_apply": False,
                "auto_merge": False,
                "git_write_authority": "NONE",
                "runtime_source_authority": "NONE",
                "activation": "EXPLICIT_HUMAN_ACTION_ONLY",
                "paper_order_authority": "NONE",
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            },
        }
    )
    return publish_exact_json(root, document, newline=True)


def owner_decision(state_root: Path, draft_path: Path) -> tuple[Path, str]:
    draft = json.loads(draft_path.read_text(encoding="ascii"))
    material = {
        "schema_version": "render-operator-draft-decision-v1",
        "decision_id": "0123456789abcdef",
        "decision": "APPROVED_FOR_EXTERNAL_VALIDATION",
        "draft_id": draft["draft_id"],
        "draft_file_sha256": draft_path.stem,
        "source_commit": "a" * 40,
        "decided_at_utc": "2026-09-04T01:25:00Z",
        "authority": {
            "human_confirmation": "TYPED_APPROVE_WORD",
            "auto_apply": False,
            "source_modified": False,
            "git_write_authority": "NONE",
            "deployment_authority": "NONE",
            "broker_clients": 0,
            "orders_submitted": 0,
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        },
    }
    decision_sha256 = hashlib.sha256(canonical_bytes(material) + b"\n").hexdigest()
    document = {**material, "content_sha256": decision_sha256}
    root = state_root / "brain" / "approvals" / "owner-decisions"
    root.mkdir(parents=True, exist_ok=True)
    path = root / f"{draft_path.stem}.json"
    path.write_bytes(canonical_bytes(document) + b"\n")
    return path, decision_sha256


def workflow_receipt(
    root: Path, draft_sha256: str, owner_decision_sha256: str
) -> Path:
    document = {
        "authority": {
            "auto_apply": False,
            "broker_clients_constructed": 0,
            "deployment_authority": "NONE",
            "git_write_authority": "NONE",
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            "orders_submitted": 0,
            "paper_order_authority": "NONE",
            "provider_selected_commands": False,
            "runtime_source_modification": False,
        },
        "automatic_paper_promotion_allowed": False,
        "created_at": "2026-09-04T01:30:00.000Z",
        "draft_sha256": draft_sha256,
        "evaluation_state": "AWAITING_SANDBOX_EVALUATION",
        "next_gate": "IMMUTABLE_DIFF_SECURITY_REPLAY_ROLLBACK",
        "owner_decision_sha256": owner_decision_sha256,
        "owner_release_approval_required_after_evaluation": True,
        "promotion_state": "NOT_AUTHORIZED",
        "proposal_kind": "SOURCE_CHANGE",
        "proposal_state": "CREATED",
        "schema_version": WORKFLOW_RECEIPT_SCHEMA,
    }
    return publish_exact_json(root, document)


def check_bundle(
    root: Path,
    workflow_sha256: str,
    *,
    proposal_sha256: str,
    candidate_sha256: str,
    release_sha256: str,
    failed: str | None = None,
    evaluated_at_utc: str = "2026-09-04T01:40:00+00:00",
) -> Path:
    report_root = root / "reports"
    report_hashes: dict[str, str] = {}
    for name in REQUIRED_SANDBOX_CHECKS:
        report = {
            "schema_version": "governed-sandbox-check-report-v1",
            "workflow_sha256": workflow_sha256,
            "proposal_sha256": proposal_sha256,
            "candidate_sha256": candidate_sha256,
            "release_sha256": release_sha256,
            "evaluator_id": "credential_free_sandbox_v1",
            "check_name": name,
            "passed": name != failed,
            "evaluated_at_utc": evaluated_at_utc,
            "authority_boundary": dict(authority_boundary()),
        }
        report_hashes[name] = publish_exact_json(report_root, report).stem
    document = {
        "schema_version": "governed-sandbox-check-bundle-v1",
        "workflow_sha256": workflow_sha256,
        "proposal_sha256": proposal_sha256,
        "candidate_sha256": candidate_sha256,
        "release_sha256": release_sha256,
        "evaluator_id": "credential_free_sandbox_v1",
        "evaluated_at_utc": evaluated_at_utc,
        "check_results": {
            name: name != failed for name in REQUIRED_SANDBOX_CHECKS
        },
        "check_report_sha256s": report_hashes,
        "authority_boundary": dict(authority_boundary()),
    }
    return publish_exact_json(root, document)


def publish_verified_evaluation(
    archive: ImprovementArchive,
    proposal_sha256: str,
    manifest: SandboxProposalManifest,
    root: Path,
) -> tuple[StoredImprovementRecord, StoredImprovementRecord]:
    workflow_sha256 = digest(f"direct-workflow:{proposal_sha256}")
    release_sha256 = (
        manifest.source_base_sha256
        if manifest.proposal_kind is ProposalKind.SOURCE_CHANGE
        else manifest.existing_promotion_proposal_sha256
    )
    assert release_sha256 is not None
    bundle_path = check_bundle(
        root,
        workflow_sha256,
        proposal_sha256=proposal_sha256,
        candidate_sha256=manifest.candidate_sha256,
        release_sha256=release_sha256,
    )
    bundle = SandboxCheckBundle.load(
        bundle_path,
        workflow_sha256=workflow_sha256,
        proposal_sha256=proposal_sha256,
        candidate_sha256=manifest.candidate_sha256,
        release_sha256=release_sha256,
        not_before_utc=manifest.created_at_utc,
        verified_at_utc=VERIFY_NOW,
    )
    for report in bundle.report_documents.values():
        archive.publish("check_reports", dict(report))
    archive.publish("check_bundles", dict(bundle.document))
    evidence_bound_manifest = SandboxProposalManifest(
        proposal_id=f"evaluated_{bundle.bundle_sha256[:24]}",
        proposal_kind=manifest.proposal_kind,
        candidate_sha256=manifest.candidate_sha256,
        evidence_sha256s=tuple(
            sorted(
                set(
                    (
                        *manifest.evidence_sha256s,
                        bundle.bundle_sha256,
                        *bundle.check_report_sha256s.values(),
                    )
                )
            )
        ),
        created_at_utc=manifest.created_at_utc,
        rollback=manifest.rollback,
        parent_proposal_sha256=proposal_sha256,
        source_base_sha256=manifest.source_base_sha256,
        existing_promotion_proposal_sha256=(
            manifest.existing_promotion_proposal_sha256
        ),
    )
    evidence_bound_proposal = archive.publish_proposal(evidence_bound_manifest)
    evaluation_record = archive.publish_evaluation(
        SandboxEvaluationEvidence(
            proposal_sha256=evidence_bound_proposal.record_sha256,
            evaluator_id=bundle.evaluator_id,
            check_results=bundle.check_results,
            check_report_sha256s=bundle.check_report_sha256s,
            evaluated_at_utc=bundle.evaluated_at_utc,
            check_bundle_sha256=bundle.bundle_sha256,
        )
    )
    return evidence_bound_proposal, evaluation_record


class FakePromotionCoordinator:
    def __init__(
        self,
        receipt_root: Path,
        *,
        receipt_override: tuple[str, object] | None = None,
    ) -> None:
        self.receipt_root = receipt_root
        self.calls: list[Path] = []
        self.receipt_override = receipt_override

    def process(self, proposal_path: Path) -> tuple[GovernanceEvaluation, Path]:
        self.calls.append(proposal_path)
        proposal = json.loads(proposal_path.read_text(encoding="ascii"))
        outcome = GovernanceEvaluation(
            artifact_id="model_artifact_001",
            prior_stage=AdaptiveStage.RESEARCH,
            resulting_stage=AdaptiveStage.OFFLINE_ELIGIBLE,
            outcome=AdaptiveEvaluationOutcome.ADVANCED,
            reason_codes=("ALL_EXISTING_GATES_PASSED",),
            evidence_id="machine_evidence_001",
            revision=1,
            receipt_sha256=digest("governance-receipt-inner"),
        )
        receipt_document = {
                "schema_version": "adaptive-machine-promotion-receipt-v1",
                "proposal_sha256": proposal_path.stem,
                "policy_content_sha256": proposal["policy_content_sha256"],
                "artifact_id": outcome.artifact_id,
                "artifact_sha256": proposal["artifact_sha256"],
                "prior_stage": outcome.prior_stage.value,
                "resulting_stage": outcome.resulting_stage.value,
                "outcome": outcome.outcome.value,
                "reason_codes": list(outcome.reason_codes),
                "governance_receipt_sha256": outcome.receipt_sha256,
                "source_report_sha256s": proposal["source_report_sha256s"],
                "gate_report_sha256s": proposal["gate_report_sha256s"],
                "paper_order_authority": "NONE_CONTROL_PLANE_ONLY",
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
                "secret_values_included": False,
            }
        if self.receipt_override is not None:
            key, value = self.receipt_override
            receipt_document[key] = value
        receipt = publish_content_addressed_json(
            self.receipt_root,
            receipt_document,
        )
        return outcome, receipt


class FakeRegistry:
    def __init__(self) -> None:
        self.reason_code: str | None = None
        self.lease: object | None = None
        self.prior = ActiveModelPointer(
            artifact_id="artifact_previous",
            artifact_sha256=digest("previous-artifact"),
            lifecycle_state="paper_champion",
            updated_at_utc=NOW,
            reason_code="PAPER_ACTIVATION_GATES_PASSED",
        )

    def active_pointer(self) -> ActiveModelPointer:
        return self.prior

    def rollback_to_no_trade(
        self, *, reason_code: str, lease: object
    ) -> ActiveModelPointer:
        self.reason_code = reason_code
        self.lease = lease
        return ActiveModelPointer(
            artifact_id=NO_TRADE,
            artifact_sha256=None,
            lifecycle_state=NO_TRADE,
            updated_at_utc=NOW,
            reason_code=reason_code,
        )


class GovernedImprovementTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.archive = ImprovementArchive(self.root / "improvement")
        self.coordinator = GovernedImprovementCoordinator(
            self.archive, clock=lambda: VERIFY_NOW
        )

    def test_source_proposal_is_immutable_and_owner_release_required(self) -> None:
        manifest = source_manifest()
        first = self.archive.publish_proposal(manifest)
        second = self.archive.publish_proposal(manifest)

        self.assertEqual(first.path, second.path)
        self.assertEqual(first.record_sha256, second.record_sha256)
        loaded = self.archive.load_proposal(first.record_sha256)
        self.assertTrue(loaded.owner_release_required)
        self.assertFalse(loaded.automatic_paper_progression)
        self.assertEqual(OWNER_RELEASE_REQUIRED, first.document["owner_release_state"])
        self.assertEqual(
            "NONE_OWNER_RELEASE_REQUIRED", first.document["promotion_authority"]
        )
        rollback_document = cast(
            dict[str, object], first.document["rollback"]
        )
        self.assertEqual(NO_TRADE, rollback_document["hard_fallback"])

        raw = first.path.read_bytes()
        first.path.write_bytes(raw + b" ")
        with self.assertRaisesRegex(GovernedImprovementError, "hash differs"):
            self.archive.read("proposals", first.record_sha256)

    def test_archive_rejects_linked_ancestor_before_writing(self) -> None:
        outside = self.root / "outside"
        target = outside / "runtime"
        target.mkdir(parents=True)
        linked_parent = self.root / "linked-parent"
        _directory_link_or_skip(self, linked_parent, outside)

        with self.assertRaisesRegex(GovernedImprovementError, "path is unsafe"):
            ImprovementArchive(linked_parent / "runtime" / "improvement")

        self.assertFalse((target / "improvement").exists())

    def test_standalone_consumer_rejects_source_state_overlap(self) -> None:
        source_root = Path(__file__).resolve().parents[1]
        with self.assertRaisesRegex(
            GovernedImprovementError, "overlap the immutable source tree"
        ):
            ImprovementArchive(source_root / "runtime" / "improvement")
        with self.assertRaisesRegex(
            GovernedImprovementError, "overlap the immutable source tree"
        ):
            consume_workflow_receipt(
                state_root=source_root,
                workflow_receipt_path=self.root / "unused-workflow.json",
                draft_path=self.root / "unused-draft.json",
            )

    def test_source_proposal_cannot_claim_artifact_promotion(self) -> None:
        with self.assertRaisesRegex(
            GovernedImprovementError, "cannot enter automatic artifact promotion"
        ):
            source_manifest(existing_promotion_proposal_sha256=digest("gate"))

    def test_model_proposal_requires_existing_gate_lineage(self) -> None:
        with self.assertRaisesRegex(
            GovernedImprovementError, "must bind an existing governance proposal"
        ):
            SandboxProposalManifest(
                proposal_id="model_without_gate",
                proposal_kind=ProposalKind.MODEL_ARTIFACT,
                candidate_sha256=digest("model"),
                evidence_sha256s=(digest("evidence"),),
                created_at_utc=NOW,
                rollback=rollback(),
            )

    def test_evaluation_is_brokerless_credential_free_and_fails_closed(self) -> None:
        proposal = self.archive.publish_proposal(source_manifest())
        failed = evaluation(proposal.record_sha256, failed="holdout_evaluation")
        self.assertEqual(EvaluationOutcome.REJECTED, failed.outcome)
        record = self.archive.publish_evaluation(failed)
        decision = self.coordinator.decide(
            proposal_sha256=proposal.record_sha256,
            evaluation_sha256=record.record_sha256,
        )

        self.assertEqual("REJECTED_SANDBOX_CHECKS", decision.decision)
        self.assertEqual(["holdout_evaluation"], decision.receipt.document["reason_codes"])
        self.assertEqual(dict(authority_boundary()), record.document["authority_boundary"])
        boundary = cast(
            dict[str, object], record.document["authority_boundary"]
        )
        self.assertFalse(boundary["credential_access"])
        self.assertFalse(
            boundary["broker_client_construction"]
        )
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN",
            boundary["live_money_authority"],
        )

    def test_passed_source_evaluation_still_stops_for_owner_release(self) -> None:
        manifest = source_manifest()
        proposal = self.archive.publish_proposal(manifest)
        proposal, evidence = publish_verified_evaluation(
            self.archive, proposal.record_sha256, manifest, self.root / "source-checks"
        )

        decision = self.coordinator.decide(
            proposal_sha256=proposal.record_sha256,
            evaluation_sha256=evidence.record_sha256,
        )

        self.assertEqual(OWNER_RELEASE_REQUIRED, decision.decision)
        self.assertIsNone(decision.governance_evaluation)
        self.assertEqual(
            ["SOURCE_CHANGE_HAS_NO_RUNTIME_RELEASE_AUTHORITY"],
            decision.receipt.document["reason_codes"],
        )

    def test_artifact_progression_delegates_only_to_existing_governance(self) -> None:
        gate_path = publish_content_addressed_json(
            self.root / "existing-gate-inbox",
            {
                "schema_version": "adaptive-machine-promotion-proposal-v1",
                "policy_content_sha256": digest("policy"),
                "artifact_id": "model_artifact_001",
                "artifact_sha256": digest("safe-json-model"),
                "source_report_sha256s": sorted(
                    (digest("source-a"), digest("source-b"))
                ),
                "gate_report_sha256s": {
                    "holdout": digest("gate-holdout"),
                    "replay": digest("gate-replay"),
                },
            },
        )
        manifest = artifact_manifest(gate_path.stem)
        staged_proposal = self.archive.publish_proposal(manifest)
        proposal, evidence = publish_verified_evaluation(
            self.archive,
            staged_proposal.record_sha256,
            manifest,
            self.root / "artifact-checks",
        )
        existing = FakePromotionCoordinator(self.root / "existing-gate-receipts")

        decision = self.coordinator.decide(
            proposal_sha256=proposal.record_sha256,
            evaluation_sha256=evidence.record_sha256,
            existing_promotion_proposal_path=gate_path,
            promotion_coordinator=cast(AutomaticPromotionCoordinator, existing),
        )

        self.assertEqual([gate_path], existing.calls)
        self.assertEqual("DELEGATED_TO_EXISTING_GOVERNANCE", decision.decision)
        self.assertIsNotNone(decision.governance_evaluation)
        self.assertEqual(
            AdaptiveStage.OFFLINE_ELIGIBLE.value,
            decision.receipt.document["resulting_stage"],
        )
        self.assertEqual(
            EXISTING_GATES_REQUIRED,
            proposal.document["promotion_authority"],
        )
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN",
            cast(
                dict[str, object],
                decision.receipt.document["authority_boundary"],
            )["live_money_authority"],
        )

    def test_delegated_receipt_must_match_full_gate_and_evaluation_lineage(self) -> None:
        gate_path = publish_content_addressed_json(
            self.root / "strict-existing-gate-inbox",
            {
                "schema_version": "adaptive-machine-promotion-proposal-v1",
                "policy_content_sha256": digest("policy"),
                "artifact_id": "model_artifact_001",
                "artifact_sha256": digest("safe-json-model"),
                "source_report_sha256s": sorted(
                    (digest("source-a"), digest("source-b"))
                ),
                "gate_report_sha256s": {
                    "holdout": digest("gate-holdout"),
                    "replay": digest("gate-replay"),
                },
            },
        )
        manifest = artifact_manifest(gate_path.stem)
        staged = self.archive.publish_proposal(manifest)
        proposal, evidence = publish_verified_evaluation(
            self.archive,
            staged.record_sha256,
            manifest,
            self.root / "strict-artifact-checks",
        )
        overrides = (
            ("policy_content_sha256", digest("wrong-policy")),
            ("artifact_sha256", digest("wrong-artifact")),
            ("prior_stage", AdaptiveStage.LIVE_SHADOW.value),
            ("outcome", AdaptiveEvaluationOutcome.REJECTED.value),
            ("reason_codes", ["WRONG_REASON"]),
            ("governance_receipt_sha256", digest("wrong-inner-receipt")),
        )
        for key, value in overrides:
            with self.subTest(key=key):
                existing = FakePromotionCoordinator(
                    self.root / f"strict-receipts-{key}",
                    receipt_override=(key, value),
                )
                with self.assertRaisesRegex(
                    GovernedImprovementError,
                    "receipt authority or lineage differs",
                ):
                    self.coordinator.decide(
                        proposal_sha256=proposal.record_sha256,
                        evaluation_sha256=evidence.record_sha256,
                        existing_promotion_proposal_path=gate_path,
                        promotion_coordinator=cast(
                            AutomaticPromotionCoordinator, existing
                        ),
                    )

    def test_artifact_gate_hash_mismatch_rejects_before_governance_call(self) -> None:
        gate_path = publish_content_addressed_json(
            self.root / "existing-gate-inbox",
            {"schema_version": "adaptive-machine-promotion-proposal-v1"},
        )
        manifest = artifact_manifest(digest("different-gate"))
        proposal = self.archive.publish_proposal(manifest)
        proposal, evidence = publish_verified_evaluation(
            self.archive, proposal.record_sha256, manifest, self.root / "mismatch-checks"
        )
        existing = FakePromotionCoordinator(self.root / "existing-gate-receipts")

        with self.assertRaisesRegex(
            GovernedImprovementError, "differs from sandbox lineage"
        ):
            self.coordinator.decide(
                proposal_sha256=proposal.record_sha256,
                evaluation_sha256=evidence.record_sha256,
                existing_promotion_proposal_path=gate_path,
                promotion_coordinator=cast(AutomaticPromotionCoordinator, existing),
            )
        self.assertEqual([], existing.calls)

    def test_evaluation_cannot_be_rebound_to_another_proposal(self) -> None:
        first = self.archive.publish_proposal(source_manifest())
        second = self.archive.publish_proposal(
            source_manifest(
                proposal_id="source_proposal_002",
                candidate_sha256=digest("other-source-patch"),
            )
        )
        evidence = self.archive.publish_evaluation(evaluation(first.record_sha256))

        with self.assertRaisesRegex(
            GovernedImprovementError, "evaluation binding or authority differs"
        ):
            self.coordinator.decide(
                proposal_sha256=second.record_sha256,
                evaluation_sha256=evidence.record_sha256,
            )

    def test_emergency_recovery_delegates_to_registry_no_trade(self) -> None:
        proposal = self.archive.publish_proposal(source_manifest())
        registry = FakeRegistry()
        lease = object()

        pointer, receipt = self.coordinator.rollback_to_no_trade(
            registry=cast(ImmutableModelRegistry, registry),
            lease=cast(PromotionLease, lease),
            reason_code="OWNER_EMERGENCY_ROLLBACK",
            triggering_proposal_sha256=proposal.record_sha256,
        )

        self.assertEqual(NO_TRADE, pointer.artifact_id)
        self.assertEqual("OWNER_EMERGENCY_ROLLBACK", registry.reason_code)
        self.assertIs(lease, registry.lease)
        self.assertEqual("artifact_previous", receipt.document["previous_artifact_id"])
        self.assertEqual(NO_TRADE, receipt.document["selected_artifact_id"])
        self.assertEqual(
            "EXISTING_REGISTRY_GATES_ONLY",
            receipt.document["restoration_authority"],
        )

    def test_dashboard_workflow_receipt_enters_inert_source_evaluation_queue(
        self,
    ) -> None:
        draft = framework_draft(self.root / "drafts")
        _, owner_sha256 = owner_decision(self.root, draft)
        workflow = workflow_receipt(
            self.root / "workflows", draft.stem, owner_sha256
        )

        result = ImprovementWorkflowConsumer(
            self.archive, clock=lambda: VERIFY_NOW
        ).consume(
            workflow_receipt_path=workflow,
            draft_path=draft,
        )

        self.assertIsNone(result.evaluation)
        self.assertIsNone(result.decision)
        self.assertEqual(
            "PROPOSAL_CREATED_AWAITING_SANDBOX_EVALUATION",
            result.consumption_receipt.document["status"],
        )
        proposal = self.archive.load_proposal(result.proposal.record_sha256)
        self.assertEqual(ProposalKind.SOURCE_CHANGE, proposal.proposal_kind)
        self.assertEqual(draft.stem, proposal.candidate_sha256)
        self.assertEqual(
            BASE_IMMUTABLE_SOURCE_HEAD_SHA256, proposal.source_base_sha256
        )
        self.assertTrue(proposal.owner_release_required)
        self.assertIn(workflow.stem, proposal.evidence_sha256s)
        self.assertIn(owner_sha256, proposal.evidence_sha256s)

    def test_passed_workflow_checks_still_require_separate_owner_release(self) -> None:
        draft = framework_draft(self.root / "drafts")
        _, owner_sha256 = owner_decision(self.root, draft)
        workflow = workflow_receipt(
            self.root / "workflows", draft.stem, owner_sha256
        )
        consumer = ImprovementWorkflowConsumer(
            self.archive, clock=lambda: VERIFY_NOW
        )
        staged = consumer.ingest(workflow_receipt_path=workflow, draft_path=draft)
        checks = check_bundle(
            self.root / "checks",
            workflow.stem,
            proposal_sha256=staged.proposal.record_sha256,
            candidate_sha256=draft.stem,
            release_sha256=BASE_IMMUTABLE_SOURCE_HEAD_SHA256,
        )

        result = consumer.consume(
            workflow_receipt_path=workflow,
            draft_path=draft,
            sandbox_check_bundle_path=checks,
        )

        self.assertIsNotNone(result.evaluation)
        self.assertIsNotNone(result.decision)
        assert result.evaluation is not None
        assert result.decision is not None
        self.assertEqual(OWNER_RELEASE_REQUIRED, result.decision.decision)
        self.assertEqual(
            checks.stem,
            result.evaluation.document["check_bundle_sha256"],
        )
        self.assertEqual(
            OWNER_RELEASE_REQUIRED,
            result.consumption_receipt.document["status"],
        )
        proposal = self.archive.load_proposal(result.proposal.record_sha256)
        self.assertEqual(staged.proposal.record_sha256, proposal.parent_proposal_sha256)
        self.assertIn(checks.stem, proposal.evidence_sha256s)
        self.assertTrue(
            set(
                cast(
                    dict[str, str],
                    result.evaluation.document["check_report_sha256s"],
                ).values()
            ).issubset(proposal.evidence_sha256s)
        )
        self.assertEqual(
            SANDBOX_PROPOSAL_CONSENT,
            result.consumption_receipt.document["consent_scope"],
        )
        self.assertEqual(
            SANDBOX_PROPOSAL_CONSENT,
            result.decision.receipt.document["sandbox_consent_scope"],
        )
        self.assertFalse(
            result.consumption_receipt.document[
                "automatic_paper_promotion_allowed"
            ]
        )
        with self.assertRaisesRegex(GovernedImprovementError, "already consumed"):
            consumer.consume(
                workflow_receipt_path=workflow,
                draft_path=draft,
                sandbox_check_bundle_path=checks,
            )

    def test_failed_workflow_check_rejects_without_release_or_promotion(self) -> None:
        draft = framework_draft(self.root / "drafts")
        _, owner_sha256 = owner_decision(self.root, draft)
        workflow = workflow_receipt(
            self.root / "workflows", draft.stem, owner_sha256
        )
        consumer = ImprovementWorkflowConsumer(
            self.archive, clock=lambda: VERIFY_NOW
        )
        staged = consumer.ingest(workflow_receipt_path=workflow, draft_path=draft)
        checks = check_bundle(
            self.root / "checks",
            workflow.stem,
            proposal_sha256=staged.proposal.record_sha256,
            candidate_sha256=draft.stem,
            release_sha256=BASE_IMMUTABLE_SOURCE_HEAD_SHA256,
            failed="static_paper_only_guard",
        )

        result = consumer.consume(
            workflow_receipt_path=workflow,
            draft_path=draft,
            sandbox_check_bundle_path=checks,
        )

        self.assertIsNotNone(result.decision)
        assert result.decision is not None
        self.assertEqual("REJECTED_SANDBOX_CHECKS", result.decision.decision)
        self.assertEqual(
            ["static_paper_only_guard"],
            result.decision.receipt.document["reason_codes"],
        )

    def test_workflow_receipt_and_draft_must_match_content_addresses(self) -> None:
        draft = framework_draft(self.root / "drafts")
        other_draft = framework_draft(self.root / "other-drafts")
        raw = other_draft.read_bytes()
        other_draft.write_bytes(raw.replace(b"bounded", b"changed", 1))
        _, owner_sha256 = owner_decision(self.root, draft)
        workflow = workflow_receipt(
            self.root / "workflows", draft.stem, owner_sha256
        )

        with self.assertRaisesRegex(
            GovernedImprovementError, "filename is not its content address"
        ):
            ImprovementWorkflowConsumer(
                self.archive, clock=lambda: VERIFY_NOW
            ).consume(
                workflow_receipt_path=workflow,
                draft_path=other_draft,
            )

    def test_source_workflow_requires_the_verified_external_immutable_base(self) -> None:
        draft = framework_draft(
            self.root / "wrong-head-drafts",
            predecessor_sha256=digest("not-r46"),
        )
        _, owner_sha256 = owner_decision(self.root, draft)
        workflow = workflow_receipt(
            self.root / "wrong-head-workflows", draft.stem, owner_sha256
        )
        with self.assertRaisesRegex(
            GovernedImprovementError, "immutable external source base"
        ):
            ImprovementWorkflowConsumer(
                self.archive, clock=lambda: VERIFY_NOW
            ).ingest(workflow_receipt_path=workflow, draft_path=draft)

    def test_future_checks_and_expired_workflows_fail_closed(self) -> None:
        draft = framework_draft(self.root / "future-drafts")
        _, owner_sha256 = owner_decision(self.root, draft)
        workflow = workflow_receipt(
            self.root / "future-workflows", draft.stem, owner_sha256
        )
        consumer = ImprovementWorkflowConsumer(
            self.archive, clock=lambda: VERIFY_NOW
        )
        staged = consumer.ingest(workflow_receipt_path=workflow, draft_path=draft)
        future_checks = check_bundle(
            self.root / "future-checks",
            workflow.stem,
            proposal_sha256=staged.proposal.record_sha256,
            candidate_sha256=draft.stem,
            release_sha256=BASE_IMMUTABLE_SOURCE_HEAD_SHA256,
            evaluated_at_utc="2026-09-04T02:01:00+00:00",
        )
        with self.assertRaisesRegex(GovernedImprovementError, "stale"):
            consumer.consume(
                workflow_receipt_path=workflow,
                draft_path=draft,
                sandbox_check_bundle_path=future_checks,
            )

        expired_state = self.root / "expired"
        expired_archive = ImprovementArchive(expired_state / "improvement")
        expired_draft = framework_draft(expired_state / "drafts")
        _, expired_owner_sha256 = owner_decision(expired_state, expired_draft)
        expired_workflow = workflow_receipt(
            expired_state / "workflows",
            expired_draft.stem,
            expired_owner_sha256,
        )
        with self.assertRaisesRegex(GovernedImprovementError, "stale"):
            ImprovementWorkflowConsumer(
                expired_archive,
                clock=lambda: datetime(2026, 9, 4, 10, 0, tzinfo=UTC),
            ).ingest(
                workflow_receipt_path=expired_workflow,
                draft_path=expired_draft,
            )

    def test_owner_decision_evidence_fails_closed_when_missing_or_unverifiable(
        self,
    ) -> None:
        draft = framework_draft(self.root / "drafts")
        workflow = workflow_receipt(
            self.root / "missing-workflows", draft.stem, digest("absent-decision")
        )
        with self.assertRaisesRegex(GovernedImprovementError, "unavailable"):
            ImprovementWorkflowConsumer(
                self.archive, clock=lambda: VERIFY_NOW
            ).ingest(
                workflow_receipt_path=workflow,
                draft_path=draft,
            )

        decision_path, _ = owner_decision(self.root, draft)
        workflow = workflow_receipt(
            self.root / "mismatch-workflows", draft.stem, digest("forged-decision")
        )
        with self.assertRaisesRegex(GovernedImprovementError, "binding is invalid"):
            ImprovementWorkflowConsumer(
                self.archive, clock=lambda: VERIFY_NOW
            ).ingest(
                workflow_receipt_path=workflow,
                draft_path=draft,
            )

        outside = self.root / "outside" / decision_path.name
        outside.parent.mkdir(parents=True)
        outside.write_bytes(decision_path.read_bytes())
        with self.assertRaisesRegex(GovernedImprovementError, "path is unsafe"):
            ImprovementWorkflowConsumer(
                self.archive, clock=lambda: VERIFY_NOW
            ).ingest(
                workflow_receipt_path=workflow,
                draft_path=draft,
                owner_decision_path=outside,
            )

    def test_owner_decision_must_be_exact_canonical_and_causally_fresh(self) -> None:
        draft = framework_draft(self.root / "drafts")
        decision_path, _ = owner_decision(self.root, draft)
        decision = json.loads(decision_path.read_text(encoding="ascii"))
        decision["decided_at_utc"] = "2026-09-04T01:10:00Z"
        material = {
            key: value for key, value in decision.items() if key != "content_sha256"
        }
        decision_sha256 = hashlib.sha256(
            canonical_bytes(material) + b"\n"
        ).hexdigest()
        decision["content_sha256"] = decision_sha256
        decision_path.write_bytes(canonical_bytes(decision) + b"\n")
        workflow = workflow_receipt(
            self.root / "workflows", draft.stem, decision_sha256
        )
        with self.assertRaisesRegex(GovernedImprovementError, "stale"):
            ImprovementWorkflowConsumer(
                self.archive, clock=lambda: VERIFY_NOW
            ).ingest(
                workflow_receipt_path=workflow,
                draft_path=draft,
            )

        decision_path.write_bytes(canonical_bytes(decision) + b"\n\n")
        with self.assertRaisesRegex(GovernedImprovementError, "not a canonical"):
            ImprovementWorkflowConsumer(
                self.archive, clock=lambda: VERIFY_NOW
            ).ingest(
                workflow_receipt_path=workflow,
                draft_path=draft,
            )

    def test_passed_evaluation_requires_archived_verified_report_artifacts(self) -> None:
        proposal = self.archive.publish_proposal(source_manifest())
        evidence = self.archive.publish_evaluation(evaluation(proposal.record_sha256))
        with self.assertRaisesRegex(
            GovernedImprovementError, "lacks a verified check bundle"
        ):
            self.coordinator.decide(
                proposal_sha256=proposal.record_sha256,
                evaluation_sha256=evidence.record_sha256,
            )

    def test_passed_reports_must_be_declared_by_the_decided_proposal(self) -> None:
        manifest = source_manifest()
        staged = self.archive.publish_proposal(manifest)
        _, verified_evaluation = publish_verified_evaluation(
            self.archive,
            staged.record_sha256,
            manifest,
            self.root / "undeclared-checks",
        )
        undeclared = self.archive.publish_proposal(
            SandboxProposalManifest(
                proposal_id="undeclared_evidence_child",
                proposal_kind=manifest.proposal_kind,
                candidate_sha256=manifest.candidate_sha256,
                evidence_sha256s=manifest.evidence_sha256s,
                created_at_utc=manifest.created_at_utc,
                rollback=manifest.rollback,
                parent_proposal_sha256=staged.record_sha256,
                source_base_sha256=manifest.source_base_sha256,
            )
        )
        document = verified_evaluation.document
        undeclared_evaluation = self.archive.publish_evaluation(
            SandboxEvaluationEvidence(
                proposal_sha256=undeclared.record_sha256,
                evaluator_id=cast(str, document["evaluator_id"]),
                check_results=cast(dict[str, bool], document["check_results"]),
                check_report_sha256s=cast(
                    dict[str, str], document["check_report_sha256s"]
                ),
                evaluated_at_utc=datetime.fromisoformat(
                    cast(str, document["evaluated_at_utc"])
                ),
                check_bundle_sha256=cast(str, document["check_bundle_sha256"]),
            )
        )
        with self.assertRaisesRegex(
            GovernedImprovementError, "proposal evidence lineage differs"
        ):
            self.coordinator.decide(
                proposal_sha256=undeclared.record_sha256,
                evaluation_sha256=undeclared_evaluation.record_sha256,
            )

    def test_check_report_evidence_rejects_missing_stale_mismatched_and_duplicate(
        self,
    ) -> None:
        cases = (
            "missing",
            "hash_mismatch",
            "stale",
            "wrong_proposal",
            "wrong_release",
            "malformed",
            "duplicate",
            "noncanonical",
        )
        for case in cases:
            with self.subTest(case=case):
                state = self.root / case
                archive = ImprovementArchive(state / "improvement")
                consumer = ImprovementWorkflowConsumer(
                    archive, clock=lambda: VERIFY_NOW
                )
                draft = framework_draft(state / "drafts")
                _, owner_sha256 = owner_decision(state, draft)
                workflow = workflow_receipt(
                    state / "workflows", draft.stem, owner_sha256
                )
                staged = consumer.ingest(
                    workflow_receipt_path=workflow, draft_path=draft
                )
                checks = check_bundle(
                    state / "checks",
                    workflow.stem,
                    proposal_sha256=staged.proposal.record_sha256,
                    candidate_sha256=draft.stem,
                    release_sha256=BASE_IMMUTABLE_SOURCE_HEAD_SHA256,
                    evaluated_at_utc=(
                        "2026-09-04T01:00:00+00:00"
                        if case == "stale"
                        else "2026-09-04T01:40:00+00:00"
                    ),
                )
                bundle = json.loads(checks.read_text(encoding="ascii"))
                report_hashes = cast(dict[str, str], bundle["check_report_sha256s"])
                first, second = REQUIRED_SANDBOX_CHECKS[:2]
                first_path = state / "checks" / "reports" / f"{report_hashes[first]}.json"
                if case == "missing":
                    first_path.unlink()
                elif case == "hash_mismatch":
                    first_path.write_bytes(first_path.read_bytes() + b" ")
                elif case in {"wrong_proposal", "wrong_release", "malformed"}:
                    report = json.loads(first_path.read_text(encoding="ascii"))
                    if case == "wrong_proposal":
                        report["proposal_sha256"] = digest("wrong-proposal")
                    elif case == "wrong_release":
                        report["release_sha256"] = digest("wrong-release")
                    else:
                        del report["authority_boundary"]
                    report_hashes[first] = publish_exact_json(
                        first_path.parent, report
                    ).stem
                    checks = publish_exact_json(state / "checks", bundle)
                elif case == "duplicate":
                    report_hashes[second] = report_hashes[first]
                    checks = publish_exact_json(state / "checks", bundle)
                elif case == "noncanonical":
                    raw = first_path.read_bytes() + b"\n"
                    altered_hash = hashlib.sha256(raw).hexdigest()
                    altered_path = first_path.parent / f"{altered_hash}.json"
                    altered_path.write_bytes(raw)
                    report_hashes[first] = altered_hash
                    checks = publish_exact_json(state / "checks", bundle)

                with self.assertRaises(GovernedImprovementError):
                    consumer.consume(
                        workflow_receipt_path=workflow,
                        draft_path=draft,
                        sandbox_check_bundle_path=checks,
                    )

    def test_cli_entrypoint_consumes_workflow_without_source_authority(self) -> None:
        draft = framework_draft(self.root / "drafts")
        _, owner_sha256 = owner_decision(self.root / "runtime", draft)
        workflow = workflow_receipt(
            self.root / "workflows", draft.stem, owner_sha256
        )
        output = io.StringIO()

        with redirect_stdout(output):
            exit_code = main(
                [
                    "--state-root",
                    str(self.root / "runtime"),
                    "--workflow-receipt",
                    str(workflow),
                    "--draft",
                    str(draft),
                ],
                clock=lambda: VERIFY_NOW,
            )

        self.assertEqual(0, exit_code)
        payload = json.loads(output.getvalue())
        self.assertEqual(
            "PROPOSAL_CREATED_AWAITING_SANDBOX_EVALUATION", payload["status"]
        )
        self.assertEqual("NONE", payload["authority_boundary"]["git_authority"])
        self.assertEqual("NONE", payload["authority_boundary"]["order_authority"])

    def test_module_has_no_network_git_deploy_broker_or_order_authority(self) -> None:
        module = Path(__file__).parents[1] / "alpaca_bot" / "governed_improvement.py"
        self.assertEqual((), scan_file(module))
        boundary = dict(authority_boundary())
        self.assertEqual(False, boundary["runtime_source_modification"])
        self.assertEqual("NONE", boundary["git_authority"])
        self.assertEqual("NONE", boundary["deployment_authority"])
        self.assertEqual("NONE", boundary["order_authority"])


if __name__ == "__main__":
    unittest.main()
