from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import stat
import tempfile
import unittest
from unittest import mock
from typing import Mapping

from alpaca_bot.model_registry import (
    ARTIFACT_FORMAT_VERSION,
    NO_TRADE,
    PROMOTION_QUALITATIVE_GATE_NAMES,
    ActivationSnapshotReceipt,
    ArtifactRejected,
    EvidenceAuthorityVerification,
    EvidenceStage,
    ImmutableModelRegistry,
    ImmutableRecordConflict,
    LifecycleState,
    ModelArtifact,
    ModelManifest,
    PromotionEvidence,
    PromotionEvidenceReceipt,
    PromotionLeaseError,
    PromotionPolicy,
    PromotionRejected,
    RestoreEvidence,
    SafeModelPayload,
    SupportingRunReport,
    evaluate_transition,
)


UTC = timezone.utc
SHADOW_RUN_IDS = tuple(f"shadow_run_{index:02d}" for index in range(1, 21))
CANARY_RUN_IDS = tuple(f"canary_run_{index:02d}" for index in range(1, 11))


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def feature_schema_hash(schema: tuple[str, ...]) -> str:
    encoded = json.dumps(
        list(schema),
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def artifact_manifest(**changes: object) -> ModelManifest:
    schema = ("range_pct", "volume_z")
    values: dict[str, object] = {
        "artifact_id": "artifact_1",
        "model_id": "meta_labeler",
        "model_version": "v1",
        "parent_artifact_id": "NO_TRADE",
        "lifecycle_state": LifecycleState.DRAFT,
        "strategy_id": "opening_range",
        "strategy_version": "v1",
        "code_commit": "commit_abc123",
        "code_snapshot_sha256": digest("code"),
        "dependency_lock_sha256": digest("lock"),
        "data_snapshot_id": "dataset_1",
        "dataset_fingerprint_sha256": digest("dataset"),
        "feature_set_version": "features_v1",
        "feature_schema": schema,
        "feature_schema_sha256": feature_schema_hash(schema),
        "label_spec_version": "label_v1",
        "training_window": (
            datetime(2025, 1, 1, tzinfo=UTC),
            datetime(2025, 12, 31, tzinfo=UTC),
        ),
        "validation_windows": (
            (
                datetime(2026, 1, 1, tzinfo=UTC),
                datetime(2026, 2, 1, tzinfo=UTC),
            ),
        ),
        "feed": "iex",
        "sentiment_dataset_version": None,
        "requested_model_id": None,
        "resolved_model_id": None,
        "prompt_version": None,
        "prompt_sha256": None,
        "query_version": None,
        "sentiment_schema_version": None,
        "model_family": "no_model",
        "hyperparameters": {},
        "random_seeds": (7,),
        "trial_id": "trial_1",
        "cycle_trial_count": 1,
        "search_space_sha256": digest("search"),
        "metrics_by_fold_regime_symbol": {"fold_1": {"utility": 0.01}},
        "uncertainty_metrics": {"block_bootstrap": "passed"},
        "stress_metrics": {"adverse_cost": "passed"},
        "multiple_testing_metrics": {"trial_count": 1, "deflated": "reported"},
        "gate_results": {"causality": True},
        "cost_scenarios": ("base", "adverse"),
        "known_limitations": ("paper_only",),
        "shadow_run_ids": SHADOW_RUN_IDS,
        "canary_run_ids": CANARY_RUN_IDS,
        "approval_policy_sha256": digest("approval-policy"),
        "risk_policy_sha256": digest("risk-policy"),
        "library_versions": {"python": "3.12"},
        "created_at_utc": datetime(2026, 2, 2, tzinfo=UTC),
        "rollback_target": "NO_TRADE",
        "artifact_format_version": ARTIFACT_FORMAT_VERSION,
    }
    values.update(changes)
    return ModelManifest(**values)


def sealed_artifact(**changes: object) -> ModelArtifact:
    return ModelArtifact.seal(
        artifact_manifest(**changes), SafeModelPayload("no_model", {})
    )


def passing_evidence() -> PromotionEvidence:
    return PromotionEvidence(
        unique_oos_sessions=60,
        chronological_folds=3,
        eligible_decisions=200,
        causality_passed=True,
        data_integrity_passed=True,
        lineage_passed=True,
        positive_stressed_incremental_utility=True,
        beats_no_trade=True,
        beats_deterministic_parent=True,
        beats_frozen_champion=True,
        uncertainty_stability_passed=True,
        drawdown_passed=True,
        tail_loss_passed=True,
        turnover_passed=True,
        calibration_passed=True,
        fillability_passed=True,
        operational_error_rate_passed=True,
        time_symbol_regime_slices_passed=True,
        spread_slippage_latency_robustness_passed=True,
        parameter_stability_passed=True,
        multiple_testing_diagnostics_passed=True,
        artifact_data_code_schema_provider_verified=True,
        no_unresolved_integrity_defect=True,
        deterministic_replay_passed=True,
        shadow_consecutive_sessions=20,
        shadow_eligible_decisions=100,
        severe_drift_absent=True,
        inference_latency_slo_passed=True,
        availability_slo_passed=True,
        paper_account_dedicated=True,
        paper_account_flat=True,
        paper_account_owner_safe=True,
        safety_preflight_passed=True,
        promotion_cooldown_passed=True,
        exclusive_canary_window=True,
        canary_clean_sessions=10,
        order_reconciliation_cleanup_reliable=True,
        no_unresolved_critical_high_defects=True,
        offline_shadow_gates_still_valid=True,
    )


def qualitative_gates() -> dict[str, bool]:
    return {name: True for name in PROMOTION_QUALITATIVE_GATE_NAMES}


def run_reports(
    artifact: ModelArtifact, stage: EvidenceStage, count: int
) -> tuple[SupportingRunReport, ...]:
    prefix = {
        EvidenceStage.OFFLINE_OOS: "offline",
        EvidenceStage.DETERMINISTIC_REPLAY: "replay",
        EvidenceStage.SHADOW: "shadow",
        EvidenceStage.PAPER_CANARY: "canary",
    }[stage]
    reports: list[SupportingRunReport] = []
    for index in range(1, count + 1):
        run_id = f"{prefix}_run_{index:02d}"
        reports.append(
            SupportingRunReport.create(
                run_id=run_id,
                session_id=f"{prefix}_session_{index:02d}",
                fold_id=f"fold_{1 + (index % 2)}",
                stage=stage,
                pinned_artifact_id=artifact.manifest.artifact_id,
                pinned_artifact_sha256=artifact.manifest.artifact_sha256,
                eligible_decisions=(2 if stage is EvidenceStage.OFFLINE_OOS else 5),
                sequence_index=index,
                clean=True,
                started_at_utc=datetime(2026, 1, 1, tzinfo=UTC),
                completed_at_utc=datetime(2026, 1, 1, 1, tzinfo=UTC),
            )
        )
    return tuple(reports)


def evidence_reports_for_target(
    artifact: ModelArtifact, target: LifecycleState
) -> tuple[SupportingRunReport, ...]:
    if target is LifecycleState.OFFLINE_BACKTEST_PASSED:
        return run_reports(artifact, EvidenceStage.OFFLINE_OOS, 60)
    if target in {
        LifecycleState.DETERMINISTIC_REPLAY_PASSED,
        LifecycleState.SHADOW,
    }:
        return (
            *run_reports(artifact, EvidenceStage.OFFLINE_OOS, 60),
            *run_reports(artifact, EvidenceStage.DETERMINISTIC_REPLAY, 1),
        )
    if target is LifecycleState.PAPER_CANARY:
        return run_reports(artifact, EvidenceStage.SHADOW, 20)
    if target is LifecycleState.PAPER_CHAMPION:
        return run_reports(artifact, EvidenceStage.PAPER_CANARY, 10)
    raise AssertionError(target)


class ImmutableTestEvidenceAuthority:
    """Deterministic test authority backed by separate immutable JSON reports."""

    authority_id = "test_immutable_evidence_authority"

    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=False)

    def _publish(self, category: str, payload: dict[str, object]) -> str:
        encoded = canonical_bytes(payload)
        report_sha256 = hashlib.sha256(encoded).hexdigest()
        directory = self.root / category
        directory.mkdir(exist_ok=True)
        path = directory / f"{report_sha256}.json"
        if path.exists():
            if path.read_bytes() != encoded:
                raise AssertionError("content-addressed authority report conflict")
            return report_sha256
        with path.open("xb") as handle:
            handle.write(encoded)
            handle.flush()
        path.chmod(stat.S_IREAD)
        return report_sha256

    def _resolve(
        self, category: str, payload: dict[str, object]
    ) -> EvidenceAuthorityVerification:
        encoded = canonical_bytes(payload)
        report_sha256 = hashlib.sha256(encoded).hexdigest()
        path = self.root / category / f"{report_sha256}.json"
        if path.is_symlink() or not path.is_file() or path.read_bytes() != encoded:
            raise PromotionRejected("trusted immutable evidence report is unavailable")
        if hashlib.sha256(path.read_bytes()).hexdigest() != report_sha256:
            raise PromotionRejected("trusted immutable evidence report hash mismatch")
        return EvidenceAuthorityVerification(self.authority_id, report_sha256)

    @staticmethod
    def _promotion_payload(
        receipt: PromotionEvidenceReceipt,
    ) -> dict[str, object]:
        return {
            "kind": "promotion_evidence_authorization",
            "receipt": receipt.to_dict(),
        }

    def authorize_promotion(self, receipt: PromotionEvidenceReceipt) -> str:
        return self._publish("promotion", self._promotion_payload(receipt))

    def verify_promotion_evidence(
        self,
        receipt: PromotionEvidenceReceipt,
        artifact: ModelArtifact,
        *,
        now_utc: datetime,
    ) -> EvidenceAuthorityVerification:
        del now_utc
        if (
            receipt.artifact_id != artifact.manifest.artifact_id
            or receipt.artifact_sha256 != artifact.manifest.artifact_sha256
        ):
            raise PromotionRejected("authority artifact binding mismatch")
        return self._resolve("promotion", self._promotion_payload(receipt))

    @staticmethod
    def _activation_payload_from_receipt(
        receipt: ActivationSnapshotReceipt,
    ) -> dict[str, object]:
        return {
            "kind": "paper_activation_snapshot",
            "artifact_id": receipt.artifact_id,
            "artifact_sha256": receipt.artifact_sha256,
            "target_state": receipt.target_state.value,
            "paper_endpoint_verified": receipt.paper_endpoint_verified,
            "account_identity_verified": receipt.account_identity_verified,
            "account_dedicated": receipt.account_dedicated,
            "account_flat": receipt.account_flat,
            "account_owner_safe": receipt.account_owner_safe,
            "market_is_open": receipt.market_is_open,
            "owned_open_order_hashes": list(receipt.owned_open_order_hashes),
            "unexplained_open_order_hashes": list(
                receipt.unexplained_open_order_hashes
            ),
            "reconciliation_healthy": receipt.reconciliation_healthy,
            "safety_preflight_passed": receipt.safety_preflight_passed,
            "exclusive_canary": receipt.exclusive_canary,
            "observed_at_utc": receipt.observed_at_utc.isoformat(),
            "valid_until_utc": receipt.valid_until_utc.isoformat(),
            "schema_version": receipt.schema_version,
        }

    def create_activation_receipt(self, **values: object) -> ActivationSnapshotReceipt:
        provisional = ActivationSnapshotReceipt.create(
            authoritative_report_sha256=digest("provisional-authority-report"),
            **values,
        )
        report_sha256 = self._publish(
            "activation", self._activation_payload_from_receipt(provisional)
        )
        return ActivationSnapshotReceipt.create(
            authoritative_report_sha256=report_sha256,
            **values,
        )

    def verify_activation_snapshot(
        self,
        receipt: ActivationSnapshotReceipt,
        artifact: ModelArtifact,
        *,
        now_utc: datetime,
    ) -> EvidenceAuthorityVerification:
        del now_utc
        if (
            receipt.artifact_id != artifact.manifest.artifact_id
            or receipt.artifact_sha256 != artifact.manifest.artifact_sha256
        ):
            raise PromotionRejected("authority activation binding mismatch")
        verification = self._resolve(
            "activation", self._activation_payload_from_receipt(receipt)
        )
        if verification.report_sha256 != receipt.authoritative_report_sha256:
            raise PromotionRejected("authority activation digest mismatch")
        return verification

    @staticmethod
    def _restore_payload(
        artifact: ModelArtifact,
        evidence: RestoreEvidence,
        activation: ActivationSnapshotReceipt,
    ) -> dict[str, object]:
        return {
            "kind": "frozen_champion_restore_authorization",
            "artifact_id": artifact.manifest.artifact_id,
            "artifact_sha256": artifact.manifest.artifact_sha256,
            "activation_receipt_sha256": activation.receipt_sha256,
            "current_data_health_passed": evidence.current_data_health_passed,
            "current_lineage_passed": evidence.current_lineage_passed,
            "current_safety_passed": evidence.current_safety_passed,
            "cooldown_passed": evidence.cooldown_passed,
            "risk_not_increased": evidence.risk_not_increased,
        }

    def authorize_restore(
        self,
        artifact: ModelArtifact,
        evidence: RestoreEvidence,
        activation: ActivationSnapshotReceipt,
    ) -> str:
        return self._publish(
            "restore", self._restore_payload(artifact, evidence, activation)
        )

    def verify_restore_evidence(
        self,
        artifact: ModelArtifact,
        evidence: RestoreEvidence,
        activation: ActivationSnapshotReceipt,
        *,
        now_utc: datetime,
    ) -> EvidenceAuthorityVerification:
        del now_utc
        return self._resolve(
            "restore", self._restore_payload(artifact, evidence, activation)
        )


class ArtifactTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.now = datetime(2026, 2, 2, 22, 0, tzinfo=UTC)
        self.registry = ImmutableModelRegistry(
            Path(self.temp.name) / "registry", now=lambda: self.now
        )

    def test_json_artifact_is_immutable_and_hash_verified(self) -> None:
        artifact = sealed_artifact()
        path = self.registry.register(artifact)
        loaded = self.registry.load("artifact_1")
        self.assertEqual(artifact.manifest.artifact_sha256, loaded.manifest.artifact_sha256)
        self.assertEqual(64, len(loaded.manifest.artifact_sha256))
        self.assertEqual(".json", path.suffix)
        with self.assertRaises(ImmutableRecordConflict):
            self.registry.register(artifact)

    def test_tampered_artifact_is_rejected(self) -> None:
        path = self.registry.register(sealed_artifact())
        path.chmod(stat.S_IREAD | stat.S_IWRITE)
        document = json.loads(path.read_text(encoding="utf-8"))
        document["manifest"]["metrics_by_fold_regime_symbol"]["fold_1"]["utility"] = 99
        path.write_text(json.dumps(document), encoding="utf-8")
        with self.assertRaises(ArtifactRejected):
            self.registry.load("artifact_1")

    def test_pickle_like_or_executable_payload_is_structurally_rejected(self) -> None:
        with self.assertRaises(ArtifactRejected):
            SafeModelPayload(
                "logistic_regression",
                {
                    "intercept": 0,
                    "coefficients": {},
                    "calibration": {},
                    "pickle": "opaque bytes",
                },
            )
        Path(self.registry.artifacts_dir, "evil.pkl").write_bytes(b"not a model")
        with self.assertRaises(ArtifactRejected):
            self.registry.load("evil")

    def test_incomplete_or_redirected_sentiment_lineage_is_rejected(self) -> None:
        with self.assertRaises(ArtifactRejected):
            artifact_manifest(
                sentiment_dataset_version="sentiment_v1",
                requested_model_id="grok-4-0709",
                resolved_model_id="grok-other",
                prompt_version="prompt_v1",
                prompt_sha256=digest("prompt"),
                query_version="query_v1",
                sentiment_schema_version="sentiment_v1",
            )


class PromotionGateTests(unittest.TestCase):
    def test_policy_floors_cannot_reduce_eligible_decisions(self) -> None:
        with self.assertRaises(ValueError):
            PromotionPolicy(minimum_eligible_decisions=99)

    def test_exact_lifecycle_rejects_skips_and_requires_all_offline_evidence(self) -> None:
        skipped = evaluate_transition(
            LifecycleState.DRAFT, LifecycleState.SHADOW, passing_evidence()
        )
        self.assertFalse(skipped.passed)
        self.assertIn("NON_ADJACENT_TRANSITION", skipped.failed_reason_codes)
        insufficient = replace(passing_evidence(), unique_oos_sessions=59)
        result = evaluate_transition(
            LifecycleState.DRAFT,
            LifecycleState.OFFLINE_BACKTEST_PASSED,
            insufficient,
        )
        self.assertFalse(result.passed)
        self.assertIn("OOS_SESSIONS", result.failed_reason_codes)

    def test_shadow_and_canary_floors_are_not_shortcut(self) -> None:
        shadow_short = replace(passing_evidence(), shadow_eligible_decisions=99)
        result = evaluate_transition(
            LifecycleState.SHADOW, LifecycleState.PAPER_CANARY, shadow_short
        )
        self.assertFalse(result.passed)
        self.assertIn("SHADOW_DECISIONS", result.failed_reason_codes)
        canary_short = replace(passing_evidence(), canary_clean_sessions=9)
        result = evaluate_transition(
            LifecycleState.PAPER_CANARY,
            LifecycleState.PAPER_CHAMPION,
            canary_short,
        )
        self.assertFalse(result.passed)
        self.assertIn("CANARY_SESSIONS", result.failed_reason_codes)


class RegistryLifecycleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.now = datetime(2026, 2, 2, 22, 0, tzinfo=UTC)
        self.authority = ImmutableTestEvidenceAuthority(
            Path(self.temp.name) / "trusted-evidence"
        )
        self.registry = ImmutableModelRegistry(
            Path(self.temp.name) / "registry",
            now=lambda: self.now,
            evidence_authority=self.authority,
        )
        self.registry.register(sealed_artifact())

    def register_evidence(
        self,
        lease: object,
        target: LifecycleState,
        *,
        reports: tuple[SupportingRunReport, ...] | None = None,
    ) -> str:
        artifact = self.registry.load("artifact_1")
        receipt = PromotionEvidenceReceipt.create(
            artifact_id="artifact_1",
            artifact_sha256=artifact.manifest.artifact_sha256,
            current_state=self.registry.current_state("artifact_1"),
            target_state=target,
            qualitative_gates=qualitative_gates(),
            supporting_reports=(
                reports if reports is not None else evidence_reports_for_target(artifact, target)
            ),
            created_at_utc=self.now,
            expires_at_utc=self.now.replace(hour=23),
        )
        self.authority.authorize_promotion(receipt)
        return self.registry.register_promotion_evidence(receipt, lease=lease)

    def register_activation(
        self,
        lease: object,
        target: LifecycleState,
        *,
        market_is_open: bool = False,
    ) -> str:
        artifact = self.registry.load("artifact_1")
        receipt = self.authority.create_activation_receipt(
            artifact_id="artifact_1",
            artifact_sha256=artifact.manifest.artifact_sha256,
            target_state=target,
            paper_endpoint_verified=True,
            account_identity_verified=True,
            account_dedicated=True,
            account_flat=True,
            account_owner_safe=True,
            market_is_open=market_is_open,
            owned_open_order_hashes=(),
            unexplained_open_order_hashes=(),
            reconciliation_healthy=True,
            safety_preflight_passed=True,
            exclusive_canary=True,
            observed_at_utc=self.now,
            valid_until_utc=self.now.replace(minute=3),
        )
        return self.registry.register_activation_snapshot(receipt, lease=lease)

    def advance(
        self, lease: object, target: LifecycleState
    ) -> None:
        evidence_id = self.register_evidence(lease, target)
        activation_id = (
            self.register_activation(lease, target)
            if target in {LifecycleState.PAPER_CANARY, LifecycleState.PAPER_CHAMPION}
            else None
        )
        self.registry.advance_lifecycle(
            "artifact_1",
            target=target,
            evidence_receipt_id=evidence_id,
            activation_snapshot_receipt_id=activation_id,
            lease=lease,
        )

    def advance_to_shadow(self, lease: object) -> None:
        for target in (
            LifecycleState.OFFLINE_BACKTEST_PASSED,
            LifecycleState.DETERMINISTIC_REPLAY_PASSED,
            LifecycleState.SHADOW,
        ):
            self.advance(lease, target)

    def advance_to_champion(self, lease: object) -> None:
        self.advance_to_shadow(lease)
        self.advance(lease, LifecycleState.PAPER_CANARY)
        self.advance(lease, LifecycleState.PAPER_CHAMPION)

    def test_activation_requires_lease_off_hours_flat_and_no_orders(self) -> None:
        lease = self.registry.promotion_lease("test_owner")
        with lease:
            self.advance_to_shadow(lease)
            self.register_evidence(lease, LifecycleState.PAPER_CANARY)
            with self.assertRaises(PromotionRejected):
                self.register_activation(
                    lease, LifecycleState.PAPER_CANARY, market_is_open=True
                )
        self.assertEqual(NO_TRADE, self.registry.active_pointer().artifact_id)

    def test_lease_is_exclusive(self) -> None:
        first = self.registry.promotion_lease("owner_1")
        second = self.registry.promotion_lease("owner_2")
        with first:
            with self.assertRaises(PromotionLeaseError):
                second.acquire()

    def test_lease_ttl_is_strictly_bounded(self) -> None:
        with self.assertRaises(ValueError):
            self.registry.promotion_lease("owner_1", ttl=timedelta(0))
        with self.assertRaises(ValueError):
            self.registry.promotion_lease("owner_1", ttl=timedelta(minutes=11))

    def test_expired_lease_takeover_fences_the_stale_owner(self) -> None:
        first = self.registry.promotion_lease(
            "owner_1", ttl=timedelta(seconds=5)
        ).acquire()
        first_fence = first.fencing_token
        self.now += timedelta(seconds=6)
        second = self.registry.promotion_lease(
            "owner_2", ttl=timedelta(seconds=5)
        ).acquire()
        self.assertIsNotNone(first_fence)
        self.assertGreater(second.fencing_token or 0, first_fence or 0)
        with self.assertRaises(PromotionLeaseError):
            first.verify()
        second.verify()
        second.release()
        with self.assertRaises(PromotionLeaseError):
            first.release()

    def test_orphaned_lease_cannot_indefinitely_block_emergency_rollback(self) -> None:
        with self.registry.promotion_lease("promotion_owner") as promotion_lease:
            self.advance_to_champion(promotion_lease)
        self.assertEqual("artifact_1", self.registry.active_pointer().artifact_id)

        orphaned = self.registry.promotion_lease(
            "orphaned_owner", ttl=timedelta(seconds=5)
        ).acquire()
        self.now += timedelta(seconds=6)
        with self.registry.promotion_lease("recovery_owner") as recovery_lease:
            pointer = self.registry.rollback_to_no_trade(
                reason_code="ORPHANED_LEASE_RECOVERY", lease=recovery_lease
            )
        self.assertEqual(NO_TRADE, pointer.artifact_id)
        self.assertEqual(NO_TRADE, self.registry.active_pointer().artifact_id)
        with self.assertRaises(PromotionLeaseError):
            orphaned.verify()
        with self.assertRaises(PromotionLeaseError):
            orphaned.release()

    def test_default_registry_rejects_self_attested_promotion_receipt(self) -> None:
        registry = ImmutableModelRegistry(
            Path(self.temp.name) / "default-registry", now=lambda: self.now
        )
        artifact = sealed_artifact()
        registry.register(artifact)
        receipt = PromotionEvidenceReceipt.create(
            artifact_id=artifact.manifest.artifact_id,
            artifact_sha256=artifact.manifest.artifact_sha256,
            current_state=LifecycleState.DRAFT,
            target_state=LifecycleState.OFFLINE_BACKTEST_PASSED,
            qualitative_gates=qualitative_gates(),
            supporting_reports=evidence_reports_for_target(
                artifact, LifecycleState.OFFLINE_BACKTEST_PASSED
            ),
            created_at_utc=self.now,
            expires_at_utc=self.now.replace(hour=23),
        )
        with registry.promotion_lease("untrusted_caller") as lease:
            with self.assertRaises(PromotionRejected) as raised:
                registry.register_promotion_evidence(receipt, lease=lease)
        self.assertIn("trusted promotion evidence authority", str(raised.exception))
        self.assertEqual(LifecycleState.DRAFT, registry.current_state("artifact_1"))
        self.assertFalse(
            (registry.evidence_dir / f"{receipt.receipt_id}.json").exists()
        )

    def test_bare_caller_booleans_and_insufficient_receipt_counts_cannot_promote(self) -> None:
        lease = self.registry.promotion_lease("test_owner")
        with lease:
            with self.assertRaises(TypeError):
                self.registry.advance_lifecycle(
                    "artifact_1",
                    target=LifecycleState.OFFLINE_BACKTEST_PASSED,
                    evidence=passing_evidence(),
                    lease=lease,
                )
            artifact = self.registry.load("artifact_1")
            receipt_id = self.register_evidence(
                lease,
                LifecycleState.OFFLINE_BACKTEST_PASSED,
                reports=run_reports(artifact, EvidenceStage.OFFLINE_OOS, 59),
            )
            with self.assertRaises(PromotionRejected) as raised:
                self.registry.advance_lifecycle(
                    "artifact_1",
                    target=LifecycleState.OFFLINE_BACKTEST_PASSED,
                    evidence_receipt_id=receipt_id,
                    lease=lease,
                )
            self.assertIn("OOS_SESSIONS", str(raised.exception))

    def test_empty_manifest_shadow_run_lineage_cannot_reach_paper_canary(self) -> None:
        registry = ImmutableModelRegistry(
            Path(self.temp.name) / "empty-lineage-registry",
            now=lambda: self.now,
            evidence_authority=self.authority,
        )
        registry.register(
            sealed_artifact(
                artifact_id="artifact_empty",
                shadow_run_ids=(),
                canary_run_ids=(),
            )
        )
        lease = registry.promotion_lease("test_owner")
        with lease:
            for target in (
                LifecycleState.OFFLINE_BACKTEST_PASSED,
                LifecycleState.DETERMINISTIC_REPLAY_PASSED,
                LifecycleState.SHADOW,
            ):
                artifact = registry.load("artifact_empty")
                receipt = PromotionEvidenceReceipt.create(
                    artifact_id="artifact_empty",
                    artifact_sha256=artifact.manifest.artifact_sha256,
                    current_state=registry.current_state("artifact_empty"),
                    target_state=target,
                    qualitative_gates=qualitative_gates(),
                    supporting_reports=evidence_reports_for_target(artifact, target),
                    created_at_utc=self.now,
                    expires_at_utc=self.now.replace(hour=23),
                )
                self.authority.authorize_promotion(receipt)
                registry.register_promotion_evidence(receipt, lease=lease)
                registry.advance_lifecycle(
                    "artifact_empty",
                    target=target,
                    evidence_receipt_id=receipt.receipt_id,
                    lease=lease,
                )
            artifact = registry.load("artifact_empty")
            receipt = PromotionEvidenceReceipt.create(
                artifact_id="artifact_empty",
                artifact_sha256=artifact.manifest.artifact_sha256,
                current_state=LifecycleState.SHADOW,
                target_state=LifecycleState.PAPER_CANARY,
                qualitative_gates=qualitative_gates(),
                supporting_reports=run_reports(artifact, EvidenceStage.SHADOW, 20),
                created_at_utc=self.now,
                expires_at_utc=self.now.replace(hour=23),
            )
            with self.assertRaises(PromotionRejected):
                registry.register_promotion_evidence(receipt, lease=lease)

    def test_activation_report_digest_must_resolve_to_trusted_immutable_bytes(self) -> None:
        lease = self.registry.promotion_lease("test_owner")
        with lease:
            self.advance_to_shadow(lease)
            artifact = self.registry.load("artifact_1")
            trusted = self.authority.create_activation_receipt(
                artifact_id="artifact_1",
                artifact_sha256=artifact.manifest.artifact_sha256,
                target_state=LifecycleState.PAPER_CANARY,
                paper_endpoint_verified=True,
                account_identity_verified=True,
                account_dedicated=True,
                account_flat=True,
                account_owner_safe=True,
                market_is_open=False,
                owned_open_order_hashes=(),
                unexplained_open_order_hashes=(),
                reconciliation_healthy=True,
                safety_preflight_passed=True,
                exclusive_canary=True,
                observed_at_utc=self.now,
                valid_until_utc=self.now.replace(minute=3),
            )
            forged = ActivationSnapshotReceipt.create(
                artifact_id=trusted.artifact_id,
                artifact_sha256=trusted.artifact_sha256,
                target_state=trusted.target_state,
                paper_endpoint_verified=trusted.paper_endpoint_verified,
                account_identity_verified=trusted.account_identity_verified,
                account_dedicated=trusted.account_dedicated,
                account_flat=trusted.account_flat,
                account_owner_safe=trusted.account_owner_safe,
                market_is_open=trusted.market_is_open,
                owned_open_order_hashes=trusted.owned_open_order_hashes,
                unexplained_open_order_hashes=trusted.unexplained_open_order_hashes,
                reconciliation_healthy=trusted.reconciliation_healthy,
                safety_preflight_passed=trusted.safety_preflight_passed,
                exclusive_canary=trusted.exclusive_canary,
                observed_at_utc=trusted.observed_at_utc,
                valid_until_utc=trusted.valid_until_utc,
                authoritative_report_sha256=digest("caller-selected-report"),
            )
            with self.assertRaises(PromotionRejected) as raised:
                self.registry.register_activation_snapshot(forged, lease=lease)
        self.assertIn("activation digest mismatch", str(raised.exception))
        self.assertEqual(NO_TRADE, self.registry.active_pointer().artifact_id)

    def test_supporting_reports_must_be_uniquely_pinned_to_exact_artifact_hash(self) -> None:
        artifact = self.registry.load("artifact_1")
        mismatched = SupportingRunReport.create(
            run_id="offline_run_bad",
            session_id="offline_session_bad",
            fold_id="fold_1",
            stage=EvidenceStage.OFFLINE_OOS,
            pinned_artifact_id="artifact_1",
            pinned_artifact_sha256=digest("different-artifact"),
            eligible_decisions=100,
            sequence_index=1,
            clean=True,
            started_at_utc=self.now,
            completed_at_utc=self.now,
        )
        with self.assertRaises(ArtifactRejected):
            PromotionEvidenceReceipt.create(
                artifact_id="artifact_1",
                artifact_sha256=artifact.manifest.artifact_sha256,
                current_state=LifecycleState.DRAFT,
                target_state=LifecycleState.OFFLINE_BACKTEST_PASSED,
                qualitative_gates=qualitative_gates(),
                supporting_reports=(mismatched,),
                created_at_utc=self.now,
                expires_at_utc=self.now.replace(hour=23),
            )

    def test_atomic_pointer_run_pin_and_no_trade_first_rollback(self) -> None:
        initial_pin = self.registry.pin_for_run("run_initial")
        self.assertTrue(initial_pin.is_no_trade)
        lease = self.registry.promotion_lease("test_owner")
        with lease:
            self.advance_to_champion(lease)
            champion_pin = self.registry.pin_for_run("run_champion")
            self.assertEqual("artifact_1", champion_pin.artifact_id)
            self.registry.rollback_to_no_trade(
                reason_code="SEVERE_DRIFT", lease=lease
            )
            self.assertTrue(self.registry.pin_for_run("run_after").is_no_trade)
            self.assertEqual("artifact_1", champion_pin.artifact_id)
        self.assertEqual("no_trade_selected", self.registry.events()[-1]["event_type"])

    def test_startup_recovers_crash_after_activation_event_before_pointer(self) -> None:
        lease = self.registry.promotion_lease("activation_crash_owner")
        with lease:
            self.advance_to_shadow(lease)
            evidence_id = self.register_evidence(lease, LifecycleState.PAPER_CANARY)
            activation_id = self.register_activation(
                lease, LifecycleState.PAPER_CANARY
            )
            with mock.patch.object(
                self.registry,
                "_write_pointer",
                side_effect=RuntimeError("simulated crash before pointer replace"),
            ):
                with self.assertRaisesRegex(RuntimeError, "simulated crash"):
                    self.registry.advance_lifecycle(
                        "artifact_1",
                        target=LifecycleState.PAPER_CANARY,
                        evidence_receipt_id=evidence_id,
                        activation_snapshot_receipt_id=activation_id,
                        lease=lease,
                    )
            self.assertTrue(self.registry.pointer_transaction_path.is_file())
            self.assertEqual(
                LifecycleState.PAPER_CANARY,
                self.registry.current_state("artifact_1"),
            )
            with self.assertRaises(ArtifactRejected):
                self.registry.active_pointer()

        recovered = ImmutableModelRegistry(
            self.registry.root,
            now=lambda: self.now,
            evidence_authority=self.authority,
        )
        self.assertFalse(recovered.pointer_transaction_path.exists())
        self.assertEqual(
            LifecycleState.PAPER_CANARY,
            recovered.current_state("artifact_1"),
        )
        self.assertEqual("artifact_1", recovered.active_pointer().artifact_id)
        activation_events = tuple(
            event
            for event in recovered.events()
            if event.get("event_type") == "lifecycle_transition"
            and event.get("state") == LifecycleState.PAPER_CANARY.value
        )
        self.assertEqual(1, len(activation_events))
        self.assertTrue(
            str(activation_events[0].get("registry_transaction_id", "")).startswith(
                "registry_txn_"
            )
        )

    def test_missing_recovery_authority_aborts_forward_intent_to_no_trade(self) -> None:
        lease = self.registry.promotion_lease("activation_abort_owner")
        with lease:
            self.advance_to_shadow(lease)
            evidence_id = self.register_evidence(lease, LifecycleState.PAPER_CANARY)
            activation_id = self.register_activation(
                lease, LifecycleState.PAPER_CANARY
            )
            with mock.patch.object(
                self.registry,
                "_write_pointer",
                side_effect=RuntimeError("simulated crash before pointer replace"),
            ):
                with self.assertRaises(RuntimeError):
                    self.registry.advance_lifecycle(
                        "artifact_1",
                        target=LifecycleState.PAPER_CANARY,
                        evidence_receipt_id=evidence_id,
                        activation_snapshot_receipt_id=activation_id,
                        lease=lease,
                    )

        recovered = ImmutableModelRegistry(self.registry.root, now=lambda: self.now)
        self.assertFalse(recovered.pointer_transaction_path.exists())
        self.assertEqual(NO_TRADE, recovered.active_pointer().artifact_id)
        abort_events = tuple(
            event
            for event in recovered.events()
            if event.get("event_type")
            == "pointer_transaction_aborted_to_no_trade"
        )
        self.assertEqual(1, len(abort_events))
        self.assertEqual(
            ["PENDING_FORWARD_TRANSACTION_FAILED_CLOSED"],
            abort_events[0]["reason_codes"],
        )
        with recovered.promotion_lease("emergency_rollback_owner") as recovery_lease:
            pointer = recovered.rollback_to_no_trade(
                reason_code="OPERATOR_EMERGENCY_ROLLBACK", lease=recovery_lease
            )
        self.assertEqual(NO_TRADE, pointer.artifact_id)

    def test_startup_recovers_crash_after_rollback_pointer_before_audit(self) -> None:
        lease = self.registry.promotion_lease("rollback_crash_owner")
        with lease:
            self.advance_to_champion(lease)
            original_append = self.registry._append_event

            def crash_before_rollback_audit(event: Mapping[str, object]) -> None:
                if event.get("event_type") == "no_trade_selected":
                    raise RuntimeError("simulated crash before rollback audit")
                original_append(event)

            with mock.patch.object(
                self.registry,
                "_append_event",
                side_effect=crash_before_rollback_audit,
            ):
                with self.assertRaisesRegex(RuntimeError, "simulated crash"):
                    self.registry.rollback_to_no_trade(
                        reason_code="SIMULATED_ROLLBACK_CRASH", lease=lease
                    )
            self.assertTrue(self.registry.pointer_transaction_path.is_file())
            raw_pointer = json.loads(
                self.registry.pointer_path.read_text(encoding="utf-8")
            )
            self.assertEqual(NO_TRADE, raw_pointer["artifact_id"])
            with self.assertRaises(ArtifactRejected):
                self.registry.active_pointer()

        recovered = ImmutableModelRegistry(self.registry.root, now=lambda: self.now)
        self.assertFalse(recovered.pointer_transaction_path.exists())
        self.assertEqual(NO_TRADE, recovered.active_pointer().artifact_id)
        rollback_events = tuple(
            event
            for event in recovered.events()
            if event.get("event_type") == "no_trade_selected"
            and event.get("reason_codes") == ["SIMULATED_ROLLBACK_CRASH"]
        )
        self.assertEqual(1, len(rollback_events))
        self.assertTrue(
            str(rollback_events[0].get("registry_transaction_id", "")).startswith(
                "registry_txn_"
            )
        )

    def test_terminal_state_cannot_bypass_no_trade_pointer_transition(self) -> None:
        lease = self.registry.promotion_lease("test_owner")
        with lease:
            self.advance_to_champion(lease)
            with self.assertRaises(PromotionRejected):
                self.registry.advance_lifecycle(
                    "artifact_1",
                    target=LifecycleState.QUARANTINED,
                    evidence_receipt_id="evidence_not_applicable",
                    lease=lease,
                )
            self.assertEqual("artifact_1", self.registry.active_pointer().artifact_id)
            self.registry.set_terminal_state(
                "artifact_1",
                target=LifecycleState.QUARANTINED,
                reason_code="SEVERE_DRIFT",
                lease=lease,
            )
            self.assertTrue(self.registry.active_pointer().artifact_id == NO_TRADE)

    def test_restore_requires_no_trade_and_current_health_lineage_safety_cooldown(self) -> None:
        lease = self.registry.promotion_lease("test_owner")
        with lease:
            self.advance_to_champion(lease)
            self.registry.rollback_to_no_trade(reason_code="MODEL_HASH_FAILURE", lease=lease)
            activation_id = self.register_activation(
                lease, LifecycleState.PAPER_CHAMPION
            )
            with self.assertRaises(PromotionRejected):
                self.registry.restore_frozen_champion(
                    "artifact_1",
                    evidence=RestoreEvidence(True, True, True, False, True),
                    activation_snapshot_receipt_id=activation_id,
                    lease=lease,
                )
            passing_restore = RestoreEvidence(True, True, True, True, True)
            self.authority.authorize_restore(
                self.registry.load("artifact_1"),
                passing_restore,
                self.registry.load_activation_snapshot(activation_id),
            )
            restored = self.registry.restore_frozen_champion(
                "artifact_1",
                evidence=passing_restore,
                activation_snapshot_receipt_id=activation_id,
                lease=lease,
            )
            self.assertEqual("artifact_1", restored.artifact_id)


if __name__ == "__main__":
    unittest.main()
