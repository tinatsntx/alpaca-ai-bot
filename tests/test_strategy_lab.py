from __future__ import annotations

import hashlib
import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot.adaptive_governance import (
    AdaptiveStage,
    AutomaticAdaptiveGovernance,
    EvidenceKind,
    EvidencePurpose,
    GovernedArtifact,
    MachineEvidenceAttestation,
    MachineEvidenceReport,
    MandatoryGate,
)
from alpaca_bot.strategy_lab import STRATEGY_LAB_SCHEMA, load_strategy_lab


T0 = datetime(2026, 9, 3, 2, 0, tzinfo=UTC)


def _digest(label: str) -> str:
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


def _artifact() -> GovernedArtifact:
    return GovernedArtifact(
        artifact_id="strategy_lab_candidate",
        artifact_sha256=_digest("candidate"),
        parent_artifact_sha256=_digest("parent"),
        lineage_sha256=_digest("lineage"),
        feature_schema_sha256=_digest("features"),
        code_revision_sha256=_digest("revision"),
        strategy_specification_sha256=_digest("strategy"),
        created_at_utc=T0,
    )


def _scheduled_receipt() -> dict[str, object]:
    return {
        "status": "CAMPAIGN_COMPLETED",
        "reason_code": "NIGHTLY_LIBRARY_ONLY_EVOLUTION_COMPLETED",
        "phase": "nightly",
        "scheduled_for_utc": T0.isoformat(),
        "top_candidate_genome_ids": ["candidate_a", "candidate_b"],
        "holdout_access_state": "NOT_ACCESSED_NIGHTLY",
        "receipt_sha256": _digest("scheduled-receipt"),
    }


def _file_symlink_or_skip(
    test: unittest.TestCase,
    link: Path,
    target: Path,
    *,
    target_is_directory: bool,
) -> None:
    try:
        os.symlink(target, link, target_is_directory=target_is_directory)
    except OSError as exc:
        test.skipTest(f"symlink creation is unavailable on this host: {exc}")


def _directory_link_or_skip(test: unittest.TestCase, link: Path, target: Path) -> None:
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


class _EvidenceAuthority:
    authority_id = "strategy_lab_test_machine_v1"

    def verify(
        self, report: MachineEvidenceReport, *, now_utc: datetime
    ) -> MachineEvidenceAttestation:
        return MachineEvidenceAttestation.create(
            report,
            authority_id=self.authority_id,
            attested_at_utc=now_utc,
        )


def _advancement_report(artifact: GovernedArtifact) -> MachineEvidenceReport:
    return MachineEvidenceReport.create(
        artifact_id=artifact.artifact_id,
        artifact_sha256=artifact.artifact_sha256,
        purpose=EvidencePurpose.ADVANCE,
        evidence_kind=EvidenceKind.OFFLINE_WALK_FORWARD,
        current_stage=AdaptiveStage.RESEARCH,
        target_stage=AdaptiveStage.OFFLINE_ELIGIBLE,
        window_start_utc=T0 - timedelta(minutes=10),
        window_end_utc=T0 - timedelta(minutes=2),
        created_at_utc=T0 - timedelta(minutes=1),
        valid_until_utc=T0 + timedelta(minutes=20),
        independent_sessions=60,
        independent_opportunities=100,
        chronological_folds=2,
        source_run_ids=("strategy_lab_test_run",),
        source_report_sha256s=(_digest("strategy-lab-report"),),
        gate_results={gate.value: True for gate in MandatoryGate},
        gate_report_sha256s={
            gate.value: _digest(f"strategy-lab-gate:{gate.value}")
            for gate in MandatoryGate
        },
        producer_id="strategy_lab_test_pipeline_v1",
    )


class StrategyLabProjectionTests(unittest.TestCase):
    def test_projects_verified_evolution_and_governance_without_authority(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database = root / "autonomy" / "adaptive_governance.sqlite3"
            governance = AutomaticAdaptiveGovernance(
                database,
                evidence_authority=_EvidenceAuthority(),
                now=lambda: T0,
            )
            artifact = _artifact()
            governance.register_artifact(artifact)
            governance.evaluate_advancement(_advancement_report(artifact))
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value=_scheduled_receipt(),
            ):
                document = load_strategy_lab(root, now_utc=T0)

        self.assertEqual(STRATEGY_LAB_SCHEMA, document["schema_version"])
        self.assertTrue(document["report_only"])
        self.assertEqual("VERIFIED", document["status"])
        evolution = document["evolution"]
        assert isinstance(evolution, dict)
        self.assertEqual("CAMPAIGN_COMPLETED", evolution["status"])
        self.assertEqual("NIGHTLY", evolution["phase"])
        self.assertEqual("2026-09-03T02:00:00Z", evolution["scheduled_for_utc"])
        self.assertEqual(2, evolution["candidate_count"])
        self.assertEqual("NOT_ACCESSED_NIGHTLY", evolution["holdout_state"])
        self.assertTrue(evolution["evidence_fresh"])
        self.assertNotIn("candidate_a", str(document))
        governance_view = document["governance"]
        assert isinstance(governance_view, dict)
        self.assertEqual("VERIFIED", governance_view["verification_status"])
        self.assertEqual(1, governance_view["governed_artifact_count"])
        latest = governance_view["latest_artifact"]
        assert isinstance(latest, dict)
        self.assertEqual(_digest("candidate")[:12], latest["artifact_hash_prefix"])
        self.assertEqual("2026-09-03T02:00:00Z", latest["updated_at_utc"])
        self.assertEqual(
            "2026-09-03T02:20:00Z", latest["last_evidence_valid_until_utc"]
        )
        self.assertNotIn("strategy_lab_candidate", str(document))
        self.assertEqual("NO_TRADE", document["rollback_target"])
        authority = document["authority"]
        assert isinstance(authority, dict)
        self.assertEqual("NONE", authority["git_write"])
        self.assertEqual("NONE", authority["deployment"])
        self.assertEqual("NONE", authority["broker"])
        self.assertEqual("NONE", authority["orders"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_invalid_governance_fails_closed_and_does_not_invent_capability(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database = root / "autonomy" / "adaptive_governance.sqlite3"
            database.parent.mkdir(parents=True)
            database.write_text("not sqlite", encoding="ascii")
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value={"status": "INVALID"},
            ):
                document = load_strategy_lab(root, now_utc=T0)

        self.assertEqual("UNVERIFIED", document["status"])
        governance = document["governance"]
        assert isinstance(governance, dict)
        self.assertEqual("UNVERIFIED", governance["verification_status"])
        automatic = governance["automatic_paper_governance"]
        assert isinstance(automatic, dict)
        self.assertFalse(automatic["supported_by_governed_pipeline"])
        self.assertFalse(automatic["currently_eligible"])

    def test_stale_evolution_receipt_remains_reported_but_not_fresh(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            AutomaticAdaptiveGovernance(
                root / "autonomy" / "adaptive_governance.sqlite3",
                now=lambda: T0,
            )
            stale = _scheduled_receipt()
            stale["scheduled_for_utc"] = "2026-08-30T02:00:00+00:00"
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value=stale,
            ):
                document = load_strategy_lab(root, now_utc=T0)

        evolution = document["evolution"]
        assert isinstance(evolution, dict)
        self.assertEqual("VERIFIED", evolution["verification_status"])
        self.assertFalse(evolution["evidence_fresh"])
        self.assertGreater(int(evolution["evidence_age_seconds"]), 36 * 60 * 60)
        self.assertEqual("STALE", document["status"])

    def test_legacy_governance_path_is_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            legacy_database = (
                root / "evolution" / "governance" / "adaptive_governance.sqlite3"
            )
            AutomaticAdaptiveGovernance(legacy_database, now=lambda: T0)
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value=_scheduled_receipt(),
            ):
                document = load_strategy_lab(root, now_utc=T0)

        governance = document["governance"]
        assert isinstance(governance, dict)
        self.assertEqual("UNVERIFIED", governance["verification_status"])
        self.assertEqual("GOVERNANCE_EVIDENCE_NOT_RECORDED", governance["reason_code"])
        self.assertEqual("PARTIALLY_VERIFIED", document["status"])

    def test_unknown_scheduled_status_is_unverified(self) -> None:
        for status in ("FUTURE_STATUS_NOT_REVIEWED", "campaign_completed"):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                unknown = _scheduled_receipt()
                unknown["status"] = status
                with patch(
                    "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                    return_value=unknown,
                ):
                    document = load_strategy_lab(root, now_utc=T0)

            evolution = document["evolution"]
            assert isinstance(evolution, dict)
            self.assertEqual("UNVERIFIED", evolution["verification_status"])
            self.assertEqual(status.upper(), evolution["status"])
            self.assertEqual("UNVERIFIED", document["status"])

    def test_safe_skip_is_verified_as_a_skip_not_as_overall_success(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            AutomaticAdaptiveGovernance(
                root / "autonomy" / "adaptive_governance.sqlite3",
                now=lambda: T0,
            )
            skipped = _scheduled_receipt()
            skipped["status"] = "SKIPPED_SAFE"
            skipped["reason_code"] = "NO_MATURE_LABELS"
            skipped["top_candidate_genome_ids"] = []
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value=skipped,
            ):
                document = load_strategy_lab(root, now_utc=T0)

        evolution = document["evolution"]
        assert isinstance(evolution, dict)
        self.assertEqual("VERIFIED", evolution["verification_status"])
        self.assertEqual("SKIPPED_SAFE", evolution["status"])
        self.assertEqual("SAFE_SKIPPED", document["status"])

    def test_linked_governance_file_is_unverified(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "runtime"
            root.mkdir()
            outside = Path(temporary) / "outside"
            external_database = outside / "autonomy" / "adaptive_governance.sqlite3"
            AutomaticAdaptiveGovernance(external_database, now=lambda: T0)
            (root / "autonomy").mkdir()
            _file_symlink_or_skip(
                self,
                root / "autonomy" / "adaptive_governance.sqlite3",
                external_database,
                target_is_directory=False,
            )
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value={"status": "INVALID"},
            ):
                document = load_strategy_lab(root, now_utc=T0)

        governance = document["governance"]
        assert isinstance(governance, dict)
        self.assertEqual("UNVERIFIED", governance["verification_status"])
        self.assertEqual("GOVERNANCE_EVIDENCE_INVALID", governance["reason_code"])

    def test_linked_governance_parent_is_unverified(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "runtime"
            root.mkdir()
            outside = Path(temporary) / "outside"
            external_database = outside / "autonomy" / "adaptive_governance.sqlite3"
            AutomaticAdaptiveGovernance(external_database, now=lambda: T0)
            _directory_link_or_skip(self, root / "autonomy", outside / "autonomy")
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value={"status": "INVALID"},
            ):
                document = load_strategy_lab(root, now_utc=T0)

        governance = document["governance"]
        assert isinstance(governance, dict)
        self.assertEqual("UNVERIFIED", governance["verification_status"])
        self.assertEqual("GOVERNANCE_EVIDENCE_INVALID", governance["reason_code"])

    def test_linked_evolution_file_is_not_loaded(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "runtime"
            root.mkdir()
            outside = Path(temporary) / "outside"
            external_latest = outside / "evolution" / "latest.json"
            external_latest.parent.mkdir(parents=True)
            external_latest.write_text("{}", encoding="ascii")
            (root / "evolution").mkdir()
            _file_symlink_or_skip(
                self,
                root / "evolution" / "latest.json",
                external_latest,
                target_is_directory=False,
            )
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value=_scheduled_receipt(),
            ) as load_status:
                document = load_strategy_lab(root, now_utc=T0)

        load_status.assert_not_called()
        evolution = document["evolution"]
        assert isinstance(evolution, dict)
        self.assertEqual("UNVERIFIED", evolution["verification_status"])
        self.assertEqual("INVALID", evolution["status"])

    def test_linked_evolution_parent_is_not_loaded(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "runtime"
            root.mkdir()
            outside = Path(temporary) / "outside"
            external_latest = outside / "evolution" / "latest.json"
            external_latest.parent.mkdir(parents=True)
            external_latest.write_text("{}", encoding="ascii")
            _directory_link_or_skip(self, root / "evolution", outside / "evolution")
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value=_scheduled_receipt(),
            ) as load_status:
                document = load_strategy_lab(root, now_utc=T0)

        load_status.assert_not_called()
        evolution = document["evolution"]
        assert isinstance(evolution, dict)
        self.assertEqual("UNVERIFIED", evolution["verification_status"])
        self.assertEqual("INVALID", evolution["status"])

    def test_linked_state_root_ancestor_is_rejected_before_projection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            outside = base / "outside"
            target_root = outside / "runtime"
            target_root.mkdir(parents=True)
            linked_parent = base / "linked-parent"
            _directory_link_or_skip(self, linked_parent, outside)
            with patch(
                "alpaca_bot.strategy_lab.load_scheduled_evolution_status",
                return_value=_scheduled_receipt(),
            ) as load_status:
                document = load_strategy_lab(linked_parent / "runtime", now_utc=T0)

        load_status.assert_not_called()
        self.assertEqual("UNVERIFIED", document["status"])
        governance = document["governance"]
        assert isinstance(governance, dict)
        self.assertEqual("STRATEGY_LAB_ROOT_UNAVAILABLE", governance["reason_code"])
