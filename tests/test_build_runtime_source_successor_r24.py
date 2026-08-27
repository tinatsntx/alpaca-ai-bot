from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from tools import build_runtime_source_successor_r24 as builder


APPROVED_AT = "2026-08-24T23:30:00Z"
REASON = (
    "Seal the operator-authorized paper-only Phase 12 runtime reliability and "
    "Linux systemd migration closure."
)


def _content_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


class RuntimeSourceSuccessorR24BuilderTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(__file__).resolve().parents[1]
        self.root = Path(self.temporary.name) / "repo"
        self.bound_files = builder.discover_bound_files(self.repo)
        for relative in (
            builder.R23_PATH,
            *(path for path, _ in self.bound_files),
        ):
            source = self.repo / relative
            target = self.root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)

    def test_builder_emits_canonical_complete_r24(self) -> None:
        successor = builder.build_successor(
            self.root,
            approved_at_utc=APPROVED_AT,
            reason=REASON,
        )
        self.assertEqual(
            "strategy-v1-runtime-v9-source-amendment-20260824-r24",
            successor["manifest_id"],
        )
        self.assertEqual(
            builder.R23_BYTE_SHA256,
            successor["immutable_predecessor"]["manifest_byte_sha256"],
        )
        rows = successor["bound_files"]
        self.assertEqual(
            [path for path, _ in self.bound_files],
            [row["path"] for row in rows],
        )
        self.assertIn(
            "ops/autonomy/windows-cp312-offline-runtime-manifest.json",
            {row["path"] for row in rows},
        )
        self.assertIn(
            "docs/codex/reports/PHASE_12_REPORT.md",
            {row["path"] for row in rows},
        )
        self.assertTrue(
            {
                ".dockerignore",
                ".gitattributes",
                "Dockerfile.render",
                "render.yaml",
                "requirements-render.lock",
                "README.md",
                "alpaca_bot/render_host_contract.py",
                "alpaca_bot/render_dashboard.py",
                "alpaca_bot/render_worker.py",
                "docs/RENDER_OPERATOR_DASHBOARD.md",
                "ops/render_dashboard/open_render_dashboard.ps1",
                "ops/render_worker/isolated_launcher.py",
                "tests/test_render_deployment.py",
                "tools/render_operator_dashboard.py",
                "tools/build_render_dependency_manifest.py",
            }.issubset({row["path"] for row in rows})
        )
        self.assertTrue(
            {
                "alpaca_bot/dynamic_capture_r9_pins.py",
                "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r9-06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92.json",
                "tests/test_build_dynamic_capture_source_successor_r9.py",
                "tools/build_dynamic_capture_source_successor_r9.py",
            }.issubset({row["path"] for row in rows})
        )
        self.assertEqual(
            "RELEASE_CONFIGURATION",
            next(row["role"] for row in rows if row["path"] == "pyproject.toml"),
        )
        self.assertEqual(
            "IMMUTABLE_ARTIFACT",
            next(row["role"] for row in rows if row["path"] == builder.R23_PATH),
        )
        self.assertNotIn(builder.OUTPUT_PATH, {row["path"] for row in rows})
        self.assertNotIn(
            "ops/autonomy/windows-release-source-manifest.json",
            {row["path"] for row in rows},
        )
        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])
        self.assertFalse(contract["live_money_authority_added"])
        self.assertFalse(contract["risk_policy_changed"])
        self.assertFalse(contract["strategy_parameters_changed"])
        self.assertFalse(contract["quote_age_limit_widened"])
        self.assertTrue(contract["render_background_worker_added"])
        self.assertTrue(contract["render_loopback_dashboard_added"])
        self.assertFalse(contract["render_dashboard_public_endpoint_added"])
        self.assertFalse(contract["render_dashboard_mutation_authority_added"])
        self.assertFalse(contract["render_runtime_git_authority_added"])
        self.assertTrue(contract["local_operator_draft_decision_only"])
        self.assertFalse(contract["local_operator_auto_apply"])
        self.assertFalse(contract["render_live_money_authority_added"])
        material = {
            key: value for key, value in successor.items() if key != "integrity"
        }
        digest = hashlib.sha256(_content_bytes(material)).hexdigest()
        self.assertEqual(digest, successor["integrity"]["content_sha256"])
        written = builder.write_successor(self.root, successor)
        self.assertEqual(
            written.read_bytes(),
            json.dumps(
                successor,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
            + b"\n",
        )

    def test_builder_rejects_r23_byte_drift(self) -> None:
        path = self.root / builder.R23_PATH
        path.write_bytes(path.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            builder.SuccessorBuildError, "pinned predecessor bytes differ"
        ):
            builder.build_successor(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason=REASON,
            )

    def test_builder_rejects_missing_bound_file(self) -> None:
        (self.root / self.bound_files[0][0]).unlink()
        with self.assertRaisesRegex(builder.SuccessorBuildError, "unavailable"):
            builder.build_successor(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason=REASON,
            )

    def test_builder_rejects_ambiguous_allowlist(self) -> None:
        original = builder.EXACT_BOUND_FILES
        self.addCleanup(setattr, builder, "EXACT_BOUND_FILES", original)
        builder.EXACT_BOUND_FILES = (*original, original[0])
        with self.assertRaisesRegex(builder.SuccessorBuildError, "ambiguous"):
            builder.build_successor(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason=REASON,
            )


if __name__ == "__main__":
    unittest.main()
