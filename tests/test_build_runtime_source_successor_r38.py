from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from tools import build_runtime_source_successor_r38 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR38Tests(unittest.TestCase):
    def test_repository_successor_seals_r37_and_history_only_ci_repair(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-09-02T15:00:00Z",
            reason="Owner-authorized historical fixture checkout proof.",
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R37_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(builder.R37_LENGTH, (ROOT / builder.R37_PATH).stat().st_size)
        self.assertEqual(  # type: ignore[index]
            builder.R37_BYTE_SHA256, predecessor["manifest_byte_sha256"]
        )
        self.assertEqual(  # type: ignore[index]
            builder.R37_CONTENT_SHA256, predecessor["content_sha256"]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        self.assertIn(builder.R37_PATH, paths)
        self.assertIn(".github/workflows/ci.yml", paths)
        self.assertIn("requirements-cloud-operator.lock", paths)
        self.assertIn("ops/cloud_operator/__init__.py", paths)
        self.assertIn("ops/cloud_operator/run_once.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r38.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r38.py", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertNotIn(
            "ops/autonomy/windows-release-source-manifest.json", paths
        )

        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])  # type: ignore[index]
        self.assertTrue(  # type: ignore[index]
            contract["historical_r36_fixture_full_history_checkout"]
        )
        predecessor_document = builder._load_r37(ROOT)
        self.assertEqual(predecessor_document["authority"], successor["authority"])
        self.assertEqual(
            predecessor_document["private_material"], successor["private_material"]
        )
        self.assertEqual(
            predecessor_document["verification_scope"],
            successor["verification_scope"],
        )
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN", successor["authority"]["live_money_execution"]
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R37_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R37_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r37"):
                builder._load_r37(root)

    def test_builder_rejects_shallow_or_missing_history_proof(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            workflow = root / ".github" / "workflows" / "ci.yml"
            workflow.parent.mkdir(parents=True)
            workflow.write_text(
                "  offline-verification:\n"
                "    steps:\n"
                "      - uses: actions/checkout@pinned\n"
                "        with:\n"
                "          persist-credentials: false\n"
                "      - uses: actions/setup-python@pinned\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(
                builder.SuccessorBuildError, "full Git history"
            ):
                builder.validate_historical_fixture_checkout(root)

    def test_checked_in_workflow_proves_full_history_only_for_offline_job(self) -> None:
        builder.validate_historical_fixture_checkout(ROOT)

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "R38 not sealed")
    def test_checked_in_successor_has_canonical_integrity(self) -> None:
        raw = (ROOT / builder.OUTPUT_PATH).read_bytes()
        document = json.loads(raw.decode("utf-8"))
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(
            builder.closure_builder._content_bytes(material)
        ).hexdigest()
        self.assertEqual(document["integrity"]["content_sha256"], digest)


if __name__ == "__main__":
    unittest.main()
