from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from tools import build_runtime_source_successor_r36 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR36Tests(unittest.TestCase):
    def test_repository_successor_seals_r35_and_bounded_operator_repair(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-09-02T02:05:04Z",
            reason=(
                "Owner-authorized bounded historical reconstruction, isolated cloud "
                "attribution operator, and truthful nightly relay repair."
            ),
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R35_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(  # type: ignore[index]
            builder.R35_BYTE_SHA256, predecessor["manifest_byte_sha256"]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        self.assertIn(builder.R35_PATH, paths)
        self.assertIn("alpaca_bot/render_worker.py", paths)
        self.assertIn("alpaca_bot/sites_relay.py", paths)
        self.assertIn("ops/cloud_operator/run_once.py", paths)
        self.assertIn("requirements-cloud-operator.lock", paths)
        self.assertIn("tools/backfill_history.py", paths)
        self.assertIn("tools/openai_cloud_operator.py", paths)
        self.assertIn("tests/test_cloud_operator_runner.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r36.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r36.py", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertNotIn(
            "ops/autonomy/windows-release-source-manifest.json", paths
        )
        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])  # type: ignore[index]
        self.assertTrue(contract["historical_reconstruction_backfill_added"])  # type: ignore[index]
        self.assertTrue(contract["historical_reconstruction_backfill_get_only"])  # type: ignore[index]
        self.assertEqual(  # type: ignore[index]
            "HISTORICAL_RECONSTRUCTION_ONLY",
            contract["historical_reconstruction_classification"],
        )
        self.assertTrue(contract["cloud_ai_operator_one_request_max"])  # type: ignore[index]
        self.assertEqual("NONE", contract["cloud_ai_operator_model_authority"])  # type: ignore[index]
        self.assertEqual("NONE", contract["cloud_ai_operator_source_authority"])  # type: ignore[index]
        self.assertEqual("NONE", contract["cloud_ai_operator_order_authority"])  # type: ignore[index]
        self.assertFalse(contract["cloud_ai_operator_auto_apply"])  # type: ignore[index]
        self.assertTrue(  # type: ignore[index]
            contract["nightly_scheduler_research_relay_truth_states_separated"]
        )
        self.assertTrue(contract["render_cloud_operator_cron_added"])  # type: ignore[index]
        self.assertFalse(  # type: ignore[index]
            contract["render_cloud_operator_paper_credentials_present"]
        )
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN",
            successor["authority"]["live_money_execution"],
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R35_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R35_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r35"):
                builder._load_r35(root)

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "R36 not sealed")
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
