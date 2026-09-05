from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools import build_runtime_source_successor_r40 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR40Tests(unittest.TestCase):
    def test_repository_successor_seals_r39_and_current_source_closure(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-09-03T12:00:00Z",
            reason="Owner-authorized nightly AI, growth, and governance closure.",
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R39_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(builder.R39_LENGTH, (ROOT / builder.R39_PATH).stat().st_size)
        self.assertEqual(  # type: ignore[index]
            builder.R39_BYTE_SHA256, predecessor["manifest_byte_sha256"]
        )
        self.assertEqual(  # type: ignore[index]
            builder.R39_CONTENT_SHA256, predecessor["content_sha256"]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        self.assertIn("alpaca_bot/autonomy_progression.py", paths)
        self.assertIn("alpaca_bot/governed_improvement.py", paths)
        self.assertIn("alpaca_bot/strategy_lab.py", paths)
        self.assertIn("alpaca_bot/sites_relay.py", paths)
        self.assertIn("ops/cloud_operator/run_once.py", paths)
        self.assertIn("tests/test_autonomy_progression.py", paths)
        self.assertIn("tests/test_governed_improvement.py", paths)
        self.assertIn("tests/test_strategy_lab.py", paths)
        self.assertIn("tests/test_cloud_operator_runner.py", paths)
        self.assertIn("tools/openai_cloud_operator.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r40.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r40.py", paths)
        self.assertIn(builder.R39_PATH, paths)
        self.assertIn(".github/workflows/ci.yml", paths)
        self.assertIn("requirements-cloud-operator.lock", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertNotIn("ops/autonomy/windows-release-source-manifest.json", paths)

        predecessor_document = builder._load_r39(ROOT)
        self.assertEqual(predecessor_document["authority"], successor["authority"])
        self.assertEqual(
            predecessor_document["phase12_contract"], successor["phase12_contract"]
        )
        self.assertEqual(
            predecessor_document["private_material"], successor["private_material"]
        )
        self.assertEqual(
            predecessor_document["verification_scope"], successor["verification_scope"]
        )
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN", successor["authority"]["live_money_execution"]
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R39_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R39_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r39"):
                builder._load_r39(root)

    def test_discovery_excludes_its_output_and_release_manifest(self) -> None:
        with patch.object(
            builder.closure_builder, "discover_bound_files", return_value=()
        ) as discover:
            builder.discover_bound_files(ROOT)
        excluded = discover.call_args.kwargs["excluded_bound_files"]
        self.assertEqual(
            frozenset(
                {
                    builder.OUTPUT_PATH,
                    "ops/autonomy/windows-release-source-manifest.json",
                }
            ),
            excluded,
        )

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "R40 not sealed")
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
