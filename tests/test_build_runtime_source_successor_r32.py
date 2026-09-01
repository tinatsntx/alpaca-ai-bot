from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from tools import build_runtime_source_successor_r32 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR32Tests(unittest.TestCase):
    def test_repository_successor_seals_r31_and_child_reaping_fix(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-08-31T23:59:00Z",
            reason="Owner-authorized Render child-reaping race fix.",
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R31_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(  # type: ignore[index]
            builder.R31_BYTE_SHA256, predecessor["manifest_byte_sha256"]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        self.assertIn(builder.R31_PATH, paths)
        self.assertIn("alpaca_bot/meta_dataset.py", paths)
        self.assertIn("tests/test_meta_dataset.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r32.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r32.py", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])  # type: ignore[index]
        self.assertTrue(  # type: ignore[index]
            contract["render_meta_dataset_child_reaping_race_fixed"]
        )
        self.assertTrue(  # type: ignore[index]
            contract["render_meta_dataset_child_waitpid_single_reap"]
        )
        self.assertFalse(  # type: ignore[index]
            contract["render_meta_dataset_child_reaping_execution_authority_added"]
        )
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN",
            successor["authority"]["live_money_execution"],
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R31_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R31_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r31"):
                builder._load_r31(root)

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "R32 not sealed")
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
