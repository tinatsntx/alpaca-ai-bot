from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from tools import build_runtime_source_successor_r35 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR35Tests(unittest.TestCase):
    def test_repository_successor_seals_r34_and_runtime_reproof_fix(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-09-01T15:00:00Z",
            reason="Owner-authorized runtime entry-authority reproof fix.",
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R34_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(  # type: ignore[index]
            builder.R34_BYTE_SHA256, predecessor["manifest_byte_sha256"]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        self.assertIn(builder.R34_PATH, paths)
        self.assertIn("alpaca_bot/autonomy_runtime.py", paths)
        self.assertIn("alpaca_bot/autonomy_service.py", paths)
        self.assertIn("tests/test_autonomy_runtime.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r35.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r35.py", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])  # type: ignore[index]
        self.assertTrue(  # type: ignore[index]
            contract["runtime_entry_authority_reproof_before_entry_stack"]
        )
        self.assertFalse(contract["runtime_entry_authority_ttl_changed"])  # type: ignore[index]
        self.assertFalse(  # type: ignore[index]
            contract["runtime_entry_authority_cleanup_path_changed"]
        )
        self.assertFalse(  # type: ignore[index]
            contract["runtime_entry_authority_live_money_added"]
        )
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN",
            successor["authority"]["live_money_execution"],
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R34_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R34_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r34"):
                builder._load_r34(root)

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "R35 not sealed")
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
