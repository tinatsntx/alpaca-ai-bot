from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from tools import build_runtime_source_successor_r27 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR27Tests(unittest.TestCase):
    def test_repository_successor_seals_r26_and_current_closure(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-08-28T17:00:00Z",
            reason="Owner-authorized bounded Render engine-failure recovery repair.",
        )
        self.assertEqual(
            builder.R26_PATH,
            successor["immutable_predecessor"]["path"],  # type: ignore[index]
        )
        rows = successor["bound_files"]
        self.assertIsInstance(rows, list)
        paths = [row["path"] for row in rows]  # type: ignore[index]
        self.assertIn(builder.R26_PATH, paths)
        self.assertIn("alpaca_bot/autonomy_runtime.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r27.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r27.py", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])  # type: ignore[index]
        self.assertTrue(contract["render_engine_failure_recovery_added"])  # type: ignore[index]
        self.assertEqual(  # type: ignore[index]
            "AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED",
            contract["render_engine_failure_recovery_source_reason"],
        )
        self.assertTrue(  # type: ignore[index]
            contract["render_engine_failure_recovery_requires_get_only_flat_truth"]
        )
        self.assertFalse(contract["render_engine_failure_recovery_direct_rearm"])  # type: ignore[index]
        self.assertFalse(  # type: ignore[index]
            contract["render_engine_failure_recovery_broker_mutation_authority_added"]
        )
        self.assertFalse(  # type: ignore[index]
            contract["historical_private_broker_identifiers_migrated"]
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = ROOT / builder.R26_PATH
            target = root / builder.R26_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes(source.read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r26"):
                builder._load_r26(root)

    def test_checked_in_successor_has_canonical_integrity(self) -> None:
        path = ROOT / builder.OUTPUT_PATH
        raw = path.read_bytes()
        document = json.loads(raw.decode("utf-8"))
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(
            builder.closure_builder._content_bytes(material)
        ).hexdigest()
        self.assertEqual(document["integrity"]["content_sha256"], digest)


if __name__ == "__main__":
    unittest.main()
