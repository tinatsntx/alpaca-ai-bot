from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from tools import build_runtime_source_successor_r26 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR26Tests(unittest.TestCase):
    def test_repository_successor_seals_r25_and_current_closure(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-08-28T16:30:00Z",
            reason="Owner-authorized bounded Render same-day session recovery repair.",
        )
        self.assertEqual(
            builder.R25_PATH,
            successor["immutable_predecessor"]["path"],  # type: ignore[index]
        )
        rows = successor["bound_files"]
        self.assertIsInstance(rows, list)
        paths = [row["path"] for row in rows]  # type: ignore[index]
        self.assertIn(builder.R25_PATH, paths)
        self.assertIn("alpaca_bot/render_worker.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r26.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r26.py", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])  # type: ignore[index]
        self.assertTrue(  # type: ignore[index]
            contract["render_watchdog_continuous_session_timeout_aligned"]
        )
        self.assertEqual(240, contract["render_watchdog_timeout_previous_seconds"])  # type: ignore[index]
        self.assertEqual(27_000, contract["render_watchdog_timeout_seconds"])  # type: ignore[index]
        self.assertFalse(  # type: ignore[index]
            contract["historical_private_broker_identifiers_migrated"]
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = ROOT / builder.R25_PATH
            target = root / builder.R25_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes(source.read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r25"):
                builder._load_r25(root)

    def test_checked_in_successor_has_canonical_integrity(self) -> None:
        path = ROOT / builder.OUTPUT_PATH
        raw = path.read_bytes()
        document = json.loads(raw.decode("utf-8"))
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(builder.closure_builder._content_bytes(material)).hexdigest()
        self.assertEqual(document["integrity"]["content_sha256"], digest)


if __name__ == "__main__":
    unittest.main()
