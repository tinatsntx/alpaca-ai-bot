from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from tools import build_runtime_source_successor_r28 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR28Tests(unittest.TestCase):
    def test_repository_successor_seals_r27_and_current_closure(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-08-28T17:30:00Z",
            reason="Owner-authorized bounded Render shutdown no-exposure reconciliation repair.",
        )
        self.assertEqual(
            builder.R27_PATH,
            successor["immutable_predecessor"]["path"],  # type: ignore[index]
        )
        self.assertEqual(
            builder.R27_BYTE_SHA256,
            successor["immutable_predecessor"]["manifest_byte_sha256"],  # type: ignore[index]
        )
        self.assertEqual(
            builder.R27_CONTENT_SHA256,
            successor["immutable_predecessor"]["content_sha256"],  # type: ignore[index]
        )
        rows = successor["bound_files"]
        self.assertIsInstance(rows, list)
        paths = [row["path"] for row in rows]  # type: ignore[index]
        self.assertIn(builder.R27_PATH, paths)
        self.assertIn("alpaca_bot/autonomy_runtime.py", paths)
        self.assertIn("alpaca_bot/render_shutdown.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r28.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r28.py", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])  # type: ignore[index]
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN",
            successor["authority"]["live_money_execution"],  # type: ignore[index]
        )
        self.assertTrue(  # type: ignore[index]
            contract["render_shutdown_no_exposure_reconciliation_added"]
        )
        self.assertTrue(contract["render_shutdown_no_exposure_watchdog_only"])  # type: ignore[index]
        self.assertTrue(  # type: ignore[index]
            contract["render_shutdown_no_exposure_requires_get_only_flat_truth"]
        )
        self.assertTrue(  # type: ignore[index]
            contract["render_shutdown_no_exposure_requires_exact_blocked_session_receipt"]
        )
        self.assertTrue(contract["render_shutdown_no_exposure_zero_order_mutation"])  # type: ignore[index]
        self.assertTrue(contract["render_shutdown_no_exposure_separate_resolver"])  # type: ignore[index]
        self.assertTrue(  # type: ignore[index]
            contract["render_shutdown_no_exposure_preserves_future_due_work"]
        )
        self.assertFalse(contract["render_shutdown_no_exposure_direct_rearm"])  # type: ignore[index]
        self.assertFalse(  # type: ignore[index]
            contract["render_shutdown_no_exposure_execution_authority_added"]
        )
        self.assertFalse(contract["risk_policy_changed"])  # type: ignore[index]
        self.assertFalse(contract["strategy_parameters_changed"])  # type: ignore[index]
        self.assertFalse(  # type: ignore[index]
            contract["production_symbol_universe_changed"]
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = ROOT / builder.R27_PATH
            target = root / builder.R27_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes(source.read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r27"):
                builder._load_r27(root)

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
