from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from tools import build_runtime_source_successor_r30 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR30Tests(unittest.TestCase):
    def test_repository_successor_seals_r29_and_current_closure(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-08-31T12:00:00Z",
            reason=(
                "Owner-authorized additive paper-only Render 2 GiB nightly-research "
                "capacity upgrade."
            ),
        )
        self.assertEqual(
            builder.R29_PATH,
            successor["immutable_predecessor"]["path"],  # type: ignore[index]
        )
        self.assertEqual(
            builder.R29_BYTE_SHA256,
            successor["immutable_predecessor"]["manifest_byte_sha256"],  # type: ignore[index]
        )
        self.assertEqual(
            builder.R29_CONTENT_SHA256,
            successor["immutable_predecessor"]["content_sha256"],  # type: ignore[index]
        )
        rows = successor["bound_files"]
        self.assertIsInstance(rows, list)
        paths = [row["path"] for row in rows]  # type: ignore[index]
        self.assertIn(builder.R29_PATH, paths)
        self.assertIn("alpaca_bot/autonomy_runtime.py", paths)
        self.assertIn("alpaca_bot/autonomy_service.py", paths)
        self.assertIn("alpaca_bot/automated_research.py", paths)
        self.assertIn("alpaca_bot/meta_dataset.py", paths)
        self.assertIn("alpaca_bot/render_research_capacity.py", paths)
        self.assertIn("alpaca_bot/research_worker.py", paths)
        self.assertIn("alpaca_bot/sites_relay.py", paths)
        self.assertIn("render.yaml", paths)
        self.assertIn("tests/test_autonomy_service.py", paths)
        self.assertIn("tests/test_sites_relay.py", paths)
        self.assertIn("tools/build_runtime_source_successor_r30.py", paths)
        self.assertIn("tests/test_build_runtime_source_successor_r30.py", paths)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        contract = successor["phase12_contract"]
        self.assertTrue(contract["paper_only"])  # type: ignore[index]
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN",
            successor["authority"]["live_money_execution"],  # type: ignore[index]
        )
        self.assertTrue(  # type: ignore[index]
            contract["render_nightly_research_capacity_upgrade_authorized"]
        )
        self.assertEqual(  # type: ignore[index]
            builder.RENDER_NIGHTLY_MINIMUM_MEMORY_BYTES,
            contract["render_nightly_research_minimum_memory_bytes"],
        )
        self.assertTrue(  # type: ignore[index]
            contract["render_nightly_research_requires_kernel_proved_memory_limit"]
        )
        self.assertTrue(  # type: ignore[index]
            contract["render_nightly_research_insufficient_memory_metadata_only"]
        )
        self.assertFalse(  # type: ignore[index]
            contract["render_nightly_research_execution_authority_added"]
        )
        self.assertFalse(contract["risk_policy_changed"])  # type: ignore[index]
        self.assertFalse(contract["strategy_parameters_changed"])  # type: ignore[index]
        self.assertFalse(  # type: ignore[index]
            contract["production_symbol_universe_changed"]
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = ROOT / builder.R29_PATH
            target = root / builder.R29_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes(source.read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r29"):
                builder._load_r29(root)

    @unittest.skipUnless(
        (ROOT / builder.OUTPUT_PATH).is_file(),
        "R30 successor artifact is sealed only after all functional bytes are final",
    )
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
