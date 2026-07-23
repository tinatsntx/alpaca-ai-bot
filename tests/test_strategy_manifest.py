from __future__ import annotations

import hashlib
import json
from pathlib import Path
import unittest

from alpaca_bot.autonomy_runtime import (
    PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
    load_frozen_strategy_manifest_binding,
)


ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "artifacts" / "research" / "strategy_specification_v1_manifest.json"


def canonical_hash(document: dict[str, object]) -> str:
    payload = json.dumps(
        document,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


class StrategyManifestTests(unittest.TestCase):
    def test_manifest_integrity_and_every_file_binding_match_bytes(self) -> None:
        raw = MANIFEST.read_bytes()
        self.assertEqual(
            PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        document = json.loads(raw)
        integrity = document.pop("integrity")
        self.assertEqual(integrity["specification_sha256"], canonical_hash(document))
        self.assertEqual(
            integrity["content_address"],
            "sha256:" + integrity["specification_sha256"],
        )
        binding = load_frozen_strategy_manifest_binding(repository_root=ROOT)
        self.assertEqual(
            integrity["specification_sha256"],
            binding.specification_sha256,
        )
        self.assertEqual(
            PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            binding.manifest_byte_sha256,
        )

    def test_human_freeze_and_v8_authority_are_exact(self) -> None:
        document = json.loads(MANIFEST.read_text(encoding="utf-8"))
        self.assertEqual("FROZEN_V1", document["specification_status"])
        self.assertEqual("HUMAN_PRE_REGISTERED", document["registration"]["origin"])
        self.assertEqual(
            "FIXED_FRACTIONAL_STOP_RISK",
            document["authority"]["production_position_sizing_method"],
        )
        fixed = document["fixed_parameters"]
        self.assertEqual(30, fixed["bars_and_opening_range"]["opening_range_duration_minutes"])
        self.assertEqual(5, fixed["signal"]["signal_expiry_minutes"])
        self.assertEqual("FORBIDDEN", fixed["candidate_immutability"]["replacement_by_later_bar"])
        self.assertFalse(document["authority"]["paper_order_authorized_by_registration"])
        self.assertEqual("FORBIDDEN", document["authority"]["live_money_execution"])


if __name__ == "__main__":
    unittest.main()
