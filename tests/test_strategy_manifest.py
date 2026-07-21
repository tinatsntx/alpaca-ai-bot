from __future__ import annotations

import hashlib
import json
from pathlib import Path
import unittest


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
        document = json.loads(MANIFEST.read_text(encoding="utf-8"))
        integrity = document.pop("integrity")
        self.assertEqual(integrity["specification_sha256"], canonical_hash(document))
        self.assertEqual(
            integrity["content_address"],
            "sha256:" + integrity["specification_sha256"],
        )
        paths: list[str] = []
        for section in (
            "document_bindings",
            "source_bindings",
            "test_and_fixture_bindings",
        ):
            for row in document[section]:
                path = ROOT / row["path"]
                payload = path.read_bytes()
                paths.append(row["path"])
                self.assertEqual(row["length_bytes"], len(payload), row["path"])
                self.assertEqual(
                    row["sha256"], hashlib.sha256(payload).hexdigest(), row["path"]
                )
        self.assertEqual(len(paths), len(set(paths)))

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
