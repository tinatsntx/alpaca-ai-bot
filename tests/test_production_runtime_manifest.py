from __future__ import annotations

import hashlib
import json
import unittest
from pathlib import Path

from alpaca_bot.autonomy import LIVE_MONEY_AUTHORITY, PAPER_HOST
from alpaca_bot.autonomy_runtime import (
    PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
    PRODUCTION_RUNTIME_V9_FILES,
    PRODUCTION_RUNTIME_V9_MANIFEST,
    load_frozen_strategy_manifest_binding,
    load_production_runtime_v9_binding,
)


ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT.joinpath(*Path(PRODUCTION_RUNTIME_V9_MANIFEST).parts)


def canonical_hash(document: dict[str, object]) -> str:
    payload = json.dumps(
        document,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


class ProductionRuntimeV9ManifestTests(unittest.TestCase):
    def test_manifest_content_address_and_every_runtime_file_match(self) -> None:
        raw = MANIFEST.read_bytes()
        self.assertEqual(
            PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        document = json.loads(raw)
        integrity = document.pop("integrity")
        self.assertEqual(integrity["content_sha256"], canonical_hash(document))
        self.assertEqual(
            integrity["content_address"],
            "sha256:" + integrity["content_sha256"],
        )
        self.assertEqual(
            PRODUCTION_RUNTIME_V9_FILES,
            tuple(row["path"] for row in document["file_bindings"]),
        )
        runtime = load_production_runtime_v9_binding(repository_root=ROOT)
        self.assertEqual(integrity["content_sha256"], runtime.content_sha256)

    def test_loader_cross_binds_strategy_and_preserves_paper_only_authority(self) -> None:
        runtime = load_production_runtime_v9_binding(repository_root=ROOT)
        strategy = load_frozen_strategy_manifest_binding(repository_root=ROOT)
        document = json.loads(MANIFEST.read_text(encoding="utf-8"))

        self.assertEqual(
            strategy.specification_sha256,
            runtime.strategy_specification_sha256,
        )
        self.assertEqual(PAPER_HOST, document["authority"]["paper_endpoint"])
        self.assertEqual(
            LIVE_MONEY_AUTHORITY,
            document["authority"]["live_money_execution"],
        )
        self.assertEqual("NO_TRADE", document["authority"]["adaptive_champion"])
        self.assertEqual("NO_EDGE_CLAIM", document["authority"]["strategy_edge"])
        self.assertFalse(document["private_material"]["credential_values_included"])


if __name__ == "__main__":
    unittest.main()
