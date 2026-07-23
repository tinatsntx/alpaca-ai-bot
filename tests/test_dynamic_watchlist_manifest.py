from __future__ import annotations

import hashlib
import json
from pathlib import Path
import unittest

from alpaca_bot.autonomy_runtime import (
    PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
    PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
    load_frozen_strategy_manifest_binding,
    load_production_runtime_v9_binding,
)


ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "artifacts" / "research" / "dynamic_catalyst_watchlist_v10_manifest.json"
MANIFEST_BYTE_SHA256 = "890540932b53db5cae11886c67e519cb753ee6709129ba334f8ab4dbc06ff98b"
SPECIFICATION_SHA256 = "375e14854c70f4429be9a233d0e7cacde929c7260b9e7afeb2a90de6c278bce9"
V10_LEDGER_RECORD_SHA256 = "906f50b41bfddcdc3d1956985ef6e854b675778a7c69c5bb3b603740a15244f3"


def canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


class DynamicWatchlistManifestTests(unittest.TestCase):
    def setUp(self) -> None:
        self.document = json.loads(MANIFEST.read_text(encoding="utf-8"))

    def test_manifest_has_expected_registered_identity_and_no_authority(self) -> None:
        self.assertEqual("LIQUID_CATALYST_GAPUP_ORB30_LONG_V1", self.document["strategy_id"])
        self.assertEqual("PREMARKET_LIQUID_CATALYST_WATCHLIST_V1", self.document["selection_policy_id"])
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", self.document["entry_parent"])
        self.assertEqual("HUMAN_PRE_REGISTERED", self.document["registration"]["approval_origin"])
        self.assertEqual("SHADOW_ONLY", self.document["authority"])
        self.assertEqual("DISABLED", self.document["execution_authority"]["individual_stock_paper_orders"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", self.document["preserved_baseline"]["live_money"])

    def test_specification_hash_excludes_only_integrity(self) -> None:
        material = dict(self.document)
        material.pop("integrity")
        self.assertEqual(SPECIFICATION_SHA256, hashlib.sha256(canonical(material)).hexdigest())
        self.assertEqual(SPECIFICATION_SHA256, self.document["integrity"]["specification_sha256"])

    def test_content_addressed_manifest_is_byte_identical(self) -> None:
        content_addressed = MANIFEST.with_name(
            f"dynamic_catalyst_watchlist_v10_manifest-{MANIFEST_BYTE_SHA256}.json"
        )
        self.assertEqual(MANIFEST.read_bytes(), content_addressed.read_bytes())
        self.assertEqual(MANIFEST_BYTE_SHA256, hashlib.sha256(content_addressed.read_bytes()).hexdigest())

    def test_every_bound_source_and_document_matches(self) -> None:
        for binding in (*self.document["source_bindings"], *self.document["document_bindings"]):
            with self.subTest(path=binding["path"]):
                raw = (ROOT / binding["path"]).read_bytes()
                self.assertEqual(binding["sha256"], hashlib.sha256(raw).hexdigest())

    def test_lifetime_global_ledger_is_canonical_and_hash_chained(self) -> None:
        path = ROOT / "artifacts" / "research" / "strategy_experiment_ledger.jsonl"
        previous = None
        records = []
        for sequence, line in enumerate(path.read_bytes().splitlines(keepends=True), start=1):
            record = json.loads(line)
            self.assertEqual(line, canonical(record) + b"\n")
            self.assertEqual(f"strategy_experiment_record_{sequence:06d}", record["record_id"])
            self.assertEqual(previous, record["previous_record_sha256"])
            material = dict(record)
            observed = material.pop("record_sha256")
            self.assertEqual(observed, hashlib.sha256(canonical(material)).hexdigest())
            previous = observed
            records.append(record)
        v10_records = [
            record
            for record in records
            if record.get("record_sha256") == V10_LEDGER_RECORD_SHA256
        ]
        self.assertEqual(1, len(v10_records))
        v10 = v10_records[0]
        self.assertEqual("LIQUID_CATALYST_GAPUP_ORB30_LONG_V1", v10["trial_id"])
        self.assertEqual("NOT_EVALUATED", v10["result_status"])
        self.assertEqual(MANIFEST_BYTE_SHA256, v10["manifest_byte_sha256"])
        self.assertEqual(SPECIFICATION_SHA256, v10["specification_sha256"])

    def test_entitlement_is_iex_only_and_promotion_ineligible(self) -> None:
        plan = self.document["data_plan"]
        self.assertEqual("IEX", plan["real_time_equity_feed"])
        self.assertEqual("IEX_ONLY", plan["scanner_data_status"])
        self.assertEqual("INELIGIBLE_DATA_COVERAGE", plan["promotion_eligibility"])

    def test_dynamic_lane_has_no_sizing_promotion_or_github_authority(self) -> None:
        governance = self.document["operational_governance"]
        execution = self.document["execution_authority"]
        self.assertEqual(
            "EXISTING_PERCENT_EQUITY_AND_PORTFOLIO_HEAT_CONTROLS_ONLY",
            governance["production_sizing_authority"],
        )
        self.assertEqual(
            "NONE_SHADOW_COUNTERFACTUAL_ONLY",
            execution["dynamic_stock_sizing_authority"],
        )
        self.assertEqual(
            "REQUIRED_NOT_PRESENT",
            execution["signed_individual_stock_promotion_receipt"],
        )
        self.assertFalse(execution["automatic_promotion"])
        self.assertEqual("NONE", execution["runtime_github_authority"])

    def test_private_material_is_explicitly_excluded(self) -> None:
        private = self.document["private_material"]
        self.assertFalse(private["credential_values_included"])
        self.assertFalse(private["private_files_read_or_hashed_for_manifest"])
        self.assertEqual({".env", "x application.txt"}, set(private["excluded_paths"]))

    def test_sealed_v1_and_v9_sources_still_match_their_manifests(self) -> None:
        v1_path = (
            ROOT
            / "artifacts"
            / "research"
            / "strategy_specification_v1_manifest.json"
        )
        v9_path = (
            ROOT
            / "artifacts"
            / "baselines"
            / "production_paper_runtime_v9_manifest.json"
        )
        self.assertEqual(
            PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            hashlib.sha256(v1_path.read_bytes()).hexdigest(),
        )
        self.assertEqual(
            PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            hashlib.sha256(v9_path.read_bytes()).hexdigest(),
        )
        load_frozen_strategy_manifest_binding(repository_root=ROOT)
        load_production_runtime_v9_binding(repository_root=ROOT)


if __name__ == "__main__":
    unittest.main()
