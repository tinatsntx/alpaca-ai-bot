from __future__ import annotations

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from alpaca_bot.autonomy_runtime import (
    PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256,
    PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256,
    PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256,
    REGISTERED_V1R2_MANIFEST,
    STRATEGY_EXPERIMENT_LEDGER,
    TrustedRuntimeError,
    _verify_registered_v1r2_ledger,
    load_registered_v1r2_manifest_binding,
)


ROOT = Path(__file__).resolve().parents[1]


def _canonical_sha256(document: dict[str, object]) -> str:
    return hashlib.sha256(
        json.dumps(
            document,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()


class RegisteredV1R2ManifestTests(unittest.TestCase):
    def test_manifest_is_content_addressed_and_runtime_verified(self) -> None:
        path = ROOT / REGISTERED_V1R2_MANIFEST
        raw = path.read_bytes()
        document = json.loads(raw)
        material = {key: value for key, value in document.items() if key != "integrity"}

        self.assertEqual(
            PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256,
            hashlib.sha256(raw).hexdigest(),
        )
        self.assertEqual(
            PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256,
            _canonical_sha256(material),
        )
        self.assertEqual(
            f"sha256:{PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256}",
            document["integrity"]["content_address"],
        )
        binding = load_registered_v1r2_manifest_binding(repository_root=ROOT)
        self.assertEqual(
            PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256,
            binding.specification_sha256,
        )
        self.assertEqual(
            PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256,
            binding.manifest_byte_sha256,
        )

    def test_manifest_records_exact_trial_and_no_edge_boundaries(self) -> None:
        document = json.loads((ROOT / REGISTERED_V1R2_MANIFEST).read_bytes())

        self.assertEqual("REGISTERED_V1R2", document["strategy_version"])
        self.assertEqual(
            ["SPY", "QQQ", "IWM", "DIA"],
            document["fixed_parameters"]["universe"]["symbols"],
        )
        self.assertEqual("IEX", document["data_feed_assumptions"]["feed"])
        self.assertEqual(
            "1.10",
            document["fixed_parameters"]["entry"]["minimum_relative_volume"],
        )
        self.assertEqual(
            ["risk_on", "range_bound"],
            document["fixed_parameters"]["entry"]["eligible_regimes"],
        )
        self.assertEqual("NO_EDGE_CLAIM", document["edge_status"])
        self.assertEqual(
            "DISABLED_RESEARCH_ONLY",
            document["authority"]["swing_execution_authority"],
        )
        self.assertEqual(
            "FORBIDDEN",
            document["authority"]["live_money_execution"],
        )
        self.assertTrue(
            document["registration"]["calibration_evidence_used_to_select_parameters"]
        )
        self.assertEqual(
            "NON_INDEPENDENT_PARAMETER_SELECTION_EVIDENCE",
            document["registration"]["calibration_evidence_classification"],
        )

    def test_lifetime_ledger_chain_preregisters_v1r2(self) -> None:
        ledger = ROOT / "artifacts" / "research" / "strategy_experiment_ledger.jsonl"
        records = [
            json.loads(line)
            for line in ledger.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        previous: str | None = None
        for record in records:
            self.assertEqual(previous, record["previous_record_sha256"])
            claimed = record["record_sha256"]
            material = {
                key: value for key, value in record.items() if key != "record_sha256"
            }
            self.assertEqual(claimed, _canonical_sha256(material))
            previous = claimed

        registered = records[-1]
        self.assertEqual("ORB_30M_EXPIRY_5M_V1R2", registered["trial_id"])
        self.assertEqual("TRIAL_REGISTERED", registered["record_type"])
        self.assertEqual("NOT_EVALUATED", registered["result_status"])
        self.assertEqual(
            PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256,
            registered["specification_sha256"],
        )
        self.assertEqual(
            PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256,
            registered["manifest_byte_sha256"],
        )
        self.assertEqual(
            PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256,
            registered["record_sha256"],
        )

    def test_runtime_rejects_missing_or_resealed_v1r2_ledger(self) -> None:
        source = ROOT / STRATEGY_EXPERIMENT_LEDGER
        with TemporaryDirectory() as temporary:
            copied_root = Path(temporary)
            with self.assertRaisesRegex(
                TrustedRuntimeError,
                "ledger",
            ):
                _verify_registered_v1r2_ledger(repository_root=copied_root)

            target = copied_root / STRATEGY_EXPERIMENT_LEDGER
            target.parent.mkdir(parents=True)
            records = [
                json.loads(line)
                for line in source.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            records[-1]["trial_id"] = "RESEALED_UNREGISTERED_TRIAL"
            material = {
                key: value
                for key, value in records[-1].items()
                if key != "record_sha256"
            }
            records[-1]["record_sha256"] = _canonical_sha256(material)
            target.write_text(
                "".join(
                    json.dumps(
                        record,
                        sort_keys=True,
                        separators=(",", ":"),
                        ensure_ascii=False,
                    )
                    + "\n"
                    for record in records
                ),
                encoding="utf-8",
                newline="\n",
            )
            with self.assertRaisesRegex(
                TrustedRuntimeError,
                "registered V1R2 ledger",
            ):
                _verify_registered_v1r2_ledger(repository_root=copied_root)


if __name__ == "__main__":
    unittest.main()
