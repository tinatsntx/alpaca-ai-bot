from __future__ import annotations

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import zipfile


ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "artifacts" / "baselines" / "paper_execution_validated_20260721.json"
ARCHIVE = ROOT / "artifacts" / "baselines" / "paper_execution_validated_20260721_source.zip"
ARCHIVE_METADATA = (
    ROOT
    / "artifacts"
    / "baselines"
    / "paper_execution_validated_20260721_source_archive.json"
)
MANIFEST_ERRATA = (
    ROOT
    / "artifacts"
    / "baselines"
    / "paper_execution_validated_20260721_manifest_errata.json"
)
PRIVATE_PATHS = {".env", "x application.txt"}


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class BaselinePreservationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
        cls.archive_metadata = json.loads(ARCHIVE_METADATA.read_text(encoding="utf-8"))
        cls.manifest_errata = json.loads(MANIFEST_ERRATA.read_text(encoding="utf-8"))
        cls.records = sorted(
            (
                record
                for category in cls.manifest["files"].values()
                for record in category
            ),
            key=lambda record: record["path"].casefold(),
        )

    def test_manifest_content_address_is_reproducible(self) -> None:
        material = b"".join(
            record["path"].encode("utf-8")
            + b"\0"
            + record["sha256"].encode("ascii")
            + b"\n"
            for record in self.records
        )
        self.assertEqual(53, len(self.records))
        self.assertEqual(
            self.manifest["content_address"]["sha256"],
            _sha256(material),
        )
        self.assertEqual(
            self.manifest["content_address"]["sha256"],
            self.manifest_errata["sealed_content_set_sha256"],
        )
        self.assertFalse(self.manifest_errata["sealed_file_records_changed"])

    def test_secret_free_archive_exactly_matches_sealed_manifest(self) -> None:
        expected = {record["path"]: record for record in self.records}
        if not ARCHIVE.exists():
            self.assertEqual(
                "artifacts/baselines/paper_execution_validated_20260721_source.zip",
                self.archive_metadata["archive_path"],
            )
            return
        with zipfile.ZipFile(ARCHIVE) as archive:
            names = archive.namelist()
            self.assertEqual(len(names), len(set(names)))
            self.assertEqual(set(expected), set(names))
            self.assertTrue(PRIVATE_PATHS.isdisjoint(names))
            for path, record in expected.items():
                payload = archive.read(path)
                self.assertEqual(record["length_bytes"], len(payload), path)
                self.assertEqual(record["sha256"], _sha256(payload), path)

    def test_archive_metadata_is_reproducible_and_private_free(self) -> None:
        metadata = self.archive_metadata
        self.assertEqual(len(self.records), metadata["archive_entries"])
        self.assertGreater(metadata["archive_length_bytes"], 0)
        self.assertRegex(metadata["archive_sha256"], r"^[0-9a-f]{64}$")
        self.assertEqual(
            self.manifest["content_address"]["sha256"],
            metadata["sealed_content_set_sha256"],
        )
        self.assertEqual(
            self.manifest_errata["source_manifest_sha256"],
            metadata["source_manifest_sha256"],
        )
        self.assertEqual(
            self.manifest_errata["current_sanitized_manifest_sha256"],
            _sha256(MANIFEST.read_bytes()),
        )
        self.assertFalse(metadata["private_files_included"])
        self.assertEqual(PRIVATE_PATHS, set(metadata["excluded_private_paths"]))

        if ARCHIVE.exists():
            payload = ARCHIVE.read_bytes()
            self.assertEqual(len(payload), metadata["archive_length_bytes"])
            self.assertEqual(_sha256(payload), metadata["archive_sha256"])

    def test_tracked_metadata_contract_survives_absent_local_archive(self) -> None:
        with TemporaryDirectory() as temporary:
            absent_archive = Path(temporary) / ARCHIVE.name
            self.assertFalse(absent_archive.exists())
            self.assertEqual(len(self.records), self.archive_metadata["archive_entries"])
            self.assertEqual(
                self.manifest["content_address"]["sha256"],
                self.archive_metadata["sealed_content_set_sha256"],
            )
            self.assertFalse(self.archive_metadata["private_files_included"])

    def test_validation_identity_and_execution_boundaries_are_pinned(self) -> None:
        validated = self.manifest["validated_execution"]
        self.assertEqual(
            "pval_20260721T135314Z_09802ddd8d06",
            validated["validation_run_id"],
        )
        self.assertEqual("OPERATIONAL", validated["paper_execution_infrastructure"])
        self.assertEqual("VALIDATED", validated["paper_execution_path"])
        self.assertEqual("NO_TRADE", validated["adaptive_champion"])
        self.assertFalse(validated["strategy_edge_validated"])
        self.assertEqual("FORBIDDEN", validated["live_money_execution"])
        self.assertTrue(validated["flat"])
        self.assertEqual(0, validated["broker_positions"])
        self.assertEqual(0, validated["broker_open_orders"])
        self.assertEqual(0, validated["unresolved_intents"])
        self.assertFalse(self.manifest["version_control"]["git_repository"])
        self.assertIsNone(self.manifest["version_control"]["commit"])


if __name__ == "__main__":
    unittest.main()
