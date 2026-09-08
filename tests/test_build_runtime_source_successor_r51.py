from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools import build_runtime_source_successor_r51 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR51Tests(unittest.TestCase):
    def test_repository_successor_seals_r50_and_current_closure(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-09-08T16:00:00Z",
            reason="Owner-authorized final tests-only coverage closure",
        )
        self.assertEqual(
            "strategy-v1-runtime-v9-source-amendment-v51",
            successor["schema_version"],
        )
        self.assertEqual(
            "strategy-v1-runtime-v9-source-amendment-20260908-r51",
            successor["manifest_id"],
        )
        self.assertEqual(
            "HUMAN_AUTHORIZED_TESTS_ONLY_COVERAGE_CLOSURE",
            successor["approval_origin"],
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R50_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(builder.R50_LENGTH, (ROOT / builder.R50_PATH).stat().st_size)
        self.assertEqual(  # type: ignore[index]
            builder.R50_BYTE_SHA256, predecessor["manifest_byte_sha256"]
        )
        self.assertEqual(  # type: ignore[index]
            builder.R50_CONTENT_SHA256, predecessor["content_sha256"]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        intended_paths = {
            "alpaca_bot/autonomy_runtime.py",
            "alpaca_bot/linux_host_contract.py",
            "test_connection.py",
            "tests/test_autonomy_runtime.py",
            "tests/test_autonomy_runtime_coverage_r36_a.py",
            "tests/test_autonomy_runtime_historical_r44_r49.py",
            "tests/test_build_runtime_source_successor_r51.py",
            "tests/test_linux_systemd_migration.py",
            "tests/test_phase12_autonomy_runtime_r24_dependency_coverage.py",
            "tests/test_repository_preflight.py",
            "tools/build_runtime_source_successor_r51.py",
            "tools/repository_preflight.py",
            builder.R50_PATH,
        }
        self.assertTrue(intended_paths.issubset(paths))
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertNotIn("ops/autonomy/windows-release-source-manifest.json", paths)

        predecessor_document = builder._load_r50(ROOT)
        for key in (
            "authority",
            "phase12_contract",
            "private_material",
            "verification_scope",
        ):
            self.assertEqual(predecessor_document[key], successor[key])
        self.assertTrue(successor["authority"]["paper_only"])  # type: ignore[index]
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN",
            successor["authority"]["live_money_execution"],
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R50_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R50_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r50"):
                builder._load_r50(root)

    def test_discovery_excludes_only_its_output_and_release_manifest(self) -> None:
        with patch.object(
            builder.closure_builder, "discover_bound_files", return_value=()
        ) as discover:
            builder.discover_bound_files(ROOT)
        self.assertEqual(
            frozenset(
                {
                    builder.OUTPUT_PATH,
                    "ops/autonomy/windows-release-source-manifest.json",
                }
            ),
            discover.call_args.kwargs["excluded_bound_files"],
        )

    def test_write_refuses_to_overwrite_existing_successor(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.OUTPUT_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes(b"immutable")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "already exists"):
                builder.write_successor(root, {"do_not": "overwrite"})

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "R51 not sealed")
    def test_checked_in_successor_has_canonical_integrity(self) -> None:
        raw = (ROOT / builder.OUTPUT_PATH).read_bytes()
        document = json.loads(raw.decode("utf-8"))
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(
            builder.closure_builder._content_bytes(material)
        ).hexdigest()
        self.assertEqual(document["integrity"]["content_sha256"], digest)
        self.assertEqual(builder.closure_builder._canonical(document), raw)


if __name__ == "__main__":
    unittest.main()
