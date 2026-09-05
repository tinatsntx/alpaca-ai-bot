from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools import build_runtime_source_successor_r45 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR45Tests(unittest.TestCase):
    def test_repository_successor_seals_r44_and_current_source_closure(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-09-04T14:20:14Z",
            reason=(
                "Owner-authorized additive paper-only Linux current-predecessor "
                "compatibility closure"
            ),
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R44_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(builder.R44_LENGTH, (ROOT / builder.R44_PATH).stat().st_size)
        self.assertEqual(  # type: ignore[index]
            builder.R44_BYTE_SHA256, predecessor["manifest_byte_sha256"]
        )
        self.assertEqual(  # type: ignore[index]
            builder.R44_CONTENT_SHA256, predecessor["content_sha256"]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        intended_paths = {
            "alpaca_bot/autonomy_runtime.py",
            "alpaca_bot/linux_host_contract.py",
            "test_connection.py",
            "tests/test_autonomy_runtime.py",
            "tests/test_build_runtime_source_successor_r45.py",
            "tests/test_linux_systemd_migration.py",
            "tests/test_phase12_autonomy_runtime_r24_dependency_coverage.py",
            "tests/test_phase12_new_module_coverage.py",
            "tests/test_repository_preflight.py",
            "tools/build_runtime_source_successor_r45.py",
            "tools/repository_preflight.py",
            builder.R44_PATH,
        }
        self.assertTrue(intended_paths.issubset(paths))
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertNotIn("ops/autonomy/windows-release-source-manifest.json", paths)

        predecessor_document = builder._load_r44(ROOT)
        for key in (
            "authority",
            "phase12_contract",
            "private_material",
            "verification_scope",
        ):
            self.assertEqual(predecessor_document[key], successor[key])
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN", successor["authority"]["live_money_execution"]
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R44_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R44_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r44"):
                builder._load_r44(root)

    def test_discovery_excludes_only_its_output_and_release_manifest(self) -> None:
        with patch.object(
            builder.closure_builder, "discover_bound_files", return_value=()
        ) as discover:
            builder.discover_bound_files(ROOT)
        excluded = discover.call_args.kwargs["excluded_bound_files"]
        self.assertEqual(
            frozenset(
                {
                    builder.OUTPUT_PATH,
                    "ops/autonomy/windows-release-source-manifest.json",
                }
            ),
            excluded,
        )

    def test_write_refuses_to_overwrite_existing_successor(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.OUTPUT_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes(b"immutable")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "already exists"):
                builder.write_successor(root, {"do_not": "overwrite"})
            self.assertEqual(b"immutable", target.read_bytes())

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "R45 not sealed")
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
