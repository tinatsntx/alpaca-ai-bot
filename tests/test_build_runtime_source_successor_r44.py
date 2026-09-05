from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools import build_runtime_source_successor_r44 as builder


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR44Tests(unittest.TestCase):
    def test_repository_successor_seals_r43_and_current_source_closure(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-09-04T12:00:00Z",
            reason=(
                "Owner-approved additive paper-only auxiliary current-loader "
                "compatibility closure"
            ),
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R43_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(builder.R43_LENGTH, (ROOT / builder.R43_PATH).stat().st_size)
        self.assertEqual(  # type: ignore[index]
            builder.R43_BYTE_SHA256, predecessor["manifest_byte_sha256"]
        )
        self.assertEqual(  # type: ignore[index]
            builder.R43_CONTENT_SHA256, predecessor["content_sha256"]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        intended_paths = {
            "alpaca_bot/adaptive_governance.py",
            "alpaca_bot/autonomy_progression.py",
            "alpaca_bot/autonomy_runtime.py",
            "alpaca_bot/autonomy_service.py",
            "alpaca_bot/governed_improvement.py",
            "alpaca_bot/linux_host_contract.py",
            "alpaca_bot/live_dashboard.py",
            "alpaca_bot/render_worker.py",
            "alpaca_bot/sensitive_content.py",
            "alpaca_bot/sites_relay.py",
            "alpaca_bot/strategy_lab.py",
            "docs/RENDER_OPERATOR_DASHBOARD.md",
            "ops/cloud_operator/run_once.py",
            "render.yaml",
            "test_connection.py",
            "tests/test_autonomy_progression.py",
            "tests/test_autonomy_runtime.py",
            "tests/test_build_runtime_source_successor_r44.py",
            "tests/test_cloud_operator_runner.py",
            "tests/test_dynamic_watchlist_manifest.py",
            "tests/test_governed_improvement.py",
            "tests/test_linux_systemd_migration.py",
            "tests/test_openai_cloud_operator.py",
            "tests/test_render_deployment.py",
            "tests/test_repository_preflight.py",
            "tests/test_sensitive_content.py",
            "tests/test_sites_relay.py",
            "tests/test_strategy_lab.py",
            "tools/build_runtime_source_successor_r44.py",
            "tools/openai_cloud_operator.py",
            "tools/repository_preflight.py",
            builder.R43_PATH,
            ".github/workflows/ci.yml",
            "requirements-cloud-operator.lock",
        }
        self.assertTrue(intended_paths.issubset(paths))
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertNotIn("ops/autonomy/windows-release-source-manifest.json", paths)

        predecessor_document = builder._load_r43(ROOT)
        self.assertEqual(predecessor_document["authority"], successor["authority"])
        self.assertEqual(
            predecessor_document["phase12_contract"], successor["phase12_contract"]
        )
        self.assertEqual(
            predecessor_document["private_material"], successor["private_material"]
        )
        self.assertEqual(
            predecessor_document["verification_scope"], successor["verification_scope"]
        )
        self.assertEqual(  # type: ignore[index]
            "STRUCTURALLY_FORBIDDEN", successor["authority"]["live_money_execution"]
        )

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R43_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R43_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r43"):
                builder._load_r43(root)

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

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "R44 not sealed")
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
