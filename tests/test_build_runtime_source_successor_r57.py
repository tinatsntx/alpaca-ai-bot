from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools import build_runtime_source_successor_r57 as builder
from alpaca_bot import dynamic_capture_r17_pins as dynamic_pins


ROOT = Path(__file__).resolve().parents[1]


class RuntimeSourceSuccessorR57Tests(unittest.TestCase):
    def test_historical_topologies_explicitly_exclude_later_successors(self) -> None:
        from alpaca_bot import autonomy_runtime as runtime

        manifests = runtime._R36_THROUGH_CURRENT_SOURCE_BINDING_MANIFESTS
        self.assertEqual(len(manifests), len(set(manifests)))
        self.assertEqual(builder.OUTPUT_PATH, manifests[-2])
        self.assertEqual(runtime.R61_SOURCE_BINDING_AMENDMENT_MANIFEST, manifests[-1])
        self.assertIn(builder.OUTPUT_PATH, runtime.R24_EXCLUDED_BOUND_FILES)
        for manifest in manifests[:-1]:
            self.assertIn(
                builder.OUTPUT_PATH,
                runtime._source_binding_topology_exclusions(manifest),
            )

    def test_approval_date_is_actual_startup_repair_date(self) -> None:
        for timestamp in ("2026-09-09T19:49:00Z", "2026-09-11T19:49:00Z"):
            with self.subTest(timestamp=timestamp):
                with self.assertRaisesRegex(builder.SuccessorBuildError, "timestamp"):
                    builder.build_successor(ROOT, approved_at_utc=timestamp, reason="SYNTHETIC_DATE_TEST")

    def test_repository_successor_seals_r56_and_current_closure(self) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc="2026-09-10T19:49:00Z",
            reason="Owner-authorized bounded Render startup repair",
        )
        self.assertEqual(
            "strategy-v1-runtime-v9-source-amendment-v57",
            successor["schema_version"],
        )
        self.assertEqual(
            "strategy-v1-runtime-v9-source-amendment-20260910-r57",
            successor["manifest_id"],
        )
        self.assertEqual(
            "HUMAN_AUTHORIZED_RENDER_STARTUP_REPAIR_20260910",
            successor["approval_origin"],
        )
        predecessor = successor["immutable_predecessor"]
        self.assertEqual(builder.R56_PATH, predecessor["path"])  # type: ignore[index]
        self.assertEqual(builder.R56_LENGTH, (ROOT / builder.R56_PATH).stat().st_size)
        self.assertEqual(  # type: ignore[index]
            builder.R56_BYTE_SHA256, predecessor["manifest_byte_sha256"]
        )
        self.assertEqual(  # type: ignore[index]
            builder.R56_CONTENT_SHA256, predecessor["content_sha256"]
        )
        paths = [row["path"] for row in successor["bound_files"]]  # type: ignore[index]
        intended_paths = {
            "alpaca_bot/autonomy_runtime.py",
            "alpaca_bot/linux_host_contract.py",
            "alpaca_bot/dynamic_capture_r17_pins.py",
            "tools/build_dynamic_capture_source_successor_r17.py",
            "tests/test_dynamic_capture_r17.py",
            "test_connection.py",
            "tests/test_autonomy_runtime.py",
            "tests/test_autonomy_runtime_coverage_r36_a.py",
            "tests/test_autonomy_runtime_historical_r44_r49.py",
            "tests/test_build_runtime_source_successor_r57.py",
            "tests/test_startup_revision_health.py",
            "tests/test_startup_revision_polling.py",
            "tests/test_linux_systemd_migration.py",
            "tests/test_phase12_autonomy_runtime_r24_dependency_coverage.py",
            "tests/test_repository_preflight.py",
            "tools/build_runtime_source_successor_r57.py",
            "tools/repository_preflight.py",
            builder.R56_PATH,
        }
        self.assertTrue(intended_paths.issubset(paths))
        from alpaca_bot import linux_host_contract as linux
        from tools import repository_preflight as preflight

        for relative in (
            "tests/test_startup_revision_health.py",
            "tests/test_startup_revision_polling.py",
        ):
            rows = [row for row in successor["bound_files"] if row["path"] == relative]
            self.assertEqual(1, len(rows))
            self.assertEqual("TEST", rows[0]["role"])
            raw = (ROOT / relative).read_bytes()
            self.assertEqual(len(raw), rows[0]["length_bytes"])
            self.assertEqual(hashlib.sha256(raw).hexdigest(), rows[0]["sha256"])
            self.assertIn(relative, linux.REQUIRED_R24_RELEASE_INPUTS)
            self.assertIn(relative, preflight.REQUIRED_TRACKED_RELEASE_PATHS)
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertNotIn("ops/autonomy/windows-release-source-manifest.json", paths)

        predecessor_document = builder._load_r56(ROOT)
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

    @unittest.skipUnless((ROOT / dynamic_pins.DYNAMIC_CAPTURE_R17_ARTIFACT_PATH).is_file(), "r17 artifact not sealed")
    def test_complete_closure_binds_actual_r17_content_addressed_artifact(self) -> None:
        from alpaca_bot import linux_host_contract as linux

        relative = dynamic_pins.DYNAMIC_CAPTURE_R17_ARTIFACT_PATH
        self.assertRegex(relative, r"^artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260910_r17-[0-9a-f]{64}\.json$")
        raw = (ROOT / relative).read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        self.assertEqual(dynamic_pins.DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256, digest)
        self.assertTrue(relative.endswith(f"-{digest}.json"))
        document = builder.build_successor(ROOT, approved_at_utc="2026-09-10T19:49:00Z", reason="SYNTHETIC_R17_CLOSURE_VERIFICATION")
        rows = [row for row in document["bound_files"] if row["path"] == relative]
        self.assertEqual(1, len(rows))
        self.assertEqual(digest, rows[0]["sha256"])
        self.assertEqual(len(raw), rows[0]["length_bytes"])
        self.assertEqual(relative, linux.R17_SOURCE_SUCCESSOR_ARTIFACT)
        self.assertIn(relative, linux.REQUIRED_R24_CONTENT_PINS)
        required = {"alpaca_bot/dynamic_capture_r17_pins.py", "tools/build_dynamic_capture_source_successor_r17.py", "tests/test_dynamic_capture_r17.py", "tests/test_build_runtime_source_successor_r56.py"}
        self.assertTrue(required.issubset(linux.REQUIRED_R24_RELEASE_INPUTS))

    def test_historical_r57_loader_accepts_synthetic_shape_with_current_bytes(self) -> None:
        from alpaca_bot import autonomy_runtime as runtime
        roles = runtime._discover_r57_bound_file_roles(
            ROOT,
            excluded_bound_files=runtime._source_binding_topology_exclusions(
                runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST
            ),
        )
        with patch.object(builder, "discover_bound_files", return_value=tuple(roles.items())):
            document = builder.build_successor(ROOT, approved_at_utc="2026-09-10T19:49:00Z", reason="SYNTHETIC_HISTORICAL_R57_CLOSURE")
        raw = builder.closure_builder._canonical(document)
        original = runtime._read_sealed_public_file
        def read(root, relative, **kwargs):
            if relative == builder.OUTPUT_PATH:
                return raw
            return original(root, relative, **kwargs)
        with patch.object(runtime, "_read_sealed_public_file", side_effect=read):
            loaded = runtime._load_source_binding_amendment_r57(repository_root=ROOT)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), loaded.manifest_byte_sha256)
        self.assertEqual(ROOT / builder.OUTPUT_PATH, loaded.path)
        self.assertEqual(tuple(row["path"] for row in document["bound_files"]), tuple(roles))

    def test_lf_declared_text_cannot_be_sealed_with_crlf(self) -> None:
        for relative in ("alpaca_bot/example.py", "docs/evidence.md", "render.yaml", "requirements-render.lock", "Dockerfile.render"):
            with self.subTest(relative=relative):
                with self.assertRaisesRegex(builder.SuccessorBuildError, "requires LF"):
                    builder.validate_bound_file_eol(relative, b"text\r\n")
                builder.validate_bound_file_eol(relative, b"text\n")
        # The existing CRLF and binary lock contracts remain byte-preserving.
        for relative in ("requirements.lock", "requirements-ci.lock"):
            builder.validate_bound_file_eol(relative, b"text\r\n")

    def test_builder_checks_actual_row_bytes_before_hashing(self) -> None:
        with patch.object(builder, "discover_bound_files", return_value=(("bad.py", "SOURCE"),)), patch.object(builder.closure_builder, "_read_public", wraps=builder.closure_builder._read_public) as read:
            original = read._mock_wraps
            read.side_effect = lambda root, relative: b"code\r\n" if relative == "bad.py" else original(root, relative)
            with self.assertRaisesRegex(builder.SuccessorBuildError, "requires LF"):
                builder.build_successor(ROOT, approved_at_utc="2026-09-10T19:49:00Z", reason="SYNTHETIC_EOL_REGRESSION")

    def test_builder_rejects_predecessor_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R56_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R56_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r56"):
                builder._load_r56(root)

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

    @unittest.skipUnless((ROOT / builder.OUTPUT_PATH).is_file(), "r57 artifact not sealed")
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
