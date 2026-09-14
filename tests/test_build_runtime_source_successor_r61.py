from __future__ import annotations

import builtins
import hashlib
import json
from pathlib import Path
import tempfile
from typing import Any, cast
import unittest
from unittest.mock import patch

from tools import build_runtime_source_successor_r61 as builder


ROOT = Path(__file__).resolve().parents[1]
APPROVED_AT = "2026-09-14T14:42:58Z"
REASON = "Owner-authorized isolated startup-only market-data recovery"


class RuntimeSourceSuccessorR61Tests(unittest.TestCase):
    def test_predecessor_identity_is_literal_r57_without_later_aliases(self) -> None:
        self.assertEqual(
            "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260910_r57.json",
            builder.R57_PATH,
        )
        self.assertEqual(builder.predecessor_builder.OUTPUT_PATH, builder.R57_PATH)
        self.assertNotEqual(builder.OUTPUT_PATH, builder.R57_PATH)
        for forbidden in ("r58", "r59", "r60"):
            self.assertNotIn(forbidden, builder.R57_PATH.casefold())

    def test_repository_successor_seals_exact_r57_and_complete_current_closure(
        self,
    ) -> None:
        successor = builder.build_successor(
            ROOT,
            approved_at_utc=APPROVED_AT,
            reason=REASON,
        )
        self.assertEqual(
            "strategy-v1-runtime-v9-source-amendment-v61",
            successor["schema_version"],
        )
        self.assertEqual(
            "strategy-v1-runtime-v9-source-amendment-20260914-r61",
            successor["manifest_id"],
        )
        self.assertEqual(
            "HUMAN_AUTHORIZED_STARTUP_ONLY_RECOVERY_20260914",
            successor["approval_origin"],
        )
        self.assertEqual(APPROVED_AT, successor["approval_timestamp_utc"])
        predecessor = cast(dict[str, object], successor["immutable_predecessor"])
        self.assertEqual(builder.R57_PATH, predecessor["path"])
        self.assertEqual(builder.R57_LENGTH, (ROOT / builder.R57_PATH).stat().st_size)
        self.assertEqual(
            builder.R57_BYTE_SHA256,
            predecessor["manifest_byte_sha256"],
        )
        self.assertEqual(
            builder.R57_CONTENT_SHA256,
            predecessor["content_sha256"],
        )

        rows = cast(list[dict[str, object]], successor["bound_files"])
        paths = [cast(str, row["path"]) for row in rows]
        intended_paths = {
            builder.R57_PATH,
            "alpaca_bot/autonomy_runtime.py",
            "alpaca_bot/linux_host_contract.py",
            "alpaca_bot/production_session_market_data.py",
            "alpaca_bot/session_market_stream.py",
            "docs/codex/MARKET_RECOVERY_20260914.md",
            "docs/codex/reports/MARKET_RECOVERY_20260914_REPORT.md",
            "test_connection.py",
            "tests/test_build_runtime_source_successor_r61.py",
            "tests/test_startup_revision_evidence.py",
            "tests/test_startup_revision_health.py",
            "tools/build_runtime_source_successor_r61.py",
            "tools/repository_preflight.py",
        }
        self.assertTrue(intended_paths.issubset(paths))
        self.assertEqual(len(paths), len({path.casefold() for path in paths}))
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertNotIn(builder._RELEASE_MANIFEST_PATH, paths)

        row_by_path = {cast(str, row["path"]): row for row in rows}
        for relative, role in builder.EXACT_R61_BOUND_FILES:
            with self.subTest(relative=relative):
                row = row_by_path[relative]
                raw = (ROOT / relative).read_bytes()
                self.assertEqual(role, row["role"])
                self.assertEqual(len(raw), row["length_bytes"])
                self.assertEqual(hashlib.sha256(raw).hexdigest(), row["sha256"])

        r57 = builder._load_r57(ROOT)
        for key in (
            "authority",
            "phase12_contract",
            "private_material",
            "verification_scope",
        ):
            self.assertEqual(r57[key], successor[key])
        authority = cast(dict[str, object], successor["authority"])
        verification = cast(dict[str, object], successor["verification_scope"])
        self.assertTrue(authority["paper_only"])
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN",
            authority["live_money_execution"],
        )
        self.assertEqual(0, verification["broker_clients_created"])
        self.assertEqual(0, verification["order_mutations"])

    def test_current_runtime_and_linux_accept_same_complete_successor(self) -> None:
        from alpaca_bot import autonomy_runtime as runtime
        from alpaca_bot import linux_host_contract as linux

        document = builder.build_successor(
            ROOT,
            approved_at_utc=APPROVED_AT,
            reason="SYNTHETIC_COMPLETE_CLOSURE",
        )
        raw = builder.closure_builder._canonical(document)
        original = runtime._read_sealed_public_file

        def read(root: Path, relative: str, **kwargs: Any) -> bytes:
            if relative == builder.OUTPUT_PATH:
                return raw
            return original(root, relative, **kwargs)

        with patch.object(runtime, "_read_sealed_public_file", side_effect=read):
            loaded = runtime._load_source_binding_amendment(repository_root=ROOT)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), loaded.manifest_byte_sha256)
        self.assertEqual(ROOT / builder.OUTPUT_PATH, loaded.path)
        self.assertEqual(
            tuple(
                row["path"]
                for row in cast(list[dict[str, object]], document["bound_files"])
            ),
            linux.r24_bound_paths_from_document(document),
        )

    def test_discovery_excludes_only_output_and_release_manifest(self) -> None:
        with patch.object(
            builder.closure_builder,
            "discover_bound_files",
            return_value=(),
        ) as discover:
            builder.discover_bound_files(ROOT)
        self.assertEqual(
            frozenset({builder.OUTPUT_PATH, builder._RELEASE_MANIFEST_PATH}),
            discover.call_args.kwargs["excluded_bound_files"],
        )

    def test_builder_rejects_casefold_ambiguous_exact_path(self) -> None:
        duplicate = (
            builder.EXACT_R61_BOUND_FILES[0][0].upper(),
            builder.EXACT_R61_BOUND_FILES[0][1],
        )
        with patch.object(
            builder,
            "EXACT_R61_BOUND_FILES",
            (*builder.EXACT_R61_BOUND_FILES, duplicate),
        ), patch.object(
            builder.closure_builder,
            "_read_public",
            wraps=builder.closure_builder._read_public,
        ) as read:
            original = read._mock_wraps
            read.side_effect = lambda root, relative: (
                original(root, builder.EXACT_R61_BOUND_FILES[0][0])
                if relative == duplicate[0]
                else original(root, relative)
            )
            with self.assertRaisesRegex(builder.SuccessorBuildError, "ambiguous"):
                builder.discover_bound_files(ROOT)

    def test_builder_rejects_predecessor_byte_and_content_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.R57_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes((ROOT / builder.R57_PATH).read_bytes() + b"\n")
            with self.assertRaisesRegex(builder.SuccessorBuildError, "r57"):
                builder._load_r57(root)

        real_raw = (ROOT / builder.R57_PATH).read_bytes()
        with patch.object(builder, "R57_LENGTH", len(real_raw)), patch.object(
            builder,
            "R57_BYTE_SHA256",
            hashlib.sha256(real_raw).hexdigest(),
        ), patch.object(builder, "R57_CONTENT_SHA256", "0" * 64):
            with self.assertRaisesRegex(builder.SuccessorBuildError, "content"):
                builder._load_r57(ROOT)

    def test_builder_emits_canonical_bytes_without_broker_imports(self) -> None:
        imported: list[str] = []
        original_import = builtins.__import__

        def guarded_import(
            name: str,
            globals: dict[str, object] | None = None,
            locals: dict[str, object] | None = None,
            fromlist: tuple[str, ...] = (),
            level: int = 0,
        ) -> object:
            imported.append(name)
            if name == "alpaca_bot.broker" or name.startswith("alpaca.trading"):
                raise AssertionError(f"forbidden broker import: {name}")
            return original_import(name, globals, locals, fromlist, level)

        with patch.object(builtins, "__import__", side_effect=guarded_import):
            document = builder.build_successor(
                ROOT,
                approved_at_utc=APPROVED_AT,
                reason="SYNTHETIC_BROKER_SIDE_EFFECT_GUARD",
            )
        self.assertFalse(
            {"alpaca_bot.broker", "alpaca.trading.client"}.intersection(imported)
        )
        canonical = builder.closure_builder._canonical(document)
        self.assertEqual(canonical, builder.closure_builder._canonical(json.loads(canonical)))
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(
            builder.closure_builder._content_bytes(material)
        ).hexdigest()
        self.assertEqual(document["integrity"]["content_sha256"], digest)  # type: ignore[index]
        with tempfile.TemporaryDirectory() as temporary:
            written = builder.write_successor(Path(temporary), document)
            self.assertEqual(canonical, written.read_bytes())

    def test_approval_date_is_exact_recovery_date(self) -> None:
        for timestamp in ("2026-09-13T14:42:58Z", "2026-09-15T14:42:58Z"):
            with self.subTest(timestamp=timestamp):
                with self.assertRaisesRegex(builder.SuccessorBuildError, "timestamp"):
                    builder.build_successor(
                        ROOT,
                        approved_at_utc=timestamp,
                        reason="SYNTHETIC_DATE_TEST",
                    )

    def test_lf_declared_text_cannot_be_sealed_with_crlf(self) -> None:
        for relative in (
            "alpaca_bot/example.py",
            "docs/evidence.md",
            "render.yaml",
            "requirements-render.lock",
            "Dockerfile.render",
        ):
            with self.subTest(relative=relative):
                with self.assertRaisesRegex(builder.SuccessorBuildError, "requires LF"):
                    builder.validate_bound_file_eol(relative, b"text\r\n")
                builder.validate_bound_file_eol(relative, b"text\n")
        for relative in ("requirements.lock", "requirements-ci.lock"):
            builder.validate_bound_file_eol(relative, b"text\r\n")

    def test_builder_checks_actual_row_bytes_before_hashing(self) -> None:
        with patch.object(
            builder,
            "discover_bound_files",
            return_value=(("bad.py", "SOURCE"),),
        ), patch.object(
            builder.closure_builder,
            "_read_public",
            wraps=builder.closure_builder._read_public,
        ) as read:
            original = read._mock_wraps
            read.side_effect = lambda root, relative: (
                b"code\r\n" if relative == "bad.py" else original(root, relative)
            )
            with self.assertRaisesRegex(builder.SuccessorBuildError, "requires LF"):
                builder.build_successor(
                    ROOT,
                    approved_at_utc=APPROVED_AT,
                    reason="SYNTHETIC_EOL_REGRESSION",
                )

    def test_write_refuses_to_rewrite_any_existing_artifact(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / builder.OUTPUT_PATH
            target.parent.mkdir(parents=True)
            target.write_bytes(b"immutable")
            predecessor_before = (ROOT / builder.R57_PATH).read_bytes()
            with self.assertRaisesRegex(builder.SuccessorBuildError, "already exists"):
                builder.write_successor(root, {"do_not": "overwrite"})
            self.assertEqual(b"immutable", target.read_bytes())
            self.assertEqual(predecessor_before, (ROOT / builder.R57_PATH).read_bytes())

    def test_checked_in_successor_has_canonical_integrity(self) -> None:
        target = ROOT / builder.OUTPUT_PATH
        self.assertTrue(target.is_file(), "R61 artifact must be sealed before release")
        raw = target.read_bytes()
        document = json.loads(raw.decode("utf-8"))
        material = {key: value for key, value in document.items() if key != "integrity"}
        digest = hashlib.sha256(
            builder.closure_builder._content_bytes(material)
        ).hexdigest()
        self.assertEqual(document["integrity"]["content_sha256"], digest)
        self.assertEqual(builder.closure_builder._canonical(document), raw)


if __name__ == "__main__":
    unittest.main()
