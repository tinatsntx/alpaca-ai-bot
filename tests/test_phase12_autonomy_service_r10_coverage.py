"""Deterministic coverage for Phase 12 service trust boundaries."""

from __future__ import annotations

import copy
from contextlib import closing
from datetime import datetime
import hashlib
import json
from pathlib import Path, PurePosixPath
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import alpaca_bot.autonomy_service as service_module
from alpaca_bot.autonomy_service import (
    AutonomyService,
    AutonomyServiceError,
    PrivateAclVerification,
)


class Phase12AutonomyServiceR10CoverageTests(unittest.TestCase):
    @staticmethod
    def _service(state_root: Path, **overrides: object) -> AutonomyService:
        arguments: dict[str, object] = {
            "phase_runner": object(),
            "task_verifier": lambda _start, _contract: True,
            "task_absence_verifier": lambda: True,
            "private_acl_verifier": lambda: True,
            "dynamic_capture_integrity_verifier": lambda _root: {},
        }
        arguments.update(overrides)
        with patch.object(service_module.sys, "platform", "win32"):
            return AutonomyService(state_root, **arguments)  # type: ignore[arg-type]

    @staticmethod
    def _r10_document() -> dict[str, object]:
        artifact = service_module.REPOSITORY_ROOT.joinpath(
            *PurePosixPath(service_module.DYNAMIC_CAPTURE_R10_ARTIFACT_PATH).parts
        )
        document = json.loads(artifact.read_text(encoding="utf-8"))
        assert isinstance(document, dict)
        return document

    @staticmethod
    def _r10_predecessor(document: dict[str, object]) -> dict[str, object]:
        carried_keys = (
            "authority",
            "percentage_risk_audit_mapping",
            "private_material",
            "known_limitations",
            "status",
        )
        return {
            "path": service_module.DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
            "manifest_byte_sha256": (
                service_module.DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256
            ),
            "content_sha256": service_module.DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256,
            "carried": {key: document[key] for key in carried_keys},
        }

    @staticmethod
    def _reseal_r10(document: dict[str, object]) -> str:
        material = {key: value for key, value in document.items() if key != "integrity"}
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
        digest = hashlib.sha256(canonical).hexdigest()
        document["integrity"] = {
            "algorithm": "sha256",
            "canonicalization": (
                "UTF-8 JSON sorted keys separators comma and colon ensure_ascii "
                "false allow_nan false"
            ),
            "content_address": f"sha256:{digest}",
            "content_sha256": digest,
            "scope": "canonical_json_excluding_top_level_integrity",
        }
        return digest

    def test_r10_rejects_structure_noncanonical_rows_and_incomplete_closure(
        self,
    ) -> None:
        base = self._r10_document()
        discovery = (
            service_module.DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
            service_module.DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256,
            b"{}",
        )

        with (
            patch.object(
                service_module,
                "_discover_dynamic_cohort_capture_source_successor_r10",
                return_value=discovery,
            ),
            patch.object(service_module, "_strict_manifest_document", return_value={}),
            self.assertRaisesRegex(AutonomyServiceError, "structure is invalid"),
        ):
            service_module._verify_dynamic_cohort_capture_source_successor_r10(
                Path(tempfile.gettempdir()),
                predecessor={"carried": {}},
                effective_bindings={},
            )

        noncanonical = copy.deepcopy(base)
        noncanonical["authority"] = object()
        with (
            patch.object(
                service_module,
                "_discover_dynamic_cohort_capture_source_successor_r10",
                return_value=discovery,
            ),
            patch.object(
                service_module,
                "_strict_manifest_document",
                return_value=noncanonical,
            ),
            self.assertRaisesRegex(AutonomyServiceError, "not canonicalizable"),
        ):
            service_module._verify_dynamic_cohort_capture_source_successor_r10(
                Path(tempfile.gettempdir()),
                predecessor=self._r10_predecessor(noncanonical),
                effective_bindings={},
            )

        for replacements, expected_message in (
            ([None], "row is invalid"),
            ([], "replacement set is invalid"),
        ):
            malformed = copy.deepcopy(base)
            malformed["replacements"] = replacements
            content_sha256 = self._reseal_r10(malformed)
            with (
                patch.object(
                    service_module,
                    "_discover_dynamic_cohort_capture_source_successor_r10",
                    return_value=discovery,
                ),
                patch.object(
                    service_module,
                    "_strict_manifest_document",
                    return_value=malformed,
                ),
                patch.object(
                    service_module,
                    "DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256",
                    content_sha256,
                ),
                self.assertRaisesRegex(AutonomyServiceError, expected_message),
            ):
                service_module._verify_dynamic_cohort_capture_source_successor_r10(
                    Path(tempfile.gettempdir()),
                    predecessor=self._r10_predecessor(malformed),
                    effective_bindings={},
                )

    def test_r10_rejects_bound_source_length_mismatch(self) -> None:
        document = self._r10_document()
        rows = document["replacements"]
        assert isinstance(rows, list)
        first_row = rows[0]
        assert isinstance(first_row, dict)
        empty_sha256 = hashlib.sha256(b"").hexdigest()
        first_row["effective_length_bytes"] = 1
        first_row["effective_sha256"] = empty_sha256
        content_sha256 = self._reseal_r10(document)
        replacement_pins = tuple(
            type(pin)(
                path=pin.path,
                binding_group=pin.binding_group,
                prior_sha256=pin.prior_sha256,
                effective_length_bytes=(
                    1 if pin.path == first_row["path"] else pin.effective_length_bytes
                ),
                effective_sha256=(
                    empty_sha256
                    if pin.path == first_row["path"]
                    else pin.effective_sha256
                ),
                scope=pin.scope,
            )
            for pin in service_module.DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS
        )
        effective_bindings = {
            str(row["path"]): (str(row["binding_group"]), row["prior_sha256"])
            for row in rows
            if isinstance(row, dict)
        }
        discovery = (
            service_module.DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
            service_module.DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256,
            b"{}",
        )
        with (
            patch.object(
                service_module,
                "_discover_dynamic_cohort_capture_source_successor_r10",
                return_value=discovery,
            ),
            patch.object(
                service_module,
                "_strict_manifest_document",
                return_value=document,
            ),
            patch.object(
                service_module,
                "DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256",
                content_sha256,
            ),
            patch.object(
                service_module,
                "DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS",
                replacement_pins,
            ),
            patch.object(
                service_module,
                "_verified_repository_file_with_r24_successor",
                return_value=b"",
            ),
            self.assertRaisesRegex(AutonomyServiceError, "length is invalid"),
        ):
            service_module._verify_dynamic_cohort_capture_source_successor_r10(
                Path(tempfile.gettempdir()),
                predecessor=self._r10_predecessor(document),
                effective_bindings=effective_bindings,
            )

    def test_release_manifest_rejects_shape_header_and_row_before_member_use(
        self,
    ) -> None:
        cases: tuple[tuple[dict[str, object], str], ...] = (
            ({}, "shape is invalid"),
            (
                {
                    "schema_version": 1,
                    "manifest_type": "AAB4_WINDOWS_RELEASE_SOURCE_V1",
                    "file_count": 0,
                    "aggregate_sha256": "0" * 64,
                    "files": [],
                },
                "header is invalid",
            ),
            (
                {
                    "schema_version": 1,
                    "manifest_type": "AAB4_WINDOWS_RELEASE_SOURCE_V1",
                    "file_count": 10,
                    "aggregate_sha256": "0" * 64,
                    "files": [{} for _ in range(10)],
                },
                "row is invalid",
            ),
        )
        with tempfile.TemporaryDirectory() as temporary:
            manifest = (
                Path(temporary)
                / "ops"
                / "autonomy"
                / ("windows-release-source-manifest.json")
            )
            manifest.parent.mkdir(parents=True)
            for document, expected_message in cases:
                raw = json.dumps(document, sort_keys=True).encode("utf-8")
                manifest.write_bytes(raw)
                digest = hashlib.sha256(raw).hexdigest()
                with (
                    patch.object(
                        service_module, "WINDOWS_RELEASE_SOURCE_MANIFEST", manifest
                    ),
                    self.assertRaisesRegex(AutonomyServiceError, expected_message),
                ):
                    service_module._trusted_release_source_manifest(digest)

        with self.assertRaisesRegex(AutonomyServiceError, "digest is invalid"):
            service_module._trusted_release_source_manifest("not-a-digest")

    def test_active_buffer_acl_scope_accepts_exact_leaves_and_rejects_bad_bounds(
        self,
    ) -> None:
        def service_with_rows(
            root: Path, rows: list[tuple[str, str]]
        ) -> AutonomyService:
            service = self._service(root)
            engine = service.paths.autonomy_root / "session_engine.sqlite3"
            engine.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(engine)) as connection:
                connection.execute(
                    "CREATE TABLE autonomous_sessions_v1 "
                    "(session_date TEXT NOT NULL, state TEXT NOT NULL)"
                )
                connection.executemany(
                    "INSERT INTO autonomous_sessions_v1(session_date,state) VALUES (?,?)",
                    rows,
                )
                connection.commit()
            return service

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            service = service_with_rows(root, [("2026-08-25", "ACTIVE")])
            session_root = root / "session_market_data" / "buffers" / "2026-08-25"
            session_root.mkdir(parents=True)
            identity = "a" * 64
            database = session_root / f"{identity}.sqlite3"
            sidecar = session_root / f"{identity}.sqlite3-wal"
            database.touch()
            sidecar.touch()
            targets = service._active_session_buffer_acl_targets()
            self.assertEqual((session_root, True), targets[0])
            self.assertEqual(
                {(database, False), (sidecar, False)},
                set(targets[1:]),
            )

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            service = service_with_rows(root, [("2026-08-25", "ACTIVE")])
            session_root = root / "session_market_data" / "buffers" / "2026-08-25"
            session_root.mkdir(parents=True)
            (session_root / "unexpected.txt").touch()
            with self.assertRaisesRegex(AutonomyServiceError, "unexpected entry"):
                service._active_session_buffer_acl_targets()

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            service = service_with_rows(root, [("2026-08-25", "ACTIVE")])
            session_root = root / "session_market_data" / "buffers" / "2026-08-25"
            session_root.mkdir(parents=True)
            (session_root / f"{'a' * 64}.sqlite3").touch()
            (session_root / f"{'b' * 64}.sqlite3").touch()
            with self.assertRaisesRegex(AutonomyServiceError, "multiple database"):
                service._active_session_buffer_acl_targets()

        with tempfile.TemporaryDirectory() as temporary:
            service = service_with_rows(
                Path(temporary),
                [(f"2026-08-{day:02d}", "ACTIVE") for day in range(1, 6)],
            )
            with self.assertRaisesRegex(AutonomyServiceError, "lifecycle bound"):
                service._active_session_buffer_acl_targets()

        with tempfile.TemporaryDirectory() as temporary:
            service = service_with_rows(Path(temporary), [("bad-date", "ACTIVE")])
            with self.assertRaisesRegex(AutonomyServiceError, "date is invalid"):
                service._active_session_buffer_acl_targets()

    def test_active_buffer_acl_scope_fails_closed_on_unreadable_schema(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = self._service(Path(temporary))
            engine = service.paths.autonomy_root / "session_engine.sqlite3"
            engine.parent.mkdir(parents=True, exist_ok=True)
            sqlite3.connect(engine).close()
            with self.assertRaisesRegex(AutonomyServiceError, "could not be resolved"):
                service._active_session_buffer_acl_targets()

    def test_acl_verifier_results_are_normalized_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)

            def raises() -> bool:
                raise RuntimeError("untrusted verifier failure")

            service = self._service(root / "raised", private_acl_verifier=raises)
            self.assertEqual(
                "PRIVATE_ACL_QUERY_FAILED", service._private_acl_status().reason_code
            )

            inconsistent = PrivateAclVerification(True, "PRIVATE_ACL_CONTRACT_MISMATCH")
            service = self._service(
                root / "inconsistent", private_acl_verifier=lambda: inconsistent
            )
            self.assertEqual(
                PrivateAclVerification(False, "PRIVATE_ACL_QUERY_FAILED"),
                service._private_acl_status(),
            )

            service = self._service(
                root / "unknown",
                private_acl_verifier=lambda: "VALID",  # type: ignore[arg-type]
            )
            self.assertEqual(
                "PRIVATE_ACL_QUERY_FAILED", service._private_acl_status().reason_code
            )

    def test_truthful_service_fallbacks_never_infer_worker_or_phase_health(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = self._service(Path(temporary))
            with patch.object(
                service,
                "scheduler",
                SimpleNamespace(
                    active_lane=lambda _lane: (_ for _ in ()).throw(
                        RuntimeError("failed")
                    )
                ),
            ):
                self.assertEqual(
                    "INVALID", service._scheduler_executor_worker_status()["status"]
                )

            with patch.object(
                service,
                "scheduler",
                SimpleNamespace(active_lane=lambda _lane: "ACTIVE"),
            ):
                self.assertEqual(
                    "INVALID", service._scheduler_executor_worker_status()["status"]
                )

            service.phase_runner = SimpleNamespace(
                status=lambda: (_ for _ in ()).throw(RuntimeError("failed"))
            )
            self.assertEqual(
                "TRUSTED_PHASE_RUNNER_STATUS_FAILED",
                service._phase_work_status()["reason_code"],
            )

            service.phase_runner = SimpleNamespace(status=lambda: "healthy")
            self.assertEqual(
                "TRUSTED_PHASE_RUNNER_STATUS_INVALID",
                service._phase_work_status()["reason_code"],
            )

    def test_low_level_evidence_parsers_fail_closed_on_ambiguous_values(self) -> None:
        with self.assertRaisesRegex(AutonomyServiceError, "timezone-aware"):
            service_module._jsonable(datetime(2026, 8, 25, 12, 0))
        with self.assertRaisesRegex(AutonomyServiceError, "unsupported value"):
            service_module._jsonable(object())
        with self.assertRaisesRegex(AutonomyServiceError, "duplicate keys"):
            service_module._strict_manifest_document(b'{"key":1,"key":2}')
        with self.assertRaisesRegex(AutonomyServiceError, "contains NaN"):
            service_module._strict_manifest_document(b'{"key":NaN}')
        with self.assertRaisesRegex(AutonomyServiceError, "invalid JSON"):
            service_module._strict_manifest_document(b"not-json")
        with self.assertRaisesRegex(AutonomyServiceError, "root is invalid"):
            service_module._strict_manifest_document(b"[]")
        with self.assertRaisesRegex(AutonomyServiceError, "ISO-8601"):
            service_module._parse_utc("invalid", "observed_at_utc")
        with self.assertRaisesRegex(AutonomyServiceError, "UTC offset"):
            service_module._parse_utc("2026-08-25T12:00:00", "observed_at_utc")

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            missing = root / "missing.json"
            with self.assertRaisesRegex(AutonomyServiceError, "unavailable"):
                service_module._load_local_document(missing, "evidence")

            document = root / "evidence.json"
            document.write_text("[]", encoding="utf-8")
            with self.assertRaisesRegex(AutonomyServiceError, "one JSON object"):
                service_module._load_local_document(document, "evidence")

            document.write_text("not-json", encoding="utf-8")
            with self.assertRaisesRegex(AutonomyServiceError, "UTF-8 JSON"):
                service_module._load_local_document(document, "evidence")

            bounded = root / "bounded.bin"
            bounded.write_bytes(b"abc")
            with self.assertRaisesRegex(AutonomyServiceError, "bounded regular file"):
                service_module._bounded_regular_file_sha256(
                    bounded, "bounded file", max_bytes=2
                )

        self.assertTrue(
            service_module._contains_forbidden_key(
                {"outer": [{"nested_api_secret": "redacted"}]}
            )
        )


if __name__ == "__main__":
    unittest.main()
