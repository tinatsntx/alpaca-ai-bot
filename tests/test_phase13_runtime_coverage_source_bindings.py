from __future__ import annotations

import copy
import hashlib
import json
import unittest
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

from alpaca_bot import autonomy_runtime


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


def _canonical_content_sha256(document: Mapping[str, object]) -> str:
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _sealed_bytes(document: dict[str, Any]) -> bytes:
    integrity = document.get("integrity")
    if not isinstance(integrity, dict):
        raise AssertionError("test manifest integrity is not a mapping")
    content_sha256 = _canonical_content_sha256(document)
    integrity["content_sha256"] = content_sha256
    integrity["content_address"] = f"sha256:{content_sha256}"
    return (
        json.dumps(
            document,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")


class Phase13HistoricalSourceBindingCoverageTests(unittest.TestCase):
    """Exercise each R48-era historical verifier without trusting current bytes."""

    revision_cases: tuple[tuple[int, str, str, str], ...] = (
        (
            40,
            autonomy_runtime.R40_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r40",
            "_discover_r36_bound_file_roles",
        ),
        (
            41,
            autonomy_runtime.R41_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r41",
            "_discover_r36_bound_file_roles",
        ),
        (
            42,
            autonomy_runtime.R42_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r42",
            "_discover_r42_bound_file_roles",
        ),
        (
            43,
            autonomy_runtime.R43_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r43",
            "_discover_r43_bound_file_roles",
        ),
        (
            44,
            autonomy_runtime.R44_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r44",
            "_discover_r44_bound_file_roles",
        ),
        (
            45,
            autonomy_runtime.R45_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r45",
            "_discover_r45_bound_file_roles",
        ),
        (
            46,
            autonomy_runtime.R46_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r46",
            "_discover_r46_bound_file_roles",
        ),
        (
            47,
            autonomy_runtime.R47_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r47",
            "_discover_r47_bound_file_roles",
        ),
        (
            48,
            autonomy_runtime.R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r48",
            "_discover_r48_bound_file_roles",
        ),
        (
            49,
            autonomy_runtime.R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "_load_source_binding_amendment_r49",
            "_discover_r49_bound_file_roles",
        ),
    )

    @staticmethod
    def _document(manifest_relative: str) -> dict[str, Any]:
        return cast(
            dict[str, Any],
            json.loads((REPOSITORY_ROOT / manifest_relative).read_text(encoding="utf-8")),
        )

    def _load_with_authenticated_rows(
        self,
        *,
        revision: int,
        manifest_relative: str,
        loader_name: str,
        discovery_name: str,
        document: dict[str, Any] | None = None,
    ) -> autonomy_runtime.SourceBindingAmendment:
        expected_document = self._document(manifest_relative)
        source_document = expected_document if document is None else document
        roles = {
            str(row["path"]): str(row["role"])
            for row in cast(list[dict[str, object]], source_document["bound_files"])
        }
        expected_rows = {
            str(row["path"]): row
            for row in cast(list[dict[str, object]], source_document["bound_files"])
        }
        observed: list[str] = []

        def verify_current_bound_file(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            self.assertEqual(REPOSITORY_ROOT.resolve(), repository_root)
            row = expected_rows[relative]
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            self.assertEqual(f"r{revision} bound file", label)
            observed.append(relative)

        loader = cast(Callable[..., autonomy_runtime.SourceBindingAmendment], getattr(autonomy_runtime, loader_name))
        with (
            patch.object(autonomy_runtime, discovery_name, return_value=roles),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify_current_bound_file,
            ),
        ):
            amendment = loader(repository_root=REPOSITORY_ROOT)
        self.assertEqual(list(roles), observed)
        return amendment

    @staticmethod
    def _synthetic_r56_document() -> dict[str, Any]:
        document = Phase13HistoricalSourceBindingCoverageTests._document(
            autonomy_runtime.R55_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document.update(
            {
                "schema_version": "strategy-v1-runtime-v9-source-amendment-v56",
                "manifest_id": (
                    "strategy-v1-runtime-v9-source-amendment-20260909-r56"
                ),
                "approval_origin": (
                    "HUMAN_AUTHORIZED_RENDER_SHUTDOWN_RECOVERY_20260909"
                ),
                "approval_timestamp_utc": "2026-09-09T12:00:00Z",
                "reason": "Synthetic bounded shutdown recovery proof verification",
                "immutable_predecessor": {
                    "path": autonomy_runtime.R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    "manifest_byte_sha256": (
                        autonomy_runtime.PINNED_R55_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                    ),
                    "content_sha256": (
                        autonomy_runtime.PINNED_R55_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                    ),
                },
            }
        )
        return document

    @staticmethod
    def _synthetic_r57_document() -> dict[str, Any]:
        document = Phase13HistoricalSourceBindingCoverageTests._document(
            autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document.update(
            {
                "schema_version": "strategy-v1-runtime-v9-source-amendment-v57",
                "manifest_id": (
                    "strategy-v1-runtime-v9-source-amendment-20260910-r57"
                ),
                "approval_origin": (
                    "HUMAN_AUTHORIZED_RENDER_STARTUP_REPAIR_20260910"
                ),
                "approval_timestamp_utc": "2026-09-10T19:49:00Z",
                "reason": "Synthetic bounded startup repair source verification",
                "immutable_predecessor": {
                    "path": autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    "manifest_byte_sha256": (
                        autonomy_runtime.PINNED_R56_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                    ),
                    "content_sha256": (
                        autonomy_runtime.PINNED_R56_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                    ),
                },
            }
        )
        return document

    @staticmethod
    def _synthetic_r61_document() -> dict[str, Any]:
        document = Phase13HistoricalSourceBindingCoverageTests._document(
            autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document.update(
            {
                "schema_version": "strategy-v1-runtime-v9-source-amendment-v61",
                "manifest_id": (
                    "strategy-v1-runtime-v9-source-amendment-20260914-r61"
                ),
                "approval_origin": (
                    "HUMAN_AUTHORIZED_STARTUP_ONLY_RECOVERY_20260914"
                ),
                "approval_timestamp_utc": "2026-09-14T14:42:58Z",
                "reason": "Synthetic bounded startup repair source verification",
                "immutable_predecessor": {
                    "path": autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    "manifest_byte_sha256": (
                        autonomy_runtime.PINNED_R57_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                    ),
                    "content_sha256": (
                        autonomy_runtime.PINNED_R57_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                    ),
                },
            }
        )
        return document

    def test_r40_through_r49_historical_loaders_authenticate_every_declared_row(
        self,
    ) -> None:
        for revision, manifest_relative, loader_name, discovery_name in self.revision_cases:
            with self.subTest(revision=revision):
                document = self._document(manifest_relative)
                amendment = self._load_with_authenticated_rows(
                    revision=revision,
                    manifest_relative=manifest_relative,
                    loader_name=loader_name,
                    discovery_name=discovery_name,
                )
                raw = (REPOSITORY_ROOT / manifest_relative).read_bytes()
                self.assertEqual(
                    document["integrity"]["content_sha256"],
                    amendment.content_sha256,
                )
                self.assertEqual(hashlib.sha256(raw).hexdigest(), amendment.manifest_byte_sha256)
                self.assertEqual(manifest_relative, amendment.path.relative_to(REPOSITORY_ROOT).as_posix())
                self.assertEqual(
                    autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
                    tuple(amendment.replacements),
                )

    def test_historical_loaders_reject_distinct_resealed_policy_and_shape_drift(
        self,
    ) -> None:
        mutations: tuple[tuple[int, str, Callable[[dict[str, Any]], None]], ...] = (
            (40, "schema differs", lambda document: document.pop("reason")),
            (
                41,
                "identity differs",
                lambda document: document.__setitem__("manifest_id", "forged-r41"),
            ),
            (
                42,
                "paper-only authority differs",
                lambda document: document["authority"].__setitem__("paper_only", False),
            ),
            (
                43,
                "Phase 12 contract differs",
                lambda document: document["phase12_contract"].__setitem__(
                    "risk_policy_changed", True
                ),
            ),
            (
                44,
                "verification policy differs",
                lambda document: document["verification_scope"].__setitem__(
                    "offline_network_free", False
                ),
            ),
            (45, "bound-file set is invalid", lambda document: document.__setitem__("bound_files", [])),
            (
                46,
                "bound-file row is invalid",
                lambda document: document["bound_files"][0].pop("role"),
            ),
            (
                47,
                "bound-file set is ambiguous or differs",
                lambda document: document["bound_files"].append(
                    copy.deepcopy(document["bound_files"][0])
                ),
            ),
            (48, "bound-file set differs", lambda document: document["bound_files"].reverse()),
        )
        original_reader = autonomy_runtime._read_sealed_public_file
        cases = {revision: case for revision, *case in self.revision_cases}

        for revision, error, mutate in mutations:
            manifest_relative, loader_name, discovery_name = cases[revision]
            pristine = self._document(manifest_relative)
            document = copy.deepcopy(pristine)
            mutate(document)
            tampered_raw = _sealed_bytes(document)

            def read_public_file(
                root: Path,
                relative: str,
                *,
                maximum_bytes: int,
                label: str,
            ) -> bytes:
                if relative == manifest_relative:
                    return tampered_raw
                return original_reader(
                    root,
                    relative,
                    maximum_bytes=maximum_bytes,
                    label=label,
                )

            roles = {
                str(row["path"]): str(row["role"])
                for row in cast(list[dict[str, object]], pristine["bound_files"])
            }
            loader = cast(Callable[..., object], getattr(autonomy_runtime, loader_name))
            with self.subTest(revision=revision, error=error), (
                patch.object(
                    autonomy_runtime,
                    "_read_sealed_public_file",
                    side_effect=read_public_file,
                )
            ), patch.object(autonomy_runtime, discovery_name, return_value=roles), patch.object(
                autonomy_runtime, "_verify_current_bound_file"
            ), self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, error):
                loader(repository_root=REPOSITORY_ROOT)

    def test_historical_current_file_wrappers_preserve_revision_selection(self) -> None:
        marker = b"authenticated historical bytes"
        wrappers = (
            (48, autonomy_runtime.load_r48_current_bound_file),
            (47, autonomy_runtime.load_r47_current_bound_file),
            (43, autonomy_runtime.load_r43_current_bound_file),
            (42, autonomy_runtime.load_r42_current_bound_file),
            (41, autonomy_runtime.load_r41_current_bound_file),
            (40, autonomy_runtime.load_r40_current_bound_file),
        )
        for revision, wrapper in wrappers:
            with self.subTest(revision=revision), patch.object(
                autonomy_runtime,
                "_load_current_bound_file",
                return_value=marker,
            ) as load:
                self.assertEqual(
                    marker,
                    wrapper(
                        repository_root=REPOSITORY_ROOT,
                        relative_path="alpaca_bot/autonomy_runtime.py",
                    ),
                )
            self.assertEqual(
                f"r{revision} source-binding amendment",
                load.call_args.kwargs["manifest_label"],
            )
            self.assertEqual(
                getattr(
                    autonomy_runtime,
                    f"R{revision}_SOURCE_BINDING_AMENDMENT_MANIFEST",
                ),
                load.call_args.kwargs["manifest_relative"],
            )
            self.assertIs(
                getattr(
                    autonomy_runtime,
                    f"_load_source_binding_amendment_r{revision}",
                ),
                load.call_args.kwargs["loader"],
            )

    def test_r50_historical_loader_authenticates_predecessor_policy_and_rows(
        self,
    ) -> None:
        document = self._document(
            autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        raw = (
            REPOSITORY_ROOT / autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST
        ).read_bytes()
        roles = {
            str(row["path"]): str(row["role"])
            for row in cast(list[dict[str, object]], document["bound_files"])
        }
        observed: list[str] = []

        def verify_current_bound_file(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            row = next(
                row for row in document["bound_files"] if row["path"] == relative
            )
            self.assertEqual(REPOSITORY_ROOT.resolve(), repository_root)
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            self.assertEqual("r50 bound file", label)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime, "_discover_r50_bound_file_roles", return_value=roles
            ),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify_current_bound_file,
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment_r50(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(list(roles), observed)
        self.assertEqual(document["integrity"]["content_sha256"], amendment.content_sha256)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), amendment.manifest_byte_sha256)
        self.assertEqual(
            autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(REPOSITORY_ROOT).as_posix(),
        )

    def test_r50_historical_loader_rejects_resealed_contract_drift(self) -> None:
        document = self._document(
            autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document["phase12_contract"]["risk_policy_changed"] = True
        raw = _sealed_bytes(document)
        original_reader = autonomy_runtime._read_sealed_public_file

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with patch.object(
            autonomy_runtime,
            "_read_sealed_public_file",
            side_effect=read_public_file,
        ), self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r50 Phase 12 contract differs",
        ):
            autonomy_runtime._load_source_binding_amendment_r50(
                repository_root=REPOSITORY_ROOT
            )

    def test_r51_historical_loader_authenticates_predecessor_policy_and_rows(
        self,
    ) -> None:
        document = self._document(
            autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        raw = (
            REPOSITORY_ROOT / autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST
        ).read_bytes()
        roles = {
            str(row["path"]): str(row["role"])
            for row in cast(list[dict[str, object]], document["bound_files"])
        }
        observed: list[str] = []

        def verify_current_bound_file(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            row = next(
                row for row in document["bound_files"] if row["path"] == relative
            )
            self.assertEqual(REPOSITORY_ROOT.resolve(), repository_root)
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            self.assertEqual("r51 bound file", label)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime, "_discover_r51_bound_file_roles", return_value=roles
            ),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify_current_bound_file,
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment_r51(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(list(roles), observed)
        self.assertEqual(document["integrity"]["content_sha256"], amendment.content_sha256)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), amendment.manifest_byte_sha256)
        self.assertEqual(
            autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(REPOSITORY_ROOT).as_posix(),
        )

    def test_r51_historical_loader_rejects_resealed_contract_drift(self) -> None:
        document = self._document(
            autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document["phase12_contract"]["risk_policy_changed"] = True
        raw = _sealed_bytes(document)
        original_reader = autonomy_runtime._read_sealed_public_file

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with patch.object(
            autonomy_runtime,
            "_read_sealed_public_file",
            side_effect=read_public_file,
        ), self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r51 Phase 12 contract differs",
        ):
            autonomy_runtime._load_source_binding_amendment_r51(
                repository_root=REPOSITORY_ROOT
            )

    def test_r52_historical_loader_authenticates_predecessor_policy_and_rows(
        self,
    ) -> None:
        document = self._document(
            autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        raw = (
            REPOSITORY_ROOT / autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST
        ).read_bytes()
        roles = {
            str(row["path"]): str(row["role"])
            for row in cast(list[dict[str, object]], document["bound_files"])
        }
        observed: list[str] = []

        def verify_current_bound_file(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            row = next(
                row for row in document["bound_files"] if row["path"] == relative
            )
            self.assertEqual(REPOSITORY_ROOT.resolve(), repository_root)
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            self.assertEqual("r52 bound file", label)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime, "_discover_r52_bound_file_roles", return_value=roles
            ),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify_current_bound_file,
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment_r52(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(list(roles), observed)
        self.assertEqual(document["integrity"]["content_sha256"], amendment.content_sha256)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), amendment.manifest_byte_sha256)
        self.assertEqual(
            autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(REPOSITORY_ROOT).as_posix(),
        )

    def test_r52_historical_loader_rejects_resealed_contract_drift(self) -> None:
        document = self._document(
            autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document["phase12_contract"]["risk_policy_changed"] = True
        raw = _sealed_bytes(document)
        original_reader = autonomy_runtime._read_sealed_public_file

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with patch.object(
            autonomy_runtime,
            "_read_sealed_public_file",
            side_effect=read_public_file,
        ), self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r52 Phase 12 contract differs",
        ):
            autonomy_runtime._load_source_binding_amendment_r52(
                repository_root=REPOSITORY_ROOT
            )

    def test_r53_historical_loader_authenticates_predecessor_policy_and_rows(
        self,
    ) -> None:
        document = self._document(
            autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        raw = (
            REPOSITORY_ROOT / autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST
        ).read_bytes()
        roles = {
            str(row["path"]): str(row["role"])
            for row in cast(list[dict[str, object]], document["bound_files"])
        }
        observed: list[str] = []

        def verify_current_bound_file(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            row = next(
                row for row in document["bound_files"] if row["path"] == relative
            )
            self.assertEqual(REPOSITORY_ROOT.resolve(), repository_root)
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            self.assertEqual("r53 bound file", label)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime, "_discover_r53_bound_file_roles", return_value=roles
            ),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify_current_bound_file,
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment_r53(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(list(roles), observed)
        self.assertEqual(document["integrity"]["content_sha256"], amendment.content_sha256)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), amendment.manifest_byte_sha256)
        self.assertEqual(
            autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(REPOSITORY_ROOT).as_posix(),
        )

    def test_r53_historical_loader_rejects_resealed_contract_drift(self) -> None:
        document = self._document(
            autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document["phase12_contract"]["risk_policy_changed"] = True
        raw = _sealed_bytes(document)
        original_reader = autonomy_runtime._read_sealed_public_file

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with patch.object(
            autonomy_runtime,
            "_read_sealed_public_file",
            side_effect=read_public_file,
        ), self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r53 Phase 12 contract differs",
        ):
            autonomy_runtime._load_source_binding_amendment_r53(
                repository_root=REPOSITORY_ROOT
            )

    def test_r54_historical_loader_authenticates_predecessor_policy_and_rows(
        self,
    ) -> None:
        document = self._document(
            autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        raw = (
            REPOSITORY_ROOT / autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST
        ).read_bytes()
        roles = {
            str(row["path"]): str(row["role"])
            for row in cast(list[dict[str, object]], document["bound_files"])
        }
        observed: list[str] = []

        def verify_current_bound_file(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            row = next(
                row for row in document["bound_files"] if row["path"] == relative
            )
            self.assertEqual(REPOSITORY_ROOT.resolve(), repository_root)
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            self.assertEqual("r54 bound file", label)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime, "_discover_r54_bound_file_roles", return_value=roles
            ),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify_current_bound_file,
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment_r54(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(list(roles), observed)
        self.assertEqual(document["integrity"]["content_sha256"], amendment.content_sha256)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), amendment.manifest_byte_sha256)
        self.assertEqual(
            autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(REPOSITORY_ROOT).as_posix(),
        )

    def test_r54_historical_loader_rejects_resealed_contract_drift(self) -> None:
        document = self._document(
            autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document["phase12_contract"]["risk_policy_changed"] = True
        raw = _sealed_bytes(document)
        original_reader = autonomy_runtime._read_sealed_public_file

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with patch.object(
            autonomy_runtime,
            "_read_sealed_public_file",
            side_effect=read_public_file,
        ), self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r54 Phase 12 contract differs",
        ):
            autonomy_runtime._load_source_binding_amendment_r54(
                repository_root=REPOSITORY_ROOT
            )

    def test_r56_historical_loader_authenticates_predecessor_policy_and_rows(self) -> None:
        document = self._synthetic_r56_document()
        raw = _sealed_bytes(document)
        roles = {
            str(row["path"]): str(row["role"])
            for row in cast(list[dict[str, object]], document["bound_files"])
        }
        original_reader = autonomy_runtime._read_sealed_public_file
        observed: list[str] = []

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        def verify_current_bound_file(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            row = next(
                row for row in document["bound_files"] if row["path"] == relative
            )
            self.assertEqual(REPOSITORY_ROOT.resolve(), repository_root)
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            self.assertEqual("r56 bound file", label)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime,
                "_read_sealed_public_file",
                side_effect=read_public_file,
            ),
            patch.object(
                autonomy_runtime, "_discover_r56_bound_file_roles", return_value=roles
            ),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify_current_bound_file,
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment_r56(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(list(roles), observed)
        self.assertEqual(document["integrity"]["content_sha256"], amendment.content_sha256)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), amendment.manifest_byte_sha256)
        self.assertEqual(
            autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(REPOSITORY_ROOT).as_posix(),
        )

    def test_r56_historical_loader_rejects_resealed_contract_drift(self) -> None:
        document = self._synthetic_r56_document()
        document["phase12_contract"]["risk_policy_changed"] = True
        raw = _sealed_bytes(document)
        original_reader = autonomy_runtime._read_sealed_public_file

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with patch.object(
            autonomy_runtime,
            "_read_sealed_public_file",
            side_effect=read_public_file,
        ), self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r56 Phase 12 contract differs",
        ):
            autonomy_runtime._load_source_binding_amendment_r56(
                repository_root=REPOSITORY_ROOT
            )


    def test_r57_historical_loader_authenticates_predecessor_policy_and_rows(self) -> None:
        document = self._synthetic_r57_document()
        raw = _sealed_bytes(document)
        roles = {
            str(row["path"]): str(row["role"])
            for row in cast(list[dict[str, object]], document["bound_files"])
        }
        original_reader = autonomy_runtime._read_sealed_public_file
        observed: list[str] = []

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        def verify_current_bound_file(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            row = next(
                row for row in document["bound_files"] if row["path"] == relative
            )
            self.assertEqual(REPOSITORY_ROOT.resolve(), repository_root)
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            self.assertEqual("r57 bound file", label)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime,
                "_read_sealed_public_file",
                side_effect=read_public_file,
            ),
            patch.object(
                autonomy_runtime, "_discover_r57_bound_file_roles", return_value=roles
            ),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify_current_bound_file,
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment_r57(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(list(roles), observed)
        self.assertEqual(document["integrity"]["content_sha256"], amendment.content_sha256)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), amendment.manifest_byte_sha256)
        self.assertEqual(
            autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(REPOSITORY_ROOT).as_posix(),
        )

    def test_r57_historical_loader_rejects_resealed_contract_drift(self) -> None:
        document = self._synthetic_r57_document()
        document["phase12_contract"]["risk_policy_changed"] = True
        raw = _sealed_bytes(document)
        original_reader = autonomy_runtime._read_sealed_public_file

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with patch.object(
            autonomy_runtime,
            "_read_sealed_public_file",
            side_effect=read_public_file,
        ), self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r57 Phase 12 contract differs",
        ):
            autonomy_runtime._load_source_binding_amendment_r57(
                repository_root=REPOSITORY_ROOT
            )


    def test_r57_historical_loader_rejects_resealed_identity_policy_and_rows(self) -> None:
        """Synthetic shapes exercise fail-closed branches, not current-source proof."""
        pristine = self._synthetic_r57_document()
        roles = {str(row["path"]): str(row["role"]) for row in pristine["bound_files"]}
        mutations: tuple[tuple[str, Callable[[dict[str, Any]], None]], ...] = (
            ("schema differs", lambda d: d.pop("reason")),
            ("identity differs", lambda d: d.__setitem__("schema_version", "v56")),
            ("identity differs", lambda d: d.__setitem__("manifest_id", "forged-r57")),
            ("identity differs", lambda d: d.__setitem__("status", "UNSEALED")),
            ("identity differs", lambda d: d.__setitem__("approval_origin", "UNAUTHORIZED")),
            ("identity differs", lambda d: d.__setitem__("approval_timestamp_utc", "invalid")),
            ("identity differs", lambda d: d.__setitem__("approval_timestamp_utc", "2026-09-09T19:49:00Z")),
            ("identity differs", lambda d: d.__setitem__("reason", None)),
            ("identity differs", lambda d: d.__setitem__("reason", "")),
            ("identity differs", lambda d: d.__setitem__("reason", "bad\nreason")),
            ("identity differs", lambda d: d["immutable_predecessor"].__setitem__("content_sha256", "0" * 64)),
            ("paper-only authority differs", lambda d: d["authority"].__setitem__("paper_only", False)),
            ("Phase 12 contract differs", lambda d: d["phase12_contract"].__setitem__("risk_policy_changed", True)),
            ("verification policy differs", lambda d: d["private_material"].__setitem__("credential_values_included", True)),
            ("verification policy differs", lambda d: d["verification_scope"].__setitem__("offline_network_free", False)),
            ("bound-file set is invalid", lambda d: d.__setitem__("bound_files", None)),
            ("bound-file set is invalid", lambda d: d.__setitem__("bound_files", [])),
            ("bound-file row is invalid", lambda d: d["bound_files"].__setitem__(0, None)),
            ("bound-file row is invalid", lambda d: d["bound_files"][0].pop("role")),
            ("bound-file set is ambiguous or differs", lambda d: d["bound_files"][0].__setitem__("path", None)),
            ("bound-file set is ambiguous or differs", lambda d: d["bound_files"][0].__setitem__("role", "UNAUTHORIZED")),
            ("bound-file set is ambiguous or differs", lambda d: d["bound_files"].append(copy.deepcopy(d["bound_files"][0]))),
            ("bound-file set differs", lambda d: d["bound_files"].pop()),
            ("bound-file set differs", lambda d: d["bound_files"].reverse()),
        )
        original_reader = autonomy_runtime._read_sealed_public_file
        for index, (error, mutate) in enumerate(mutations):
            document = copy.deepcopy(pristine)
            mutate(document)
            raw = _sealed_bytes(document)

            def read(root: Path, relative: str, **kwargs: Any) -> bytes:
                if relative == autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST:
                    return raw
                return original_reader(root, relative, **kwargs)

            with (
                self.subTest(case=index, error=error),
                patch.object(autonomy_runtime, "_read_sealed_public_file", side_effect=read),
                patch.object(autonomy_runtime, "_discover_r57_bound_file_roles", return_value=roles),
                patch.object(autonomy_runtime, "_verify_current_bound_file"),
                self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, "r57 .*" + error),
            ):
                autonomy_runtime._load_source_binding_amendment_r57(repository_root=REPOSITORY_ROOT)


    def test_r61_current_loader_authenticates_predecessor_policy_and_rows(self) -> None:
        document = self._synthetic_r61_document()
        raw = _sealed_bytes(document)
        roles = {
            str(row["path"]): str(row["role"])
            for row in cast(list[dict[str, object]], document["bound_files"])
        }
        original_reader = autonomy_runtime._read_sealed_public_file
        observed: list[str] = []

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R61_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        def verify_current_bound_file(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            row = next(
                row for row in document["bound_files"] if row["path"] == relative
            )
            self.assertEqual(REPOSITORY_ROOT.resolve(), repository_root)
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            self.assertEqual("r61 bound file", label)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime,
                "_read_sealed_public_file",
                side_effect=read_public_file,
            ),
            patch.object(
                autonomy_runtime, "_discover_r61_bound_file_roles", return_value=roles
            ),
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=verify_current_bound_file,
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(list(roles), observed)
        self.assertEqual(document["integrity"]["content_sha256"], amendment.content_sha256)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), amendment.manifest_byte_sha256)
        self.assertEqual(
            autonomy_runtime.R61_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(REPOSITORY_ROOT).as_posix(),
        )

    def test_r61_current_loader_rejects_resealed_contract_drift(self) -> None:
        document = self._synthetic_r61_document()
        document["phase12_contract"]["risk_policy_changed"] = True
        raw = _sealed_bytes(document)
        original_reader = autonomy_runtime._read_sealed_public_file

        def read_public_file(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R61_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return raw
            return original_reader(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with patch.object(
            autonomy_runtime,
            "_read_sealed_public_file",
            side_effect=read_public_file,
        ), self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r61 Phase 12 contract differs",
        ):
            autonomy_runtime._load_source_binding_amendment(
                repository_root=REPOSITORY_ROOT
            )


    def test_r61_current_loader_rejects_resealed_identity_policy_and_rows(self) -> None:
        """Synthetic shapes exercise fail-closed branches, not current-source proof."""
        pristine = self._synthetic_r61_document()
        roles = {str(row["path"]): str(row["role"]) for row in pristine["bound_files"]}
        mutations: tuple[tuple[str, Callable[[dict[str, Any]], None]], ...] = (
            ("schema differs", lambda d: d.pop("reason")),
            ("identity differs", lambda d: d.__setitem__("schema_version", "v56")),
            ("identity differs", lambda d: d.__setitem__("manifest_id", "forged-r61")),
            ("identity differs", lambda d: d.__setitem__("status", "UNSEALED")),
            ("identity differs", lambda d: d.__setitem__("approval_origin", "UNAUTHORIZED")),
            ("identity differs", lambda d: d.__setitem__("approval_timestamp_utc", "invalid")),
            ("identity differs", lambda d: d.__setitem__("approval_timestamp_utc", "2026-09-09T19:49:00Z")),
            ("identity differs", lambda d: d.__setitem__("reason", None)),
            ("identity differs", lambda d: d.__setitem__("reason", "")),
            ("identity differs", lambda d: d.__setitem__("reason", "bad\nreason")),
            ("identity differs", lambda d: d["immutable_predecessor"].__setitem__("content_sha256", "0" * 64)),
            ("paper-only authority differs", lambda d: d["authority"].__setitem__("paper_only", False)),
            ("Phase 12 contract differs", lambda d: d["phase12_contract"].__setitem__("risk_policy_changed", True)),
            ("verification policy differs", lambda d: d["private_material"].__setitem__("credential_values_included", True)),
            ("verification policy differs", lambda d: d["verification_scope"].__setitem__("offline_network_free", False)),
            ("bound-file set is invalid", lambda d: d.__setitem__("bound_files", None)),
            ("bound-file set is invalid", lambda d: d.__setitem__("bound_files", [])),
            ("bound-file row is invalid", lambda d: d["bound_files"].__setitem__(0, None)),
            ("bound-file row is invalid", lambda d: d["bound_files"][0].pop("role")),
            ("bound-file set is ambiguous or differs", lambda d: d["bound_files"][0].__setitem__("path", None)),
            ("bound-file set is ambiguous or differs", lambda d: d["bound_files"][0].__setitem__("role", "UNAUTHORIZED")),
            ("bound-file set is ambiguous or differs", lambda d: d["bound_files"].append(copy.deepcopy(d["bound_files"][0]))),
            ("bound-file set differs", lambda d: d["bound_files"].pop()),
            ("bound-file set differs", lambda d: d["bound_files"].reverse()),
        )
        original_reader = autonomy_runtime._read_sealed_public_file
        for index, (error, mutate) in enumerate(mutations):
            document = copy.deepcopy(pristine)
            mutate(document)
            raw = _sealed_bytes(document)

            def read(root: Path, relative: str, **kwargs: Any) -> bytes:
                if relative == autonomy_runtime.R61_SOURCE_BINDING_AMENDMENT_MANIFEST:
                    return raw
                return original_reader(root, relative, **kwargs)

            with (
                self.subTest(case=index, error=error),
                patch.object(autonomy_runtime, "_read_sealed_public_file", side_effect=read),
                patch.object(autonomy_runtime, "_discover_r61_bound_file_roles", return_value=roles),
                patch.object(autonomy_runtime, "_verify_current_bound_file"),
                self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, "r61 .*" + error),
            ):
                autonomy_runtime._load_source_binding_amendment(repository_root=REPOSITORY_ROOT)


if __name__ == "__main__":
    unittest.main()
