from __future__ import annotations

import copy
import hashlib
import json
import tempfile
import unittest
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import Any
from unittest.mock import patch

from alpaca_bot import autonomy_runtime


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


class HistoricalR37ThroughR43LoaderTests(unittest.TestCase):
    """Exercise the real historical closure loaders without network or brokers."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.authentic_documents: dict[int, dict[str, Any]] = {}
        cls.synthetic_documents: dict[int, dict[str, Any]] = {}
        for revision in range(36, 44):
            relative = cls._manifest_relative(revision)
            raw = (REPOSITORY_ROOT / relative).read_bytes()
            cls.authentic_documents[revision] = json.loads(raw)
        for revision in range(37, 44):
            cls.synthetic_documents[revision] = cls._current_closure_document(
                revision
            )

    @staticmethod
    def _manifest_relative(revision: int) -> str:
        return str(
            getattr(
                autonomy_runtime,
                f"R{revision}_SOURCE_BINDING_AMENDMENT_MANIFEST",
            )
        )

    @staticmethod
    def _loader(revision: int):  # noqa: ANN205
        return getattr(
            autonomy_runtime,
            f"_load_source_binding_amendment_r{revision}",
        )

    @classmethod
    def _current_closure_document(cls, revision: int) -> dict[str, Any]:
        document = copy.deepcopy(cls.authentic_documents[revision])
        excluded = autonomy_runtime._source_binding_topology_exclusions(
            cls._manifest_relative(revision)
        )
        if revision < 42:
            roles = autonomy_runtime._discover_r36_bound_file_roles(
                REPOSITORY_ROOT,
                excluded_bound_files=excluded,
            )
        elif revision == 42:
            roles = autonomy_runtime._discover_r42_bound_file_roles(
                REPOSITORY_ROOT,
                excluded_bound_files=excluded,
            )
        else:
            roles = autonomy_runtime._discover_r43_bound_file_roles(
                REPOSITORY_ROOT,
                excluded_bound_files=excluded,
            )
        rows: list[dict[str, object]] = []
        for relative, role in roles.items():
            body = REPOSITORY_ROOT.joinpath(
                *PurePosixPath(relative).parts
            ).read_bytes()
            rows.append(
                {
                    "path": relative,
                    "role": role,
                    "length_bytes": len(body),
                    "sha256": hashlib.sha256(body).hexdigest(),
                }
            )
        document["bound_files"] = rows
        cls._reseal(document)
        return document

    @staticmethod
    def _reseal(document: dict[str, Any]) -> None:
        canonical = json.dumps(
            {key: value for key, value in document.items() if key != "integrity"},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
        digest = hashlib.sha256(canonical).hexdigest()
        document["integrity"] = {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": digest,
            "content_address": f"sha256:{digest}",
        }

    @staticmethod
    def _encoded(document: Mapping[str, object]) -> bytes:
        return (json.dumps(document, indent=2) + "\n").encode()

    @classmethod
    @contextmanager
    def _serve_manifest(
        cls,
        revision: int,
        raw: bytes,
    ) -> Iterator[None]:
        relative = cls._manifest_relative(revision)
        original = autonomy_runtime._read_sealed_public_file

        def read(
            repository_root: Path,
            candidate: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if candidate == relative:
                return raw
            return original(
                repository_root,
                candidate,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with patch.object(
            autonomy_runtime,
            "_read_sealed_public_file",
            side_effect=read,
        ):
            yield

    def _mutated_document(self, revision: int) -> dict[str, Any]:
        return copy.deepcopy(self.synthetic_documents[revision])

    @classmethod
    @contextmanager
    def _fast_validation_dependencies(
        cls,
        revision: int,
        *,
        predecessor: Mapping[str, object] | None = None,
    ) -> Iterator[None]:
        """Keep rejection tests focused after the fully real happy-path proof."""

        roles = {
            str(row["path"]): str(row["role"])
            for row in cls.synthetic_documents[revision]["bound_files"]
        }
        predecessor_document = (
            cls.authentic_documents[revision - 1]
            if predecessor is None
            else predecessor
        )
        with (
            patch.object(
                autonomy_runtime,
                "_verify_r24_predecessor_artifact_dag",
                return_value=predecessor_document,
            ),
            patch.object(
                autonomy_runtime,
                "_discover_r36_bound_file_roles",
                return_value=roles,
            ),
            patch.object(
                autonomy_runtime,
                "_discover_r42_bound_file_roles",
                return_value=roles,
            ),
            patch.object(
                autonomy_runtime,
                "_discover_r43_bound_file_roles",
                return_value=roles,
            ),
            patch.object(autonomy_runtime, "_verify_current_bound_file"),
        ):
            yield

    def test_checked_in_manifests_retain_pinned_byte_and_content_identity(self) -> None:
        for revision in range(37, 44):
            with self.subTest(revision=revision):
                relative = self._manifest_relative(revision)
                raw = (REPOSITORY_ROOT / relative).read_bytes()
                self.assertEqual(
                    getattr(
                        autonomy_runtime,
                        f"PINNED_R{revision}_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
                    ),
                    len(raw),
                )
                self.assertEqual(
                    getattr(
                        autonomy_runtime,
                        f"PINNED_R{revision}_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
                    ),
                    hashlib.sha256(raw).hexdigest(),
                )
                document = self.authentic_documents[revision]
                canonical = json.dumps(
                    {
                        key: value
                        for key, value in document.items()
                        if key != "integrity"
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                ).encode()
                self.assertEqual(
                    getattr(
                        autonomy_runtime,
                        f"PINNED_R{revision}_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
                    ),
                    hashlib.sha256(canonical).hexdigest(),
                )

    def test_all_historical_loaders_accept_authenticated_current_closures(self) -> None:
        for revision in range(37, 44):
            with self.subTest(revision=revision):
                document = self.synthetic_documents[revision]
                raw = self._encoded(document)
                with self._serve_manifest(revision, raw):
                    binding = self._loader(revision)(repository_root=REPOSITORY_ROOT)

                self.assertEqual(
                    document["integrity"]["content_sha256"],
                    binding.content_sha256,
                )
                self.assertEqual(hashlib.sha256(raw).hexdigest(), binding.manifest_byte_sha256)
                self.assertEqual(
                    REPOSITORY_ROOT / self._manifest_relative(revision),
                    binding.path,
                )
                self.assertEqual(
                    autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
                    tuple(binding.replacements),
                )

    def test_r37_rejects_unsealed_content_tamper(self) -> None:
        document = self._mutated_document(37)
        document["reason"] = f"{document['reason']} tampered"
        with (
            self._serve_manifest(37, self._encoded(document)),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r37 source-binding amendment content integrity differs",
            ),
        ):
            self._loader(37)(repository_root=REPOSITORY_ROOT)

    def test_r38_rejects_resealed_schema_change(self) -> None:
        document = self._mutated_document(38)
        document.pop("verification_scope")
        self._reseal(document)
        with (
            self._serve_manifest(38, self._encoded(document)),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r38 source-binding amendment schema differs",
            ),
        ):
            self._loader(38)(repository_root=REPOSITORY_ROOT)

    def test_r39_rejects_resealed_predecessor_lineage_change(self) -> None:
        document = self._mutated_document(39)
        document["immutable_predecessor"]["content_sha256"] = "0" * 64
        self._reseal(document)
        with (
            self._serve_manifest(39, self._encoded(document)),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r39 source-binding amendment identity differs",
            ),
        ):
            self._loader(39)(repository_root=REPOSITORY_ROOT)

    def test_r40_rejects_resealed_authority_expansion(self) -> None:
        document = self._mutated_document(40)
        document["authority"] = {
            **document["authority"],
            "live_money_authority": "ADDED",
        }
        self._reseal(document)
        with (
            self._serve_manifest(40, self._encoded(document)),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r40 paper-only authority differs",
            ),
        ):
            self._loader(40)(repository_root=REPOSITORY_ROOT)

    def test_r41_rejects_incomplete_bound_file_closure(self) -> None:
        document = self._mutated_document(41)
        document["bound_files"].pop()
        self._reseal(document)
        with (
            self._serve_manifest(41, self._encoded(document)),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r41 bound-file set differs",
            ),
        ):
            self._loader(41)(repository_root=REPOSITORY_ROOT)

    def test_r42_rejects_duplicate_bound_file(self) -> None:
        document = self._mutated_document(42)
        document["bound_files"].append(copy.deepcopy(document["bound_files"][0]))
        self._reseal(document)
        with (
            self._serve_manifest(42, self._encoded(document)),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r42 bound-file set is ambiguous or differs",
            ),
        ):
            self._loader(42)(repository_root=REPOSITORY_ROOT)

    def test_r43_rejects_missing_manifest_file(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r43 source-binding amendment is unavailable or unsafe",
            ):
                self._loader(43)(repository_root=Path(temporary))

    def test_every_copied_loader_rejects_each_sealed_policy_and_closure_drift(
        self,
    ) -> None:
        def remove_schema_field(document: dict[str, Any]) -> None:
            document.pop("verification_scope")

        def change_identity(document: dict[str, Any]) -> None:
            document["status"] = "UNSEALED"

        def expand_authority(document: dict[str, Any]) -> None:
            document["authority"] = {
                **document["authority"],
                "live_money_authority": "ADDED",
            }

        def change_contract(document: dict[str, Any]) -> None:
            document["phase12_contract"] = {
                **document["phase12_contract"],
                "paper_only": False,
            }

        def change_verification_policy(document: dict[str, Any]) -> None:
            document["private_material"] = {
                **document["private_material"],
                "operator_credentials": "EMBEDDED",
            }

        def remove_closure(document: dict[str, Any]) -> None:
            document["bound_files"] = []

        def invalidate_row(document: dict[str, Any]) -> None:
            document["bound_files"][0]["unexpected"] = True

        def duplicate_row(document: dict[str, Any]) -> None:
            document["bound_files"].append(
                copy.deepcopy(document["bound_files"][0])
            )

        def make_closure_incomplete(document: dict[str, Any]) -> None:
            document["bound_files"].pop()

        for revision in range(37, 44):
            cases = (
                (
                    "schema",
                    remove_schema_field,
                    f"r{revision} source-binding amendment schema differs",
                ),
                (
                    "identity",
                    change_identity,
                    f"r{revision} source-binding amendment identity differs",
                ),
                (
                    "authority",
                    expand_authority,
                    f"r{revision} paper-only authority differs",
                ),
                (
                    "contract",
                    change_contract,
                    f"r{revision} Phase 12 contract differs",
                ),
                (
                    "verification policy",
                    change_verification_policy,
                    f"r{revision} verification policy differs",
                ),
                (
                    "empty closure",
                    remove_closure,
                    f"r{revision} bound-file set is invalid",
                ),
                (
                    "row schema",
                    invalidate_row,
                    f"r{revision} bound-file row is invalid",
                ),
                (
                    "duplicate",
                    duplicate_row,
                    f"r{revision} bound-file set is ambiguous or differs",
                ),
                (
                    "incomplete closure",
                    make_closure_incomplete,
                    f"r{revision} bound-file set differs",
                ),
            )
            for label, mutate, expected in cases:
                with self.subTest(revision=revision, rejection=label):
                    document = self._mutated_document(revision)
                    mutate(document)
                    self._reseal(document)
                    with (
                        self._serve_manifest(revision, self._encoded(document)),
                        self._fast_validation_dependencies(revision),
                        self.assertRaisesRegex(
                            autonomy_runtime.TrustedRuntimeError,
                            expected,
                        ),
                    ):
                        self._loader(revision)(repository_root=REPOSITORY_ROOT)

    def test_r37_and_r38_reject_invalid_predecessor_contract_shape(self) -> None:
        for revision in (37, 38):
            with self.subTest(revision=revision):
                predecessor = copy.deepcopy(
                    self.authentic_documents[revision - 1]
                )
                predecessor["phase12_contract"] = None
                document = self.synthetic_documents[revision]
                with (
                    self._serve_manifest(revision, self._encoded(document)),
                    self._fast_validation_dependencies(
                        revision,
                        predecessor=predecessor,
                    ),
                    self.assertRaisesRegex(
                        autonomy_runtime.TrustedRuntimeError,
                        f"r{revision} predecessor Phase 12 contract is invalid",
                    ),
                ):
                    self._loader(revision)(repository_root=REPOSITORY_ROOT)


if __name__ == "__main__":
    unittest.main()
