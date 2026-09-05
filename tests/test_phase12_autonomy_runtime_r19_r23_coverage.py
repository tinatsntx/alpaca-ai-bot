from __future__ import annotations

import hashlib
import json
import unittest
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from unittest.mock import patch

from alpaca_bot import autonomy_runtime


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


class R19ThroughR23SourceBindingCoverageTests(unittest.TestCase):
    """Exercise the authenticated late source-binding loader chain offline."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.documents = {
            revision: cls._authenticate_manifest(revision) for revision in range(19, 24)
        }
        r24_path = (
            REPOSITORY_ROOT
            / autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        r24_raw = r24_path.read_bytes()
        r24 = json.loads(r24_raw)
        canonical = json.dumps(
            {key: value for key, value in r24.items() if key != "integrity"},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
        if hashlib.sha256(canonical).hexdigest() != r24["integrity"]["content_sha256"]:
            raise AssertionError("r24 canonical content identity differs")
        cls.r24_rows = {row["path"]: row for row in r24["bound_files"]}

    @classmethod
    def _authenticate_manifest(cls, revision: int) -> dict[str, Any]:
        relative = getattr(
            autonomy_runtime, f"R{revision}_SOURCE_BINDING_AMENDMENT_MANIFEST"
        )
        raw = (REPOSITORY_ROOT / relative).read_bytes()
        expected_byte_sha256 = getattr(
            autonomy_runtime,
            f"PINNED_R{revision}_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
        )
        if expected_byte_sha256 != hashlib.sha256(raw).hexdigest():
            raise AssertionError(f"r{revision} manifest byte identity differs")
        document = json.loads(raw)
        canonical = json.dumps(
            {key: value for key, value in document.items() if key != "integrity"},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
        content_sha256 = getattr(
            autonomy_runtime,
            f"PINNED_R{revision}_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
        )
        if content_sha256 != hashlib.sha256(canonical).hexdigest():
            raise AssertionError(f"r{revision} canonical content identity differs")
        if content_sha256 != document["integrity"]["content_sha256"]:
            raise AssertionError(f"r{revision} claimed content identity differs")
        return document

    @classmethod
    def _current_successor(cls, row: Mapping[str, object]) -> dict[str, object]:
        relative = str(row["path"])
        r24_row = cls.r24_rows[relative]
        body = (REPOSITORY_ROOT / relative).read_bytes()
        if r24_row["length_bytes"] != len(body):
            raise AssertionError(f"r24 length identity differs for {relative}")
        if r24_row["sha256"] != hashlib.sha256(body).hexdigest():
            raise AssertionError(f"r24 digest identity differs for {relative}")
        return {
            **row,
            "prior_length_bytes": row["effective_length_bytes"],
            "prior_sha256": row["effective_sha256"],
            "effective_length_bytes": r24_row["length_bytes"],
            "effective_sha256": r24_row["sha256"],
        }

    @staticmethod
    def _replacement_key(row: Mapping[str, object]) -> tuple[str, str, str]:
        return (
            str(row["parent_manifest"]),
            str(row["binding_group"]),
            str(row["path"]),
        )

    @staticmethod
    def _predecessor(revision: int) -> autonomy_runtime.SourceBindingAmendment:
        return autonomy_runtime.SourceBindingAmendment(
            content_sha256=getattr(
                autonomy_runtime,
                f"PINNED_R{revision}_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
            ),
            manifest_byte_sha256=getattr(
                autonomy_runtime,
                f"PINNED_R{revision}_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
            ),
            replacements={
                key: {
                    "prior_length_bytes": 1,
                    "prior_sha256": "0" * 64,
                }
                for key in autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS
            },
            path=(
                REPOSITORY_ROOT
                / getattr(
                    autonomy_runtime,
                    f"R{revision}_SOURCE_BINDING_AMENDMENT_MANIFEST",
                )
            ),
        )

    @staticmethod
    def _record_current_files(
        observed: list[tuple[str, object, object, str]],
    ):  # noqa: ANN205
        def record(
            _repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            if not isinstance(expected_length, int):
                raise AssertionError(f"{label} length is not an integer")
            if not isinstance(expected_sha256, str) or len(expected_sha256) != 64:
                raise AssertionError(f"{label} digest is not a SHA-256 identity")
            observed.append((relative, expected_length, expected_sha256, label))

        return record

    def test_r19_accepts_authenticated_manifest_and_r24_current_successor(self) -> None:
        document = self.documents[19]
        replacements = {
            self._replacement_key(row): self._current_successor(row)
            for row in document["replacements"]
        }
        companions = {
            row["path"]: self._current_successor(row)
            for row in document["companion_bindings"]
        }
        with patch.object(
            autonomy_runtime,
            "_load_r18_source_binding_amendment",
            return_value=self._predecessor(18),
        ):
            binding = autonomy_runtime._load_r19_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements=replacements,
                successor_companion_bindings=companions,
                successor_new_source_bindings={},
                successor_framework_bindings={},
            )

        self.assertEqual(
            autonomy_runtime.PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            binding.content_sha256,
        )
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(binding.replacements),
        )

    def test_r19_rejects_non_descending_successor(self) -> None:
        document = self.documents[19]
        replacement = document["replacements"][0]
        successor = self._current_successor(replacement)
        successor["prior_sha256"] = "f" * 64
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r20 replacement does not descend from r19",
        ):
            autonomy_runtime._load_r19_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements={self._replacement_key(replacement): successor},
                successor_companion_bindings={
                    row["path"]: self._current_successor(row)
                    for row in document["companion_bindings"]
                },
                successor_new_source_bindings={},
                successor_framework_bindings={},
            )

    def test_r20_accepts_authenticated_manifest_and_r24_current_successor(self) -> None:
        document = self.documents[20]
        replacements = {
            self._replacement_key(row): self._current_successor(row)
            for row in document["replacements"]
        }
        companions = {
            row["path"]: self._current_successor(row)
            for row in document["companion_bindings"]
        }
        with patch.object(
            autonomy_runtime,
            "_load_r19_source_binding_amendment",
            return_value=self._predecessor(19),
        ):
            binding = autonomy_runtime._load_r20_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements=replacements,
                successor_companion_bindings=companions,
                successor_new_source_bindings={},
                successor_framework_bindings={},
            )

        self.assertEqual(
            autonomy_runtime.PINNED_R20_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            binding.content_sha256,
        )
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(binding.replacements),
        )

    def test_r20_rejects_non_descending_companion(self) -> None:
        document = self.documents[20]
        companions = {
            row["path"]: self._current_successor(row)
            for row in document["companion_bindings"]
        }
        companions[document["companion_bindings"][0]["path"]]["prior_length_bytes"] = 0
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r21 companion does not descend from r20",
        ):
            autonomy_runtime._load_r20_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements={},
                successor_companion_bindings=companions,
                successor_new_source_bindings={},
                successor_framework_bindings={},
            )

    def test_r21_accepts_authenticated_topology(self) -> None:
        document = self.documents[21]
        observed: list[tuple[str, object, object, str]] = []
        with (
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=self._record_current_files(observed),
            ),
            patch.object(
                autonomy_runtime,
                "_load_paper_execution_authority_dependency",
                return_value=document["paper_execution_authority_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_dynamic_capture_r7_dependency",
                return_value=document["dynamic_capture_r7_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_r20_source_binding_amendment",
                return_value=self._predecessor(20),
            ),
        ):
            binding = autonomy_runtime._load_r21_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements={},
                successor_companion_bindings={},
                successor_new_source_bindings={},
                successor_verification_companions={},
                successor_framework_bindings={},
                successor_dynamic_replacements={},
            )

        self.assertEqual(
            autonomy_runtime.PINNED_R21_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            binding.content_sha256,
        )
        self.assertGreater(len(observed), 10)
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(binding.replacements),
        )

    def test_r21_rejects_dynamic_dependency_drift(self) -> None:
        document = self.documents[21]
        with (
            patch.object(
                autonomy_runtime,
                "_load_paper_execution_authority_dependency",
                return_value=document["paper_execution_authority_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_dynamic_capture_r7_dependency",
                return_value={"artifact_path": "tampered"},
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r21 dynamic r7 dependency differs",
            ),
        ):
            autonomy_runtime._load_r21_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements={},
                successor_companion_bindings={},
                successor_new_source_bindings={},
                successor_verification_companions={},
                successor_framework_bindings={},
                successor_dynamic_replacements={},
            )

    def test_r22_accepts_authenticated_topology(self) -> None:
        document = self.documents[22]
        observed: list[tuple[str, object, object, str]] = []
        with (
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=self._record_current_files(observed),
            ),
            patch.object(
                autonomy_runtime,
                "_load_paper_execution_authority_dependency",
                return_value=document["paper_execution_authority_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_dynamic_capture_r7_dependency",
                return_value=document["dynamic_capture_r7_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_r21_source_binding_amendment",
                return_value=self._predecessor(21),
            ),
        ):
            binding = autonomy_runtime._load_r22_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements={},
                successor_companion_bindings={},
                successor_framework_bindings={},
                successor_dynamic_replacements={},
                successor_verification_companions={},
            )

        self.assertEqual(
            autonomy_runtime.PINNED_R22_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            binding.content_sha256,
        )
        self.assertGreater(len(observed), 5)
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(binding.replacements),
        )

    def test_r22_rejects_non_descending_replacement(self) -> None:
        document = self.documents[22]
        replacement = document["replacements"][0]
        successor = {**replacement, "prior_sha256": "f" * 64}
        with (
            patch.object(
                autonomy_runtime,
                "_load_paper_execution_authority_dependency",
                return_value=document["paper_execution_authority_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_dynamic_capture_r7_dependency",
                return_value=document["dynamic_capture_r7_dependency"],
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r23 replacement does not descend from r22",
            ),
        ):
            autonomy_runtime._load_r22_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements={self._replacement_key(replacement): successor},
                successor_companion_bindings={},
                successor_framework_bindings={},
                successor_dynamic_replacements={},
                successor_verification_companions={},
            )

    def test_r23_accepts_authenticated_topology(self) -> None:
        document = self.documents[23]
        observed: list[tuple[str, object, object, str]] = []
        with (
            patch.object(
                autonomy_runtime,
                "_verify_current_bound_file",
                side_effect=self._record_current_files(observed),
            ),
            patch.object(
                autonomy_runtime,
                "_load_paper_execution_authority_dependency",
                return_value=document["paper_execution_authority_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_dynamic_capture_r7_dependency",
                return_value=document["dynamic_capture_r7_dependency"],
            ),
            patch.object(
                autonomy_runtime,
                "_load_r22_source_binding_amendment",
                return_value=self._predecessor(22),
            ),
        ):
            binding = autonomy_runtime._load_r23_source_binding_amendment(
                repository_root=REPOSITORY_ROOT
            )

        self.assertEqual(
            autonomy_runtime.PINNED_R23_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            binding.content_sha256,
        )
        self.assertGreater(len(observed), 10)
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(binding.replacements),
        )

    def test_r23_rejects_resealed_schema_tamper(self) -> None:
        document = json.loads(json.dumps(self.documents[23]))
        document.pop("documentation_bindings")
        document["integrity"] = self._resealed_integrity(document)
        tampered = (json.dumps(document, indent=2) + "\n").encode()
        original = autonomy_runtime._read_sealed_public_file

        def read_tampered(
            root: Path,
            relative: str,
            *,
            maximum_bytes: int,
            label: str,
        ) -> bytes:
            if relative == autonomy_runtime.R23_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return tampered
            return original(
                root,
                relative,
                maximum_bytes=maximum_bytes,
                label=label,
            )

        with (
            patch.object(
                autonomy_runtime,
                "_read_sealed_public_file",
                side_effect=read_tampered,
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r23 source-binding amendment schema differs",
            ),
        ):
            autonomy_runtime._load_r23_source_binding_amendment(
                repository_root=REPOSITORY_ROOT
            )

    @staticmethod
    def _resealed_integrity(document: Mapping[str, object]) -> dict[str, str]:
        canonical = json.dumps(
            {key: value for key, value in document.items() if key != "integrity"},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
        digest = hashlib.sha256(canonical).hexdigest()
        return {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": digest,
            "content_address": f"sha256:{digest}",
        }


if __name__ == "__main__":
    unittest.main()
