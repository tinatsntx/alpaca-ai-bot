from __future__ import annotations

import copy
import hashlib
import json
import unittest
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from unittest.mock import patch

from alpaca_bot import autonomy_runtime


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]

ManifestSpec = tuple[str, str, str]
ReplacementKey = tuple[str, str, str]

R1_R6_MANIFESTS: tuple[ManifestSpec, ...] = (
    (
        autonomy_runtime.ROOT_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime.PINNED_ROOT_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        autonomy_runtime.PINNED_ROOT_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    ),
    (
        autonomy_runtime.PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime.PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        autonomy_runtime.PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    ),
    (
        autonomy_runtime.R3_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime.PINNED_R3_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        autonomy_runtime.PINNED_R3_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    ),
    (
        autonomy_runtime.R4_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime.PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        autonomy_runtime.PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    ),
    (
        autonomy_runtime.R5_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime.PINNED_R5_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        autonomy_runtime.PINNED_R5_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    ),
    (
        autonomy_runtime.R6_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime.PINNED_R6_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        autonomy_runtime.PINNED_R6_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    ),
)


def _canonical_content(document: Mapping[str, object]) -> bytes:
    material = {key: value for key, value in document.items() if key != "integrity"}
    return json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _authenticate_manifest(spec: ManifestSpec) -> dict[str, Any]:
    relative, expected_byte_sha256, expected_content_sha256 = spec
    raw = (REPOSITORY_ROOT / relative).read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_byte_sha256:
        raise AssertionError(f"committed {relative} byte binding changed")
    document = json.loads(raw.decode("utf-8"))
    if not isinstance(document, dict):
        raise AssertionError(f"committed {relative} root is not an object")
    if (
        hashlib.sha256(_canonical_content(document)).hexdigest()
        != expected_content_sha256
    ):
        raise AssertionError(f"committed {relative} content binding changed")
    if document.get("integrity", {}).get("content_sha256") != expected_content_sha256:
        raise AssertionError(f"committed {relative} integrity claim changed")
    return document


def _reseal(document: dict[str, Any]) -> bytes:
    claimed = hashlib.sha256(_canonical_content(document)).hexdigest()
    integrity = document["integrity"]
    if not isinstance(integrity, dict):
        raise AssertionError("fixture integrity must be an object")
    integrity["content_sha256"] = claimed
    integrity["content_address"] = f"sha256:{claimed}"
    return json.dumps(document, indent=2, ensure_ascii=False).encode("utf-8") + b"\n"


def _successor_boundary(
    documents: list[dict[str, Any]],
) -> dict[ReplacementKey, Mapping[str, object]]:
    successors: dict[ReplacementKey, Mapping[str, object]] = {}
    for document in documents:
        replacements = document.get("replacements")
        if not isinstance(replacements, list):
            raise AssertionError("authenticated replacement list is unavailable")
        for raw_row in replacements:
            if not isinstance(raw_row, dict):
                raise AssertionError("authenticated replacement row is invalid")
            key = (
                str(raw_row["parent_manifest"]),
                str(raw_row["binding_group"]),
                str(raw_row["path"]),
            )
            successors[key] = {
                "prior_length_bytes": raw_row["effective_length_bytes"],
                "prior_sha256": raw_row["effective_sha256"],
            }
    return successors


def _replace_manifest_bytes(relative: str, replacement: bytes):
    original_read_bytes = Path.read_bytes
    target = (REPOSITORY_ROOT / relative).resolve()

    def read_bytes(path: Path) -> bytes:
        if path.resolve() == target:
            return replacement
        return original_read_bytes(path)

    return patch.object(Path, "read_bytes", new=read_bytes)


class EarlySourceBindingCoverageTests(unittest.TestCase):
    """Exercise authenticated r1-r6 lineage without historical Git objects."""

    def setUp(self) -> None:
        self.documents = [_authenticate_manifest(spec) for spec in R1_R6_MANIFESTS]

    def test_r1_through_r6_chain_accepts_authenticated_artifacts(self) -> None:
        successors = _successor_boundary(self.documents[1:])

        binding = autonomy_runtime._load_r6_source_binding_amendment(
            repository_root=REPOSITORY_ROOT,
            successor_replacements=successors,
        )

        self.assertEqual(
            autonomy_runtime.PINNED_R6_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
            binding.content_sha256,
        )
        self.assertEqual(
            autonomy_runtime.PINNED_R6_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            binding.manifest_byte_sha256,
        )
        self.assertEqual(
            REPOSITORY_ROOT / autonomy_runtime.R6_SOURCE_BINDING_AMENDMENT_MANIFEST,
            binding.path,
        )
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_R7_CHAIN_REPLACEMENTS,
            tuple(binding.replacements),
        )
        first_key = autonomy_runtime.SOURCE_BINDING_AMENDMENT_R2_REPLACEMENTS[0]
        r2_first = self.documents[1]["replacements"][0]
        self.assertEqual(
            r2_first["prior_sha256"],
            binding.replacements[first_key]["prior_sha256"],
        )

    def test_r2_rejects_malformed_json(self) -> None:
        successors = _successor_boundary(self.documents[1:2])
        relative = autonomy_runtime.PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST

        with (
            _replace_manifest_bytes(relative, b"{"),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "source-binding amendment is invalid JSON",
            ),
        ):
            autonomy_runtime._load_r2_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements=successors,
            )

    def test_r3_rejects_non_object_root(self) -> None:
        successors = _successor_boundary(self.documents[1:3])
        relative = autonomy_runtime.R3_SOURCE_BINDING_AMENDMENT_MANIFEST

        with (
            _replace_manifest_bytes(relative, b"[]"),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "source-binding amendment root is invalid",
            ),
        ):
            autonomy_runtime._load_r3_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements=successors,
            )

    def test_r4_rejects_reordered_replacement_topology(self) -> None:
        document = copy.deepcopy(self.documents[3])
        document["replacements"] = list(reversed(document["replacements"]))
        successors = _successor_boundary(self.documents[1:4])
        relative = autonomy_runtime.R4_SOURCE_BINDING_AMENDMENT_MANIFEST

        with (
            _replace_manifest_bytes(relative, _reseal(document)),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "source-binding amendment replacement order is invalid",
            ),
        ):
            autonomy_runtime._load_r4_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements=successors,
            )

    def test_r5_rejects_malformed_replacement_row(self) -> None:
        document = copy.deepcopy(self.documents[4])
        document["replacements"][0]["effective_length_bytes"] = True
        successors = _successor_boundary(self.documents[1:5])
        relative = autonomy_runtime.R5_SOURCE_BINDING_AMENDMENT_MANIFEST

        with (
            _replace_manifest_bytes(relative, _reseal(document)),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "source-binding amendment row is invalid",
            ),
        ):
            autonomy_runtime._load_r5_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements=successors,
            )

    def test_r6_rejects_broken_successor_continuity(self) -> None:
        successors = _successor_boundary(self.documents[1:])
        key = autonomy_runtime.SOURCE_BINDING_AMENDMENT_R6_REPLACEMENTS[0]
        successors[key] = {
            **successors[key],
            "prior_sha256": "0" * 64,
        }

        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "source-binding amendment successor lineage did not verify",
        ):
            autonomy_runtime._load_r6_source_binding_amendment(
                repository_root=REPOSITORY_ROOT,
                successor_replacements=successors,
            )


if __name__ == "__main__":
    unittest.main()
