from __future__ import annotations

import copy
import hashlib
import json
import unittest
from collections.abc import Callable, Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import patch

from alpaca_bot import autonomy_runtime


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
_REAL_READ_BYTES = Path.read_bytes
_REAL_SHA256 = hashlib.sha256
ReplacementKey = tuple[str, str, str]


def _replacement_key(row: Mapping[str, object]) -> ReplacementKey:
    return (
        str(row["parent_manifest"]),
        str(row["binding_group"]),
        str(row["path"]),
    )


def _replacement_map(document: Mapping[str, object]) -> dict[ReplacementKey, Any]:
    rows = document.get("replacements", [])
    assert isinstance(rows, list)
    return {_replacement_key(row): row for row in rows}


def _path_map(document: Mapping[str, object], field: str) -> dict[str, Any]:
    rows = document.get(field, [])
    assert isinstance(rows, list)
    return {str(row["path"]): row for row in rows}


def _canonical_content_sha256(document: Mapping[str, object]) -> str:
    material = {key: value for key, value in document.items() if key != "integrity"}
    return _REAL_SHA256(
        json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()


def _reseal(document: dict[str, Any]) -> bytes:
    claimed = _canonical_content_sha256(document)
    integrity = document["integrity"]
    assert isinstance(integrity, dict)
    integrity["content_sha256"] = claimed
    integrity["content_address"] = f"sha256:{claimed}"
    return json.dumps(document, indent=2, ensure_ascii=False).encode("utf-8") + b"\n"


class _IdentityBytes(bytes):
    """A marker for the narrow historical-current-file verification boundary."""

    expected_length: int
    expected_sha256: str

    def __new__(
        cls,
        relative: str,
        expected_length: int,
        expected_sha256: str,
    ) -> _IdentityBytes:
        value = super().__new__(cls, f"identity:{relative}".encode("ascii"))
        value.expected_length = expected_length
        value.expected_sha256 = expected_sha256
        return value

    def __len__(self) -> int:
        return self.expected_length


class _IdentityDigest:
    def __init__(self, value: _IdentityBytes) -> None:
        self._value = value

    def hexdigest(self) -> str:
        return self._value.expected_sha256


@dataclass(frozen=True)
class _LoaderCase:
    revision: int
    manifest: str
    byte_sha256: str
    content_sha256: str
    predecessor_manifest: str
    predecessor_byte_sha256: str
    predecessor_content_sha256: str
    predecessor_loader: str
    loader: Callable[..., autonomy_runtime.SourceBindingAmendment]
    arguments: dict[str, Any]


class R13ThroughR18SourceBindingCoverageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.documents: dict[int, dict[str, Any]] = {}
        manifests = {
            13: autonomy_runtime.R13_SOURCE_BINDING_AMENDMENT_MANIFEST,
            14: autonomy_runtime.R14_SOURCE_BINDING_AMENDMENT_MANIFEST,
            15: autonomy_runtime.R15_SOURCE_BINDING_AMENDMENT_MANIFEST,
            16: autonomy_runtime.R16_SOURCE_BINDING_AMENDMENT_MANIFEST,
            17: autonomy_runtime.R17_SOURCE_BINDING_AMENDMENT_MANIFEST,
            18: autonomy_runtime.R18_SOURCE_BINDING_AMENDMENT_MANIFEST,
            19: autonomy_runtime.R19_SOURCE_BINDING_AMENDMENT_MANIFEST,
        }
        for revision, manifest in manifests.items():
            cls.documents[revision] = json.loads(
                (REPOSITORY_ROOT / manifest).read_text(encoding="utf-8")
            )

    def _cases(self) -> tuple[_LoaderCase, ...]:
        r14 = self.documents[14]
        r15 = self.documents[15]
        r16 = self.documents[16]
        r17 = self.documents[17]
        r18 = self.documents[18]
        r19 = self.documents[19]
        return (
            _LoaderCase(
                revision=13,
                manifest=autonomy_runtime.R13_SOURCE_BINDING_AMENDMENT_MANIFEST,
                byte_sha256=(
                    autonomy_runtime.PINNED_R13_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                content_sha256=(
                    autonomy_runtime.PINNED_R13_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_manifest=(
                    autonomy_runtime.R12_SOURCE_BINDING_AMENDMENT_MANIFEST
                ),
                predecessor_byte_sha256=(
                    autonomy_runtime.PINNED_R12_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                predecessor_content_sha256=(
                    autonomy_runtime.PINNED_R12_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_loader="_load_r12_source_binding_amendment",
                loader=autonomy_runtime._load_r13_source_binding_amendment,
                arguments={
                    "successor_replacements": _replacement_map(r14),
                    "successor_framework_bindings": _path_map(
                        r14, "phase8_framework_successor_bindings"
                    ),
                },
            ),
            _LoaderCase(
                revision=14,
                manifest=autonomy_runtime.R14_SOURCE_BINDING_AMENDMENT_MANIFEST,
                byte_sha256=(
                    autonomy_runtime.PINNED_R14_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                content_sha256=(
                    autonomy_runtime.PINNED_R14_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_manifest=(
                    autonomy_runtime.R13_SOURCE_BINDING_AMENDMENT_MANIFEST
                ),
                predecessor_byte_sha256=(
                    autonomy_runtime.PINNED_R13_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                predecessor_content_sha256=(
                    autonomy_runtime.PINNED_R13_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_loader="_load_r13_source_binding_amendment",
                loader=autonomy_runtime._load_r14_source_binding_amendment,
                arguments={
                    "successor_replacements": _replacement_map(r15),
                    "successor_framework_bindings": {},
                },
            ),
            _LoaderCase(
                revision=15,
                manifest=autonomy_runtime.R15_SOURCE_BINDING_AMENDMENT_MANIFEST,
                byte_sha256=(
                    autonomy_runtime.PINNED_R15_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                content_sha256=(
                    autonomy_runtime.PINNED_R15_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_manifest=(
                    autonomy_runtime.R14_SOURCE_BINDING_AMENDMENT_MANIFEST
                ),
                predecessor_byte_sha256=(
                    autonomy_runtime.PINNED_R14_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                predecessor_content_sha256=(
                    autonomy_runtime.PINNED_R14_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_loader="_load_r14_source_binding_amendment",
                loader=autonomy_runtime._load_r15_source_binding_amendment,
                arguments={
                    "successor_replacements": _replacement_map(r16),
                    "successor_framework_bindings": _path_map(
                        r16, "phase8_stage2_framework_successor_bindings"
                    ),
                    "successor_companion_bindings": _path_map(
                        r16, "companion_bindings"
                    ),
                },
            ),
            _LoaderCase(
                revision=16,
                manifest=autonomy_runtime.R16_SOURCE_BINDING_AMENDMENT_MANIFEST,
                byte_sha256=(
                    autonomy_runtime.PINNED_R16_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                content_sha256=(
                    autonomy_runtime.PINNED_R16_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_manifest=(
                    autonomy_runtime.R15_SOURCE_BINDING_AMENDMENT_MANIFEST
                ),
                predecessor_byte_sha256=(
                    autonomy_runtime.PINNED_R15_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                predecessor_content_sha256=(
                    autonomy_runtime.PINNED_R15_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_loader="_load_r15_source_binding_amendment",
                loader=autonomy_runtime._load_r16_source_binding_amendment,
                arguments={
                    "successor_replacements": _replacement_map(r17),
                    "successor_companion_bindings": _path_map(
                        r17, "companion_bindings"
                    ),
                    "successor_framework_bindings": {},
                },
            ),
            _LoaderCase(
                revision=17,
                manifest=autonomy_runtime.R17_SOURCE_BINDING_AMENDMENT_MANIFEST,
                byte_sha256=(
                    autonomy_runtime.PINNED_R17_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                content_sha256=(
                    autonomy_runtime.PINNED_R17_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_manifest=(
                    autonomy_runtime.R16_SOURCE_BINDING_AMENDMENT_MANIFEST
                ),
                predecessor_byte_sha256=(
                    autonomy_runtime.PINNED_R16_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                predecessor_content_sha256=(
                    autonomy_runtime.PINNED_R16_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_loader="_load_r16_source_binding_amendment",
                loader=autonomy_runtime._load_r17_source_binding_amendment,
                arguments={
                    "successor_replacements": _replacement_map(r18),
                    "successor_framework_bindings": _path_map(
                        r18, "phase8_stage2_framework_successor_bindings"
                    ),
                    "successor_companion_bindings": _path_map(
                        r18, "companion_bindings"
                    ),
                },
            ),
            _LoaderCase(
                revision=18,
                manifest=autonomy_runtime.R18_SOURCE_BINDING_AMENDMENT_MANIFEST,
                byte_sha256=(
                    autonomy_runtime.PINNED_R18_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                content_sha256=(
                    autonomy_runtime.PINNED_R18_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_manifest=(
                    autonomy_runtime.R17_SOURCE_BINDING_AMENDMENT_MANIFEST
                ),
                predecessor_byte_sha256=(
                    autonomy_runtime.PINNED_R17_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
                ),
                predecessor_content_sha256=(
                    autonomy_runtime.PINNED_R17_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
                ),
                predecessor_loader="_load_r17_source_binding_amendment",
                loader=autonomy_runtime._load_r18_source_binding_amendment,
                arguments={
                    "successor_replacements": _replacement_map(r19),
                    "successor_companion_bindings": _path_map(
                        r19, "companion_bindings"
                    ),
                    "successor_new_source_bindings": {},
                    "successor_framework_bindings": {},
                },
            ),
        )

    def _predecessor(
        self, case: _LoaderCase
    ) -> autonomy_runtime.SourceBindingAmendment:
        replacements = {
            key: {
                "prior_length_bytes": index + 1,
                "prior_sha256": f"{index + 1:064x}",
            }
            for index, key in enumerate(
                autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS
            )
        }
        return autonomy_runtime.SourceBindingAmendment(
            content_sha256=case.predecessor_content_sha256,
            manifest_byte_sha256=case.predecessor_byte_sha256,
            replacements=replacements,
            path=REPOSITORY_ROOT / case.predecessor_manifest,
        )

    def _bound_identities(
        self,
        case: _LoaderCase,
        *,
        arguments: Mapping[str, object] | None = None,
    ) -> dict[str, tuple[int, str]]:
        document = self.documents[case.revision]
        call_arguments = case.arguments if arguments is None else arguments
        replacements = call_arguments["successor_replacements"]
        frameworks = call_arguments["successor_framework_bindings"]
        companions = call_arguments.get("successor_companion_bindings", {})
        new_sources = call_arguments.get("successor_new_source_bindings", {})
        assert isinstance(replacements, Mapping)
        assert isinstance(frameworks, Mapping)
        assert isinstance(companions, Mapping)
        assert isinstance(new_sources, Mapping)
        identities: dict[str, tuple[int, str]] = {}

        def register(relative: str, length: object, sha256: object) -> None:
            if isinstance(length, bool) or not isinstance(length, int):
                self.fail(f"invalid length identity for {relative}: {length!r}")
            self.assertRegex(str(sha256), r"^[0-9a-f]{64}$")
            identity = (length, str(sha256))
            previous = identities.setdefault(relative, identity)
            self.assertEqual(previous, identity)

        for field in (
            "phase8_stage2_framework_bindings",
            "phase8_stage2_framework_successor_bindings",
            "phase8_framework_successor_bindings",
        ):
            rows = document.get(field, [])
            assert isinstance(rows, list)
            for row in rows:
                downstream = frameworks.get(row["path"], row)
                register(
                    str(row["path"]),
                    downstream.get(
                        "effective_length_bytes", downstream.get("length_bytes")
                    ),
                    downstream.get("effective_sha256", downstream.get("sha256")),
                )

        companion_rows = document.get("companion_bindings", [])
        assert isinstance(companion_rows, list)
        for row in companion_rows:
            downstream = companions.get(row["path"], row)
            register(
                str(row["path"]),
                downstream["effective_length_bytes"],
                downstream["effective_sha256"],
            )

        source_rows = document.get("new_source_bindings", [])
        assert isinstance(source_rows, list)
        for row in source_rows:
            downstream = new_sources.get(row["path"], row)
            register(
                str(row["path"]),
                downstream.get(
                    "effective_length_bytes", downstream.get("length_bytes")
                ),
                downstream.get("effective_sha256", downstream.get("sha256")),
            )

        hypothesis = document.get("frozen_hypothesis")
        if isinstance(hypothesis, Mapping):
            register(
                str(hypothesis["path"]),
                hypothesis["length_bytes"],
                hypothesis["sha256"],
            )

        rows = document["replacements"]
        assert isinstance(rows, list)
        for row in rows:
            downstream = replacements.get(_replacement_key(row), row)
            register(
                str(row["path"]),
                downstream["effective_length_bytes"],
                downstream["effective_sha256"],
            )
        return identities

    def _invoke(
        self,
        case: _LoaderCase,
        *,
        arguments: Mapping[str, object] | None = None,
        manifest_raw: bytes | None = None,
    ) -> autonomy_runtime.SourceBindingAmendment:
        call_arguments = copy.deepcopy(
            case.arguments if arguments is None else dict(arguments)
        )
        identities = self._bound_identities(case, arguments=call_arguments)
        target = (REPOSITORY_ROOT / case.manifest).resolve()

        def read_bytes(path: Path) -> bytes:
            resolved = path.resolve()
            if manifest_raw is not None and resolved == target:
                return manifest_raw
            try:
                relative = resolved.relative_to(REPOSITORY_ROOT).as_posix()
            except ValueError:
                return _REAL_READ_BYTES(path)
            identity = identities.get(relative)
            if identity is None:
                return _REAL_READ_BYTES(path)
            return _IdentityBytes(relative, *identity)

        def sha256(payload: bytes = b"") -> Any:
            if isinstance(payload, _IdentityBytes):
                return _IdentityDigest(payload)
            return _REAL_SHA256(payload)

        with ExitStack() as stack:
            stack.enter_context(patch.object(Path, "read_bytes", new=read_bytes))
            stack.enter_context(
                patch.object(autonomy_runtime.hashlib, "sha256", side_effect=sha256)
            )
            stack.enter_context(
                patch.object(
                    autonomy_runtime,
                    case.predecessor_loader,
                    return_value=self._predecessor(case),
                )
            )
            return case.loader(repository_root=REPOSITORY_ROOT, **call_arguments)

    def test_real_immutable_artifact_identities_and_topology_are_exact(self) -> None:
        for case in self._cases():
            with self.subTest(revision=case.revision):
                raw = (REPOSITORY_ROOT / case.manifest).read_bytes()
                document = json.loads(raw)
                self.assertEqual(case.byte_sha256, _REAL_SHA256(raw).hexdigest())
                self.assertEqual(
                    case.content_sha256,
                    _canonical_content_sha256(document),
                )
                self.assertEqual(
                    case.content_sha256,
                    document["integrity"]["content_sha256"],
                )
                self.assertEqual(
                    case.predecessor_manifest,
                    document["immutable_predecessor"]["path"],
                )
                predecessor_raw = (
                    REPOSITORY_ROOT / case.predecessor_manifest
                ).read_bytes()
                self.assertEqual(
                    case.predecessor_byte_sha256,
                    _REAL_SHA256(predecessor_raw.replace(b"\r\n", b"\n")).hexdigest(),
                )

    def test_real_r13_through_r18_loaders_accept_exact_direct_successors(self) -> None:
        for case in self._cases():
            with self.subTest(revision=case.revision):
                binding = self._invoke(case)
                self.assertEqual(case.content_sha256, binding.content_sha256)
                self.assertEqual(case.byte_sha256, binding.manifest_byte_sha256)
                self.assertEqual(
                    case.manifest,
                    binding.path.relative_to(REPOSITORY_ROOT).as_posix(),
                )
                self.assertEqual(
                    autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
                    tuple(binding.replacements),
                )

    def test_each_loader_rejects_a_broken_direct_replacement_edge(self) -> None:
        for case in self._cases():
            with self.subTest(revision=case.revision):
                arguments = copy.deepcopy(case.arguments)
                successors = arguments["successor_replacements"]
                self.assertIsInstance(successors, dict)
                document = self.documents[case.revision]
                rows = document["replacements"]
                assert isinstance(rows, list)
                direct_key = next(
                    _replacement_key(row)
                    for row in rows
                    if _replacement_key(row) in successors
                )
                successors[direct_key]["prior_sha256"] = "0" * 64
                with self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "does not descend",
                ):
                    self._invoke(case, arguments=arguments)

    def test_each_loader_rejects_resealed_replacement_content_tamper(self) -> None:
        for case in self._cases():
            with self.subTest(revision=case.revision):
                document = copy.deepcopy(self.documents[case.revision])
                document["replacements"][0]["prior_sha256"] = "f" * 64
                with self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "row is invalid|row differs",
                ):
                    self._invoke(case, manifest_raw=_reseal(document))

    def test_each_loader_rejects_resealed_authority_tamper(self) -> None:
        for case in self._cases():
            with self.subTest(revision=case.revision):
                document = copy.deepcopy(self.documents[case.revision])
                document["authority"]["paper_only"] = False
                with self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "integrity did not verify",
                ):
                    self._invoke(case, manifest_raw=_reseal(document))

    def test_each_loader_rejects_malformed_json(self) -> None:
        for case in self._cases():
            with self.subTest(revision=case.revision):
                with self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "invalid JSON",
                ):
                    self._invoke(case, manifest_raw=b"{")


if __name__ == "__main__":
    unittest.main()
