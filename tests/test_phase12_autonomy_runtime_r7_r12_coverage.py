from __future__ import annotations

import copy
import hashlib
import json
import tempfile
import unittest
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import Any
from unittest.mock import patch

from alpaca_bot import autonomy_runtime


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
VERSIONS = tuple(range(7, 13))
HISTORY_MANIFESTS = (
    autonomy_runtime.ROOT_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.R3_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.R4_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.R5_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.R6_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.R7_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.R8_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.R9_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.R10_SOURCE_BINDING_AMENDMENT_MANIFEST,
    autonomy_runtime.R11_SOURCE_BINDING_AMENDMENT_MANIFEST,
)

ReplacementKey = tuple[str, str, str]
ReplacementMap = dict[ReplacementKey, Mapping[str, object]]


def _manifest_path(version: int) -> str:
    return str(
        getattr(
            autonomy_runtime,
            f"R{version}_SOURCE_BINDING_AMENDMENT_MANIFEST",
        )
    )


def _pinned_byte_sha256(version: int) -> str:
    return str(
        getattr(
            autonomy_runtime,
            f"PINNED_R{version}_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
        )
    )


def _pinned_content_sha256(version: int) -> str:
    return str(
        getattr(
            autonomy_runtime,
            f"PINNED_R{version}_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
        )
    )


def _loader(version: int) -> Callable[..., autonomy_runtime.SourceBindingAmendment]:
    return getattr(autonomy_runtime, f"_load_r{version}_source_binding_amendment")


def _replacement_keys(version: int) -> tuple[ReplacementKey, ...]:
    return getattr(
        autonomy_runtime,
        f"SOURCE_BINDING_AMENDMENT_R{version}_REPLACEMENTS",
    )


def _canonical_sha256(document: Mapping[str, object]) -> str:
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _authenticated_document(version: int) -> dict[str, Any]:
    raw = (REPOSITORY_ROOT / _manifest_path(version)).read_bytes()
    if hashlib.sha256(raw).hexdigest() != _pinned_byte_sha256(version):
        raise AssertionError(f"r{version} committed byte identity drifted")
    document = json.loads(raw.decode("utf-8"))
    if not isinstance(document, dict):
        raise AssertionError(f"r{version} committed root is not an object")
    integrity = document.get("integrity")
    if not isinstance(integrity, dict):
        raise AssertionError(f"r{version} committed integrity is not an object")
    if integrity.get("content_sha256") != _pinned_content_sha256(version):
        raise AssertionError(f"r{version} pinned content identity drifted")
    if _canonical_sha256(document) != _pinned_content_sha256(version):
        raise AssertionError(f"r{version} canonical content identity drifted")
    return document


def _replacement_key(row: Mapping[str, object]) -> ReplacementKey:
    return (
        str(row.get("parent_manifest")),
        str(row.get("binding_group")),
        str(row.get("path")),
    )


def _successor_replacements(document: Mapping[str, object]) -> ReplacementMap:
    rows = document.get("replacements")
    if not isinstance(rows, list):
        raise AssertionError("authenticated replacement rows are unavailable")
    return {
        _replacement_key(row): {
            "prior_length_bytes": row["effective_length_bytes"],
            "prior_sha256": row["effective_sha256"],
        }
        for row in rows
        if isinstance(row, dict)
    }


def _successor_framework_bindings(
    document: Mapping[str, object],
) -> dict[str, Mapping[str, object]]:
    rows = document.get("phase8_framework_bindings")
    if not isinstance(rows, list):
        return {}
    return {
        str(row["path"]): {
            "prior_length_bytes": row["length_bytes"],
            "prior_sha256": row["sha256"],
        }
        for row in rows
        if isinstance(row, dict)
    }


def _ancestry_replacements(version: int) -> ReplacementMap:
    expected = (
        autonomy_runtime.SOURCE_BINDING_AMENDMENT_R7_CHAIN_REPLACEMENTS
        if version == 7
        else autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS
    )
    historical: dict[ReplacementKey, Mapping[str, object]] = {}
    for relative in HISTORY_MANIFESTS[: version - 1]:
        document = json.loads((REPOSITORY_ROOT / relative).read_text(encoding="utf-8"))
        for row in document["replacements"]:
            key = _replacement_key(row)
            historical.setdefault(
                key,
                {
                    "prior_length_bytes": row["prior_length_bytes"],
                    "prior_sha256": row["prior_sha256"],
                },
            )
    result = {key: historical[key] for key in expected if key in historical}
    if version == 7 and tuple(result) != expected:
        raise AssertionError("authenticated r1-r6 replacement topology is incomplete")
    if version > 7:
        missing = set(expected) - set(result)
        if not missing.issubset(_replacement_keys(version)):
            raise AssertionError("authenticated predecessor topology is incomplete")
    return result


def _authenticated_predecessor(
    version: int,
    *,
    repository_root: Path,
) -> autonomy_runtime.SourceBindingAmendment:
    predecessor_version = version - 1
    _authenticated_document(predecessor_version)
    return autonomy_runtime.SourceBindingAmendment(
        content_sha256=_pinned_content_sha256(predecessor_version),
        manifest_byte_sha256=_pinned_byte_sha256(predecessor_version),
        replacements=_ancestry_replacements(version),
        path=repository_root / _manifest_path(predecessor_version),
    )


def _reseal(document: dict[str, Any]) -> None:
    integrity = document.get("integrity")
    if not isinstance(integrity, dict):
        raise AssertionError("test document has no integrity object")
    claimed = _canonical_sha256(document)
    integrity["content_sha256"] = claimed
    integrity["content_address"] = f"sha256:{claimed}"


def _write_document(path: Path, document: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
        encoding="utf-8",
        newline="\n",
    )


def _copy_file(relative: str, destination_root: Path) -> None:
    source = REPOSITORY_ROOT / relative
    destination = destination_root.joinpath(*PurePosixPath(relative).parts)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(source.read_bytes())


@contextmanager
def _temporary_repository(
    version: int,
    document: Mapping[str, object],
) -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix=f"aab4-r{version}-") as temporary:
        root = Path(temporary).resolve()
        _write_document(root / _manifest_path(version), document)
        rows = document.get("replacements")
        if isinstance(rows, list):
            for row in rows:
                if isinstance(row, dict) and isinstance(row.get("path"), str):
                    _copy_file(row["path"], root)
        if version == 12:
            _copy_file(autonomy_runtime.R11_SOURCE_BINDING_AMENDMENT_MANIFEST, root)
            _copy_file(autonomy_runtime.ADAPTIVE_MACHINE_GATE_POLICY_MANIFEST, root)
            framework_rows = document.get("phase8_framework_bindings")
            if isinstance(framework_rows, list):
                for row in framework_rows:
                    if isinstance(row, dict) and isinstance(row.get("path"), str):
                        _copy_file(row["path"], root)
        yield root


def _loader_kwargs(
    version: int,
    *,
    repository_root: Path,
    document: Mapping[str, object],
) -> dict[str, object]:
    kwargs: dict[str, object] = {
        "repository_root": repository_root,
        "successor_replacements": _successor_replacements(document),
    }
    if version == 12:
        kwargs["successor_framework_bindings"] = _successor_framework_bindings(document)
    return kwargs


class RuntimeR7ThroughR12CoverageTests(unittest.TestCase):
    def test_loaders_accept_authenticated_committed_amendments(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = _authenticated_document(version)
                previous = _authenticated_predecessor(
                    version,
                    repository_root=REPOSITORY_ROOT,
                )
                with patch.object(
                    autonomy_runtime,
                    f"_load_r{version - 1}_source_binding_amendment",
                    return_value=previous,
                ):
                    binding = _loader(version)(
                        **_loader_kwargs(
                            version,
                            repository_root=REPOSITORY_ROOT,
                            document=document,
                        )
                    )

                self.assertEqual(
                    _pinned_content_sha256(version),
                    binding.content_sha256,
                )
                self.assertEqual(
                    _pinned_byte_sha256(version),
                    binding.manifest_byte_sha256,
                )
                self.assertEqual(
                    _manifest_path(version),
                    binding.path.relative_to(REPOSITORY_ROOT).as_posix(),
                )
                expected_topology = (
                    autonomy_runtime.SOURCE_BINDING_AMENDMENT_R7_CHAIN_REPLACEMENTS
                    if version == 7
                    else autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS
                )
                self.assertEqual(expected_topology, tuple(binding.replacements))

    def test_loaders_reject_malformed_json_and_non_object_roots(self) -> None:
        for version in VERSIONS:
            for raw, expected in (
                (b"{", "invalid JSON"),
                (b"[]", "root is invalid"),
            ):
                with self.subTest(version=version, expected=expected):
                    with tempfile.TemporaryDirectory(
                        prefix=f"aab4-r{version}-malformed-"
                    ) as temporary:
                        root = Path(temporary).resolve()
                        path = root / _manifest_path(version)
                        path.parent.mkdir(parents=True, exist_ok=True)
                        path.write_bytes(raw)
                        with self.assertRaisesRegex(
                            autonomy_runtime.TrustedRuntimeError,
                            expected,
                        ):
                            _loader(version)(
                                **_loader_kwargs(
                                    version,
                                    repository_root=root,
                                    document=_authenticated_document(version),
                                )
                            )

    def test_loaders_reject_missing_and_empty_manifests(self) -> None:
        for version in VERSIONS:
            for create_empty, expected in (
                (False, "amendment is unavailable"),
                (True, "amendment size is invalid"),
            ):
                with self.subTest(version=version, expected=expected):
                    with tempfile.TemporaryDirectory(
                        prefix=f"aab4-r{version}-absent-"
                    ) as temporary:
                        root = Path(temporary).resolve()
                        if create_empty:
                            path = root / _manifest_path(version)
                            path.parent.mkdir(parents=True, exist_ok=True)
                            path.write_bytes(b"")
                        with self.assertRaisesRegex(
                            autonomy_runtime.TrustedRuntimeError,
                            expected,
                        ):
                            _loader(version)(
                                **_loader_kwargs(
                                    version,
                                    repository_root=root,
                                    document=_authenticated_document(version),
                                )
                            )

    def test_loaders_reject_resealed_authority_tamper(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = copy.deepcopy(_authenticated_document(version))
                document["authority"]["live_money_execution"] = "ENABLED"
                _reseal(document)
                with _temporary_repository(version, document) as root:
                    with self.assertRaisesRegex(
                        autonomy_runtime.TrustedRuntimeError,
                        "integrity did not verify",
                    ):
                        _loader(version)(
                            **_loader_kwargs(
                                version,
                                repository_root=root,
                                document=document,
                            )
                        )

    def test_loaders_reject_missing_required_structure(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = copy.deepcopy(_authenticated_document(version))
                del document["private_material"]
                _reseal(document)
                with _temporary_repository(version, document) as root:
                    with self.assertRaisesRegex(
                        autonomy_runtime.TrustedRuntimeError,
                        "structure is invalid",
                    ):
                        _loader(version)(
                            **_loader_kwargs(
                                version,
                                repository_root=root,
                                document=document,
                            )
                        )

    def test_loaders_reject_reordered_replacement_topology(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = copy.deepcopy(_authenticated_document(version))
                rows = document["replacements"]
                expected_error = "replacement order is invalid"
                if len(rows) == 1:
                    rows.append(copy.deepcopy(rows[0]))
                    expected_error = "path set is invalid|row is invalid"
                else:
                    rows.reverse()
                _reseal(document)
                previous = _authenticated_predecessor(
                    version,
                    repository_root=REPOSITORY_ROOT,
                )
                with _temporary_repository(version, document) as root:
                    previous = autonomy_runtime.SourceBindingAmendment(
                        content_sha256=previous.content_sha256,
                        manifest_byte_sha256=previous.manifest_byte_sha256,
                        replacements=previous.replacements,
                        path=root / _manifest_path(version - 1),
                    )
                    with (
                        patch.object(
                            autonomy_runtime,
                            f"_load_r{version - 1}_source_binding_amendment",
                            return_value=previous,
                        ),
                        self.assertRaisesRegex(
                            autonomy_runtime.TrustedRuntimeError,
                            expected_error,
                        ),
                    ):
                        _loader(version)(
                            **_loader_kwargs(
                                version,
                                repository_root=root,
                                document=document,
                            )
                        )

    def test_loaders_reject_replacement_row_tamper(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = copy.deepcopy(_authenticated_document(version))
                document["replacements"][0]["effective_length_bytes"] = True
                _reseal(document)
                with _temporary_repository(version, document) as root:
                    with self.assertRaisesRegex(
                        autonomy_runtime.TrustedRuntimeError,
                        "row is invalid",
                    ):
                        _loader(version)(
                            **_loader_kwargs(
                                version,
                                repository_root=root,
                                document=document,
                            )
                        )

    def test_loaders_reject_non_mapping_and_duplicate_rows(self) -> None:
        for version in VERSIONS:
            for mutation, expected in (
                ("non_mapping", "row is invalid"),
                (
                    "duplicate",
                    "contains a duplicate|path set is invalid|row is invalid",
                ),
            ):
                with self.subTest(version=version, mutation=mutation):
                    document = copy.deepcopy(_authenticated_document(version))
                    if mutation == "non_mapping":
                        document["replacements"][0] = None
                    else:
                        document["replacements"].append(
                            copy.deepcopy(document["replacements"][0])
                        )
                    _reseal(document)
                    with _temporary_repository(version, document) as root:
                        with self.assertRaisesRegex(
                            autonomy_runtime.TrustedRuntimeError,
                            expected,
                        ):
                            _loader(version)(
                                **_loader_kwargs(
                                    version,
                                    repository_root=root,
                                    document=document,
                                )
                            )

    def test_loaders_reject_successor_lineage_break(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = _authenticated_document(version)
                successors = _successor_replacements(document)
                first = _replacement_keys(version)[0]
                successors[first] = {
                    **successors[first],
                    "prior_sha256": "0" * 64,
                }
                kwargs = _loader_kwargs(
                    version,
                    repository_root=REPOSITORY_ROOT,
                    document=document,
                )
                kwargs["successor_replacements"] = successors
                with self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "successor lineage did not verify",
                ):
                    _loader(version)(**kwargs)

    def test_loaders_reject_current_file_content_tamper(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = _authenticated_document(version)
                with _temporary_repository(version, document) as root:
                    first = _replacement_keys(version)[0]
                    candidate = root.joinpath(*PurePosixPath(first[2]).parts)
                    candidate.write_bytes(b"tampered-source")
                    successors = _successor_replacements(document)
                    del successors[first]
                    kwargs = _loader_kwargs(
                        version,
                        repository_root=root,
                        document=document,
                    )
                    kwargs["successor_replacements"] = successors
                    with self.assertRaisesRegex(
                        autonomy_runtime.TrustedRuntimeError,
                        "effective file integrity did not verify",
                    ):
                        _loader(version)(**kwargs)

    def test_loaders_reject_missing_bound_files(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = _authenticated_document(version)
                with _temporary_repository(version, document) as root:
                    first = _replacement_keys(version)[0]
                    root.joinpath(*PurePosixPath(first[2]).parts).unlink()
                    with self.assertRaisesRegex(
                        autonomy_runtime.TrustedRuntimeError,
                        "file is unavailable or unsafe",
                    ):
                        _loader(version)(
                            **_loader_kwargs(
                                version,
                                repository_root=root,
                                document=document,
                            )
                        )

    def test_loaders_reject_predecessor_identity_break(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = _authenticated_document(version)
                previous = _authenticated_predecessor(
                    version,
                    repository_root=REPOSITORY_ROOT,
                )
                previous = autonomy_runtime.SourceBindingAmendment(
                    content_sha256=previous.content_sha256,
                    manifest_byte_sha256="0" * 64,
                    replacements=previous.replacements,
                    path=previous.path,
                )
                with (
                    patch.object(
                        autonomy_runtime,
                        f"_load_r{version - 1}_source_binding_amendment",
                        return_value=previous,
                    ),
                    self.assertRaisesRegex(
                        autonomy_runtime.TrustedRuntimeError,
                        "predecessor chain did not verify",
                    ),
                ):
                    _loader(version)(
                        **_loader_kwargs(
                            version,
                            repository_root=REPOSITORY_ROOT,
                            document=document,
                        )
                    )

    def test_loaders_reject_incomplete_predecessor_topology(self) -> None:
        for version in VERSIONS:
            with self.subTest(version=version):
                document = _authenticated_document(version)
                previous = _authenticated_predecessor(
                    version,
                    repository_root=REPOSITORY_ROOT,
                )
                current_keys = set(_replacement_keys(version))
                omitted = next(
                    key for key in previous.replacements if key not in current_keys
                )
                previous = autonomy_runtime.SourceBindingAmendment(
                    content_sha256=previous.content_sha256,
                    manifest_byte_sha256=previous.manifest_byte_sha256,
                    replacements={
                        key: row
                        for key, row in previous.replacements.items()
                        if key != omitted
                    },
                    path=previous.path,
                )
                with (
                    patch.object(
                        autonomy_runtime,
                        f"_load_r{version - 1}_source_binding_amendment",
                        return_value=previous,
                    ),
                    self.assertRaisesRegex(
                        autonomy_runtime.TrustedRuntimeError,
                        "merged order is invalid",
                    ),
                ):
                    _loader(version)(
                        **_loader_kwargs(
                            version,
                            repository_root=REPOSITORY_ROOT,
                            document=document,
                        )
                    )

    def test_r12_rejects_framework_binding_schema_and_identity_drift(self) -> None:
        version = 12
        for mutation, expected in (
            ("count", "framework binding count is invalid"),
            ("schema", "framework binding is invalid"),
            ("identity", "framework binding differs"),
        ):
            with self.subTest(mutation=mutation):
                document = copy.deepcopy(_authenticated_document(version))
                bindings = document["phase8_framework_bindings"]
                if mutation == "count":
                    bindings.pop()
                elif mutation == "schema":
                    bindings[0]["unexpected"] = False
                else:
                    bindings[0]["sha256"] = "0" * 64
                _reseal(document)
                with _temporary_repository(version, document) as root:
                    with self.assertRaisesRegex(
                        autonomy_runtime.TrustedRuntimeError,
                        expected,
                    ):
                        _loader(version)(
                            **_loader_kwargs(
                                version,
                                repository_root=root,
                                document=document,
                            )
                        )

    def test_r12_rejects_framework_successor_lineage_break(self) -> None:
        version = 12
        document = _authenticated_document(version)
        frameworks = _successor_framework_bindings(document)
        first_path = str(document["phase8_framework_bindings"][0]["path"])
        frameworks[first_path] = {
            **frameworks[first_path],
            "prior_sha256": "0" * 64,
        }
        kwargs = _loader_kwargs(
            version,
            repository_root=REPOSITORY_ROOT,
            document=document,
        )
        kwargs["successor_framework_bindings"] = frameworks
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "framework successor lineage differs",
        ):
            _loader(version)(**kwargs)

    def test_r12_rejects_framework_content_tamper(self) -> None:
        version = 12
        document = _authenticated_document(version)
        with _temporary_repository(version, document) as root:
            first_path = str(document["phase8_framework_bindings"][0]["path"])
            root.joinpath(*PurePosixPath(first_path).parts).write_bytes(b"tampered")
            frameworks = _successor_framework_bindings(document)
            del frameworks[first_path]
            kwargs = _loader_kwargs(
                version,
                repository_root=root,
                document=document,
            )
            kwargs["successor_framework_bindings"] = frameworks
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "framework file integrity differs",
            ):
                _loader(version)(**kwargs)

    def test_r12_rejects_invalid_policy_and_unsafe_predecessor(self) -> None:
        version = 12
        document = _authenticated_document(version)
        with _temporary_repository(version, document) as root:
            policy_path = root / autonomy_runtime.ADAPTIVE_MACHINE_GATE_POLICY_MANIFEST
            policy_path.write_text("[]\n", encoding="utf-8", newline="\n")
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "adaptive machine gate policy is invalid",
            ):
                _loader(version)(
                    **_loader_kwargs(
                        version,
                        repository_root=root,
                        document=document,
                    )
                )

        with tempfile.TemporaryDirectory(prefix="aab4-r12-unsafe-") as temporary:
            root = Path(temporary).resolve()
            _write_document(root / _manifest_path(version), document)
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "sealed predecessor path is unsafe",
            ):
                _loader(version)(
                    **_loader_kwargs(
                        version,
                        repository_root=root,
                        document=document,
                    )
                )


if __name__ == "__main__":
    unittest.main()
