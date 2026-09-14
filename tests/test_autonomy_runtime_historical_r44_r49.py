from __future__ import annotations

import copy
import hashlib
import json
import shutil
import tempfile
import unittest
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any
from unittest.mock import patch

from alpaca_bot import autonomy_runtime


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class _Revision:
    number: int
    manifest: str
    loader: Callable[..., autonomy_runtime.SourceBindingAmendment]

    @property
    def label(self) -> str:
        return f"r{self.number}"


REVISIONS = (
    _Revision(
        44,
        autonomy_runtime.R44_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r44,
    ),
    _Revision(
        45,
        autonomy_runtime.R45_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r45,
    ),
    _Revision(
        46,
        autonomy_runtime.R46_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r46,
    ),
    _Revision(
        47,
        autonomy_runtime.R47_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r47,
    ),
    _Revision(
        48,
        autonomy_runtime.R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r48,
    ),
    _Revision(
        49,
        autonomy_runtime.R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r49,
    ),
    _Revision(
        50,
        autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r50,
    ),
    _Revision(
        51,
        autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r51,
    ),
    _Revision(
        52,
        autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r52,
    ),
    _Revision(
        53,
        autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r53,
    ),
    _Revision(
        54,
        autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r54,
    ),
    _Revision(
        55,
        autonomy_runtime.R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r55,
    ),
    _Revision(
        56,
        autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r56,
    ),
    _Revision(
        57,
        autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment_r57,
    ),
    _Revision(
        61,
        autonomy_runtime.R61_SOURCE_BINDING_AMENDMENT_MANIFEST,
        autonomy_runtime._load_source_binding_amendment,
    ),
)


def _canonical_content_sha256(document: Mapping[str, Any]) -> str:
    canonical = json.dumps(
        {key: value for key, value in document.items() if key != "integrity"},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _write_resealed_json(path: Path, document: dict[str, Any]) -> None:
    content_sha256 = _canonical_content_sha256(document)
    integrity = document.get("integrity")
    if not isinstance(integrity, dict):
        raise AssertionError("test manifest integrity must be a mapping")
    integrity["content_sha256"] = content_sha256
    integrity["content_address"] = f"sha256:{content_sha256}"
    path.write_text(
        json.dumps(
            document,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n",
        encoding="utf-8",
        newline="\n",
    )


class HistoricalCurrentSourceBindingLoaderTests(unittest.TestCase):
    """Cover immutable r44-r57 loaders and the current r61 closure."""

    @classmethod
    def setUpClass(cls) -> None:
        cls._temporary_directory = tempfile.TemporaryDirectory(
            prefix="runtime-source-r44-r61-"
        )
        cls.roots: dict[int, Path] = {}
        cls.documents: dict[int, dict[str, Any]] = {}
        temporary_root = Path(cls._temporary_directory.name)
        for revision in REVISIONS:
            manifest_path = REPOSITORY_ROOT.joinpath(
                *PurePosixPath(revision.manifest).parts
            )
            document = json.loads(manifest_path.read_text(encoding="utf-8"))
            cls.documents[revision.number] = document
            root = temporary_root / revision.label
            root.mkdir()
            copy_paths = {
                revision.manifest,
                *(str(row["path"]) for row in document["bound_files"]),
            }
            for relative in sorted(copy_paths):
                source = REPOSITORY_ROOT.joinpath(*PurePosixPath(relative).parts)
                target = root.joinpath(*PurePosixPath(relative).parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, target)
            cls.roots[revision.number] = root

    @classmethod
    def tearDownClass(cls) -> None:
        cls._temporary_directory.cleanup()

    @contextmanager
    def changed_manifest(
        self,
        revision: _Revision,
        mutate: Callable[[dict[str, Any]], None],
        *,
        reseal: bool = True,
    ) -> Iterator[Path]:
        root = self.roots[revision.number]
        path = root.joinpath(*PurePosixPath(revision.manifest).parts)
        pristine_raw = path.read_bytes()
        document = json.loads(pristine_raw)
        mutate(document)
        if reseal:
            _write_resealed_json(path, document)
        else:
            path.write_text(json.dumps(document) + "\n", encoding="utf-8")
        try:
            yield root
        finally:
            path.write_bytes(pristine_raw)

    @contextmanager
    def asserted_bound_rows(self, revision: _Revision) -> Iterator[list[str]]:
        root = self.roots[revision.number]
        rows = {
            str(row["path"]): row
            for row in self.documents[revision.number]["bound_files"]
        }
        observed: list[str] = []

        def verify(
            repository_root: Path,
            *,
            relative: str,
            expected_length: object,
            expected_sha256: object,
            label: str,
        ) -> None:
            self.assertEqual(root.resolve(), repository_root)
            self.assertEqual(f"{revision.label} bound file", label)
            row = rows[relative]
            self.assertEqual(row["length_bytes"], expected_length)
            self.assertEqual(row["sha256"], expected_sha256)
            observed.append(relative)

        with patch.object(
            autonomy_runtime, "_verify_current_bound_file", side_effect=verify
        ):
            yield observed

    def test_historical_loaders_authenticate_real_manifests_and_lineage(self) -> None:
        for revision in REVISIONS[:-1]:
            with (
                self.subTest(revision=revision.number),
                self.asserted_bound_rows(revision) as observed,
            ):
                amendment = revision.loader(repository_root=self.roots[revision.number])
                document = self.documents[revision.number]
                self.assertEqual(
                    document["integrity"]["content_sha256"],
                    amendment.content_sha256,
                )
                self.assertEqual(
                    hashlib.sha256(
                        self.roots[revision.number]
                        .joinpath(*PurePosixPath(revision.manifest).parts)
                        .read_bytes()
                    ).hexdigest(),
                    amendment.manifest_byte_sha256,
                )
                self.assertEqual(
                    revision.manifest,
                    amendment.path.relative_to(self.roots[revision.number]).as_posix(),
                )
                self.assertEqual(len(document["bound_files"]), len(observed))
                self.assertEqual(
                    autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
                    tuple(amendment.replacements),
                )

    def test_current_r61_loader_authenticates_every_real_bound_file(self) -> None:
        revision = REVISIONS[-1]
        amendment = revision.loader(repository_root=self.roots[revision.number])
        document = self.documents[revision.number]
        self.assertEqual(
            document["integrity"]["content_sha256"], amendment.content_sha256
        )
        self.assertEqual(
            revision.manifest,
            amendment.path.relative_to(self.roots[revision.number]).as_posix(),
        )
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(amendment.replacements),
        )

    def test_each_loader_rejects_schema_integrity_and_identity_drift(self) -> None:
        for revision in REVISIONS:
            cases: tuple[
                tuple[str, str, bool, Callable[[dict[str, Any]], None]], ...
            ] = (
                (
                    "schema",
                    f"{revision.label} source-binding amendment schema differs",
                    True,
                    lambda document: document.__setitem__("unexpected", True),
                ),
                (
                    "integrity",
                    f"{revision.label} source-binding amendment content integrity differs",
                    False,
                    lambda document: document.__setitem__("status", "UNSEALED"),
                ),
                (
                    "identity",
                    f"{revision.label} source-binding amendment identity differs",
                    True,
                    lambda document: document.__setitem__("reason", ""),
                ),
            )
            for name, error, reseal, mutate in cases:
                with (
                    self.subTest(revision=revision.number, case=name),
                    self.changed_manifest(revision, mutate, reseal=reseal) as root,
                    self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, error),
                ):
                    revision.loader(repository_root=root)

    def test_each_loader_rejects_malformed_duplicate_and_incomplete_rows(self) -> None:
        def remove_role(document: dict[str, Any]) -> None:
            document["bound_files"][0].pop("role")

        def duplicate_row(document: dict[str, Any]) -> None:
            document["bound_files"].append(copy.deepcopy(document["bound_files"][0]))

        def remove_last_row(document: dict[str, Any]) -> None:
            document["bound_files"].pop()

        for revision in REVISIONS:
            cases: tuple[tuple[str, str, Callable[[dict[str, Any]], None]], ...] = (
                (
                    "invalid set",
                    f"{revision.label} bound-file set is invalid",
                    lambda document: document.__setitem__("bound_files", []),
                ),
                (
                    "malformed row",
                    f"{revision.label} bound-file row is invalid",
                    remove_role,
                ),
                (
                    "duplicate row",
                    f"{revision.label} bound-file set is ambiguous or differs",
                    duplicate_row,
                ),
                (
                    "incomplete set",
                    f"{revision.label} bound-file set differs",
                    remove_last_row,
                ),
            )
            for name, error, mutate in cases:
                with (
                    self.subTest(revision=revision.number, case=name),
                    self.changed_manifest(revision, mutate) as root,
                    self.asserted_bound_rows(revision),
                    self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, error),
                ):
                    revision.loader(repository_root=root)

    def test_policy_and_predecessor_lineage_drift_fail_closed(self) -> None:
        policy_cases: tuple[
            tuple[_Revision, str, Callable[[dict[str, Any]], None]], ...
        ] = (
            (
                REVISIONS[0],
                "r44 paper-only authority differs",
                lambda document: document["authority"].__setitem__(
                    "live_money_execution", "PERMITTED"
                ),
            ),
            (
                REVISIONS[1],
                "r45 Phase 12 contract differs",
                lambda document: document["phase12_contract"].__setitem__(
                    "risk_policy_changed", True
                ),
            ),
            (
                REVISIONS[2],
                "r46 verification policy differs",
                lambda document: document["private_material"].__setitem__(
                    "included", True
                ),
            ),
            (
                REVISIONS[3],
                "r47 verification policy differs",
                lambda document: document["verification_scope"].__setitem__(
                    "offline_network_free", False
                ),
            ),
            (
                REVISIONS[4],
                "r48 source-binding amendment identity differs",
                lambda document: document["immutable_predecessor"].__setitem__(
                    "content_sha256", "0" * 64
                ),
            ),
            (
                REVISIONS[5],
                "r49 paper-only authority differs",
                lambda document: document["authority"].__setitem__("paper_only", False),
            ),
            (
                REVISIONS[6],
                "r50 Phase 12 contract differs",
                lambda document: document["phase12_contract"].__setitem__(
                    "source_binding_predecessor_verification_max_depth", 63
                ),
            ),
            (
                REVISIONS[7],
                "r51 verification policy differs",
                lambda document: document["verification_scope"].__setitem__(
                    "offline_network_free", False
                ),
            ),
            (
                REVISIONS[8],
                "r52 verification policy differs",
                lambda document: document["verification_scope"].__setitem__(
                    "offline_network_free", False
                ),
            ),
            (
                REVISIONS[9],
                "r53 verification policy differs",
                lambda document: document["verification_scope"].__setitem__(
                    "offline_network_free", False
                ),
            ),
            (
                REVISIONS[10],
                "r54 verification policy differs",
                lambda document: document["verification_scope"].__setitem__(
                    "offline_network_free", False
                ),
            ),
            (
                REVISIONS[11],
                "r55 verification policy differs",
                lambda document: document["verification_scope"].__setitem__(
                    "offline_network_free", False
                ),
            ),
        )
        for revision, error, mutate in policy_cases:
            with (
                self.subTest(revision=revision.number),
                self.changed_manifest(revision, mutate) as root,
                self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, error),
            ):
                revision.loader(repository_root=root)

        current = REVISIONS[-1]
        root = self.roots[current.number]
        predecessor = root.joinpath(
            *PurePosixPath(autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
        )
        pristine = predecessor.read_bytes()
        predecessor.write_bytes(pristine + b"\n")
        try:
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError, "r50 predecessor bytes changed"
            ):
                current.loader(repository_root=root)
        finally:
            predecessor.write_bytes(pristine)

        predecessor = root.joinpath(
            *PurePosixPath(autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
        )
        pristine = predecessor.read_bytes()
        predecessor.write_bytes(pristine + b"\n")
        try:
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError, "r53 predecessor bytes changed"
            ):
                current.loader(repository_root=root)
        finally:
            predecessor.write_bytes(pristine)

        predecessor = root.joinpath(
            *PurePosixPath(autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
        )
        pristine = predecessor.read_bytes()
        predecessor.write_bytes(pristine + b"\n")
        try:
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError, "r54 predecessor bytes changed"
            ):
                current.loader(repository_root=root)
        finally:
            predecessor.write_bytes(pristine)

    def test_current_r61_rejects_missing_and_tampered_bound_files(self) -> None:
        revision = REVISIONS[-1]
        root = self.roots[revision.number]
        relative = "README.md"
        path = root / relative
        pristine = path.read_bytes()
        path.unlink()
        try:
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r24 exact bound file is unavailable or unsafe",
            ):
                revision.loader(repository_root=root)
        finally:
            path.write_bytes(pristine)

        path.write_bytes(pristine + b"\n# test-only tamper\n")
        try:
            with self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r61 bound file integrity differs",
            ):
                revision.loader(repository_root=root)
        finally:
            path.write_bytes(pristine)

    def test_bound_file_identity_verifier_rejects_bad_claims_and_tamper(self) -> None:
        root = self.roots[51]
        raw = (root / "README.md").read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        autonomy_runtime._verify_current_bound_file(
            root,
            relative="README.md",
            expected_length=len(raw),
            expected_sha256=digest,
            label="test bound file",
        )
        for name, length, sha256, error in (
            ("boolean length", True, digest, "identity is invalid"),
            ("oversized length", 0, digest, "identity is invalid"),
            ("malformed digest", len(raw), "bad", "identity is invalid"),
            ("wrong length", len(raw) + 1, digest, "integrity differs"),
            ("wrong digest", len(raw), "0" * 64, "integrity differs"),
        ):
            with (
                self.subTest(case=name),
                self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, error),
            ):
                autonomy_runtime._verify_current_bound_file(
                    root,
                    relative="README.md",
                    expected_length=length,
                    expected_sha256=sha256,
                    label="test bound file",
                )

    def test_latest_bound_file_helper_checks_row_uniqueness_and_identity(self) -> None:
        root = self.roots[61]
        relative = "README.md"
        expected = (root / relative).read_bytes()
        self.assertEqual(
            expected,
            autonomy_runtime.load_latest_current_bound_file(
                repository_root=root, relative_path=relative
            ),
        )
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r61 requested bound file is unavailable",
        ):
            autonomy_runtime.load_latest_current_bound_file(
                repository_root=root, relative_path="README-missing.md"
            )

        helper_manifest = root / "helper-r61-manifest.json"
        pristine = copy.deepcopy(self.documents[61])
        row = next(row for row in pristine["bound_files"] if row["path"] == relative)
        cases: tuple[tuple[str, str, Callable[[dict[str, Any]], None]], ...] = (
            (
                "non-list rows",
                "requested bound file is unavailable",
                lambda document: document.__setitem__("bound_files", {}),
            ),
            (
                "duplicate match",
                "requested bound file is unavailable",
                lambda document: document["bound_files"].append(copy.deepcopy(row)),
            ),
            (
                "boolean length",
                "requested bound file integrity differs",
                lambda document: next(
                    candidate
                    for candidate in document["bound_files"]
                    if candidate["path"] == relative
                ).__setitem__("length_bytes", True),
            ),
            (
                "malformed digest",
                "requested bound file integrity differs",
                lambda document: next(
                    candidate
                    for candidate in document["bound_files"]
                    if candidate["path"] == relative
                ).__setitem__("sha256", "bad"),
            ),
        )
        try:
            for name, error, mutate in cases:
                document = copy.deepcopy(pristine)
                mutate(document)
                _write_resealed_json(helper_manifest, document)
                with (
                    self.subTest(case=name),
                    self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, error),
                ):
                    autonomy_runtime._load_current_bound_file(
                        repository_root=root,
                        relative_path=relative,
                        manifest_relative=helper_manifest.name,
                        manifest_label="helper source-binding amendment",
                        loader=autonomy_runtime._load_source_binding_amendment,
                    )
        finally:
            helper_manifest.unlink(missing_ok=True)

    def test_historical_bound_file_helpers_use_their_historical_loaders(self) -> None:
        cases = (
            (
                REVISIONS[5],
                autonomy_runtime.R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
                autonomy_runtime.load_r49_current_bound_file,
            ),
            (
                REVISIONS[6],
                autonomy_runtime.R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
                autonomy_runtime.load_r50_current_bound_file,
            ),
        )
        for revision, relative, helper in cases:
            root = self.roots[revision.number]
            expected = root.joinpath(*PurePosixPath(relative).parts).read_bytes()
            with (
                self.subTest(revision=revision.number),
                self.asserted_bound_rows(revision),
            ):
                actual = helper(repository_root=root, relative_path=relative)
            self.assertEqual(expected, actual)


if __name__ == "__main__":
    unittest.main()
