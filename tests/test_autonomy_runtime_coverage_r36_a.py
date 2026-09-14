from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import tempfile
import unittest
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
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


def _reseal_manifest(path: Path, document: dict[str, object]) -> None:
    integrity = document.get("integrity")
    if not isinstance(integrity, dict):
        raise AssertionError("test manifest integrity is not a mapping")
    claimed = _canonical_content_sha256(document)
    integrity["content_sha256"] = claimed
    integrity["content_address"] = f"sha256:{claimed}"
    path.write_bytes(
        (
            json.dumps(
                document,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        ).encode("utf-8")
    )


def _read_immutable_r36_bound_file(
    relative: str, *, expected_length: int, expected_sha256: str
) -> bytes:
    """Recover one exact R36 row from Git history and verify its sealed bytes.

    A later checkout may contain R37 replacements for a handful of files, so
    copying the working tree would not create an R36 fixture.  Prefer the
    historical Git blob and accept the explicit ``.gitattributes`` inverse of
    the R37 addition only for shallow checkouts; every candidate must still
    reproduce the immutable R36 length and digest from the manifest.
    """

    source = REPOSITORY_ROOT.joinpath(*PurePosixPath(relative).parts)
    current = source.read_bytes()
    if (
        len(current) == expected_length
        and hashlib.sha256(current).hexdigest() == expected_sha256
    ):
        return current

    revisions = subprocess.run(
        ["git", "log", "--all", "--format=%H", "--", relative],
        cwd=REPOSITORY_ROOT,
        check=False,
        capture_output=True,
    )
    for revision in revisions.stdout.splitlines():
        blob = subprocess.run(
            [
                "git",
                "show",
                f"{revision.decode('ascii', errors='ignore')}:{relative}",
            ],
            cwd=REPOSITORY_ROOT,
            check=False,
            capture_output=True,
        )
        candidate = blob.stdout
        if (
            blob.returncode == 0
            and len(candidate) == expected_length
            and hashlib.sha256(candidate).hexdigest() == expected_sha256
        ):
            return candidate

    if relative == ".gitattributes":
        candidate = current.replace(
            b"requirements-cloud-operator.lock text eol=lf\n", b"", 1
        )
        if (
            len(candidate) == expected_length
            and hashlib.sha256(candidate).hexdigest() == expected_sha256
        ):
            return candidate
    raise AssertionError(f"immutable R36 blob is unavailable: {relative}")


class AutonomyRuntimeR36LoaderCoverageTests(unittest.TestCase):
    """Exercise the current immutable source-binding helpers offline."""

    @classmethod
    def setUpClass(cls) -> None:
        cls._temporary_directory = tempfile.TemporaryDirectory(
            prefix="autonomy-runtime-r36-a-"
        )
        cls.clean_root = Path(cls._temporary_directory.name) / "authenticated"
        cls.clean_root.mkdir()
        manifest = REPOSITORY_ROOT / autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        cls.r36_document = json.loads(manifest.read_text(encoding="utf-8"))
        r36_rows = {
            str(row["path"]): row for row in cls.r36_document["bound_files"]
        }
        copy_paths = {
            autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
            *(str(row["path"]) for row in cls.r36_document["bound_files"]),
        }
        for relative in sorted(copy_paths):
            target = cls.clean_root.joinpath(*PurePosixPath(relative).parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            if relative == autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST:
                shutil.copyfile(REPOSITORY_ROOT / relative, target)
                continue
            row = r36_rows[relative]
            target.write_bytes(
                _read_immutable_r36_bound_file(
                    relative,
                    expected_length=int(row["length_bytes"]),
                    expected_sha256=str(row["sha256"]),
                )
            )

    @classmethod
    def tearDownClass(cls) -> None:
        cls._temporary_directory.cleanup()

    def clone_authenticated_root(self, name: str) -> Path:
        target = Path(self._temporary_directory.name) / name
        shutil.copytree(self.clean_root, target)
        return target

    def copy_later_source_binding_manifests(self, target: Path) -> None:
        for relative in autonomy_runtime._R36_THROUGH_CURRENT_SOURCE_BINDING_MANIFESTS[1:]:
            destination = target.joinpath(*PurePosixPath(relative).parts)
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(REPOSITORY_ROOT / relative, destination)

    def test_r36_loader_authenticates_current_closure_and_r35_history(self) -> None:
        amendment = autonomy_runtime._load_source_binding_amendment_r36(
            repository_root=self.clean_root
        )
        self.assertEqual(
            self.r36_document["integrity"]["content_sha256"],
            amendment.content_sha256,
        )
        self.assertEqual(
            autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(self.clean_root).as_posix(),
        )
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(amendment.replacements),
        )
        r35_document = json.loads(
            (
                REPOSITORY_ROOT
                / autonomy_runtime.R35_SOURCE_BINDING_AMENDMENT_MANIFEST
            ).read_text(encoding="utf-8")
        )
        historical_roles = {
            str(row["path"]): str(row["role"])
            for row in r35_document["bound_files"]
        }
        with (
            patch.object(
                autonomy_runtime,
                "_discover_r24_bound_file_roles",
                return_value=historical_roles,
            ),
            patch.object(autonomy_runtime, "_verify_current_bound_file"),
        ):
            historical = autonomy_runtime._load_source_binding_amendment_r35(
                repository_root=self.clean_root
            )
        self.assertEqual(
            autonomy_runtime.R35_SOURCE_BINDING_AMENDMENT_MANIFEST,
            historical.path.relative_to(self.clean_root).as_posix(),
        )
        self.assertEqual(
            autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS,
            tuple(historical.replacements),
        )

    def test_historical_loader_ignores_every_later_source_binding_manifest(
        self,
    ) -> None:
        historical_root = self.clone_authenticated_root("r36-with-later-successors")
        self.copy_later_source_binding_manifests(historical_root)

        amendment = autonomy_runtime._load_source_binding_amendment_r36(
            repository_root=historical_root
        )

        self.assertEqual(
            autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(historical_root).as_posix(),
        )
        self.assertEqual(
            self.r36_document["integrity"]["content_sha256"],
            amendment.content_sha256,
        )

    def test_historical_loader_with_later_successors_still_fails_closed(
        self,
    ) -> None:
        for case in ("tampered", "missing"):
            with self.subTest(case=case):
                historical_root = self.clone_authenticated_root(
                    f"r36-later-successors-{case}"
                )
                self.copy_later_source_binding_manifests(historical_root)
                predecessor = historical_root.joinpath(
                    *PurePosixPath(
                        autonomy_runtime.R35_SOURCE_BINDING_AMENDMENT_MANIFEST
                    ).parts
                )
                if case == "tampered":
                    predecessor.write_bytes(predecessor.read_bytes() + b"\n")
                else:
                    predecessor.unlink()
                with self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "r35 predecessor",
                ):
                    autonomy_runtime._load_source_binding_amendment_r36(
                        repository_root=historical_root
                    )

    def test_revision_aware_exclusions_cover_each_historical_loader(self) -> None:
        manifests = autonomy_runtime._R36_THROUGH_CURRENT_SOURCE_BINDING_MANIFESTS
        release_manifest = "ops/autonomy/windows-release-source-manifest.json"
        for index, manifest in enumerate(manifests):
            with self.subTest(manifest=manifest):
                excluded = autonomy_runtime._source_binding_topology_exclusions(
                    manifest
                )
                self.assertEqual(
                    frozenset({*manifests[index:], release_manifest}),
                    excluded,
                )
                self.assertTrue(set(manifests[:index]).isdisjoint(excluded))
        self.assertEqual(
            frozenset(
                {
                    autonomy_runtime.R47_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    release_manifest,
                }
            ),
            autonomy_runtime._source_binding_topology_exclusions(
                autonomy_runtime.R47_SOURCE_BINDING_AMENDMENT_MANIFEST
            ),
        )
        self.assertEqual(
            frozenset(
                {
                    autonomy_runtime.R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    release_manifest,
                }
            ),
            autonomy_runtime._source_binding_topology_exclusions(
                autonomy_runtime.R48_SOURCE_BINDING_AMENDMENT_MANIFEST
            ),
        )
        self.assertEqual(
            frozenset(
                {
                    autonomy_runtime.R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    release_manifest,
                }
            ),
            autonomy_runtime._source_binding_topology_exclusions(
                autonomy_runtime.R49_SOURCE_BINDING_AMENDMENT_MANIFEST
            ),
        )
        self.assertEqual(
            frozenset(
                {
                    autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST,
                    release_manifest,
                }
            ),
            autonomy_runtime._source_binding_topology_exclusions(
                autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST
            ),
        )
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "source-binding topology revision is unsupported",
        ):
            autonomy_runtime._source_binding_topology_exclusions(
                "artifacts/baselines/unreviewed-successor.json"
            )

    def test_discovery_respects_exclusions_and_rejects_duplicate_r36_paths(self) -> None:
        excluded = frozenset(
            {
                autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
                "requirements-cloud-operator.lock",
                "ops/cloud_operator/run_once.py",
            }
        )
        observed = autonomy_runtime._discover_r36_bound_file_roles(
            self.clean_root,
            excluded_bound_files=excluded,
        )
        self.assertNotIn("requirements-cloud-operator.lock", observed)
        self.assertNotIn("ops/cloud_operator/run_once.py", observed)
        self.assertIn("ops/cloud_operator/__init__.py", observed)

        exact = tuple(autonomy_runtime.R36_EXACT_BOUND_FILES) + (
            ("requirements-cloud-operator.lock", "DUPLICATE"),
        )
        with (
            patch.object(autonomy_runtime, "R36_EXACT_BOUND_FILES", exact),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r36 bound-file closure is ambiguous",
            ),
        ):
            autonomy_runtime._discover_r36_bound_file_roles(
                self.clean_root,
                excluded_bound_files=frozenset(
                    {
                        autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
                        "ops/autonomy/windows-release-source-manifest.json",
                    }
                ),
            )

    def test_discovery_rejects_unsafe_r24_and_r36_roots(self) -> None:
        with (
            patch.object(
                autonomy_runtime,
                "R24_BOUND_ROOTS",
                ((".dockerignore", frozenset({".py"}), "BROKEN"),),
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                r"r24 \.dockerignore closure root is unavailable or unsafe",
            ),
        ):
            autonomy_runtime._discover_r24_bound_file_roles(self.clean_root)

        with (
            patch.object(
                autonomy_runtime,
                "R36_BOUND_ROOTS",
                (("does-not-exist", frozenset({".py"}), "BROKEN"),),
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r36 does-not-exist closure root is unavailable or unsafe",
            ),
        ):
            autonomy_runtime._discover_r36_bound_file_roles(
                self.clean_root,
                excluded_bound_files=frozenset(
                    {
                        autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
                        "ops/autonomy/windows-release-source-manifest.json",
                    }
                ),
            )

    def test_r24_predecessor_dag_accepts_legacy_key_and_root_document(self) -> None:
        target = Path(self._temporary_directory.name) / "dag-legacy"
        target.mkdir()

        def write_document(relative: str, document: dict[str, object]) -> tuple[int, str]:
            path = target / relative
            claimed = _canonical_content_sha256(document)
            integrity = document.setdefault("integrity", {})
            if not isinstance(integrity, dict):
                raise AssertionError("test integrity is not a mapping")
            integrity.update(
                {
                    "content_sha256": claimed,
                    "algorithm": "sha256",
                    "scope": "canonical_json_excluding_top_level_integrity",
                    "content_address": f"sha256:{claimed}",
                }
            )
            raw = (
                json.dumps(
                    document,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                )
                + "\n"
            ).encode("utf-8")
            path.write_bytes(raw)
            return len(raw), hashlib.sha256(raw).hexdigest()

        parent_length, parent_bytes = write_document(
            "parent.json", {"kind": "root", "integrity": {}}
        )
        child = {
            "kind": "child",
            "predecessor": {
                "path": "parent.json",
                "manifest_byte_sha256": parent_bytes,
                "content_sha256": _canonical_content_sha256(
                    json.loads((target / "parent.json").read_text(encoding="utf-8"))
                ),
            },
            "integrity": {},
        }
        child_length, child_bytes = write_document("child.json", child)
        loaded = autonomy_runtime._verify_r24_predecessor_artifact_dag(
            target,
            relative="child.json",
            expected_length=child_length,
            expected_byte_sha256=child_bytes,
            expected_content_sha256=_canonical_content_sha256(
                json.loads((target / "child.json").read_text(encoding="utf-8"))
            ),
        )
        self.assertEqual("child", loaded["kind"])
        self.assertEqual(parent_length, (target / "parent.json").stat().st_size)

    def test_r24_predecessor_dag_rejects_bad_bytes_and_invalid_json(self) -> None:
        target = Path(self._temporary_directory.name) / "dag-invalid"
        target.mkdir()
        path = target / "plain.json"
        path.write_bytes(b"not-json\n")
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError, "root source-binding predecessor is invalid JSON"
        ):
            autonomy_runtime._verify_r24_predecessor_artifact_dag(
                target,
                relative="plain.json",
                expected_length=path.stat().st_size,
                expected_byte_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                expected_content_sha256="0" * 64,
            )
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError, "root source-binding predecessor bytes changed"
        ):
            autonomy_runtime._verify_r24_predecessor_artifact_dag(
                target,
                relative="plain.json",
                expected_length=path.stat().st_size + 1,
                expected_byte_sha256="0" * 64,
                expected_content_sha256="0" * 64,
            )

    def test_r24_parent_replacements_projects_and_rejects_missing_effective_row(self) -> None:
        bound_rows = {
            str(row["path"]): row for row in self.r36_document["bound_files"]
        }
        replacements = autonomy_runtime._r24_parent_replacements(
            self.clean_root, bound_rows
        )
        self.assertEqual(
            len(autonomy_runtime.SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS),
            len(replacements),
        )
        self.assertTrue(
            all(
                row["scope"] == "PHASE_12_FULL_PUBLIC_SOURCE_CLOSURE_PAPER_ONLY"
                for row in replacements.values()
            )
        )
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r24 parent replacement lineage is incomplete",
        ):
            autonomy_runtime._r24_parent_replacements(self.clean_root, {})

    def test_r36_loader_rejects_schema_identity_policy_and_row_tamper(self) -> None:
        cases: list[tuple[str, str]] = []
        schema_root = self.clone_authenticated_root("r36-schema")
        schema_path = schema_root / autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        schema_document = json.loads(schema_path.read_text(encoding="utf-8"))
        del schema_document["reason"]
        _reseal_manifest(schema_path, schema_document)
        cases.append(("schema", "r36 source-binding amendment schema differs"))

        identity_root = self.clone_authenticated_root("r36-identity")
        identity_path = identity_root / autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        identity_document = json.loads(identity_path.read_text(encoding="utf-8"))
        identity_document["manifest_id"] = "tampered-r36"
        _reseal_manifest(identity_path, identity_document)
        cases.append(("identity", "r36 source-binding amendment identity differs"))

        policy_root = self.clone_authenticated_root("r36-policy")
        policy_path = policy_root / autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        policy_document = json.loads(policy_path.read_text(encoding="utf-8"))
        policy_document["private_material"]["credential_values_included"] = True
        _reseal_manifest(policy_path, policy_document)
        cases.append(("policy", "r36 verification policy differs"))

        empty_rows_root = self.clone_authenticated_root("r36-empty-rows")
        empty_rows_path = (
            empty_rows_root / autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        empty_rows_document = json.loads(empty_rows_path.read_text(encoding="utf-8"))
        empty_rows_document["bound_files"] = []
        _reseal_manifest(empty_rows_path, empty_rows_document)
        cases.append(("empty rows", "r36 bound-file set is invalid"))

        malformed_row_root = self.clone_authenticated_root("r36-row-shape")
        malformed_row_path = (
            malformed_row_root / autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        malformed_row_document = json.loads(malformed_row_path.read_text(encoding="utf-8"))
        malformed_row_document["bound_files"][0].pop("role")
        _reseal_manifest(malformed_row_path, malformed_row_document)
        cases.append(("row shape", "r36 bound-file row is invalid"))

        reordered_root = self.clone_authenticated_root("r36-reordered")
        reordered_path = reordered_root / autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        reordered_document = json.loads(reordered_path.read_text(encoding="utf-8"))
        reordered_document["bound_files"].reverse()
        _reseal_manifest(reordered_path, reordered_document)
        cases.append(("reordered", "r36 bound-file set differs"))

        for name, error in cases:
            root = {
                "schema": schema_root,
                "identity": identity_root,
                "policy": policy_root,
                "empty rows": empty_rows_root,
                "row shape": malformed_row_root,
                "reordered": reordered_root,
            }[name]
            with self.subTest(case=name), self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError, error
            ):
                autonomy_runtime._load_source_binding_amendment_r36(repository_root=root)

    def test_current_bound_file_helpers_return_exact_bytes_and_fail_closed(self) -> None:
        relative = "ops/cloud_operator/run_once.py"
        expected = (self.clean_root / relative).read_bytes()
        self.assertEqual(
            expected,
            autonomy_runtime.load_r36_current_bound_file(
                repository_root=self.clean_root,
                relative_path=relative,
            ),
        )
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r36 requested bound file is unavailable",
        ):
            autonomy_runtime.load_r36_current_bound_file(
                repository_root=self.clean_root,
                relative_path="does-not-exist.py",
            )

        tampered = self.clone_authenticated_root("r36-current-file-tamper")
        manifest_path = tampered / autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        manifest_document = json.loads(manifest_path.read_text(encoding="utf-8"))
        for row in manifest_document["bound_files"]:
            if row["path"] == relative:
                row["length_bytes"] = int(row["length_bytes"]) + 1
                break
        _reseal_manifest(manifest_path, manifest_document)
        with (
            patch.object(
                autonomy_runtime,
                "_load_source_binding_amendment_r36",
                return_value=autonomy_runtime.SourceBindingAmendment(
                    content_sha256="0" * 64,
                    manifest_byte_sha256="0" * 64,
                    replacements={},
                    path=manifest_path,
                ),
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r36 requested bound file integrity differs",
            ),
        ):
            autonomy_runtime.load_r36_current_bound_file(
                repository_root=tampered,
                relative_path=relative,
            )


if __name__ == "__main__":
    unittest.main()
