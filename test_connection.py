"""Characterization tests for network-free legacy and source-binding entrypoints."""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import alpaca_client
from alpaca_bot import autonomy_runtime


class LegacyConnectivitySafetyTest(unittest.TestCase):
    def test_legacy_account_helper_is_disabled(self) -> None:
        with self.assertRaises(alpaca_client.LegacyBrokerInterfaceDisabled):
            alpaca_client.get_account()


class SourceBindingCompatibilityTests(unittest.TestCase):
    """Historical source seals remain read-only and fail closed on drift."""

    repository_root = Path(__file__).resolve().parent

    def test_r35_historical_loader_keeps_the_pre_r36_closure_read_only(self) -> None:
        """R35 verifies its own contract without accepting R36 successor bytes."""

        r35_path = (
            self.repository_root
            / autonomy_runtime.R35_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        r35_document = json.loads(r35_path.read_text(encoding="utf-8"))
        historical_roles = {
            str(row["path"]): str(row["role"]) for row in r35_document["bound_files"]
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
            self.assertEqual(self.repository_root, repository_root)
            self.assertEqual("r35 bound file", label)
            self.assertIsInstance(expected_length, int)
            self.assertIsInstance(expected_sha256, str)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime, "_verify_current_bound_file", side_effect=verify
            ),
            patch.object(
                autonomy_runtime,
                "_discover_r24_bound_file_roles",
                return_value=historical_roles,
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment_r35(
                repository_root=self.repository_root
            )

        self.assertEqual(
            r35_document["integrity"]["content_sha256"], amendment.content_sha256
        )
        self.assertEqual(
            autonomy_runtime.R35_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(self.repository_root).as_posix(),
        )
        self.assertEqual([row["path"] for row in r35_document["bound_files"]], observed)

    def test_r35_historical_loader_rejects_resealed_identity_drift(self) -> None:
        """A valid JSON reseal cannot widen the historical authority contract."""

        r35_path = (
            self.repository_root
            / autonomy_runtime.R35_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        document = json.loads(r35_path.read_text(encoding="utf-8"))
        document["approval_origin"] = "UNTRUSTED_TEST_RESEAL"
        material = {key: value for key, value in document.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        document["integrity"]["content_sha256"] = content_sha256
        document["integrity"]["content_address"] = f"sha256:{content_sha256}"
        resealed = (
            json.dumps(
                document,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        ).encode("utf-8")

        with (
            patch.object(
                autonomy_runtime, "_read_sealed_public_file", return_value=resealed
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r35 source-binding amendment identity differs",
            ),
        ):
            autonomy_runtime._load_source_binding_amendment_r35(
                repository_root=self.repository_root
            )

    def test_r36_discovery_includes_isolated_files_and_fails_closed(self) -> None:
        """The isolated operator closure is exact, case-safe, and non-optional."""

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            lock = root / "requirements-cloud-operator.lock"
            lock.write_text("fixture-lock\n", encoding="utf-8")
            operator = root / "ops" / "cloud_operator"
            operator.mkdir(parents=True)
            (operator / "__init__.py").write_text("\n", encoding="utf-8")
            (operator / "runner.py").write_text("\n", encoding="utf-8")
            (operator / "ignored.txt").write_text("ignored\n", encoding="utf-8")

            with patch.object(
                autonomy_runtime,
                "_discover_r24_bound_file_roles",
                return_value={"legacy.py": "LEGACY"},
            ):
                observed = autonomy_runtime._discover_r36_bound_file_roles(
                    root, excluded_bound_files=frozenset()
                )
            self.assertEqual(
                {
                    "legacy.py": "LEGACY",
                    "requirements-cloud-operator.lock": "RELEASE_CONFIGURATION",
                    "ops/cloud_operator/__init__.py": "OPERATIONS",
                    "ops/cloud_operator/runner.py": "OPERATIONS",
                },
                observed,
            )

            with patch.object(
                autonomy_runtime,
                "_discover_r24_bound_file_roles",
                return_value={"legacy.py": "LEGACY"},
            ):
                excluded = autonomy_runtime._discover_r36_bound_file_roles(
                    root,
                    excluded_bound_files=frozenset(
                        {
                            "requirements-cloud-operator.lock",
                            "ops/cloud_operator/runner.py",
                        }
                    ),
                )
            self.assertEqual(
                {
                    "legacy.py": "LEGACY",
                    "ops/cloud_operator/__init__.py": "OPERATIONS",
                },
                excluded,
            )

            with (
                patch.object(
                    autonomy_runtime,
                    "_discover_r24_bound_file_roles",
                    return_value={"REQUIREMENTS-CLOUD-OPERATOR.LOCK": "LEGACY"},
                ),
                self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "r36 bound-file closure is ambiguous",
                ),
            ):
                autonomy_runtime._discover_r36_bound_file_roles(
                    root, excluded_bound_files=frozenset()
                )

            unsafe_root = root / "missing-operator-root"
            unsafe_root.mkdir()
            (unsafe_root / "requirements-cloud-operator.lock").write_text(
                "fixture-lock\n", encoding="utf-8"
            )
            with (
                patch.object(
                    autonomy_runtime,
                    "_discover_r24_bound_file_roles",
                    return_value={},
                ),
                self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "r36 ops/cloud_operator closure root is unavailable or unsafe",
                ),
            ):
                autonomy_runtime._discover_r36_bound_file_roles(
                    unsafe_root, excluded_bound_files=frozenset()
                )

    def test_r36_loader_requires_the_sealed_paper_only_contract(self) -> None:
        """R36 accepts its exact rows and rejects a canonically resealed widening."""

        r36_path = (
            self.repository_root
            / autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        r35_path = (
            self.repository_root
            / autonomy_runtime.R35_SOURCE_BINDING_AMENDMENT_MANIFEST
        )
        r36_document = json.loads(r36_path.read_text(encoding="utf-8"))
        r35_document = json.loads(r35_path.read_text(encoding="utf-8"))
        roles = {
            str(row["path"]): str(row["role"]) for row in r36_document["bound_files"]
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
            self.assertEqual(self.repository_root, repository_root)
            self.assertEqual("r36 bound file", label)
            self.assertIsInstance(expected_length, int)
            self.assertIsInstance(expected_sha256, str)
            observed.append(relative)

        with (
            patch.object(
                autonomy_runtime,
                "_verify_r24_predecessor_artifact_dag",
                return_value=r35_document,
            ),
            patch.object(
                autonomy_runtime, "_discover_r36_bound_file_roles", return_value=roles
            ),
            patch.object(
                autonomy_runtime, "_verify_current_bound_file", side_effect=verify
            ),
        ):
            amendment = autonomy_runtime._load_source_binding_amendment_r36(
                repository_root=self.repository_root
            )

        self.assertEqual(
            r36_document["integrity"]["content_sha256"], amendment.content_sha256
        )
        self.assertEqual(
            autonomy_runtime.R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
            amendment.path.relative_to(self.repository_root).as_posix(),
        )
        self.assertEqual([row["path"] for row in r36_document["bound_files"]], observed)

        widened = dict(r36_document)
        widened["phase12_contract"] = dict(r36_document["phase12_contract"])
        widened["phase12_contract"]["cloud_ai_operator_order_authority"] = "WRITE"
        material = {key: value for key, value in widened.items() if key != "integrity"}
        content_sha256 = hashlib.sha256(
            json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        widened["integrity"] = dict(r36_document["integrity"])
        widened["integrity"]["content_sha256"] = content_sha256
        widened["integrity"]["content_address"] = f"sha256:{content_sha256}"
        resealed = (
            json.dumps(
                widened,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        ).encode("utf-8")
        with (
            patch.object(
                autonomy_runtime, "_read_sealed_public_file", return_value=resealed
            ),
            patch.object(
                autonomy_runtime,
                "_verify_r24_predecessor_artifact_dag",
                return_value=r35_document,
            ),
            self.assertRaisesRegex(
                autonomy_runtime.TrustedRuntimeError,
                "r36 Phase 12 contract differs",
            ),
        ):
            autonomy_runtime._load_source_binding_amendment_r36(
                repository_root=self.repository_root
            )

    def test_latest_current_bound_file_accepts_only_the_exact_r57_row(self) -> None:
        """Current bound-file reads require one matching row and matching bytes."""

        relative = "ops/cloud_operator/runner.py"
        raw = b"read-only fixture\n"
        correct_row = {
            "path": relative,
            "length_bytes": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest(),
        }

        def load(rows: object, requested: str, response: bytes) -> bytes:
            manifest = json.dumps({"bound_files": rows}).encode("utf-8")

            def read(_root: Path, path: str, **_kwargs: object) -> bytes:
                if path == autonomy_runtime.CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST:
                    return manifest
                self.assertEqual(relative, path)
                return response

            with (
                patch.object(
                    autonomy_runtime,
                    "_load_source_binding_amendment",
                    return_value=object(),
                ),
                patch.object(
                    autonomy_runtime, "_read_sealed_public_file", side_effect=read
                ),
            ):
                return autonomy_runtime.load_latest_current_bound_file(
                    repository_root=self.repository_root, relative_path=requested
                )

        self.assertEqual(raw, load([correct_row], relative, raw))
        with self.assertRaisesRegex(
            autonomy_runtime.TrustedRuntimeError,
            "r57 requested bound file is unavailable",
        ):
            load([correct_row], "ops/cloud_operator/missing.py", raw)

        for name, row in (
            (
                "length",
                {**correct_row, "length_bytes": len(raw) + 1},
            ),
            (
                "hash",
                {**correct_row, "sha256": "0" * 64},
            ),
        ):
            with (
                self.subTest(case=name),
                self.assertRaisesRegex(
                    autonomy_runtime.TrustedRuntimeError,
                    "r57 requested bound file integrity differs",
                ),
            ):
                load([row], relative, raw)

    def test_r41_bound_file_helper_stays_on_the_historical_r41_loader(self) -> None:
        """The R55 head must not redirect an explicit R41 compatibility read."""

        relative = "ops/cloud_operator/runner.py"
        raw = b"historical read-only fixture\n"
        manifest = json.dumps(
            {
                "bound_files": [
                    {
                        "path": relative,
                        "length_bytes": len(raw),
                        "sha256": hashlib.sha256(raw).hexdigest(),
                    }
                ]
            }
        ).encode("utf-8")

        def read(_root: Path, path: str, **_kwargs: object) -> bytes:
            if path == autonomy_runtime.R41_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return manifest
            self.assertEqual(relative, path)
            return raw

        with (
            patch.object(
                autonomy_runtime,
                "_load_source_binding_amendment_r41",
                return_value=object(),
            ) as historical_loader,
            patch.object(
                autonomy_runtime, "_read_sealed_public_file", side_effect=read
            ),
        ):
            self.assertEqual(
                raw,
                autonomy_runtime.load_r41_current_bound_file(
                    repository_root=self.repository_root,
                    relative_path=relative,
                ),
            )
        historical_loader.assert_called_once_with(repository_root=self.repository_root)

    def test_r43_bound_file_helper_stays_on_the_historical_r43_loader(self) -> None:
        """The R55 head must not redirect an explicit R43 compatibility read."""

        relative = "ops/cloud_operator/runner.py"
        raw = b"historical r43 read-only fixture\n"
        manifest = json.dumps(
            {
                "bound_files": [
                    {
                        "path": relative,
                        "length_bytes": len(raw),
                        "sha256": hashlib.sha256(raw).hexdigest(),
                    }
                ]
            }
        ).encode("utf-8")

        def read(_root: Path, path: str, **_kwargs: object) -> bytes:
            if path == autonomy_runtime.R43_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return manifest
            self.assertEqual(relative, path)
            return raw

        with (
            patch.object(
                autonomy_runtime,
                "_load_source_binding_amendment_r43",
                return_value=object(),
            ) as historical_loader,
            patch.object(
                autonomy_runtime, "_read_sealed_public_file", side_effect=read
            ),
        ):
            self.assertEqual(
                raw,
                autonomy_runtime.load_r43_current_bound_file(
                    repository_root=self.repository_root,
                    relative_path=relative,
                ),
            )
        historical_loader.assert_called_once_with(repository_root=self.repository_root)

    def test_r47_bound_file_helper_stays_on_the_historical_r47_loader(self) -> None:
        """The R55 head must not redirect an explicit R47 compatibility read."""

        relative = "ops/cloud_operator/runner.py"
        raw = b"historical r47 read-only fixture\n"
        manifest = json.dumps(
            {
                "bound_files": [
                    {
                        "path": relative,
                        "length_bytes": len(raw),
                        "sha256": hashlib.sha256(raw).hexdigest(),
                    }
                ]
            }
        ).encode("utf-8")

        def read(_root: Path, path: str, **_kwargs: object) -> bytes:
            if path == autonomy_runtime.R47_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return manifest
            self.assertEqual(relative, path)
            return raw

        with (
            patch.object(
                autonomy_runtime,
                "_load_source_binding_amendment_r47",
                return_value=object(),
            ) as historical_loader,
            patch.object(
                autonomy_runtime, "_read_sealed_public_file", side_effect=read
            ),
        ):
            self.assertEqual(
                raw,
                autonomy_runtime.load_r47_current_bound_file(
                    repository_root=self.repository_root,
                    relative_path=relative,
                ),
            )
        historical_loader.assert_called_once_with(repository_root=self.repository_root)

    def test_r48_bound_file_helper_stays_on_the_historical_r48_loader(self) -> None:
        """The R55 head must not redirect an explicit R48 compatibility read."""

        relative = "ops/cloud_operator/runner.py"
        raw = b"historical r48 read-only fixture\n"
        manifest = json.dumps(
            {
                "bound_files": [
                    {
                        "path": relative,
                        "length_bytes": len(raw),
                        "sha256": hashlib.sha256(raw).hexdigest(),
                    }
                ]
            }
        ).encode("utf-8")

        def read(_root: Path, path: str, **_kwargs: object) -> bytes:
            if path == autonomy_runtime.R48_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return manifest
            self.assertEqual(relative, path)
            return raw

        with (
            patch.object(
                autonomy_runtime,
                "_load_source_binding_amendment_r48",
                return_value=object(),
            ) as historical_loader,
            patch.object(
                autonomy_runtime, "_read_sealed_public_file", side_effect=read
            ),
        ):
            self.assertEqual(
                raw,
                autonomy_runtime.load_r48_current_bound_file(
                    repository_root=self.repository_root,
                    relative_path=relative,
                ),
            )
        historical_loader.assert_called_once_with(repository_root=self.repository_root)

    def test_r50_bound_file_helper_stays_on_the_historical_r50_loader(self) -> None:
        """The R55 head must not redirect an explicit R50 compatibility read."""

        relative = "ops/cloud_operator/runner.py"
        raw = b"historical r50 read-only fixture\n"
        manifest = json.dumps(
            {
                "bound_files": [
                    {
                        "path": relative,
                        "length_bytes": len(raw),
                        "sha256": hashlib.sha256(raw).hexdigest(),
                    }
                ]
            }
        ).encode("utf-8")

        def read(_root: Path, path: str, **_kwargs: object) -> bytes:
            if path == autonomy_runtime.R50_SOURCE_BINDING_AMENDMENT_MANIFEST:
                return manifest
            self.assertEqual(relative, path)
            return raw

        with (
            patch.object(
                autonomy_runtime,
                "_load_source_binding_amendment_r50",
                return_value=object(),
            ) as historical_loader,
            patch.object(
                autonomy_runtime, "_read_sealed_public_file", side_effect=read
            ),
        ):
            self.assertEqual(
                raw,
                autonomy_runtime.load_r50_current_bound_file(
                    repository_root=self.repository_root,
                    relative_path=relative,
                ),
            )
        historical_loader.assert_called_once_with(repository_root=self.repository_root)


if __name__ == "__main__":
    unittest.main()
