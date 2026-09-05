from __future__ import annotations

import builtins
import hashlib
import json
import sqlite3
import stat
import tempfile
import unittest
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import patch

from alpaca_bot import linux_host_contract
from alpaca_bot import session_evidence_integrity as evidence


def _metadata(*, mode: int, uid: int = 0, gid: int = 0) -> SimpleNamespace:
    return SimpleNamespace(st_mode=mode, st_uid=uid, st_gid=gid, st_nlink=1)


class LinuxHostContractCoverageTests(unittest.TestCase):
    def test_linux_source_paths_accepts_authenticated_small_closure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            (root / "tools").mkdir()
            (root / "artifacts").mkdir()
            approved = root / "tools" / "approved.py"
            approved.write_text("VALUE = 1\n", encoding="utf-8")
            windows_release = root / "windows-release.json"
            windows_release.write_text("{}\n", encoding="utf-8")
            row = {
                "path": "tools/approved.py",
                "length_bytes": approved.stat().st_size,
                "role": "TEST",
                "sha256": hashlib.sha256(approved.read_bytes()).hexdigest(),
            }
            document: dict[str, object] = {
                "schema_version": linux_host_contract.R24_SCHEMA,
                "manifest_id": linux_host_contract.R24_MANIFEST_ID,
                "status": "SEALED_ADDITIVE_PAPER_ONLY",
                "authority": {
                    "paper_only": True,
                    "live_money_execution": "STRUCTURALLY_FORBIDDEN",
                    "runtime_source_authority": "NONE",
                },
                "immutable_predecessor": {
                    "path": linux_host_contract.R24_PREDECESSOR_SOURCE_MANIFEST,
                    "manifest_byte_sha256": (
                        linux_host_contract.R24_PREDECESSOR_MANIFEST_BYTE_SHA256
                    ),
                    "content_sha256": (
                        linux_host_contract.R24_PREDECESSOR_MANIFEST_CONTENT_SHA256
                    ),
                },
                "bound_files": [row],
            }
            material = dict(document)
            document["integrity"] = {
                "algorithm": "sha256",
                "scope": "canonical_json_excluding_top_level_integrity",
                "content_sha256": hashlib.sha256(
                    linux_host_contract._canonical_content(material)
                ).hexdigest(),
            }
            (root / "sealed.json").write_text(json.dumps(document), encoding="utf-8")
            with (
                patch.object(linux_host_contract, "R24_SOURCE_MANIFEST", "sealed.json"),
                patch.object(
                    linux_host_contract,
                    "WINDOWS_RELEASE_SOURCE_MANIFEST",
                    "windows-release.json",
                ),
                patch.object(
                    linux_host_contract,
                    "REQUIRED_R24_RELEASE_INPUTS",
                    frozenset({"tools/approved.py"}),
                ),
                patch.object(
                    linux_host_contract,
                    "REQUIRED_R24_CONTENT_PINS",
                    frozenset({"tools/approved.py"}),
                ),
                patch.object(
                    linux_host_contract,
                    "_R24_DISCOVERY_ROOTS",
                    (("tools", frozenset({".py"})),),
                ),
                patch.object(linux_host_contract, "_ROOT_PYTHON_FILES", frozenset()),
                patch.object(
                    linux_host_contract, "_LEGACY_SUPPLEMENTAL_FILES", frozenset()
                ),
                patch.object(
                    linux_host_contract,
                    "_POST_R24_SUPPLEMENTAL_FILES",
                    frozenset(),
                ),
                patch.object(
                    linux_host_contract,
                    "_R24_INTENTIONALLY_EXCLUDED",
                    frozenset({"sealed.json", "windows-release.json"}),
                ),
            ):
                paths = linux_host_contract.linux_source_paths(root)
            self.assertEqual(
                ["sealed.json", "tools/approved.py", "windows-release.json"],
                [path.relative_to(root).as_posix() for path in paths],
            )

    def test_current_linux_source_contract_rejects_stale_predecessor(self) -> None:
        document: dict[str, object] = {
            "schema_version": linux_host_contract.R24_SCHEMA,
            "manifest_id": linux_host_contract.R24_MANIFEST_ID,
            "status": "SEALED_ADDITIVE_PAPER_ONLY",
            "authority": {
                "paper_only": True,
                "live_money_execution": "STRUCTURALLY_FORBIDDEN",
                "runtime_source_authority": "NONE",
            },
            "immutable_predecessor": {
                "path": linux_host_contract.R40_SOURCE_MANIFEST,
                "manifest_byte_sha256": linux_host_contract.R40_MANIFEST_BYTE_SHA256,
                "content_sha256": linux_host_contract.R40_MANIFEST_CONTENT_SHA256,
            },
            "bound_files": [
                {
                    "path": "tools/approved.py",
                    "length_bytes": 1,
                    "role": "TEST",
                    "sha256": "0" * 64,
                }
            ],
        }
        material = dict(document)
        document["integrity"] = {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": hashlib.sha256(
                linux_host_contract._canonical_content(material)
            ).hexdigest(),
        }

        with self.assertRaisesRegex(
            linux_host_contract.LinuxSourceClosureError,
            "source manifest predecessor differs",
        ):
            linux_host_contract.r24_bound_paths_from_document(document)

    def test_installation_receipt_accepts_exact_root_bound_identity(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            repository = root / "repository"
            state = root / "state"
            repository.mkdir()
            state.mkdir()
            manifest = {
                "repository_root": str(repository),
                "state_root": str(state),
                "service_user": "aab4",
                "credential_file_reference": "/etc/aab4/credentials",
                "installation_file_reference": "/etc/aab4/installation",
            }
            document: dict[str, object] = {
                "schema_version": 1,
                "receipt_type": "AAB4_LINUX_SYSTEMD_INSTALLATION_V1",
                "repository_root": str(repository),
                "state_root": str(state),
                "service_user": "aab4",
                "service_group": "aab4",
                "installed_unit_directory": str(
                    linux_host_contract._INSTALLED_UNIT_DIRECTORY
                ),
                "effective_unit_contract": "SYSTEMD_EXACT_FRAGMENT_NO_OVERRIDE_V2",
                "bootstrap_marker_path": str(
                    linux_host_contract._BOOTSTRAP_MARKER_PATH
                ),
                "bootstrap_marker_group": "root",
                "bootstrap_marker_mode": "0400",
                "bootstrap_marker_contract": linux_host_contract._BOOTSTRAP_MARKER_CONTRACT,
                "credential_file_reference": manifest["credential_file_reference"],
                "installation_file_reference": manifest["installation_file_reference"],
                "unit_manifest": manifest,
            }
            document["unit_manifest_sha256"] = hashlib.sha256(
                linux_host_contract._canonical_json(manifest).encode("ascii")
            ).hexdigest()
            document["content_sha256"] = hashlib.sha256(
                linux_host_contract._canonical_json(document).encode("ascii")
            ).hexdigest()
            (repository / ".aab4-linux-installation.json").write_text(
                json.dumps(document), encoding="utf-8"
            )
            actual_import = builtins.__import__

            def controlled_import(
                name: str,
                globals: Mapping[str, object] | None = None,
                locals: Mapping[str, object] | None = None,
                fromlist: Sequence[str] = (),
                level: int = 0,
            ) -> object:
                if name == "pwd":
                    return SimpleNamespace(
                        getpwuid=lambda _uid: SimpleNamespace(pw_name="aab4")
                    )
                if name == "grp":
                    return SimpleNamespace(
                        getgrgid=lambda _gid: SimpleNamespace(gr_name="aab4")
                    )
                return actual_import(name, globals, locals, fromlist, level)

            with (
                patch("builtins.__import__", side_effect=controlled_import),
                patch.object(
                    linux_host_contract,
                    "_regular_nonsymlink",
                    return_value=_metadata(mode=stat.S_IFREG | 0o644),
                ),
                patch.object(
                    linux_host_contract, "_mount_is_readonly_bind", return_value=True
                ),
                patch.object(linux_host_contract.os, "access", return_value=True),
                patch.object(
                    linux_host_contract.os, "getegid", return_value=100, create=True
                ),
                patch.object(
                    linux_host_contract, "_verify_receipt_source_inventory"
                ) as inventory,
                patch.object(
                    linux_host_contract, "_verify_runtime_seal_receipt"
                ) as seal,
                patch.object(
                    linux_host_contract, "_verify_installed_effective_units"
                ) as units,
            ):
                linux_host_contract._require_linux_installation_receipt(
                    repository=repository,
                    state=state,
                    effective_uid=101,
                    mountinfo_text="unused",
                )
            inventory.assert_called_once_with(document, repository)
            seal.assert_called_once()
            units.assert_called_once()

    def test_runtime_seal_receipt_accepts_complete_exact_values(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory).resolve()
            interpreter = repository / ".venv" / "bin" / "python"
            interpreter.parent.mkdir(parents=True)
            interpreter.write_bytes(b"python")
            (repository / ".venv" / "pyvenv.cfg").write_text("home = /usr/bin\n")
            installation_path = repository / ".aab4-linux-installation.json"
            installation_path.write_bytes(b"bound installation receipt")
            installation = {
                "runtime_sealer_sha256": "a" * 64,
                "runtime_seal_program_sha256": "b" * 64,
                "runtime_verify_source_sha256": "c" * 64,
                "runtime_checksum_manifest_sha256": "d" * 64,
                "stdlib_root": "/usr/lib/python3.12",
                "dependency_site_packages": str(repository / ".venv" / "site-packages"),
            }
            values = {
                field: "value" for field in linux_host_contract._RUNTIME_SEAL_FIELDS
            }
            values.update(
                {
                    "schema": "AAB4_RUNTIME_SEAL_V1",
                    "installation_receipt_sha256": hashlib.sha256(
                        installation_path.read_bytes()
                    ).hexdigest(),
                    "runtime_sealer_sha256": installation["runtime_sealer_sha256"],
                    "runtime_seal_program_sha256": installation[
                        "runtime_seal_program_sha256"
                    ],
                    "runtime_verify_source_sha256": installation[
                        "runtime_verify_source_sha256"
                    ],
                    "source_manifest_sha256": installation[
                        "runtime_checksum_manifest_sha256"
                    ],
                    "source_root": str(repository),
                    "interpreter_path": str(interpreter.resolve()),
                    "venv_interpreter_path": str(interpreter),
                    "pyvenv_config_path": str(repository / ".venv" / "pyvenv.cfg"),
                    "stdlib_root": installation["stdlib_root"],
                    "dependency_root": installation["dependency_site_packages"],
                    "loader_config_root": "/etc/ld.so.conf.d",
                    "runtime_manifest_sha256": "e" * 64,
                    "runtime_verify_program_sha256": "f" * 64,
                    "native_graph_sha256": "0" * 64,
                }
            )
            for field in (
                "runtime_manifest_count",
                "source_manifest_count",
                "dependency_file_count",
                "dependency_directory_count",
                "stdlib_file_count",
                "stdlib_directory_count",
                "native_file_count",
                "native_graph_count",
                "loader_input_count",
                "loader_config_file_count",
                "loader_config_directory_count",
                "repository_python_count",
                "package_file_count",
                "package_directory_count",
                "linux_file_count",
                "linux_directory_count",
                "artifact_file_count",
                "artifact_directory_count",
            ):
                values[field] = "1"
            payload_without_digest = "".join(
                f"{field}={values[field]}\n"
                for field in linux_host_contract._RUNTIME_SEAL_FIELDS
            )
            seal_path = repository / ".aab4-runtime-seal.receipt"
            seal_path.write_bytes(
                (
                    payload_without_digest
                    + "content_sha256="
                    + hashlib.sha256(payload_without_digest.encode("ascii")).hexdigest()
                    + "\n"
                ).encode("ascii")
            )
            self.assertEqual(
                values,
                linux_host_contract._runtime_seal_values(seal_path.read_bytes()),
            )
            with (
                patch.object(
                    linux_host_contract,
                    "_regular_nonsymlink",
                    return_value=_metadata(mode=stat.S_IFREG | 0o444),
                ),
                patch.object(
                    linux_host_contract, "_mount_is_readonly_bind", return_value=True
                ),
                patch.object(linux_host_contract.sys, "executable", str(interpreter)),
            ):
                linux_host_contract._verify_runtime_seal_receipt(
                    repository=repository,
                    installation_receipt=installation_path,
                    installation=cast(dict[str, object], installation),
                    mountinfo_text="unused",
                )

    def test_effective_units_accept_the_exact_receipt_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            unit_root = Path(directory).resolve()
            repository = unit_root / "repository"
            repository.mkdir()
            receipt: dict[str, object] = {
                "service_user": "aab4",
                "service_group": "aab4",
                "credential_file_reference": "/etc/aab4/credentials",
                "installation_file_reference": "/etc/aab4/installation",
            }
            entries = []
            for name in sorted(linux_host_contract._AAB4_UNIT_NAMES):
                content = "timer\n"
                if name.endswith(".service"):
                    content = "\n".join(
                        (
                            "User=aab4",
                            "Group=aab4",
                            "BindReadOnlyPaths=/etc/aab4/credentials:"
                            + f"{repository}/.env",
                            "BindReadOnlyPaths=/etc/aab4/installation:"
                            + f"{repository}/.aab4-linux-installation.json",
                            "BindReadOnlyPaths=/etc/aab4/runtime-seal.receipt:"
                            + f"{repository}/.aab4-runtime-seal.receipt",
                        )
                    )
                payload = content.encode("utf-8")
                (unit_root / name).write_bytes(payload)
                entries.append(
                    {"name": name, "sha256": hashlib.sha256(payload).hexdigest()}
                )
            receipt["unit_manifest"] = {"units": entries}
            receipt["effective_unit_fragment_paths"] = [
                f"{unit_root}/{name}"
                for name in sorted(linux_host_contract._AAB4_UNIT_NAMES)
            ]
            with (
                patch.object(
                    linux_host_contract, "_INSTALLED_UNIT_DIRECTORY", unit_root
                ),
                patch.object(linux_host_contract, "_verify_ancestor_chain"),
                patch.object(
                    linux_host_contract,
                    "_directory_nonsymlink",
                    return_value=_metadata(mode=stat.S_IFDIR | 0o755),
                ),
                patch.object(
                    linux_host_contract,
                    "_regular_nonsymlink",
                    return_value=_metadata(mode=stat.S_IFREG | 0o444),
                ),
                patch.object(
                    linux_host_contract,
                    "_effective_override_paths",
                    side_effect=lambda name: (unit_root / name,),
                ),
            ):
                linux_host_contract._verify_installed_effective_units(
                    receipt=receipt,
                    service_uid=101,
                    repository=repository,
                )

    def test_runtime_contract_accepts_all_proved_properties_and_rejects_bad_unit(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            repository = root / "repository"
            state = root / "state"
            executable = repository / ".venv" / "bin" / "python"
            executable.parent.mkdir(parents=True)
            executable.write_bytes(b"python")
            (repository / ".env").write_text("not-read\n", encoding="utf-8")
            state.mkdir()
            proc_self = root / "proc" / "self"
            proc_self.mkdir(parents=True)
            (proc_self / "status").write_text(
                "Umask:\t0077\nNoNewPrivs:\t1\nCapEff:\t0000000000000000\n"
                "CapBnd:\t0000000000000000\n",
                encoding="utf-8",
            )
            (proc_self / "mountinfo").write_text("unused\n", encoding="utf-8")
            (proc_self / "cgroup").write_text(
                "0::/system.slice/aab4-session.service\n", encoding="utf-8"
            )

            def directory_metadata(path: Path, _name: str) -> SimpleNamespace:
                if path == state:
                    return _metadata(mode=stat.S_IFDIR | 0o700, uid=101)
                return _metadata(mode=stat.S_IFDIR | 0o755)

            with (
                patch.object(
                    linux_host_contract.os, "geteuid", return_value=101, create=True
                ),
                patch.object(
                    linux_host_contract.os, "getegid", return_value=101, create=True
                ),
                patch.object(
                    linux_host_contract.os, "getgroups", return_value=[101], create=True
                ),
                patch.object(linux_host_contract.os, "access", return_value=True),
                patch.object(linux_host_contract.sys, "executable", str(executable)),
                patch.object(linux_host_contract, "_verify_ancestor_chain"),
                patch.object(
                    linux_host_contract,
                    "_directory_nonsymlink",
                    side_effect=directory_metadata,
                ),
                patch.object(
                    linux_host_contract,
                    "_regular_nonsymlink",
                    return_value=_metadata(mode=stat.S_IFREG | 0o600),
                ),
                patch.object(linux_host_contract, "_verify_nested_source_tree"),
                patch.object(
                    linux_host_contract, "_mount_is_readonly_bind", return_value=True
                ),
                patch.object(
                    linux_host_contract, "_require_linux_installation_receipt"
                ) as receipt,
            ):
                linux_host_contract.require_linux_runtime_contract(
                    state,
                    repository_root=repository,
                    proc_root=root / "proc",
                    platform_name="posix",
                    expected_unit="aab4-session.service",
                )
                with self.assertRaisesRegex(
                    linux_host_contract.LinuxHostContractError, "expected unit"
                ):
                    linux_host_contract.require_linux_runtime_contract(
                        state,
                        repository_root=repository,
                        proc_root=root / "proc",
                        platform_name="posix",
                        expected_unit="untrusted.service",
                    )
            self.assertEqual(2, receipt.call_count)


class SessionEvidenceIntegrityCoverageTests(unittest.TestCase):
    def test_strict_value_parsing_and_lineage_helpers_fail_closed(self) -> None:
        self.assertEqual({"ok": 1}, evidence._strict_json(b'{"ok":1}', "receipt"))
        with self.assertRaisesRegex(evidence.SessionEvidenceIntegrityError, "strict"):
            evidence._strict_json(b'{"ok":1,"ok":2}', "receipt")
        with self.assertRaisesRegex(evidence.SessionEvidenceIntegrityError, "object"):
            evidence._strict_json(b"[]", "receipt")
        self.assertEqual("name", evidence._string("name", "field"))
        self.assertEqual("a" * 64, evidence._sha256("a" * 64, "digest"))
        self.assertEqual(3, evidence._integer(3, "count", maximum=3))
        self.assertEqual(
            ("one", "two"), evidence._string_sequence(["one", "two"], "values")
        )
        with self.assertRaisesRegex(
            evidence.SessionEvidenceIntegrityError, "duplicates"
        ):
            evidence._string_sequence(["one", "one"], "values")
        with self.assertRaisesRegex(evidence.SessionEvidenceIntegrityError, "invalid"):
            evidence._integer(True, "count")
        with self.assertRaisesRegex(evidence.SessionEvidenceIntegrityError, "finite"):
            evidence._parse_tagged_decimal({"$decimal": "NaN"}, "value")
        timestamp = evidence._parse_tagged_datetime(
            {"$datetime_utc": "2026-08-24T13:30:00+00:00"}, "time"
        )
        offset = timestamp.utcoffset()
        if offset is None:
            self.fail("canonical timestamp unexpectedly omitted its UTC offset")
        self.assertEqual(0, offset.total_seconds())
        first = evidence._DeltaSource(
            source_kind="OBSERVED",
            event_id="event-1",
            record_sha256="2" * 64,
        )
        self.assertNotEqual(
            evidence._empty_delta_lineage(),
            evidence._roll_delta_lineage(evidence._empty_delta_lineage(), (first,)),
        )
        self.assertEqual(
            evidence._empty_revision_lineage(), evidence._empty_revision_lineage()
        )

    def test_bounded_file_pointer_and_prefix_snapshots_detect_mutation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            inbox = root / "autonomy" / "session_evidence" / "nightly_inbox"
            inbox.mkdir(parents=True)
            digest = "a" * 64
            (inbox / f"{digest}.json").write_text("{}", encoding="utf-8")
            payload = root / "payload.json"
            payload.write_bytes(b"evidence")
            budget = evidence._ScanBudget(started_at=0.0, monotonic=lambda: 0.0)
            self.assertEqual(
                (inbox / f"{digest}.json",),
                evidence._enumerate_pointer_paths(root, inbox, budget),
            )
            self.assertEqual(
                b"evidence",
                evidence._read_bounded_file(
                    root, payload, maximum_bytes=64, budget=budget
                ),
            )
            snapshot = evidence._snapshot_chain(root, payload, leaf_kind="file")
            evidence._verify_snapshot(root, payload, snapshot, leaf_kind="file")
            payload.write_bytes(b"changed")
            with self.assertRaisesRegex(
                evidence.SessionEvidenceIntegrityError, "changed"
            ):
                evidence._verify_snapshot(root, payload, snapshot, leaf_kind="file")
            with self.assertRaisesRegex(
                evidence.SessionEvidenceIntegrityError, "escapes"
            ):
                evidence._path_chain(root, root.parent / "outside")

    def test_resolver_uses_exact_hashed_envelope_and_shared_kind_index(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            evidence_root = root / "autonomy" / "session_evidence"
            payload = {"session_date": "2026-08-24"}
            envelope = {
                "schema_version": evidence.SESSION_EVIDENCE_SCHEMA,
                "kind": "session_receipt",
                "payload": payload,
                "live_money_authority": evidence.LIVE_MONEY_AUTHORITY,
            }
            raw = json.dumps(envelope, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )
            digest = hashlib.sha256(raw).hexdigest()
            path = evidence_root / "session_receipt" / digest[:2] / f"{digest}.json"
            path.parent.mkdir(parents=True)
            path.write_bytes(raw)
            budget = evidence._ScanBudget(started_at=0.0, monotonic=lambda: 0.0)
            resolver = evidence._Resolver(root, budget)
            self.assertEqual(
                payload, resolver.envelope("session_receipt", digest)["payload"]
            )
            self.assertEqual(("session_receipt",), resolver.kind_directories())
            self.assertEqual("session_receipt", resolver.legacy_envelope(digest)[0])
            with self.assertRaisesRegex(
                evidence.SessionEvidenceIntegrityError, "invalid"
            ):
                resolver.envelope("invalid/kind", digest)

    def test_private_sqlite_snapshot_and_read_only_connection_preserve_evidence(
        self,
    ) -> None:
        header = bytearray(100)
        header[:16] = b"SQLite format 3\x00"
        header[18:20] = b"\x02\x02"
        normalized = evidence._private_sqlite_snapshot_image(bytes(header))
        self.assertEqual(b"\x01\x01", normalized[18:20])
        with self.assertRaisesRegex(evidence.SessionEvidenceIntegrityError, "SQLite"):
            evidence._private_sqlite_snapshot_image(b"not a database")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            database = root / "autonomy" / "session_engine.sqlite3"
            database.parent.mkdir(parents=True)
            connection = sqlite3.connect(database)
            try:
                connection.execute("CREATE TABLE anchor(value INTEGER)")
                connection.execute("INSERT INTO anchor VALUES (7)")
                connection.commit()
            finally:
                connection.close()
            budget = evidence._ScanBudget(started_at=0.0, monotonic=lambda: 0.0)
            with evidence._read_only_database(root, database, budget) as connection:
                self.assertEqual(
                    7, connection.execute("SELECT value FROM anchor").fetchone()[0]
                )


if __name__ == "__main__":
    unittest.main()
