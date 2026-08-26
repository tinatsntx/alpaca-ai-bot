from __future__ import annotations

import hashlib
import json
from contextlib import ExitStack, contextmanager
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from typing import Any, Iterator

from tools import build_runtime_source_successor as builder


APPROVED_AT = "2026-08-14T20:00:00Z"
REASON = "SEAL_SESSION_AUTHORITY_TIMESTAMP_STATUS_AND_BINDING_REPAIR"


@contextmanager
def _patched(values: dict[str, Any]) -> Iterator[None]:
    with ExitStack() as stack:
        for name, value in values.items():
            stack.enter_context(patch.object(builder, name, value))
        yield


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _seal(
    document: dict[str, object], *, canonicalization: str | None = None
) -> tuple[bytes, str]:
    existing_integrity = document.get("integrity")
    if canonicalization is None and isinstance(existing_integrity, dict):
        existing_canonicalization = existing_integrity.get("canonicalization")
        if isinstance(existing_canonicalization, str):
            canonicalization = existing_canonicalization
    material = {key: value for key, value in document.items() if key != "integrity"}
    digest = hashlib.sha256(_canonical(material)).hexdigest()
    integrity = {
        "algorithm": "sha256",
        "scope": "canonical_json_excluding_top_level_integrity",
        "content_sha256": digest,
        "content_address": f"sha256:{digest}",
    }
    if canonicalization is not None:
        integrity["canonicalization"] = canonicalization
    document["integrity"] = integrity
    return _canonical(document) + b"\n", digest


def _write(root: Path, relative: str, raw: bytes) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)


def _git(root: Path, *arguments: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(root), *arguments],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


class Fixture:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.r20_path = "artifacts/baselines/synthetic-r20.json"
        self.paper_path = "artifacts/baselines/synthetic-paper-r1.json"
        self.r7_path = "artifacts/research/synthetic-r7.json"
        self.pin_path = "alpaca_bot/synthetic_dynamic_pins.py"

        self.replacement_priors: list[tuple[str, str, str, int, str, str]] = []
        for index, (parent, group, path, _length, _sha, role) in enumerate(
            builder.R21_REPLACEMENT_PRIORS
        ):
            baseline = f"baseline replacement {index}:{path}\n".encode()
            _write(root, path, baseline)
            self.replacement_priors.append(
                (
                    parent,
                    group,
                    path,
                    len(baseline),
                    hashlib.sha256(baseline).hexdigest(),
                    role,
                )
            )

        status_path = builder.R21_STATUS_PRIOR[0]
        timestamp_path = builder.R21_TIMESTAMP_PRIOR[0]
        self.status_prior_raw = b"baseline status monitor\n"
        self.timestamp_prior_raw = b"baseline timestamp diagnostics\n"
        _write(root, status_path, self.status_prior_raw)
        _write(root, timestamp_path, self.timestamp_prior_raw)
        for path, _role in builder.R21_VERIFICATION_COMPANIONS:
            if path in builder.R21_NEW_VERIFICATION_COMPANION_PATHS:
                continue
            _write(root, path, f"baseline verification:{path}\n".encode())

        self.pin_raw = b"# synthetic immutable dynamic pins\nPIN = 'r7'\n"
        _write(root, self.pin_path, self.pin_raw)

        r20: dict[str, object] = {
            "schema_version": "strategy-v1-runtime-v9-source-amendment-v20",
            "manifest_id": "strategy-v1-runtime-v9-source-amendment-20260813-r20",
            "status": "SEALED_ADDITIVE_PAPER_ONLY",
            "immutable_parents": {
                "strategy_v1": {"path": "strategy.json", "sha256": "a" * 64},
                "runtime_v9": {"path": "runtime.json", "sha256": "b" * 64},
            },
            "authority": {
                "paper_endpoint": "https://paper-api.alpaca.markets",
                "paper_only": True,
                "live_money_execution": "STRUCTURALLY_FORBIDDEN",
            },
        }
        self.r20_raw, self.r20_content_sha = _seal(r20)
        _write(root, self.r20_path, self.r20_raw)

        self.dynamic_rows: list[tuple[str, str, str, int, str]] = []
        r7_rows = []
        for index, expected in enumerate(builder.DYNAMIC_R7_EXPECTED_REPLACEMENTS):
            path, group, _prior, _length, _digest = expected
            prior = hashlib.sha256(f"prior:{path}".encode()).hexdigest()
            effective = f"effective dynamic row {index}:{path}\n".encode()
            digest = hashlib.sha256(effective).hexdigest()
            _write(root, path, effective)
            self.dynamic_rows.append((path, group, prior, len(effective), digest))
            r7_rows.append(
                {
                    "path": path,
                    "binding_group": group,
                    "prior_sha256": prior,
                    "effective_length_bytes": len(effective),
                    "effective_sha256": digest,
                    "scope": "SOURCE_BINDING_ONLY",
                }
            )
        r7: dict[str, object] = {
            "schema_version": "synthetic-r7",
            "manifest_id": "synthetic-r7",
            "replacements": r7_rows,
        }
        self.r7_raw, self.r7_content_sha = _seal(
            r7, canonicalization=builder.DYNAMIC_R7_CANONICALIZATION
        )
        _write(root, self.r7_path, self.r7_raw)

        paper_rows = []
        paper_effective: dict[str, bytes] = {}
        for index, (path, role) in enumerate(builder.PAPER_R1_SOURCE_BINDINGS):
            baseline = f"baseline paper source {index}:{path}\n".encode()
            effective = f"effective paper source {index}:{path}\n".encode()
            _write(root, path, baseline)
            paper_effective[path] = effective
            paper_rows.append(
                {
                    "path": path,
                    "baseline_length_bytes": len(baseline),
                    "baseline_sha256": hashlib.sha256(baseline).hexdigest(),
                    "effective_length_bytes": len(effective),
                    "effective_sha256": hashlib.sha256(effective).hexdigest(),
                    "authority_role": role,
                    "scope": "EXISTING_BOUNDED_PAPER_EXECUTION_SOURCE_ONLY",
                }
            )
        paper_companion_rows = []
        for index, (path, role) in enumerate(builder.PAPER_R1_VERIFICATION_COMPANIONS):
            baseline = f"baseline paper companion {index}:{path}\n".encode()
            _write(root, path, baseline)
            paper_companion_rows.append(
                {
                    "path": path,
                    "baseline_length_bytes": len(baseline),
                    "baseline_sha256": hashlib.sha256(baseline).hexdigest(),
                    "effective_length_bytes": len(baseline),
                    "effective_sha256": hashlib.sha256(baseline).hexdigest(),
                    "verification_role": role,
                    "evidence_scope": "MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY",
                }
            )
        static_row = next(
            row for row in self.dynamic_rows if row[0] == "alpaca_bot/static_guard.py"
        )
        self.guard_dependency = {
            "artifact_path": self.r7_path,
            "artifact_manifest_byte_sha256": hashlib.sha256(self.r7_raw).hexdigest(),
            "artifact_content_sha256": self.r7_content_sha,
            "static_guard_binding": {
                "path": static_row[0],
                "effective_length_bytes": static_row[3],
                "effective_sha256": static_row[4],
                "authority_role": "STATIC_SUBMIT_CALLSITE_GUARD",
            },
        }

        _git(root, "init", "-b", "main")
        _git(root, "config", "user.name", "Builder Test")
        _git(root, "config", "user.email", "builder@example.invalid")
        _git(root, "add", ".")
        _git(root, "commit", "-m", "synthetic baseline")
        self.commit = _git(root, "rev-parse", "HEAD")
        self.tree = _git(root, "rev-parse", "HEAD^{tree}")
        for path, effective in paper_effective.items():
            _write(root, path, effective)
        self.new_verification_raw: dict[str, bytes] = {}
        for path in sorted(builder.R21_NEW_VERIFICATION_COMPANION_PATHS):
            raw = f"new verification:{path}\n".encode()
            self.new_verification_raw[path] = raw
            _write(root, path, raw)

        paper: dict[str, object] = {
            "schema_version": "paper-execution-authority-source-binding-v1",
            "manifest_id": "paper-execution-authority-source-binding-20260814-r1",
            "status": "SEALED_CURRENT_SOURCE_PAPER_ONLY",
            "approval_origin": "HUMAN_AUTHORIZED_PAPER_EXECUTION_SOURCE_REPAIR",
            "approval_timestamp_utc": APPROVED_AT,
            "reason": "SEAL_CURRENT_BOUNDED_PAPER_EXECUTION_SOURCE_AUTHORITY",
            "git_root": {
                "branch": "main",
                "baseline_commit": self.commit,
                "baseline_tree": self.tree,
                "revision_identity": (
                    "BASELINE_GIT_TREE_PLUS_EXACT_EFFECTIVE_SOURCE_HASHES"
                ),
            },
            "authority": {
                "paper_endpoint": "https://paper-api.alpaca.markets",
                "paper_only": True,
                "bounded_paper_execution": "EXISTING_AUTHORITY_ONLY",
                "live_money_execution": "STRUCTURALLY_FORBIDDEN",
                "no_trade_fallback": "NO_TRADE",
                "long_only": True,
                "leverage_allowed": False,
                "account_wide_cancellation_allowed": False,
                "account_wide_liquidation_allowed": False,
                "strategy_parameters_changed": False,
                "risk_policy_changed": False,
                "execution_authority_expanded": False,
                "production_symbol_universe_changed": False,
                "runtime_git_authority": "NONE",
                "runtime_source_authority": "NONE",
                "current_session_readiness_claimed": False,
                "current_flatness_claimed": False,
                "order_instruction": "NONE",
            },
            "historical_validation_reference": {
                "path": "artifacts/baselines/synthetic-historical-paper.json",
                "length_bytes": 1,
                "manifest_byte_sha256": "c" * 64,
                "historical_only": True,
                "current_source_attestation": False,
                "current_paper_readiness_claimed": False,
                "current_flatness_claimed": False,
                "grants_execution_authority": False,
            },
            "dynamic_static_guard_dependency": self.guard_dependency,
            "source_bindings": paper_rows,
            "verification_companion_bindings": paper_companion_rows,
            "verification_scope": {
                "offline_network_free": True,
                "credential_reads": 0,
                "broker_clients_created": 0,
                "order_mutations": 0,
                "current_source_hashes_attested": True,
                "paper_execution_revalidated": False,
                "strategy_edge_claimed": False,
            },
            "private_material": {
                "credential_values_included": False,
                "private_files_read_or_hashed": False,
                "raw_provider_payloads_included": False,
                "excluded_paths": [".env", "x application.txt", "runtime/"],
            },
        }
        self.paper_raw, self.paper_content_sha = _seal(paper)
        _write(root, self.paper_path, self.paper_raw)

        for index, row in enumerate(self.replacement_priors):
            _write(root, row[2], f"effective replacement {index}:{row[2]}\n".encode())
        _write(root, status_path, b"effective truthful status monitor\n")
        _write(root, timestamp_path, b"effective timestamp diagnostics\n")
        for index, (path, _role) in enumerate(builder.R21_VERIFICATION_COMPANIONS):
            if path in builder.R21_NEW_VERIFICATION_COMPANION_PATHS:
                continue
            if index % 2 == 0:
                _write(root, path, f"effective verification:{path}\n".encode())

    def patches(self) -> dict[str, Any]:
        return {
            "BASELINE_COMMIT": self.commit,
            "BASELINE_TREE": self.tree,
            "R20_PATH": self.r20_path,
            "R20_LENGTH": len(self.r20_raw),
            "R20_BYTE_SHA256": hashlib.sha256(self.r20_raw).hexdigest(),
            "R20_CONTENT_SHA256": self.r20_content_sha,
            "PAPER_R1_PATH": self.paper_path,
            "PAPER_R1_LENGTH": len(self.paper_raw),
            "PAPER_R1_BYTE_SHA256": hashlib.sha256(self.paper_raw).hexdigest(),
            "PAPER_R1_CONTENT_SHA256": self.paper_content_sha,
            "DYNAMIC_R7_PATH": self.r7_path,
            "DYNAMIC_R7_BYTE_SHA256": hashlib.sha256(self.r7_raw).hexdigest(),
            "DYNAMIC_R7_CONTENT_SHA256": self.r7_content_sha,
            "DYNAMIC_R7_PINS_PATH": self.pin_path,
            "DYNAMIC_R7_PINS_LENGTH": len(self.pin_raw),
            "DYNAMIC_R7_PINS_SHA256": hashlib.sha256(self.pin_raw).hexdigest(),
            "R21_REPLACEMENT_PRIORS": tuple(self.replacement_priors),
            "R21_STATUS_PRIOR": (
                builder.R21_STATUS_PRIOR[0],
                len(self.status_prior_raw),
                hashlib.sha256(self.status_prior_raw).hexdigest(),
            ),
            "R21_TIMESTAMP_PRIOR": (
                builder.R21_TIMESTAMP_PRIOR[0],
                len(self.timestamp_prior_raw),
                hashlib.sha256(self.timestamp_prior_raw).hexdigest(),
            ),
            "DYNAMIC_R7_EXPECTED_REPLACEMENTS": tuple(self.dynamic_rows),
        }

    def build(self) -> dict[str, object]:
        with _patched(self.patches()):
            return builder.build_runtime_source_successor(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason=REASON,
            )


class RuntimeSuccessorBuilderTests(unittest.TestCase):
    def test_preserves_exact_real_r7_canonicalization_when_superseded(self) -> None:
        root = Path(__file__).resolve().parents[1]
        artifact_snapshot = builder._stable_public_snapshot(
            root, [builder.DYNAMIC_R7_PATH]
        )
        raw = artifact_snapshot[builder.DYNAMIC_R7_PATH]
        self.assertEqual(builder.DYNAMIC_R7_BYTE_SHA256, builder._sha256(raw))
        document = builder._parse_document(raw, "dynamic r7 artifact")
        integrity = document["integrity"]
        self.assertIsInstance(integrity, dict)
        self.assertEqual(
            builder.DYNAMIC_R7_CANONICALIZATION,
            integrity["canonicalization"],  # type: ignore[index]
        )
        self.assertEqual(
            builder.DYNAMIC_R7_CONTENT_SHA256,
            builder._content_sha256(document),
        )
        rows = document["replacements"]
        self.assertIsInstance(rows, list)
        self.assertEqual(
            [row[0] for row in builder.DYNAMIC_R7_EXPECTED_REPLACEMENTS],
            [row["path"] for row in rows],  # type: ignore[index]
        )

        # r7 remains immutable historical evidence.  Its source rows are
        # intentionally superseded by r8/r9 and the current r24 closure; the
        # legacy builder must not reinterpret those current bytes as r7.
        current_snapshot = builder._stable_public_snapshot(
            root,
            [
                builder.DYNAMIC_R7_PATH,
                *(row[0] for row in builder.DYNAMIC_R7_EXPECTED_REPLACEMENTS),
            ],
        )
        with self.assertRaisesRegex(
            builder.RuntimeSuccessorBuildError, "dynamic r7 current source identity"
        ):
            builder._verify_dynamic_r7(raw, current_snapshot)

    def test_generic_integrity_rejects_r7_only_canonicalization(self) -> None:
        document: dict[str, object] = {"schema_version": "strict-synthetic"}
        raw, content_sha = _seal(
            document, canonicalization=builder.DYNAMIC_R7_CANONICALIZATION
        )
        parsed = json.loads(raw)
        with self.assertRaisesRegex(
            builder.RuntimeSuccessorBuildError, "strict content integrity differs"
        ):
            builder._verify_integrity(parsed, content_sha, "strict")

    def test_builds_exact_r20_paper_r7_dag_and_canonical_integrity(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()

            self.assertEqual(
                "strategy-v1-runtime-v9-source-amendment-v21",
                document["schema_version"],
            )
            self.assertEqual(
                fixture.r20_path,
                document["immutable_predecessor"]["path"],  # type: ignore[index]
            )
            self.assertEqual(
                fixture.paper_path,
                document["paper_execution_authority_dependency"]["path"],  # type: ignore[index]
            )
            self.assertEqual(
                fixture.pin_path,
                document["dynamic_capture_r7_dependency"]["pins_module"]["path"],  # type: ignore[index]
            )
            material = {
                key: value for key, value in document.items() if key != "integrity"
            }
            self.assertEqual(
                hashlib.sha256(_canonical(material)).hexdigest(),
                document["integrity"]["content_sha256"],  # type: ignore[index]
            )

    def test_binds_all_four_new_builder_companions_as_new_sources(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()
            rows = document["verification_companion_bindings"]
            self.assertEqual(  # type: ignore[arg-type]
                [path for path, _role in builder.R21_VERIFICATION_COMPANIONS],
                [row["path"] for row in rows],  # type: ignore[union-attr]
            )
            new_rows = [
                row
                for row in rows  # type: ignore[union-attr]
                if row["path"] in builder.R21_NEW_VERIFICATION_COMPANION_PATHS
            ]
            self.assertEqual(4, len(new_rows))
            expected_roles = dict(builder.R21_VERIFICATION_COMPANIONS)
            for row in new_rows:
                path = row["path"]
                raw = fixture.new_verification_raw[path]
                self.assertEqual(
                    {
                        "path",
                        "length_bytes",
                        "sha256",
                        "verification_role",
                        "evidence_scope",
                    },
                    set(row),
                )
                self.assertEqual(len(raw), row["length_bytes"])
                self.assertEqual(hashlib.sha256(raw).hexdigest(), row["sha256"])
                self.assertEqual(expected_roles[path], row["verification_role"])
                self.assertEqual(
                    "NEW_OFFLINE_BUILDER_AND_FAIL_CLOSED_BEHAVIOR_ONLY",
                    row["evidence_scope"],
                )

    def test_timestamp_is_r18_new_source_successor_not_new_source(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()
            timestamp = document["new_source_successor_bindings"][0]  # type: ignore[index]
            self.assertEqual("r18", timestamp["ancestor_manifest"])
            self.assertEqual("new_source_bindings", timestamp["ancestor_binding_group"])
            self.assertEqual(builder.R21_TIMESTAMP_PRIOR[0], timestamp["path"])
            self.assertEqual(
                [fixture.pin_path],
                [row["path"] for row in document["new_source_bindings"]],  # type: ignore[index]
            )

    def test_status_descends_exact_r20_companion(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()
            row = document["companion_bindings"][0]  # type: ignore[index]
            self.assertEqual(len(fixture.status_prior_raw), row["prior_length_bytes"])
            self.assertEqual(
                hashlib.sha256(fixture.status_prior_raw).hexdigest(),
                row["prior_sha256"],
            )

    def test_rejects_tampered_r20_before_build(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            (fixture.root / fixture.r20_path).write_bytes(fixture.r20_raw + b"\n")
            with (
                _patched(fixture.patches()),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "r20 predecessor byte"
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_coordinated_paper_source_and_r1_reseal(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            source_path = builder.PAPER_R1_SOURCE_PATHS[0]
            effective = b"coordinated paper source reseal\n"
            (fixture.root / source_path).write_bytes(effective)
            paper = json.loads((fixture.root / fixture.paper_path).read_text())
            paper["source_bindings"][0]["effective_length_bytes"] = len(effective)
            paper["source_bindings"][0]["effective_sha256"] = hashlib.sha256(
                effective
            ).hexdigest()
            resealed, _content = _seal(paper)
            (fixture.root / fixture.paper_path).write_bytes(resealed)
            with (
                _patched(fixture.patches()),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError,
                    "paper authority r1 byte identity",
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_paper_r1_content_outside_exact_hard_pin(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            paper = json.loads((fixture.root / fixture.paper_path).read_text())
            paper["reason"] = "COORDINATED_RESEAL_WITH_NEW_CANONICAL_CONTENT"
            resealed, _content = _seal(paper)
            (fixture.root / fixture.paper_path).write_bytes(resealed)
            patches = fixture.patches()
            patches["PAPER_R1_LENGTH"] = len(resealed)
            patches["PAPER_R1_BYTE_SHA256"] = hashlib.sha256(resealed).hexdigest()
            with (
                _patched(patches),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError,
                    "paper authority r1 content integrity",
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_boolean_replacement_prior_length(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            rows = list(fixture.replacement_priors)
            row = rows[0]
            rows[0] = (row[0], row[1], row[2], True, row[4], row[5])
            patches = fixture.patches()
            patches["R21_REPLACEMENT_PRIORS"] = tuple(rows)
            with (
                _patched(patches),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "prior length"
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_duplicate_paths(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            patches = fixture.patches()
            patches["R21_VERIFICATION_COMPANIONS"] = (
                builder.R21_VERIFICATION_COMPANIONS[0],
                builder.R21_VERIFICATION_COMPANIONS[0],
                *builder.R21_VERIFICATION_COMPANIONS[1:],
            )
            with (
                _patched(patches),
                self.assertRaisesRegex(builder.RuntimeSuccessorBuildError, "duplicate"),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_dynamic_r7_row_substitution(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = json.loads((fixture.root / fixture.r7_path).read_text())
            document["replacements"][0]["path"] = "alpaca_bot/substitute.py"
            raw, content_sha = _seal(document)
            (fixture.root / fixture.r7_path).write_bytes(raw)
            patches = fixture.patches()
            patches["DYNAMIC_R7_BYTE_SHA256"] = hashlib.sha256(raw).hexdigest()
            patches["DYNAMIC_R7_CONTENT_SHA256"] = content_sha
            with (
                _patched(patches),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "replacement row differs"
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_boolean_paper_effective_length(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = json.loads((fixture.root / fixture.paper_path).read_text())
            document["source_bindings"][0]["effective_length_bytes"] = True
            raw, content = _seal(document)
            (fixture.root / fixture.paper_path).write_bytes(raw)
            patches = fixture.patches()
            patches["PAPER_R1_LENGTH"] = len(raw)
            patches["PAPER_R1_BYTE_SHA256"] = hashlib.sha256(raw).hexdigest()
            patches["PAPER_R1_CONTENT_SHA256"] = content
            with (
                _patched(patches),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "paper authority source row"
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_paper_r1_policy_expansion(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = json.loads((fixture.root / fixture.paper_path).read_text())
            document["authority"]["leverage_allowed"] = True
            raw, content = _seal(document)
            (fixture.root / fixture.paper_path).write_bytes(raw)
            patches = fixture.patches()
            patches["PAPER_R1_LENGTH"] = len(raw)
            patches["PAPER_R1_BYTE_SHA256"] = hashlib.sha256(raw).hexdigest()
            patches["PAPER_R1_CONTENT_SHA256"] = content
            with (
                _patched(patches),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "paper authority policy"
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_paper_source_drift_after_r1_was_sealed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            path = builder.PAPER_R1_SOURCE_PATHS[0]
            (fixture.root / path).write_bytes(b"drift after paper r1\n")
            with (
                _patched(fixture.patches()),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError,
                    "paper authority current source identity",
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_dynamic_source_drift_after_r7_was_sealed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            path = fixture.dynamic_rows[0][0]
            (fixture.root / path).write_bytes(b"drift after dynamic r7\n")
            with (
                _patched(fixture.patches()),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError,
                    "dynamic r7 current source identity",
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_input_that_changes_between_reads(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            target_relative = fixture.replacement_priors[0][2]
            original_reader = builder._read_regular
            changed = False

            def unstable_reader(root: Path, relative: str, *, maximum: int) -> bytes:
                nonlocal changed
                raw = original_reader(root, relative, maximum=maximum)
                if relative == target_relative and not changed:
                    (root / relative).write_bytes(raw + b"changed\n")
                    changed = True
                return raw

            with (
                _patched(fixture.patches()),
                patch.object(builder, "_read_regular", side_effect=unstable_reader),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "changed during the build"
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_input_that_changes_after_semantic_validation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            target_relative = fixture.replacement_priors[0][2]
            original_snapshot = builder._stable_public_snapshot
            calls = 0

            def late_snapshot(root: Path, paths: list[str]) -> dict[str, bytes]:
                nonlocal calls
                calls += 1
                if calls == 2:
                    (root / target_relative).write_bytes(b"late drift\n")
                return original_snapshot(root, paths)

            with (
                _patched(fixture.patches()),
                patch.object(
                    builder, "_stable_public_snapshot", side_effect=late_snapshot
                ),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "changed during the build"
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_coordinated_new_builder_companion_drift(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            original_snapshot = builder._stable_public_snapshot
            calls = 0

            def coordinated_snapshot(root: Path, paths: list[str]) -> dict[str, bytes]:
                nonlocal calls
                calls += 1
                if calls == 2:
                    for path in builder.R21_NEW_VERIFICATION_COMPANION_PATHS:
                        (root / path).write_bytes(
                            f"coordinated drift:{path}\n".encode()
                        )
                return original_snapshot(root, paths)

            with (
                _patched(fixture.patches()),
                patch.object(
                    builder,
                    "_stable_public_snapshot",
                    side_effect=coordinated_snapshot,
                ),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "changed during the build"
                ),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_reads_no_private_or_runtime_path(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            seen: list[str] = []
            original_reader = builder._read_regular

            def recording_reader(root: Path, relative: str, *, maximum: int) -> bytes:
                seen.append(relative)
                return original_reader(root, relative, maximum=maximum)

            with (
                _patched(fixture.patches()),
                patch.object(builder, "_read_regular", side_effect=recording_reader),
            ):
                builder.build_runtime_source_successor(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )
            self.assertNotIn(".env", seen)
            self.assertFalse(any(path.startswith("runtime/") for path in seen))
            self.assertEqual(len(seen), 4 * len(set(seen)))

    def test_writer_is_exclusive_and_does_not_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()
            with _patched(fixture.patches()):
                target = builder.write_runtime_source_successor(fixture.root, document)
            first = target.read_bytes()
            with (
                _patched(fixture.patches()),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "already exists"
                ),
            ):
                builder.write_runtime_source_successor(fixture.root, document)
            self.assertEqual(first, target.read_bytes())

    def test_writer_rebuilds_and_rejects_source_drift(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()
            source = fixture.root / fixture.replacement_priors[0][2]
            source.write_bytes(b"drift before output\n")
            with (
                _patched(fixture.patches()),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "inputs changed before output"
                ),
            ):
                builder.write_runtime_source_successor(fixture.root, document)
            self.assertFalse((fixture.root / builder.OUTPUT_PATH).exists())

    def test_writer_does_not_create_missing_output_parent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()
            output = "uncreated/parents/runtime-r21.json"
            with (
                _patched(fixture.patches()),
                patch.object(builder, "OUTPUT_PATH", output),
                self.assertRaisesRegex(
                    builder.RuntimeSuccessorBuildError, "output is unsafe"
                ),
            ):
                builder.write_runtime_source_successor(fixture.root, document)
            self.assertFalse((fixture.root / "uncreated").exists())


if __name__ == "__main__":
    unittest.main()
