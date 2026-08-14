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

from tools import build_paper_execution_authority as builder


APPROVED_AT = "2026-08-14T19:00:00Z"
REASON = "SEAL_CURRENT_BOUNDED_PAPER_EXECUTION_SOURCES"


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


def _seal(document: dict[str, object]) -> tuple[bytes, str]:
    material = {key: value for key, value in document.items() if key != "integrity"}
    digest = hashlib.sha256(_canonical(material)).hexdigest()
    document["integrity"] = {
        "algorithm": "sha256",
        "scope": "canonical_json_excluding_top_level_integrity",
        "content_sha256": digest,
        "content_address": f"sha256:{digest}",
    }
    return _canonical(document) + b"\n", digest


def _git(root: Path, *arguments: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(root), *arguments],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def _write(root: Path, relative: str, raw: bytes) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)


def _write_r7(
    root: Path, relative: str, guard_raw: bytes, *, boolean_length: bool = False
) -> tuple[int, str, str]:
    row_length: object = True if boolean_length else len(guard_raw)
    document: dict[str, object] = {
        "schema_version": "basic-iex-cohort-cutoff-capture-source-amendment-v7",
        "manifest_id": "synthetic-r7",
        "replacements": [
            {
                "path": "alpaca_bot/static_guard.py",
                "binding_group": (
                    "source_binding_amendment.replacements_for_parent_source_bindings"
                ),
                "prior_sha256": "a" * 64,
                "effective_length_bytes": row_length,
                "effective_sha256": hashlib.sha256(guard_raw).hexdigest(),
                "scope": "SOURCE_BINDING_ONLY",
            }
        ],
    }
    raw, content_sha256 = _seal(document)
    _write(root, relative, raw)
    return len(raw), hashlib.sha256(raw).hexdigest(), content_sha256


class Fixture:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.r7_path = "artifacts/research/synthetic-r7.json"
        all_bindings = (
            *builder.PAPER_SOURCE_BINDINGS,
            *builder.PAPER_VERIFICATION_COMPANIONS,
        )
        for relative, _role in all_bindings:
            _write(root, relative, f"baseline:{relative}\n".encode())
        self.historical_raw = (
            _canonical(
                {
                    "schema_version": 1,
                    "baseline_id": (
                        "paper_execution_validated_20260723_pval_60efb81ca65e"
                    ),
                    "validated_execution": {
                        "strategy_edge_validated": False,
                        "adaptive_champion": "NO_TRADE",
                        "live_money_execution": "FORBIDDEN",
                        "paper_host": "https://paper-api.alpaca.markets",
                    },
                    "secret_values_included": False,
                }
            )
            + b"\n"
        )
        _write(root, builder.HISTORICAL_VALIDATION_PATH, self.historical_raw)
        _write(root, builder.STATIC_GUARD_PATH, b"baseline static guard\n")
        _git(root, "init", "-b", "main")
        _git(root, "config", "user.name", "Builder Test")
        _git(root, "config", "user.email", "builder@example.invalid")
        _git(root, "add", ".")
        _git(root, "commit", "-m", "baseline")
        self.commit = _git(root, "rev-parse", "HEAD")
        self.tree = _git(root, "rev-parse", "HEAD^{tree}")
        for relative, _role in builder.PAPER_SOURCE_BINDINGS:
            _write(root, relative, f"effective:{relative}\n".encode())
        self.guard_raw = b"effective static guard\n"
        _write(root, builder.STATIC_GUARD_PATH, self.guard_raw)
        _length, self.r7_byte_sha, self.r7_content_sha = _write_r7(
            root, self.r7_path, self.guard_raw
        )

    def patches(self) -> dict[str, Any]:
        return {
            "BASELINE_COMMIT": self.commit,
            "BASELINE_TREE": self.tree,
            "HISTORICAL_VALIDATION_LENGTH": len(self.historical_raw),
            "HISTORICAL_VALIDATION_BYTE_SHA256": hashlib.sha256(
                self.historical_raw
            ).hexdigest(),
            "DYNAMIC_R7_PATH": self.r7_path,
            "DYNAMIC_R7_BYTE_SHA256": self.r7_byte_sha,
            "DYNAMIC_R7_CONTENT_SHA256": self.r7_content_sha,
            "STATIC_GUARD_LENGTH": len(self.guard_raw),
            "STATIC_GUARD_SHA256": hashlib.sha256(self.guard_raw).hexdigest(),
        }

    def build(self) -> dict[str, object]:
        with _patched(self.patches()):
            return builder.build_paper_execution_authority(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason=REASON,
            )


class PaperAuthorityBuilderTests(unittest.TestCase):
    def test_builds_exact_git_rooted_canonical_schema(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()

            self.assertEqual(
                "paper-execution-authority-source-binding-v1",
                document["schema_version"],
            )
            self.assertEqual(
                [path for path, _role in builder.PAPER_SOURCE_BINDINGS],
                [row["path"] for row in document["source_bindings"]],  # type: ignore[index]
            )
            historical = document["historical_validation_reference"]
            self.assertFalse(historical["current_source_attestation"])  # type: ignore[index]
            self.assertFalse(historical["grants_execution_authority"])  # type: ignore[index]
            material = {
                key: value for key, value in document.items() if key != "integrity"
            }
            self.assertEqual(
                hashlib.sha256(_canonical(material)).hexdigest(),
                document["integrity"]["content_sha256"],  # type: ignore[index]
            )

    def test_source_rows_use_git_blob_priors(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()
            for row in document["source_bindings"]:  # type: ignore[union-attr]
                relative = row["path"]
                baseline = subprocess.run(
                    [
                        "git",
                        "-C",
                        str(fixture.root),
                        "cat-file",
                        "blob",
                        f"{fixture.commit}:{relative}",
                    ],
                    check=True,
                    capture_output=True,
                ).stdout
                self.assertEqual(len(baseline), row["baseline_length_bytes"])
                self.assertEqual(
                    hashlib.sha256(baseline).hexdigest(), row["baseline_sha256"]
                )

    def test_rejects_duplicate_paths(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            duplicates = (
                builder.PAPER_SOURCE_BINDINGS[0],
                builder.PAPER_SOURCE_BINDINGS[0],
                *builder.PAPER_SOURCE_BINDINGS[1:],
            )
            patches = fixture.patches()
            patches["PAPER_SOURCE_BINDINGS"] = duplicates
            with (
                _patched(patches),
                self.assertRaisesRegex(builder.PaperAuthorityBuildError, "duplicate"),
            ):
                builder.build_paper_execution_authority(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_path_escape_before_read(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            patches = fixture.patches()
            patches["PAPER_SOURCE_BINDINGS"] = (
                ("../private.txt", "INVALID"),
                *builder.PAPER_SOURCE_BINDINGS[1:],
            )
            with (
                _patched(patches),
                self.assertRaisesRegex(
                    builder.PaperAuthorityBuildError, "public repository scope"
                ),
            ):
                builder.build_paper_execution_authority(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_boolean_length_in_dynamic_guard_row(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            _, byte_sha, content_sha = _write_r7(
                fixture.root,
                fixture.r7_path,
                fixture.guard_raw,
                boolean_length=True,
            )
            patches = fixture.patches()
            patches["DYNAMIC_R7_BYTE_SHA256"] = byte_sha
            patches["DYNAMIC_R7_CONTENT_SHA256"] = content_sha
            with (
                _patched(patches),
                self.assertRaisesRegex(
                    builder.PaperAuthorityBuildError, "static-guard binding"
                ),
            ):
                builder.build_paper_execution_authority(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_historical_artifact_that_claims_strategy_edge(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            historical = json.loads(fixture.historical_raw)
            historical["validated_execution"]["strategy_edge_validated"] = True
            raw = _canonical(historical) + b"\n"
            (fixture.root / builder.HISTORICAL_VALIDATION_PATH).write_bytes(raw)
            patches = fixture.patches()
            patches["HISTORICAL_VALIDATION_LENGTH"] = len(raw)
            patches["HISTORICAL_VALIDATION_BYTE_SHA256"] = hashlib.sha256(
                raw
            ).hexdigest()
            with (
                _patched(patches),
                self.assertRaisesRegex(
                    builder.PaperAuthorityBuildError, "historical validation identity"
                ),
            ):
                builder.build_paper_execution_authority(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_input_that_changes_between_reads(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            target_relative = builder.PAPER_SOURCE_BINDINGS[0][0]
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
                    builder.PaperAuthorityBuildError, "changed during the build"
                ),
            ):
                builder.build_paper_execution_authority(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_input_that_changes_after_semantic_validation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            target_relative = builder.PAPER_SOURCE_BINDINGS[0][0]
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
                    builder.PaperAuthorityBuildError, "changed during the build"
                ),
            ):
                builder.build_paper_execution_authority(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_rejects_symlinked_bound_source(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            relative = builder.PAPER_SOURCE_BINDINGS[0][0]
            target = fixture.root / relative
            replacement = fixture.root / "replacement.py"
            replacement.write_bytes(target.read_bytes())
            target.unlink()
            try:
                target.symlink_to(replacement)
            except OSError as exc:
                self.skipTest(f"symlinks unavailable: {exc}")
            with (
                _patched(fixture.patches()),
                self.assertRaisesRegex(builder.PaperAuthorityBuildError, "unsafe"),
            ):
                builder.build_paper_execution_authority(
                    fixture.root, approved_at_utc=APPROVED_AT, reason=REASON
                )

    def test_reads_only_exact_public_allowlist(self) -> None:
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
                builder.build_paper_execution_authority(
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
                target = builder.write_paper_execution_authority(fixture.root, document)
            first = target.read_bytes()
            with (
                _patched(fixture.patches()),
                self.assertRaisesRegex(
                    builder.PaperAuthorityBuildError, "already exists"
                ),
            ):
                builder.write_paper_execution_authority(fixture.root, document)
            self.assertEqual(first, target.read_bytes())

    def test_writer_rebuilds_and_rejects_source_drift(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()
            source = fixture.root / builder.PAPER_SOURCE_BINDINGS[0][0]
            source.write_bytes(b"drift before output\n")
            with (
                _patched(fixture.patches()),
                self.assertRaisesRegex(
                    builder.PaperAuthorityBuildError, "inputs changed before output"
                ),
            ):
                builder.write_paper_execution_authority(fixture.root, document)
            self.assertFalse((fixture.root / builder.OUTPUT_PATH).exists())

    def test_writer_does_not_create_missing_output_parent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(Path(directory))
            document = fixture.build()
            output = "uncreated/parents/paper-r1.json"
            with (
                _patched(fixture.patches()),
                patch.object(builder, "OUTPUT_PATH", output),
                self.assertRaisesRegex(
                    builder.PaperAuthorityBuildError, "output is unsafe"
                ),
            ):
                builder.write_paper_execution_authority(fixture.root, document)
            self.assertFalse((fixture.root / "uncreated").exists())


if __name__ == "__main__":
    unittest.main()
