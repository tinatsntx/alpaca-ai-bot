from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.autonomy_service import (
    DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX,
)
from tools.build_cohort_successor import (
    SuccessorBuildError,
    build_successor,
    discover_current_successor,
    main,
    write_successor,
)


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _file_bytes(value: object) -> bytes:
    return _canonical(value) + b"\n"


BOUND_PATHS = sorted(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS)
R5_PATHS = [
    "alpaca_bot/autonomy_service.py",
    "alpaca_bot/dashboard.py",
]
SCOPE = "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"

COMMON = {
    "status": "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY",
    "approval_origin": "HUMAN_AUTHORIZED_SOURCE_BINDING_MINI_PHASE",
    "authority": {"live_money": "STRUCTURALLY_FORBIDDEN"},
    "percentage_risk_audit_mapping": {"retained_audit_path": "artifacts/audits/x.json"},
    "private_material": {"credential_values_included": False},
    "known_limitations": ["synthetic"],
    "integrity": {
        "algorithm": "sha256",
        "canonicalization": "synthetic",
        "scope": "canonical_json_excluding_top_level_integrity",
        "content_sha256": "0" * 64,
        "content_address": "sha256:" + "0" * 64,
    },
}


def _seal(document: dict[str, object]) -> tuple[bytes, str]:
    material = {key: value for key, value in document.items() if key != "integrity"}
    content_sha256 = hashlib.sha256(_canonical(material)).hexdigest()
    integrity = document["integrity"]
    assert isinstance(integrity, dict)
    integrity["content_sha256"] = content_sha256
    integrity["content_address"] = f"sha256:{content_sha256}"
    return _file_bytes(document), content_sha256


def _tree(root: Path, *, changed: bool = True) -> Path:
    research = root / "artifacts" / "research"
    research.mkdir(parents=True)
    static_guard_path = "alpaca_bot/static_guard.py"
    parent_static_guard = f"parent-{static_guard_path}".encode()
    capture_manifest: dict[str, object] = {
        "source_binding_amendment": {
            "replacements_for_parent_source_bindings": [
                {
                    "path": static_guard_path,
                    "effective_sha256": hashlib.sha256(parent_static_guard).hexdigest(),
                }
            ]
        }
    }
    capture_material = _canonical(capture_manifest)
    capture_manifest["integrity"] = {
        "specification_sha256": hashlib.sha256(capture_material).hexdigest()
    }
    capture_raw = _file_bytes(capture_manifest)
    capture_name = (
        f"{DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX}"
        f"{hashlib.sha256(capture_raw).hexdigest()}.json"
    )
    (research / capture_name).write_bytes(capture_raw)
    r5 = json.loads(json.dumps(COMMON))
    r5.update(
        {
            "schema_version": "basic-iex-cohort-cutoff-capture-source-amendment-v5",
            "manifest_id": "synthetic-r5",
            "approved_at_utc": "2026-08-05T00:00:00Z",
            "reason": "SYNTHETIC_R5",
            "immutable_predecessor": {
                "path": "artifacts/research/source-r1.json",
                "manifest_byte_sha256": "e" * 64,
                "content_sha256": "9" * 64,
            },
            "source_revision": {"revision": 5},
            "replacements": [
                {
                    "binding_group": DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS[path],
                    "path": path,
                    "prior_sha256": hashlib.sha256(
                        f"original-{path}".encode()
                    ).hexdigest(),
                    "effective_length_bytes": len(f"r5-{path}".encode()),
                    "effective_sha256": hashlib.sha256(
                        f"r5-{path}".encode()
                    ).hexdigest(),
                    "scope": SCOPE,
                }
                for path in R5_PATHS
            ],
        }
    )
    r5_raw, r5_content_sha256 = _seal(r5)
    r5_name = (
        f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}"
        f"{hashlib.sha256(r5_raw).hexdigest()}.json"
    )
    (research / r5_name).write_bytes(r5_raw)

    service_path = "alpaca_bot/autonomy_service.py"
    r6_service = f"r6-{service_path}".encode()
    r6 = json.loads(json.dumps(COMMON))
    r6.update(
        {
            "schema_version": "basic-iex-cohort-cutoff-capture-source-amendment-v6",
            "manifest_id": "synthetic-r6",
            "approved_at_utc": "2026-08-12T00:00:00Z",
            "reason": "SYNTHETIC_R6",
            "immutable_predecessor": {
                "path": f"artifacts/research/{r5_name}",
                "manifest_byte_sha256": hashlib.sha256(r5_raw).hexdigest(),
                "content_sha256": r5_content_sha256,
            },
            "source_revision": {"revision": 6},
            "replacements": [
                {
                    "binding_group": DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS[
                        service_path
                    ],
                    "path": service_path,
                    "prior_sha256": hashlib.sha256(
                        f"r5-{service_path}".encode()
                    ).hexdigest(),
                    "effective_length_bytes": len(r6_service),
                    "effective_sha256": hashlib.sha256(r6_service).hexdigest(),
                    "scope": SCOPE,
                }
            ],
        }
    )
    r6_raw, _r6_content_sha256 = _seal(r6)
    r6_name = (
        f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}"
        f"{hashlib.sha256(r6_raw).hexdigest()}.json"
    )
    (research / r6_name).write_bytes(r6_raw)
    for path in BOUND_PATHS:
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        if path == service_path:
            prior = f"r6-{path}"
        elif path == static_guard_path:
            prior = f"parent-{path}"
        else:
            prior = f"r5-{path}"
        content = f"changed-{path}" if changed else prior
        target.write_bytes(content.encode("utf-8"))
    return root


ARGS = {
    "date": "20260814",
    "revision": "r7",
    "approval_origin": "HUMAN_AUTHORIZED_NEXT_AMENDMENT",
    "reason": "SEAL_NEXT_REVIEWED_SUCCESSOR",
    "approved_at_utc": "2026-08-14T00:00:00Z",
    "schema_version": "basic-iex-cohort-cutoff-capture-source-amendment-v7",
    "source_revision": {
        "baseline_commit": "1" * 40,
        "baseline_tree": "2" * 40,
        "branch": "main",
        "revision_identity": "BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET",
        "workflow": "HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE",
    },
}

NEW_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    f"{ARGS['date']}_{ARGS['revision']}-"
)


class BuildTests(unittest.TestCase):
    def test_discovery_rejects_tampered_predecessor(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            predecessor = next(
                (root / "artifacts" / "research").glob(
                    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}*.json"
                )
            )
            predecessor.write_bytes(predecessor.read_bytes() + b"\n")
            with self.assertRaises(SuccessorBuildError):
                discover_current_successor(root)

    def test_build_rejects_tampered_r5_ancestor(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            _, current, _ = discover_current_successor(root)
            r5 = next(
                (root / "artifacts" / "research").glob(
                    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}*.json"
                )
            )
            r5.write_bytes(r5.read_bytes() + b"\n")
            with self.assertRaises(SuccessorBuildError):
                build_successor(root, current, **ARGS)

    def test_build_rejects_r6_predecessor_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            _, current, _ = discover_current_successor(root)
            predecessor = current["immutable_predecessor"]
            assert isinstance(predecessor, dict)
            predecessor["content_sha256"] = "0" * 64
            with self.assertRaisesRegex(
                SuccessorBuildError, "r6 immutable r5 predecessor is invalid"
            ):
                build_successor(root, current, **ARGS)

    def test_build_rejects_broken_r6_row_ancestry(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            _, current, _ = discover_current_successor(root)
            replacements = current["replacements"]
            assert isinstance(replacements, list)
            row = replacements[0]
            assert isinstance(row, dict)
            row["prior_sha256"] = "0" * 64
            with self.assertRaisesRegex(
                SuccessorBuildError, "r6 effective ancestry is invalid"
            ):
                build_successor(root, current, **ARGS)

    def test_build_rejects_malformed_parent_fallback_hash(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            _, current, _ = discover_current_successor(root)
            research = root / "artifacts" / "research"
            capture = next(
                research.glob(f"{DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX}*.json")
            )
            document = json.loads(capture.read_text(encoding="utf-8"))
            rows = document["source_binding_amendment"][
                "replacements_for_parent_source_bindings"
            ]
            rows[0]["effective_sha256"] = "not-a-sha256"
            material = {key: value for key, value in document.items() if key != "integrity"}
            document["integrity"]["specification_sha256"] = hashlib.sha256(
                _canonical(material)
            ).hexdigest()
            raw = _file_bytes(document)
            capture.unlink()
            capture = research / (
                f"{DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX}"
                f"{hashlib.sha256(raw).hexdigest()}.json"
            )
            capture.write_bytes(raw)
            with self.assertRaisesRegex(
                SuccessorBuildError, "capture manifest lacks an additive prior path"
            ):
                build_successor(root, current, **ARGS)

    def test_build_copies_lineage_and_rebinds_current_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            _, current, _ = discover_current_successor(root)
            successor = build_successor(root, current, **ARGS)

            self.assertEqual(ARGS["schema_version"], successor["schema_version"])
            self.assertEqual(
                "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-20260814-r7",
                successor["manifest_id"],
            )
            self.assertEqual(
                next(
                    (root / "artifacts" / "research").glob(
                        f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}*.json"
                    )
                ).relative_to(root).as_posix(),
                successor["immutable_predecessor"]["path"],  # type: ignore[index]
            )
            self.assertEqual(current["authority"], successor["authority"])
            self.assertEqual(
                current["percentage_risk_audit_mapping"],
                successor["percentage_risk_audit_mapping"],
            )
            rows = {row["path"]: row for row in successor["replacements"]}  # type: ignore[index]
            self.assertEqual(set(BOUND_PATHS), set(rows))
            expected_priors = {
                "alpaca_bot/autonomy_service.py": hashlib.sha256(
                    b"r6-alpaca_bot/autonomy_service.py"
                ).hexdigest(),
                "alpaca_bot/dashboard.py": hashlib.sha256(
                    b"r5-alpaca_bot/dashboard.py"
                ).hexdigest(),
                "alpaca_bot/static_guard.py": hashlib.sha256(
                    b"parent-alpaca_bot/static_guard.py"
                ).hexdigest(),
            }
            for path, row in rows.items():
                self.assertEqual(expected_priors[path], row["prior_sha256"])
                current_raw = (root / path).read_bytes()
                self.assertEqual(
                    hashlib.sha256(current_raw).hexdigest(), row["effective_sha256"]
                )
                self.assertEqual(len(current_raw), row["effective_length_bytes"])
            material = {k: v for k, v in successor.items() if k != "integrity"}
            self.assertEqual(
                hashlib.sha256(_canonical(material)).hexdigest(),
                successor["integrity"]["content_sha256"],  # type: ignore[index]
            )

    def test_build_refuses_an_unchanged_bound_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory), changed=False)
            _, current, _ = discover_current_successor(root)
            with self.assertRaises(SuccessorBuildError):
                build_successor(root, current, **ARGS)

    def test_write_produces_the_prefixed_content_addressed_name(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            _, current, _ = discover_current_successor(root)
            successor = build_successor(root, current, **ARGS)
            target = write_successor(root, successor)
            self.assertTrue(
                target.name.startswith(NEW_PREFIX)
            )
            self.assertTrue(target.name.endswith(".json"))
            with self.assertRaises(SuccessorBuildError):
                write_successor(root, successor)


class MainTests(unittest.TestCase):
    def test_main_emits_additive_successor_without_replacing_predecessor(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            code = main(
                [
                    "--root",
                    str(root),
                    "--date",
                    "20260814",
                    "--revision",
                    "r7",
                    "--approval-origin",
                    "HUMAN_AUTHORIZED_NEXT_AMENDMENT",
                    "--reason",
                    "SEAL_NEXT_REVIEWED_SUCCESSOR",
                    "--approved-at",
                    "2026-08-14T00:00:00Z",
                    "--schema-version",
                    "basic-iex-cohort-cutoff-capture-source-amendment-v7",
                    "--baseline-commit",
                    "1" * 40,
                    "--baseline-tree",
                    "2" * 40,
                ]
            )
            self.assertEqual(0, code)
            emitted = [
                path
                for path in (root / "artifacts" / "research").glob("*_r7-*.json")
            ]
            self.assertEqual(1, len(emitted))
            predecessors = list(
                (root / "artifacts" / "research").glob(
                    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}*.json"
                )
            )
            self.assertEqual(1, len(predecessors))
            current_heads = list(
                (root / "artifacts" / "research").glob(
                    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}*.json"
                )
            )
            self.assertEqual(1, len(current_heads))


if __name__ == "__main__":
    unittest.main()
