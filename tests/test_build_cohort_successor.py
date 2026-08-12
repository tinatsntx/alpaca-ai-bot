from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.autonomy_service import (
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS,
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


BOUND_PATHS = sorted(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS)

CURRENT_SUCCESSOR = {
    "schema_version": "basic-iex-cohort-cutoff-capture-source-amendment-v2",
    "manifest_id": (
        "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-20260727-r2"
    ),
    "status": "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY",
    "approved_at_utc": "2026-07-27T00:00:00Z",
    "approval_origin": "HUMAN_AUTHORIZED_SOURCE_BINDING_MINI_PHASE",
    "reason": "SEAL_TOOLCHAIN_AND_READ_ONLY_DASHBOARD_BYTES",
    "immutable_predecessor": {
        "path": "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment-eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3.json",
        "manifest_byte_sha256": "e" * 64,
        "content_sha256": "9" * 64,
    },
    "source_revision": {"revision": 2},
    "authority": {"live_money": "STRUCTURALLY_FORBIDDEN"},
    "percentage_risk_audit_mapping": {"retained_audit_path": "artifacts/audits/x.json"},
    "private_material": {"credential_values_included": False},
    "known_limitations": ["synthetic"],
    "replacements": [
        {
            "binding_group": DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS[path],
            "path": path,
            "prior_sha256": hashlib.sha256(f"original-{path}".encode()).hexdigest(),
            "effective_length_bytes": 10,
            "effective_sha256": hashlib.sha256(f"prior-{path}".encode()).hexdigest(),
            "scope": "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE",
        }
        for path in BOUND_PATHS
    ],
    "integrity": {
        "algorithm": "sha256",
        "canonicalization": "synthetic",
        "scope": "canonical_json_excluding_top_level_integrity",
        "content_sha256": "0" * 64,
        "content_address": "sha256:" + "0" * 64,
    },
}


def _tree(root: Path, *, changed: bool = True) -> Path:
    research = root / "artifacts" / "research"
    research.mkdir(parents=True)
    successor = json.loads(json.dumps(CURRENT_SUCCESSOR))
    material = {key: value for key, value in successor.items() if key != "integrity"}
    content_sha256 = hashlib.sha256(_canonical(material)).hexdigest()
    successor["integrity"]["content_sha256"] = content_sha256
    successor["integrity"]["content_address"] = f"sha256:{content_sha256}"
    raw = _file_bytes(successor)
    successor_name = (
        f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}"
        f"{hashlib.sha256(raw).hexdigest()}.json"
    )
    (research / successor_name).write_bytes(raw)
    for path in BOUND_PATHS:
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        content = f"changed-{path}" if changed else f"prior-{path}"
        target.write_bytes(content.encode("utf-8"))
    return root


ARGS = {
    "date": "20260806",
    "revision": "r4",
    "approval_origin": "HUMAN_AUTHORIZED_NEXT_AMENDMENT",
    "reason": "SEAL_NEXT_REVIEWED_SUCCESSOR",
    "approved_at_utc": "2026-08-06T00:00:00Z",
    "schema_version": "basic-iex-cohort-cutoff-capture-source-amendment-v4",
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
                    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}*.json"
                )
            )
            predecessor.write_bytes(predecessor.read_bytes() + b"\n")
            with self.assertRaises(SuccessorBuildError):
                discover_current_successor(root)

    def test_build_copies_lineage_and_rebinds_current_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            _, current, _ = discover_current_successor(root)
            successor = build_successor(root, current, **ARGS)

            self.assertEqual(ARGS["schema_version"], successor["schema_version"])
            self.assertEqual(
                "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-20260806-r4",
                successor["manifest_id"],
            )
            self.assertEqual(
                next(
                    (root / "artifacts" / "research").glob(
                        f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}*.json"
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
            for path, row in rows.items():
                original = hashlib.sha256(f"prior-{path}".encode()).hexdigest()
                self.assertEqual(original, row["prior_sha256"])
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
                    "20260806",
                    "--revision",
                    "r6",
                    "--approval-origin",
                    "HUMAN_AUTHORIZED_NEXT_AMENDMENT",
                    "--reason",
                    "SEAL_NEXT_REVIEWED_SUCCESSOR",
                    "--approved-at",
                    "2026-08-06T00:00:00Z",
                    "--schema-version",
                    "basic-iex-cohort-cutoff-capture-source-amendment-v6",
                    "--baseline-commit",
                    "1" * 40,
                    "--baseline-tree",
                    "2" * 40,
                ]
            )
            self.assertEqual(0, code)
            emitted = [
                path
                for path in (root / "artifacts" / "research").glob("*_r6-*.json")
            ]
            self.assertEqual(1, len(emitted))
            predecessors = list(
                (root / "artifacts" / "research").glob(
                    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}*.json"
                )
            )
            self.assertEqual(1, len(predecessors))


if __name__ == "__main__":
    unittest.main()
