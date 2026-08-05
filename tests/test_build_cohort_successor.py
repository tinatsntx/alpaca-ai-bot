from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.autonomy_service import (
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS,
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX,
)
from tools.build_cohort_successor import (
    SuccessorBuildError,
    build_successor,
    discover_current_successor,
    loader_constant_updates,
    main,
    update_loader_constants,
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
    raw = _file_bytes(CURRENT_SUCCESSOR)
    successor_name = (
        f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}"
        f"{hashlib.sha256(raw).hexdigest()}.json"
    )
    (research / successor_name).write_bytes(raw)
    for path in BOUND_PATHS:
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        content = f"changed-{path}" if changed else f"original-{path}"
        target.write_bytes(content.encode("utf-8"))
    return root


ARGS = {
    "date": "20260806",
    "revision": "r4",
    "approval_origin": "HUMAN_AUTHORIZED_NEXT_AMENDMENT",
    "reason": "SEAL_NEXT_REVIEWED_SUCCESSOR",
    "approved_at_utc": "2026-08-06T00:00:00Z",
    "schema_version": "basic-iex-cohort-cutoff-capture-source-amendment-v4",
}

LOADER_ARGS = {
    key: ARGS[key]
    for key in ("date", "revision", "approval_origin", "schema_version")
}

NEW_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    f"{ARGS['date']}_{ARGS['revision']}-"
)


class BuildTests(unittest.TestCase):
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
                current["immutable_predecessor"], successor["immutable_predecessor"]
            )
            self.assertEqual(current["authority"], successor["authority"])
            self.assertEqual(
                current["percentage_risk_audit_mapping"],
                successor["percentage_risk_audit_mapping"],
            )
            rows = {row["path"]: row for row in successor["replacements"]}  # type: ignore[index]
            self.assertEqual(set(BOUND_PATHS), set(rows))
            for path, row in rows.items():
                original = hashlib.sha256(f"original-{path}".encode()).hexdigest()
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


class LoaderUpdateTests(unittest.TestCase):
    def test_updates_are_exact_match_once(self) -> None:
        source = (
            'SCHEMA = "basic-iex-cohort-cutoff-capture-source-amendment-v2"\n'
            'ID = ("alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"\n'
            '      "amendment-20260727-r2")\n'
            f'PREFIX = "{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}"\n'
            'ORIGIN = "HUMAN_AUTHORIZED_SOURCE_BINDING_MINI_PHASE"\n'
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            loader = root / "alpaca_bot"
            loader.mkdir()
            (loader / "autonomy_service.py").write_text(source, encoding="utf-8")
            updates = loader_constant_updates(CURRENT_SUCCESSOR, **LOADER_ARGS)
            update_loader_constants(root, updates)
            updated = (loader / "autonomy_service.py").read_text(encoding="utf-8")
            self.assertIn("source-amendment-v4", updated)
            self.assertIn("amendment-20260806-r4", updated)
            self.assertIn(NEW_PREFIX, updated)
            self.assertIn("HUMAN_AUTHORIZED_NEXT_AMENDMENT", updated)
            self.assertNotIn(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX, updated)

    def test_missing_constant_text_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            loader = root / "alpaca_bot"
            loader.mkdir()
            (loader / "autonomy_service.py").write_text("# empty\n", encoding="utf-8")
            with self.assertRaises(SuccessorBuildError):
                update_loader_constants(
                    root, loader_constant_updates(CURRENT_SUCCESSOR, **LOADER_ARGS)
                )


class MainTests(unittest.TestCase):
    def test_main_emits_successor_and_updates_loader(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = _tree(Path(directory))
            loader = root / "alpaca_bot"
            loader.mkdir(exist_ok=True)
            source = (
                'x = "basic-iex-cohort-cutoff-capture-source-amendment-v2"\n'
                'y = "amendment-20260727-r2"\n'
                f'z = "{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}"\n'
                'w = "HUMAN_AUTHORIZED_SOURCE_BINDING_MINI_PHASE"\n'
            )
            (loader / "autonomy_service.py").write_text(source, encoding="utf-8")
            code = main(
                [
                    "--root",
                    str(root),
                    "--date",
                    "20260806",
                    "--revision",
                    "r5",
                    "--approval-origin",
                    "HUMAN_AUTHORIZED_NEXT_AMENDMENT",
                    "--reason",
                    "SEAL_NEXT_REVIEWED_SUCCESSOR",
                    "--approved-at",
                    "2026-08-06T00:00:00Z",
                    "--schema-version",
                    "basic-iex-cohort-cutoff-capture-source-amendment-v5",
                    "--update-loader",
                ]
            )
            self.assertEqual(0, code)
            emitted = [
                path
                for path in (root / "artifacts" / "research").glob("*_r5-*.json")
            ]
            self.assertEqual(1, len(emitted))
            updated = (loader / "autonomy_service.py").read_text(encoding="utf-8")
            self.assertIn("source-amendment-v5", updated)


if __name__ == "__main__":
    unittest.main()
