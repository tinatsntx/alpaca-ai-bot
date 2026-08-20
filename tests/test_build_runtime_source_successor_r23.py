from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from shutil import copyfile

from tools import build_runtime_source_successor_r23 as builder


APPROVED_AT = "2026-08-19T23:55:00Z"
REASON = "Seal the authorized paper-only nightly real-fixture learning repair."


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


class BuildRuntimeSourceSuccessorR23Tests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(__file__).resolve().parents[1]
        self.root = Path(self.temporary.name) / "tree"

    def _copy(self, relative: str) -> None:
        source = self.repo / relative
        target = self.root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        copyfile(source, target)

    def _seed_required_files(self) -> None:
        paths = [builder.R22_PATH]
        paths.extend(row[2] for row in builder.ORDINARY_SUCCESSORS)
        paths.extend(row[0] for row in builder.COMPANION_SUCCESSORS)
        paths.extend(row[0] for row in builder.FRAMEWORK_SUCCESSORS)
        paths.extend(row[0] for row in builder.DYNAMIC_SUCCESSORS)
        paths.extend(row[0] for row in builder.DIRECT_SOURCE_PRIORS)
        paths.extend(row[0] for row in builder.DOCUMENTATION_PRIORS)
        paths.extend(row[0] for row in builder.VERIFICATION_SUCCESSORS)
        paths.extend(row[0] for row in builder.DIRECT_VERIFICATION_PRIORS)
        paths.extend(row[0] for row in builder.NEW_VERIFICATION_FILES)
        for relative in dict.fromkeys(paths):
            self._copy(relative)

    def test_builder_emits_canonical_explicit_r23(self) -> None:
        self._seed_required_files()
        successor = builder.build_successor(
            self.root,
            approved_at_utc=APPROVED_AT,
            reason=REASON,
        )
        self.assertEqual(
            "strategy-v1-runtime-v9-source-amendment-v23",
            successor["schema_version"],
        )
        self.assertEqual(builder.R22_PATH, successor["immutable_predecessor"]["path"])
        contract = successor["nightly_learning_repair_contract"]
        self.assertEqual(3, contract["minimum_research_cohort_symbols"])
        self.assertTrue(contract["two_symbol_cohort_rejected"])
        self.assertTrue(contract["temporal_immaturity_rejected"])
        self.assertTrue(contract["all_invalid_input_rejected"])
        self.assertTrue(contract["genuinely_imputed_outcome_never_labeled"])
        self.assertEqual(
            [28, 29, 6, 63],
            [
                contract["fixture_accounting"]["labeled_fixture_count"],
                contract["fixture_accounting"]["no_candidate_fixture_count"],
                contract["fixture_accounting"]["explicit_rejection_count"],
                contract["fixture_accounting"]["partition_sum_required"],
            ],
        )
        family = contract["compatibility_family"]
        self.assertEqual(
            list(builder.COMPATIBLE_IMPLEMENTATION_HASHES),
            family["allowed_implementation_sha256s"],
        )
        self.assertEqual("EXACT_ENUMERATED_ALLOWLIST_ONLY", family["membership"])
        self.assertEqual(10, family["minimum_distinct_session_dates"])
        self.assertIn("5132cd6", family["rationale"])
        self.assertTrue(family["future_implementation_hashes_fail_closed"])
        diagnostics = contract["diagnostics"]
        self.assertTrue(diagnostics["exit_code_persisted"])
        self.assertFalse(diagnostics["secret_values_included"])
        self.assertFalse(diagnostics["provider_payloads_included"])
        self.assertFalse(diagnostics["credential_bearing_arguments_included"])

        replacement_paths = [row["path"] for row in successor["replacements"]]
        self.assertEqual(
            [
                "alpaca_bot/autonomy_runtime.py",
                "alpaca_bot/cli.py",
                "tests/test_cli.py",
            ],
            replacement_paths,
        )
        self.assertEqual(
            ["alpaca_bot/meta_dataset.py", "alpaca_bot/fixture_manifest.py"],
            [row["path"] for row in successor["direct_source_bindings"]],
        )
        self.assertEqual([], successor["dynamic_capture_r7_successor_bindings"])
        self.assertNotIn(
            "tests/test_dashboard.py",
            [
                row["path"]
                for row in successor["verification_companion_bindings"]
            ],
        )
        material = {
            key: value for key, value in successor.items() if key != "integrity"
        }
        digest = hashlib.sha256(_canonical(material)).hexdigest()
        self.assertEqual(digest, successor["integrity"]["content_sha256"])
        self.assertEqual(
            f"sha256:{digest}", successor["integrity"]["content_address"]
        )
        written = builder.write_successor(self.root, successor)
        self.assertEqual(written.read_bytes(), _canonical(successor) + b"\n")

    def test_builder_rejects_r22_byte_drift(self) -> None:
        self._seed_required_files()
        r22 = self.root / builder.R22_PATH
        r22.write_bytes(r22.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            builder.SuccessorBuildError, "pinned predecessor bytes differ"
        ):
            builder.build_successor(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason=REASON,
            )

    def test_builder_rejects_unchanged_authorized_source(self) -> None:
        self._seed_required_files()
        relative = "alpaca_bot/fixture_manifest.py"
        prior = self.repo / relative
        clean = (
            (prior.read_text(encoding="utf-8") + "# impossible clean stand-in\n")
            .encode("utf-8")
        )
        # The exact predecessor identity, rather than this stand-in body, is
        # what the builder compares. Exercise the guard through a patched row.
        original = builder.DIRECT_SOURCE_PRIORS
        self.addCleanup(setattr, builder, "DIRECT_SOURCE_PRIORS", original)
        builder.DIRECT_SOURCE_PRIORS = (
            (relative, len(clean), hashlib.sha256(clean).hexdigest(), original[1][3]),
            original[1],
        )
        (self.root / relative).write_bytes(clean)
        with self.assertRaisesRegex(builder.SuccessorBuildError, "is unchanged"):
            builder.build_successor(
                self.root,
                approved_at_utc=APPROVED_AT,
                reason=REASON,
            )


if __name__ == "__main__":
    unittest.main()
