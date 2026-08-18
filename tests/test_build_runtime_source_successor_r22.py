from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from shutil import copyfile

from tools import build_runtime_source_successor_r22 as builder


APPROVED_AT = "2026-08-18T18:00:00Z"
REASON = "Unblock the nightly learning loop with a 3-of-4 capture cohort."


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


class BuildRuntimeSourceSuccessorR22Tests(unittest.TestCase):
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
        for relative in (
            builder.R21_PATH,
            builder.R17_PATH,
            "alpaca_bot/autonomy_runtime.py",
            "alpaca_bot/automated_research.py",
            "tests/test_autonomy_runtime.py",
            "tools/build_runtime_source_successor_r22.py",
            "tests/test_build_runtime_source_successor_r22.py",
            "tests/test_automated_research.py",
            "tools/repository_preflight.py",
            "tests/test_repository_preflight.py",
        ):
            self._copy(relative)

    def test_builder_emits_canonical_r22_over_changed_research_and_runtime(
        self,
    ) -> None:
        self._seed_required_files()
        successor = builder.build_successor(
            self.root, approved_at_utc=APPROVED_AT, reason=REASON
        )
        self.assertEqual(
            "strategy-v1-runtime-v9-source-amendment-v22",
            successor["schema_version"],
        )
        self.assertEqual(
            "HUMAN_AUTHORIZED_LEARNING_COHORT_MINIMUM",
            successor["approval_origin"],
        )
        research = successor["companion_bindings"][0]
        self.assertEqual("alpaca_bot/automated_research.py", research["path"])
        self.assertEqual(builder.RESEARCH_PRIOR_LENGTH, research["prior_length_bytes"])
        self.assertEqual(builder.RESEARCH_PRIOR_SHA256, research["prior_sha256"])
        self.assertNotEqual(research["prior_sha256"], research["effective_sha256"])
        runtime = successor["replacements"][0]
        self.assertEqual("alpaca_bot/autonomy_runtime.py", runtime["path"])
        self.assertEqual(
            builder.AUTONOMY_RUNTIME_PRIOR_SHA256, runtime["prior_sha256"]
        )
        self.assertFalse(
            successor["learning_cohort_contract"]["risk_policy_changed"]
        )
        self.assertFalse(
            successor["learning_cohort_contract"]["execution_authority_expanded"]
        )
        self.assertEqual(
            3, successor["learning_cohort_contract"]["minimum_research_cohort_symbols"]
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

    def test_builder_rejects_missing_predecessor_tree(self) -> None:
        with self.assertRaises(builder.SuccessorBuildError):
            builder.build_successor(
                Path(self.temporary.name) / "empty",
                approved_at_utc=APPROVED_AT,
                reason=REASON,
            )

    def test_builder_rejects_r21_byte_drift(self) -> None:
        self._seed_required_files()
        r21 = self.root / builder.R21_PATH
        r21.write_bytes(r21.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            builder.SuccessorBuildError, "pinned predecessor bytes differ"
        ):
            builder.build_successor(
                self.root, approved_at_utc=APPROVED_AT, reason=REASON
            )


if __name__ == "__main__":
    unittest.main()
