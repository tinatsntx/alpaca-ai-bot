from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from tools import build_dynamic_capture_source_successor_r8 as builder


APPROVED_AT = "2026-08-24T23:20:00Z"
REASON = (
    "BIND_PHASE_12_TOOLCHAIN_CONFIGURATION_WITH_ALL_EXISTING_"
    "STRATEGY_RISK_CAPTURE_AND_AUTHORITY_LIMITS_PRESERVED"
)
BASELINE_COMMIT = "1" * 40
BASELINE_TREE = "2" * 40


def _content_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


class DynamicCaptureSourceSuccessorR8BuilderTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(__file__).resolve().parents[1]
        self.root = Path(self.temporary.name) / "repo"
        for relative in (
            builder.R7_PATH,
            *(item[0] for item in builder.BOUND_FILES),
        ):
            source = self.repo / relative
            target = self.root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)

    def build(self) -> dict[str, object]:
        return builder.build_successor(
            self.root,
            approved_at_utc=APPROVED_AT,
            reason=REASON,
            baseline_commit=BASELINE_COMMIT,
            baseline_tree=BASELINE_TREE,
        )

    def test_builder_emits_four_canonical_terminal_successors(self) -> None:
        successor = self.build()
        self.assertEqual(builder.SCHEMA_VERSION, successor["schema_version"])
        self.assertEqual(
            {
                "path": builder.R7_PATH,
                "manifest_byte_sha256": builder.R7_BYTE_SHA256,
                "content_sha256": builder.R7_CONTENT_SHA256,
            },
            successor["immutable_predecessor"],
        )
        rows = successor["replacements"]
        self.assertIsInstance(rows, list)
        self.assertEqual(4, len(rows))
        observed = {row["path"]: row for row in rows}  # type: ignore[union-attr]
        self.assertEqual(
            {item[0] for item in builder.BOUND_FILES},
            set(observed),
        )
        for relative_path, binding_group, prior_sha256 in builder.BOUND_FILES:
            row = observed[relative_path]
            raw = (self.root / relative_path).read_bytes()
            self.assertEqual(binding_group, row["binding_group"])
            self.assertEqual(prior_sha256, row["prior_sha256"])
            self.assertEqual(len(raw), row["effective_length_bytes"])
            self.assertEqual(
                hashlib.sha256(raw).hexdigest(),
                row["effective_sha256"],
            )
            self.assertEqual(builder.SCOPE, row["scope"])
        material = {
            key: value for key, value in successor.items() if key != "integrity"
        }
        self.assertEqual(
            hashlib.sha256(_content_bytes(material)).hexdigest(),
            successor["integrity"]["content_sha256"],  # type: ignore[index]
        )
        target = builder.write_successor(self.root, successor)
        self.assertTrue(target.name.startswith(builder.OUTPUT_PREFIX))
        self.assertEqual(
            hashlib.sha256(target.read_bytes()).hexdigest(),
            target.stem.rsplit("-", 1)[-1],
        )

    def test_builder_rejects_r7_predecessor_tamper(self) -> None:
        predecessor = self.root / builder.R7_PATH
        predecessor.write_bytes(predecessor.read_bytes() + b"\n")
        with self.assertRaisesRegex(
            builder.SuccessorBuildError, "predecessor bytes differ"
        ):
            self.build()

    def test_builder_rejects_unchanged_terminal_predecessor(self) -> None:
        relative_path, _binding_group, prior_sha256 = builder.BOUND_FILES[0]
        original = builder.BOUND_FILES
        self.addCleanup(setattr, builder, "BOUND_FILES", original)
        builder.BOUND_FILES = (
            (
                relative_path,
                _binding_group,
                hashlib.sha256((self.root / relative_path).read_bytes()).hexdigest(),
            ),
            *original[1:],
        )
        self.assertEqual(
            prior_sha256,
            original[0][2],
        )
        with self.assertRaisesRegex(builder.SuccessorBuildError, "unchanged"):
            self.build()

    def test_builder_rejects_ambiguous_existing_r8(self) -> None:
        successor = self.build()
        builder.write_successor(self.root, successor)
        with self.assertRaisesRegex(builder.SuccessorBuildError, "ambiguous"):
            builder.write_successor(self.root, successor)


if __name__ == "__main__":
    unittest.main()
