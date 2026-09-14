from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import tempfile
from typing import cast
import unittest
from unittest.mock import patch

from alpaca_bot.dynamic_capture_r14_pins import (
    DYNAMIC_CAPTURE_R14_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
)
from alpaca_bot.dynamic_capture_r15_pins import (
    DYNAMIC_CAPTURE_R15_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
)
from tools import build_windows_release_source_manifest as builder


class WindowsReleaseSourceManifestBuilderTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(__file__).resolve().parents[1]
        self.root = Path(self.temporary.name) / "repo"
        original_read_public = builder._read_public
        synthetic_bindings = {
            builder.R50_PATH: b"synthetic-mechanics-only-r50\n",
            builder.R51_PATH: b"synthetic-mechanics-only-r51\n",
            builder.R52_PATH: b"synthetic-mechanics-only-r52\n",
            builder.R53_PATH: b"synthetic-mechanics-only-r53\n",
            builder.R54_PATH: b"synthetic-mechanics-only-r54\n",
            builder.R55_PATH: b"synthetic-mechanics-only-r55\n",
            builder.R56_PATH: b"synthetic-mechanics-only-r56\n",
            builder.R57_PATH: b"synthetic-mechanics-only-r57\n",
            builder.R61_PATH: b"synthetic-mechanics-only-r61\n",
        }

        def read_public(root: Path, relative: str) -> bytes:
            if relative in synthetic_bindings and not (root / relative).is_file():
                return synthetic_bindings[relative]
            return original_read_public(root, relative)

        with patch.object(builder, "_read_public", side_effect=read_public):
            discovered = builder._discover(self.repo)
        for relative, _role in discovered:
            source = self.repo / relative
            target = self.root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            if source.is_file():
                shutil.copyfile(source, target)
            else:
                self.assertIn(relative, synthetic_bindings)
                target.write_bytes(synthetic_bindings[relative])

    def test_builder_emits_complete_self_excluding_release_manifest(self) -> None:
        document = builder.build_manifest(self.root)
        rows = cast(list[dict[str, str]], document["files"])
        paths = [row["relative_path"] for row in rows]
        self.assertEqual(len(paths), len(set(path.casefold() for path in paths)))
        self.assertEqual(sorted(paths), paths)
        self.assertIn(builder.R24_PATH, paths)
        self.assertIn(builder.R50_PATH, paths)
        self.assertIn(builder.R51_PATH, paths)
        self.assertIn(builder.R52_PATH, paths)
        self.assertIn(builder.R53_PATH, paths)
        self.assertIn(builder.R54_PATH, paths)
        self.assertIn(builder.R55_PATH, paths)
        self.assertIn(builder.R56_PATH, paths)
        self.assertIn(builder.R57_PATH, paths)
        self.assertIn(builder.R61_PATH, paths)
        for relative in (
            builder.R24_PATH,
            builder.R50_PATH,
            builder.R51_PATH,
            builder.R52_PATH,
            builder.R53_PATH,
            builder.R54_PATH,
            builder.R55_PATH,
            builder.R56_PATH,
            builder.R57_PATH,
            builder.R61_PATH,
        ):
            self.assertEqual(
                "research_binding",
                next(row["role"] for row in rows if row["relative_path"] == relative),
            )
        r9_artifact = (
            "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
            "20260824_r9-06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92.json"
        )
        self.assertIn("alpaca_bot/dynamic_capture_r9_pins.py", paths)
        self.assertIn(r9_artifact, paths)
        self.assertEqual(
            "application",
            next(
                row["role"]
                for row in rows
                if row["relative_path"] == "alpaca_bot/dynamic_capture_r9_pins.py"
            ),
        )
        self.assertEqual(
            "research_binding",
            next(row["role"] for row in rows if row["relative_path"] == r9_artifact),
        )
        r14_pin = "alpaca_bot/dynamic_capture_r14_pins.py"
        self.assertRegex(
            DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
            (
                r"^artifacts/research/basic_iex_cohort_cutoff_capture_v1_"
                r"source_amendment_20260908_r14-[0-9a-f]{64}\.json$"
            ),
        )
        self.assertTrue(
            DYNAMIC_CAPTURE_R14_ARTIFACT_PATH.endswith(
                f"-{DYNAMIC_CAPTURE_R14_ARTIFACT_BYTE_SHA256}.json"
            )
        )
        self.assertEqual(1, paths.count(r14_pin))
        self.assertEqual(1, paths.count(DYNAMIC_CAPTURE_R14_ARTIFACT_PATH))
        self.assertEqual(
            "application",
            next(row["role"] for row in rows if row["relative_path"] == r14_pin),
        )
        r14_artifact_row = next(
            row
            for row in rows
            if row["relative_path"] == DYNAMIC_CAPTURE_R14_ARTIFACT_PATH
        )
        self.assertEqual("research_binding", r14_artifact_row["role"])
        self.assertEqual(
            DYNAMIC_CAPTURE_R14_ARTIFACT_BYTE_SHA256,
            r14_artifact_row["sha256"],
        )
        r15_pin = "alpaca_bot/dynamic_capture_r15_pins.py"
        self.assertRegex(
            DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
            (
                r"^artifacts/research/basic_iex_cohort_cutoff_capture_v1_"
                r"source_amendment_20260908_r15-[0-9a-f]{64}\.json$"
            ),
        )
        self.assertTrue(
            DYNAMIC_CAPTURE_R15_ARTIFACT_PATH.endswith(
                f"-{DYNAMIC_CAPTURE_R15_ARTIFACT_BYTE_SHA256}.json"
            )
        )
        self.assertEqual(1, paths.count(r15_pin))
        self.assertEqual(1, paths.count(DYNAMIC_CAPTURE_R15_ARTIFACT_PATH))
        self.assertEqual(
            "application",
            next(row["role"] for row in rows if row["relative_path"] == r15_pin),
        )
        r15_artifact_row = next(
            row
            for row in rows
            if row["relative_path"] == DYNAMIC_CAPTURE_R15_ARTIFACT_PATH
        )
        self.assertEqual("research_binding", r15_artifact_row["role"])
        self.assertEqual(
            DYNAMIC_CAPTURE_R15_ARTIFACT_BYTE_SHA256,
            r15_artifact_row["sha256"],
        )
        self.assertNotIn(builder.OUTPUT_PATH, paths)
        self.assertEqual(
            set(builder.WRAPPER_PATHS),
            {row["relative_path"] for row in rows if row["role"] == "wrapper"},
        )
        self.assertEqual(1, len([row for row in rows if row["role"] == "bootstrap"]))
        lines = sorted(
            "\0".join(
                (
                    str(row["relative_path"]),
                    str(row["role"]),
                    str(row["size"]),
                    str(row["sha256"]),
                )
            )
            for row in rows
        )
        self.assertEqual(
            hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest(),
            document["aggregate_sha256"],
        )
        written = builder.write_manifest(self.root, document)
        self.assertEqual(
            written.read_bytes(),
            json.dumps(
                document,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
            + b"\n",
        )

    def test_builder_rejects_missing_r24(self) -> None:
        (self.root / builder.R24_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_missing_r50_predecessor(self) -> None:
        (self.root / builder.R50_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_missing_r51_predecessor(self) -> None:
        (self.root / builder.R51_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_missing_r52_predecessor(self) -> None:
        (self.root / builder.R52_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_missing_r53_predecessor(self) -> None:
        (self.root / builder.R53_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_missing_r54_predecessor(self) -> None:
        (self.root / builder.R54_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_missing_r55_predecessor(self) -> None:
        (self.root / builder.R55_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_missing_current_r56(self) -> None:
        (self.root / builder.R56_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_missing_r57_predecessor(self) -> None:
        (self.root / builder.R57_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_missing_current_r61(self) -> None:
        (self.root / builder.R61_PATH).unlink()
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "unavailable"):
            builder.build_manifest(self.root)

    def test_builder_rejects_ambiguous_casefolded_application_path(self) -> None:
        original = builder._discover

        def ambiguous(root: Path) -> tuple[tuple[str, str], ...]:
            rows = original(root)
            return (*rows, (rows[0][0], rows[0][1]))

        self.addCleanup(setattr, builder, "_discover", original)
        builder._discover = ambiguous
        with self.assertRaisesRegex(builder.ReleaseManifestBuildError, "ambiguous"):
            builder.build_manifest(self.root)


if __name__ == "__main__":
    unittest.main()
