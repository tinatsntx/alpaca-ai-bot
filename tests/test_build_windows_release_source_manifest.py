from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from tools import build_windows_release_source_manifest as builder


class WindowsReleaseSourceManifestBuilderTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(__file__).resolve().parents[1]
        self.root = Path(self.temporary.name) / "repo"
        for relative, _role in builder._discover(self.repo):
            source = self.repo / relative
            target = self.root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)

    def test_builder_emits_complete_self_excluding_release_manifest(self) -> None:
        document = builder.build_manifest(self.root)
        rows = document["files"]
        paths = [row["relative_path"] for row in rows]
        self.assertEqual(len(paths), len(set(path.casefold() for path in paths)))
        self.assertEqual(sorted(paths), paths)
        self.assertIn(builder.R24_PATH, paths)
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
