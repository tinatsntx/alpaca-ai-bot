from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import sys
import tempfile
from typing import cast
import unittest

from alpaca_bot import autonomy_runtime


ROOT = Path(__file__).resolve().parents[1]
R37_MANIFEST = (
    "artifacts/baselines/"
    "strategy_v1_runtime_v9_source_amendment_20260902_r37.json"
)
# The R37 manifest seals the repository contents introduced by this immutable
# commit.  Later releases intentionally change some of those files (including
# CI), so the portability fixture must source its bytes from this historical
# object rather than from the mutable developer worktree.
R37_SEAL_REVISION = "11b8e06f80786634156c0401f0083ceb83c74942"


def _run_git(*args: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
    )


@unittest.skipUnless(
    (ROOT / R37_MANIFEST).is_file() and shutil.which("git"),
    "R37 manifest and Git are required for the checkout-portability proof",
)
class R37WindowsCheckoutPortabilityTests(unittest.TestCase):
    _r37_blob_oids: dict[str, str] | None = None

    def test_clean_autocrlf_checkout_preserves_every_bound_row_and_loads_r37(self) -> None:
        """A fresh Windows-style checkout must preserve the sealed raw bytes.

        This intentionally seeds a temporary Git repository from exactly the
        R37 closure, then checks it out with ``core.autocrlf=true``.  It does
        not use the developer checkout as the verification root, so line-ending
        normalization or an omitted R37 closure row cannot be masked locally.
        """

        source_manifest_raw = (ROOT / R37_MANIFEST).read_bytes()
        self.assertEqual(
            self._read_r37_blobs({R37_MANIFEST})[R37_MANIFEST],
            source_manifest_raw,
            "checked-in R37 manifest differs from its sealed historical object",
        )
        document = json.loads(source_manifest_raw.decode("utf-8"))
        rows = document.get("bound_files")
        self.assertIsInstance(rows, list)
        bound_rows = cast(list[dict[str, object]], rows)

        with tempfile.TemporaryDirectory() as temporary:
            temporary_root = Path(temporary)
            seed = temporary_root / "seed"
            checkout = temporary_root / "windows-autocrlf-checkout"
            seed.mkdir()

            self._copy_closure_into_seed(seed, bound_rows)
            _run_git("init", cwd=seed)
            _run_git("config", "user.email", "r37-test@example.invalid", cwd=seed)
            _run_git("config", "user.name", "R37 portability test", cwd=seed)
            _run_git("add", "--all", cwd=seed)
            _run_git("commit", "--quiet", "-m", "r37 checkout fixture", cwd=seed)

            # ``--no-local`` forces a transport-style clone even though the
            # seed is local; no network endpoint is involved.
            _run_git("clone", "--no-local", str(seed), str(checkout), cwd=temporary_root)
            _run_git("config", "core.autocrlf", "true", cwd=checkout)
            # Rewrite the worktree through Git's eol conversion path after the
            # Windows setting is active, matching a clean checkout.
            _run_git("checkout-index", "--force", "--all", cwd=checkout)
            self.assertEqual(
                "true", _run_git("config", "--get", "core.autocrlf", cwd=checkout).stdout.strip()
            )

            self._assert_checkout_rows_match_manifest(checkout, bound_rows)
            self._assert_checkout_r37_loader_passes(checkout)

    def _copy_closure_into_seed(self, seed: Path, rows: list[dict[str, object]]) -> None:
        paths = {".gitattributes", R37_MANIFEST}
        for row in rows:
            relative = row.get("path")
            self.assertIsInstance(relative, str)
            paths.add(cast(str, relative))

        raw_by_path = self._read_r37_blobs(paths)
        for relative in sorted(paths):
            parts = PurePosixPath(relative).parts
            self.assertTrue(parts and not PurePosixPath(relative).is_absolute())
            self.assertNotIn("..", parts)
            destination = seed.joinpath(*parts)
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(raw_by_path[relative])

    def _read_r37_blobs(self, paths: set[str]) -> dict[str, bytes]:
        ordered: list[tuple[str, str]] = []
        blob_oids = self._r37_blob_oid_by_path()
        for relative in sorted(paths):
            parts = PurePosixPath(relative).parts
            self.assertTrue(parts and not PurePosixPath(relative).is_absolute())
            self.assertNotIn("..", parts)
            oid = blob_oids.get(relative)
            self.assertIsNotNone(oid, f"R37 sealed revision has no blob for {relative}")
            ordered.append((relative, cast(str, oid)))
        completed = subprocess.run(
            ["git", "cat-file", "--batch"],
            cwd=ROOT,
            check=True,
            input=b"".join(f"{oid}\n".encode("ascii") for _path, oid in ordered),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        raw = completed.stdout
        cursor = 0
        blobs: dict[str, bytes] = {}
        for relative, expected_oid in ordered:
            header_end = raw.find(b"\n", cursor)
            self.assertNotEqual(-1, header_end, f"missing Git blob header for {relative}")
            header = raw[cursor:header_end].split()
            self.assertEqual(3, len(header), f"unexpected Git blob header for {relative}")
            actual_oid, kind, raw_size = header
            self.assertEqual(expected_oid.encode("ascii"), actual_oid, relative)
            self.assertEqual(b"blob", kind, relative)
            size = int(raw_size)
            content_start = header_end + 1
            content_end = content_start + size
            self.assertLessEqual(content_end, len(raw), relative)
            blobs[relative] = raw[content_start:content_end]
            self.assertEqual(b"\n", raw[content_end : content_end + 1], relative)
            cursor = content_end + 1
        self.assertEqual(len(raw), cursor, "unexpected trailing Git batch data")
        return blobs

    @classmethod
    def _r37_blob_oid_by_path(cls) -> dict[str, str]:
        if cls._r37_blob_oids is not None:
            return cls._r37_blob_oids
        completed = subprocess.run(
            ["git", "ls-tree", "-r", "-z", R37_SEAL_REVISION],
            cwd=ROOT,
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        blob_oids: dict[str, str] = {}
        for record in completed.stdout.split(b"\0"):
            if not record:
                continue
            metadata, raw_path = record.split(b"\t", maxsplit=1)
            _mode, kind, raw_oid = metadata.split(maxsplit=2)
            if kind != b"blob":
                continue
            blob_oids[raw_path.decode("utf-8")] = raw_oid.decode("ascii")
        cls._r37_blob_oids = blob_oids
        return blob_oids

    def _assert_checkout_rows_match_manifest(
        self, checkout: Path, rows: list[dict[str, object]]
    ) -> None:
        for row in rows:
            self.assertEqual(
                {"path", "role", "length_bytes", "sha256"}, set(row), row
            )
            relative = row["path"]
            expected_length = row["length_bytes"]
            expected_sha256 = row["sha256"]
            self.assertIsInstance(relative, str)
            self.assertIsInstance(expected_length, int)
            self.assertNotIsInstance(expected_length, bool)
            self.assertIsInstance(expected_sha256, str)
            clean_relative = cast(str, relative)
            parts = PurePosixPath(clean_relative).parts
            self.assertTrue(parts and not PurePosixPath(clean_relative).is_absolute())
            self.assertNotIn("..", parts)
            raw = checkout.joinpath(*parts).read_bytes()
            self.assertEqual(cast(int, expected_length), len(raw), clean_relative)
            self.assertEqual(
                cast(str, expected_sha256),
                hashlib.sha256(raw).hexdigest(),
                clean_relative,
            )

    def _assert_checkout_r37_loader_passes(self, checkout: Path) -> None:
        code = "\n".join(
            (
                "from pathlib import Path",
                "import alpaca_bot",
                "from alpaca_bot import autonomy_runtime as runtime",
                "root = Path.cwd().resolve()",
                "if Path(alpaca_bot.__file__).resolve().parent != root / 'alpaca_bot':",
                "    raise SystemExit('did not import the clean checkout package')",
                f"expected = {R37_MANIFEST!r}",
                "if runtime.R37_SOURCE_BINDING_AMENDMENT_MANIFEST != expected:",
                "    raise SystemExit('R37 manifest constant differs')",
                "binding = runtime._load_source_binding_amendment(repository_root=root)",
                "if binding.path != root.joinpath(*Path(expected).parts):",
                "    raise SystemExit('R37 loader returned an unexpected path')",
            )
        )
        environment = os.environ.copy()
        environment["PYTHONPATH"] = str(checkout)
        environment["PYTHONDONTWRITEBYTECODE"] = "1"
        completed = subprocess.run(
            [sys.executable, "-c", code],
            cwd=checkout,
            env=environment,
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=True,
        )
        self.assertEqual(
            0,
            completed.returncode,
            f"R37 clean-checkout loader failed:\n{completed.stdout}\n{completed.stderr}",
        )

    def test_r37_historical_closure_loads_with_all_later_seals_present(self) -> None:
        source_manifest_raw = (ROOT / R37_MANIFEST).read_bytes()
        document = json.loads(source_manifest_raw.decode("utf-8"))
        rows = document.get("bound_files")
        self.assertIsInstance(rows, list)

        with tempfile.TemporaryDirectory() as temporary:
            historical_root = Path(temporary) / "r37-with-later-successors"
            historical_root.mkdir()
            self._copy_closure_into_seed(
                historical_root,
                cast(list[dict[str, object]], rows),
            )
            later_manifests = (
                autonomy_runtime._R36_THROUGH_CURRENT_SOURCE_BINDING_MANIFESTS[2:]
            )
            for relative in later_manifests:
                destination = historical_root.joinpath(*PurePosixPath(relative).parts)
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / relative, destination)

            binding = autonomy_runtime._load_source_binding_amendment_r37(
                repository_root=historical_root
            )

            self.assertEqual(
                R37_MANIFEST,
                binding.path.relative_to(historical_root).as_posix(),
            )


if __name__ == "__main__":
    unittest.main()
