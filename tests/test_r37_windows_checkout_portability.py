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


ROOT = Path(__file__).resolve().parents[1]
R37_MANIFEST = (
    "artifacts/baselines/"
    "strategy_v1_runtime_v9_source_amendment_20260902_r37.json"
)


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
    def test_clean_autocrlf_checkout_preserves_every_bound_row_and_loads_r37(self) -> None:
        """A fresh Windows-style checkout must preserve the sealed raw bytes.

        This intentionally seeds a temporary Git repository from exactly the
        R37 closure, then checks it out with ``core.autocrlf=true``.  It does
        not use the developer checkout as the verification root, so line-ending
        normalization or an omitted R37 closure row cannot be masked locally.
        """

        source_manifest = ROOT / R37_MANIFEST
        document = json.loads(source_manifest.read_bytes().decode("utf-8"))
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

        for relative in sorted(paths):
            parts = PurePosixPath(relative).parts
            self.assertTrue(parts and not PurePosixPath(relative).is_absolute())
            self.assertNotIn("..", parts)
            source = ROOT.joinpath(*parts)
            self.assertTrue(source.is_file(), relative)
            destination = seed.joinpath(*parts)
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, destination)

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


if __name__ == "__main__":
    unittest.main()
