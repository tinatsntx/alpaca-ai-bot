from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from tools.check_lock_consistency import check


class LockConsistencyTests(unittest.TestCase):
    def write_project(self, root: Path, *, dependency: str, locked: str) -> None:
        (root / "pyproject.toml").write_text(
            "[project]\n" f'dependencies = ["{dependency}"]\n',
            encoding="utf-8",
        )
        (root / "requirements.lock").write_text(locked + "\n", encoding="utf-8")
        (root / "requirements-ci.lock").write_text(locked + "\n", encoding="utf-8")

    def test_project_lock_is_consistent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write_project(root, dependency="example==1.2.3", locked="example==1.2.3")
            self.assertEqual((), check(root))

    def test_mismatch_or_unpinned_dependency_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write_project(root, dependency="example>=1", locked="example==1.2.3")
            errors = check(root)
            self.assertGreaterEqual(len(errors), 2)


if __name__ == "__main__":
    unittest.main()
