from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from tools.check_lock_consistency import check


class LockConsistencyTests(unittest.TestCase):
    def write_project(
        self,
        root: Path,
        *,
        dependency: str,
        runtime_locked: str,
        ci_locked: str | None = None,
    ) -> None:
        (root / "pyproject.toml").write_text(
            "[project]\n" f'dependencies = ["{dependency}"]\n',
            encoding="utf-8",
        )
        (root / "requirements.lock").write_text(
            runtime_locked + "\n", encoding="utf-8"
        )
        (root / "requirements-ci.lock").write_text(
            (ci_locked if ci_locked is not None else runtime_locked) + "\n",
            encoding="utf-8",
        )

    def test_project_lock_is_consistent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write_project(
                root,
                dependency="example==1.2.3",
                runtime_locked="example==1.2.3",
            )
            self.assertEqual((), check(root))

    def test_ci_only_tools_are_excluded_from_runtime_resolution(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write_project(
                root,
                dependency="example==1.2.3",
                runtime_locked="example==1.2.3",
                ci_locked="example==1.2.3\nruff==0.15.22",
            )
            self.assertEqual((), check(root))

    def test_missing_transitive_runtime_pin_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write_project(
                root,
                dependency="example==1.2.3",
                runtime_locked="example==1.2.3",
                ci_locked="example==1.2.3\ntransitive==4.5.6",
            )
            self.assertIn(
                "requirements.lock must equal the fully pinned CI runtime subset",
                check(root),
            )

    def test_mismatch_or_unpinned_dependency_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write_project(
                root,
                dependency="example>=1",
                runtime_locked="example==1.2.3",
            )
            errors = check(root)
            self.assertGreaterEqual(len(errors), 2)


if __name__ == "__main__":
    unittest.main()
