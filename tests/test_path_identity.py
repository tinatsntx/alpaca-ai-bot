from __future__ import annotations

import ctypes
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.path_identity import (
    canonical_path,
    paths_equivalent,
)


class PathIdentityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "RunnerAdmin"
        self.root.mkdir()

    def test_case_and_trailing_separator_spellings_are_equivalent_and_idempotent(
        self,
    ) -> None:
        state_root = self.root / "runtime" / "autonomy"
        state_root.mkdir(parents=True)
        mixed_case = Path(str(state_root).swapcase())

        self.assertTrue(paths_equivalent(state_root, mixed_case))
        self.assertTrue(paths_equivalent(state_root, str(state_root) + "\\"))
        self.assertEqual(canonical_path(state_root), canonical_path(canonical_path(state_root)))

    def test_nonexistent_tail_is_preserved_under_the_existing_state_root(self) -> None:
        state_root = self.root / "runtime" / "autonomy"
        state_root.mkdir(parents=True)
        missing = state_root / "future" / "core.sqlite3"

        self.assertEqual(
            canonical_path(state_root) / "future" / "core.sqlite3",
            canonical_path(missing),
        )
        self.assertTrue(paths_equivalent(missing, canonical_path(missing)))

    def test_short_name_alias_expands_when_the_volume_exposes_one(self) -> None:
        loader = getattr(ctypes, "WinDLL", None)
        if loader is None:
            self.skipTest("Windows 8.3 aliases are unavailable")
        long_path = self.root / "long_directory_for_alias"
        long_path.mkdir()
        kernel32 = loader("kernel32", use_last_error=True)
        short_name = kernel32.GetShortPathNameW
        short_name.argtypes = [ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_ulong]
        short_name.restype = ctypes.c_ulong
        required = int(short_name(str(long_path), None, 0))
        if required <= 0:
            self.skipTest("volume does not expose an 8.3 alias")
        buffer = ctypes.create_unicode_buffer(required)
        if int(short_name(str(long_path), buffer, required)) <= 0:
            self.skipTest("8.3 alias lookup failed")

        alias = Path(buffer.value)
        self.assertTrue(paths_equivalent(alias, long_path))
        self.assertTrue(paths_equivalent(canonical_path(alias), long_path))

    def test_state_root_aliases_cannot_create_nested_autonomy_or_duplicate_database_roots(
        self,
    ) -> None:
        state_root = self.root / "runtime" / "autonomy"
        state_root.mkdir(parents=True)
        alternate = Path(str(state_root).swapcase())

        self.assertTrue(paths_equivalent(state_root, alternate))
        self.assertTrue(
            paths_equivalent(
                state_root / "core.sqlite3", alternate / "core.sqlite3"
            )
        )
        self.assertFalse(paths_equivalent(state_root, state_root / "autonomy"))


if __name__ == "__main__":
    unittest.main()
