from __future__ import annotations

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot import render_research_capacity as capacity


class RenderResearchCapacityTests(unittest.TestCase):
    def test_non_render_does_not_require_a_cgroup_limit(self) -> None:
        with (
            patch.dict(os.environ, {"RENDER": "false"}),
            tempfile.TemporaryDirectory() as temporary,
        ):
            missing = Path(temporary) / "missing"
            self.assertTrue(capacity.memory_sufficient("nightly", paths=(missing,)))

    def test_two_gib_admits_nightly_but_not_weekly(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            memory_limit = Path(temporary) / "memory.max"
            memory_limit.write_text(
                str(capacity.NIGHTLY_MIN_MEMORY_BYTES), encoding="ascii"
            )
            with patch.dict(os.environ, {"RENDER": "true"}):
                self.assertTrue(
                    capacity.memory_sufficient("nightly", paths=(memory_limit,))
                )
                self.assertFalse(
                    capacity.memory_sufficient("weekly", paths=(memory_limit,))
                )

    def test_four_gib_admits_weekly(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            memory_limit = Path(temporary) / "memory.max"
            memory_limit.write_text(
                str(capacity.WEEKLY_MIN_MEMORY_BYTES), encoding="ascii"
            )
            with patch.dict(os.environ, {"RENDER": "true"}):
                self.assertTrue(
                    capacity.memory_sufficient("weekly", paths=(memory_limit,))
                )

    def test_missing_unbounded_and_malformed_limits_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            missing = root / "missing"
            unbounded = root / "unbounded"
            malformed = root / "malformed"
            unbounded.write_text("max", encoding="ascii")
            malformed.write_text("2 GiB", encoding="ascii")
            with patch.dict(os.environ, {"RENDER": "true"}):
                for path in (missing, unbounded, malformed):
                    with self.subTest(path=path.name):
                        self.assertFalse(
                            capacity.memory_sufficient("nightly", paths=(path,))
                        )


if __name__ == "__main__":
    unittest.main()
