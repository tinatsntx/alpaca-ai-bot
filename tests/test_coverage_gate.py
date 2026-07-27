from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from tools.coverage_gate import CoverageSnapshot, load_baseline, regressions


class CoverageGateTests(unittest.TestCase):
    def test_regression_rules_allow_one_point_per_module_but_not_overall(self) -> None:
        baseline = CoverageSnapshot({"alpaca_bot/example.py": 50.0}, 50.0)
        self.assertEqual(
            (), regressions(CoverageSnapshot({"alpaca_bot/example.py": 49.0}, 50.0), baseline)
        )
        self.assertEqual(
            ("COV003 module regression: alpaca_bot/example.py 50.00% -> 48.99%",),
            regressions(CoverageSnapshot({"alpaca_bot/example.py": 48.99}, 50.0), baseline),
        )
        self.assertEqual(
            ("COV004 overall regression: 50.00% -> 49.99%",),
            regressions(CoverageSnapshot({"alpaca_bot/example.py": 50.0}, 49.99), baseline),
        )

    def test_missing_or_invalid_baseline_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "baseline.json"
            with self.assertRaisesRegex(ValueError, "COV001"):
                load_baseline(path)
            path.write_text('{"schema_version": 1, "modules": {}, "overall": "no"}', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "COV001"):
                load_baseline(path)


if __name__ == "__main__":
    unittest.main()
