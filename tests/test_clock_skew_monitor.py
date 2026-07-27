from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.clock_skew_monitor import (
    analyze_clock_skew,
    publish_clock_skew_status,
)
from alpaca_bot.status_monitor import build_status_state


class ClockSkewMonitorTests(unittest.TestCase):
    def _write(
        self,
        root: Path,
        name: str,
        document: object,
    ) -> Path:
        target = root / "market-data" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(document), encoding="utf-8")
        return target

    def test_missing_observations_remain_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            status = analyze_clock_skew(Path(temporary))

        self.assertEqual("UNKNOWN", status.status)
        self.assertEqual("CLOCK_SKEW_OBSERVATIONS_MISSING", status.reason_code)
        self.assertIsNone(status.last_n_breach_count)

    def test_statistics_use_fixed_bound_and_last_ten_observations(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self._write(
                root,
                "observations.json",
                [
                    {
                        "observed_at_utc": f"2026-07-27T12:00:{index:02d}Z",
                        "provider_clock_skew_seconds": str(value),
                    }
                    for index, value in enumerate(
                        (-1, 2, -3, 4, 5, -2, 1, 0, 3, -4, 5, -6)
                    )
                ],
            )

            status = analyze_clock_skew(root)
            published = publish_clock_skew_status(root, root / "status")

            self.assertEqual("BREACH", status.status)
            self.assertEqual(12, status.observation_count)
            self.assertEqual("6", format(status.maximum_absolute_skew_seconds, "f"))
            self.assertEqual("6", format(status.p95_absolute_skew_seconds, "f"))
            self.assertEqual(10, status.last_n_observation_count)
            self.assertEqual(1, status.last_n_breach_count)
            self.assertEqual(status.status_sha256, published.stem)
            self.assertEqual(
                json.loads(json.dumps(status.to_dict())),
                json.loads(published.read_text(encoding="utf-8")),
            )

    def test_timestamp_pairs_can_prove_within_bound(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self._write(
                root,
                "pair.json",
                {
                    "provider_timestamp_utc": "2026-07-27T14:00:04Z",
                    "received_at_utc": "2026-07-27T14:00:00Z",
                },
            )

            status = analyze_clock_skew(root)

        self.assertEqual("OBSERVED_WITHIN_BOUND", status.status)
        self.assertEqual(0, status.last_n_breach_count)

    def test_any_unreadable_json_fails_whole_projection_to_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self._write(
                root,
                "valid.json",
                {
                    "observed_at_utc": "2026-07-27T14:00:00Z",
                    "clock_skew_seconds": 1,
                },
            )
            invalid = root / "paper-validation" / "invalid.json"
            invalid.parent.mkdir(parents=True)
            invalid.write_text("{", encoding="utf-8")

            status = analyze_clock_skew(root)

        self.assertEqual("UNKNOWN", status.status)
        self.assertEqual("CLOCK_SKEW_EVIDENCE_UNREADABLE", status.reason_code)

    def test_status_detail_surfaces_explicit_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state = build_status_state(Path(temporary))
            detail = state.sanitized()

        self.assertEqual("UNKNOWN", detail["clock_skew"]["status"])
        self.assertEqual(
            "CLOCK_SKEW_OBSERVATIONS_MISSING",
            detail["clock_skew"]["reason_code"],
        )


if __name__ == "__main__":
    unittest.main()
