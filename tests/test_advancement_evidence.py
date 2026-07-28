from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from alpaca_bot.advancement_evidence import load_advancement_evidence
from alpaca_bot.dashboard import DashboardState, render_dashboard
from alpaca_bot.ladder_evidence import evaluate_and_record
from alpaca_bot.status_monitor import build_status_state
from tools.soak_report import build_soak_report, write_soak_report


UTC = timezone.utc
NOW = datetime(2026, 7, 27, 16, 0, tzinfo=UTC)
FIXTURES = Path(__file__).parent / "fixtures" / "ladder_evidence" / "complete_clean"


class AdvancementEvidenceTests(unittest.TestCase):
    def test_absent_artifacts_keep_explicit_empty_states(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            evidence = load_advancement_evidence(root, now_utc=NOW)
            status_detail = build_status_state(root).sanitized()["operator_view"][
                "advancement_evidence"
            ]

        self.assertEqual("NOT_RUN", evidence["ladder_evaluation"]["status"])
        self.assertEqual("UNKNOWN", evidence["clock_skew"]["status"])
        self.assertIsNone(evidence["clock_skew"]["breach_count"])
        self.assertEqual("NOT_RUN", evidence["soak_evidence"]["status"])
        self.assertEqual("NOT_RUN", status_detail["ladder_evaluation"]["status"])
        self.assertEqual("UNKNOWN", status_detail["clock_skew"]["status"])
        self.assertEqual("NOT_RUN", status_detail["soak_evidence"]["status"])

        state = DashboardState()
        view = state.sanitized()["operator_view"]["advancement_evidence"]
        self.assertEqual("NOT_RUN", view["ladder_evaluation"]["status"])
        self.assertEqual("UNKNOWN", view["clock_skew"]["status"])
        self.assertEqual("NOT_RUN", view["soak_evidence"]["status"])
        body = render_dashboard(state.sanitized()).decode("utf-8")
        self.assertIn("Advancement evidence", body)
        self.assertIn("No ladder evaluation has been recorded.", body)

    def test_verified_artifacts_surface_only_safe_summary_fields(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            evidence_root = root / "autonomy" / "session_evidence"
            shutil.copytree(FIXTURES, evidence_root)
            result = evaluate_and_record(
                evidence_root,
                receipts_root=root / "autonomy" / "ladder_receipts",
                now_utc=NOW,
            )
            (root / "market-data").mkdir()
            (root / "market-data" / "clock.json").write_text(
                json.dumps(
                    {
                        "observed_at_utc": "2026-07-27T15:59:50Z",
                        "clock_skew_seconds": "1",
                    }
                ),
                encoding="utf-8",
            )
            report = build_soak_report(root)
            soak_report_path = write_soak_report(
                report,
                root / "autonomy" / "soak-evidence.json",
            )
            os.utime(
                soak_report_path,
                (NOW.timestamp(), NOW.timestamp()),
            )

            evidence = load_advancement_evidence(root, now_utc=NOW)
            status_detail = build_status_state(root).sanitized()["operator_view"][
                "advancement_evidence"
            ]

        ladder = evidence["ladder_evaluation"]
        self.assertEqual("RECORDED", ladder["status"])
        self.assertEqual(result.transition.decision.value, ladder["decision"])
        self.assertEqual(12, len(str(ladder["receipt_hash_prefix"])))
        self.assertEqual(0, ladder["age_seconds"])
        self.assertEqual("OBSERVED_WITHIN_BOUND", evidence["clock_skew"]["status"])
        self.assertEqual(10, evidence["clock_skew"]["last_observation_age_seconds"])
        self.assertEqual(0, evidence["clock_skew"]["breach_count"])
        self.assertEqual("RECORDED", evidence["soak_evidence"]["status"])
        self.assertEqual("2026-07-27", evidence["soak_evidence"]["report_date_utc"])
        self.assertEqual("RECORDED", status_detail["ladder_evaluation"]["status"])
        self.assertEqual("OBSERVED_WITHIN_BOUND", status_detail["clock_skew"]["status"])
        self.assertEqual("RECORDED", status_detail["soak_evidence"]["status"])

    def test_invalid_soak_report_stays_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "autonomy" / "soak-evidence.json"
            target.parent.mkdir()
            target.write_text("{}", encoding="utf-8")
            evidence = load_advancement_evidence(root, now_utc=NOW)

        self.assertEqual("UNKNOWN", evidence["soak_evidence"]["status"])
        self.assertEqual("SOAK_REPORT_INVALID", evidence["soak_evidence"]["reason_code"])


if __name__ == "__main__":
    unittest.main()
