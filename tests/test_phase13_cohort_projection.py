from __future__ import annotations

from contextlib import closing
from datetime import UTC, date, datetime
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

import alpaca_bot.dynamic_cohort_capture as capture
import alpaca_bot.live_dashboard as dashboard
import alpaca_bot.render_scanner_state as scanner_state


SESSION_DATE = date(2026, 9, 8)
OLD_SESSION_DATE = date(2026, 9, 5)
OBSERVED_AT = datetime(2026, 9, 8, 13, 0, tzinfo=UTC)
SOURCE_REVISION = "a" * 40


class Phase13CohortProjectionTests(unittest.TestCase):
    def _publish_blocked(
        self,
        state_root: Path,
        session_date: date,
        reason_code: str,
        *,
        official_non_session: bool = False,
    ) -> capture.PublishedCohortCapture:
        document = capture.build_blocked_capture(
            session_date=session_date,
            observed_at_utc=OBSERVED_AT,
            reason_code=reason_code,
        )
        if official_non_session:
            document["official_calendar"] = {
                "calendar_source": "SYNTHETIC_MECHANICS_ONLY",
                "calendar_version": "test-v1",
                "calendar_sha256": "c" * 64,
            }
            document.pop("content_sha256")
            document["content_sha256"] = hashlib.sha256(
                capture.canonical_json(document).encode("utf-8")
            ).hexdigest()
        return capture.publish_cohort_capture(
            document,
            state_root,
        )

    def _write_attempt(
        self,
        state_root: Path,
        session_date: date,
        name: str,
        document: dict[str, object],
    ) -> None:
        capture._write_attempt(
            capture._attempt_root(state_root, session_date) / name,
            document,
        )

    def _attempt(
        self,
        *,
        session_date: date,
        status: str,
        stage: str,
        artifact_sha256: str | None = None,
        failure_code: str | None = None,
        source_revision: str = SOURCE_REVISION,
    ) -> dict[str, object]:
        return capture._attempt_document(
            session_date,
            status,
            stage,
            OBSERVED_AT,
            artifact_sha256,
            failure_code,
            source_revision,
        )

    def _record_scanner(
        self,
        state_root: Path,
        *,
        status: str,
        reason_code: str,
    ) -> str:
        database = state_root / "render_schedule.sqlite3"
        with closing(sqlite3.connect(database)) as connection:
            scanner_state.initialize(connection)
            connection.commit()
        return scanner_state.record(
            database,
            scheduled_for_utc=datetime(2026, 9, 8, 13, 0, tzinfo=UTC),
            status=status,
            reason_code=reason_code,
            now=OBSERVED_AT,
        )

    def test_old_failed_artifact_keeps_counts_hashes_and_original_revision(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            published = self._publish_blocked(
                state_root,
                OLD_SESSION_DATE,
                "PRIVATE_ENV_REJECTED",
            )
            failed = self._attempt(
                session_date=OLD_SESSION_DATE,
                status="CAPTURE_FAILED",
                stage="credentials",
                artifact_sha256=published.artifact_sha256,
            )
            self._write_attempt(
                state_root,
                OLD_SESSION_DATE,
                "outcome.json",
                failed,
            )
            projection = dashboard._premarket_watchlist_projection(
                state_root,
                current_session_date=SESSION_DATE,
            )

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("NO_WATCHLIST", projection["status"])
        self.assertEqual(30, projection["base_universe_count"])
        self.assertEqual(0, projection["observation_count"])
        self.assertEqual(0, projection["capture_shortlist_count"])
        self.assertEqual(published.artifact_sha256, projection["artifact_sha256"])
        attempt = projection["capture_attempt"]
        self.assertIsInstance(attempt, dict)
        assert isinstance(attempt, dict)
        self.assertEqual("CAPTURE_FAILED", attempt["status"])
        self.assertEqual("credentials", attempt["stage"])
        self.assertEqual("CAPTURE_CREDENTIALS_FAILED", attempt["failure_code"])
        self.assertEqual(SOURCE_REVISION, attempt["source_revision"])
        self.assertEqual(failed["content_sha256"], attempt["receipt_sha256"])
        self.assertEqual(
            published.artifact_sha256,
            attempt["capture_artifact_sha256"],
        )
        self.assertNotIn("credential_values_included", attempt)
        self.assertFalse(attempt["reused_terminal_failure"])
        self.assertFalse(attempt["verified_non_session_skip"])

    def test_reused_failure_preserves_prior_source_revision(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            published = self._publish_blocked(
                state_root,
                SESSION_DATE,
                "CAUSAL_COHORT_CAPTURE_FAILED",
            )
            reused = self._attempt(
                session_date=SESSION_DATE,
                status="REUSED_TERMINAL_FAILURE",
                stage="cutoff",
                artifact_sha256=published.artifact_sha256,
                source_revision="b" * 40,
            )
            original = self._attempt(
                session_date=SESSION_DATE,
                status="CAPTURE_FAILED",
                stage="cutoff",
                artifact_sha256=published.artifact_sha256,
                source_revision="b" * 40,
            )
            self._write_attempt(
                state_root,
                SESSION_DATE,
                "outcome.json",
                original,
            )
            self._write_attempt(
                state_root,
                SESSION_DATE,
                "reused-terminal-failure.json",
                reused,
            )
            projection = dashboard._premarket_watchlist_projection(
                state_root,
                current_session_date=SESSION_DATE,
            )

        self.assertIsNotNone(projection)
        assert projection is not None
        attempt = projection["capture_attempt"]
        self.assertIsInstance(attempt, dict)
        assert isinstance(attempt, dict)
        self.assertEqual("REUSED_TERMINAL_FAILURE", attempt["status"])
        self.assertTrue(attempt["reused_terminal_failure"])
        self.assertEqual("b" * 40, attempt["source_revision"])
        self.assertEqual("CAPTURE_CUTOFF_FAILED", attempt["failure_code"])

    def test_verified_holiday_is_a_non_session_skip_not_capture_success(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            published = self._publish_blocked(
                state_root,
                SESSION_DATE,
                "OFFICIAL_CALENDAR_NON_SESSION",
                official_non_session=True,
            )
            holiday = self._attempt(
                session_date=SESSION_DATE,
                status="HOLIDAY_SKIPPED",
                stage="calendar",
                artifact_sha256=published.artifact_sha256,
            )
            self._write_attempt(
                state_root,
                SESSION_DATE,
                "outcome.json",
                holiday,
            )
            projection = dashboard._premarket_watchlist_projection(
                state_root,
                current_session_date=SESSION_DATE,
            )

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("NO_WATCHLIST", projection["status"])
        reason_codes = projection["provider_scan_reason_codes"]
        self.assertIsInstance(reason_codes, list)
        assert isinstance(reason_codes, list)
        self.assertIn(
            "OFFICIAL_CALENDAR_NON_SESSION",
            reason_codes,
        )
        attempt = projection["capture_attempt"]
        self.assertIsInstance(attempt, dict)
        assert isinstance(attempt, dict)
        self.assertEqual("HOLIDAY_SKIPPED", attempt["status"])
        self.assertEqual("calendar", attempt["stage"])
        self.assertIsNone(attempt["failure_code"])
        self.assertTrue(attempt["verified_non_session_skip"])
        self.assertNotEqual("CAPTURE_SUCCEEDED", attempt["status"])

    def test_running_attempt_without_artifact_is_visible_with_unknown_counts(
        self,
    ) -> None:
        running = self._attempt(
            session_date=SESSION_DATE,
            status="RUNNING",
            stage="credentials",
            source_revision="UNKNOWN",
        )
        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            self._write_attempt(
                state_root,
                SESSION_DATE,
                "started.json",
                running,
            )
            projection = dashboard._premarket_watchlist_projection(
                state_root,
                current_session_date=SESSION_DATE,
            )

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("RUNNING", projection["status"])
        self.assertEqual("CAPTURE_ATTEMPT_RECEIPT_ONLY", projection["denominator_source"])
        self.assertIsNone(projection["base_universe_count"])
        self.assertIsNone(projection["observation_count"])
        self.assertIsNone(projection["artifact_sha256"])
        attempt = projection["capture_attempt"]
        self.assertIsInstance(attempt, dict)
        assert isinstance(attempt, dict)
        self.assertEqual("UNKNOWN", attempt["source_revision"])
        self.assertEqual(running["content_sha256"], attempt["receipt_sha256"])

    def test_missing_attempt_and_artifact_remain_not_run(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            projection = dashboard._premarket_watchlist_projection(
                Path(temporary),
                current_session_date=SESSION_DATE,
            )
        self.assertIsNone(projection)

    def test_missing_receipts_preserve_existing_scanner_status(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            attempt = capture.load_capture_attempt_status(
                state_root,
                SESSION_DATE,
            )
            scanner = scanner_state.load_scanner_worker_status(
                state_root,
                SESSION_DATE,
            )
            projection = dashboard._with_capture_attempt(
                {"entitlement": {"scanner_data_status": "IEX_ONLY"}},
                attempt,
                scanner,
            )

        entitlement = projection["entitlement"]
        self.assertIsInstance(entitlement, dict)
        assert isinstance(entitlement, dict)
        self.assertEqual("IEX_ONLY", entitlement["scanner_data_status"])
        projected_attempt = projection["capture_attempt"]
        projected_scanner = projection["scanner_worker"]
        self.assertIsInstance(projected_attempt, dict)
        self.assertIsInstance(projected_scanner, dict)
        assert isinstance(projected_attempt, dict)
        assert isinstance(projected_scanner, dict)
        self.assertEqual("NOT_ATTEMPTED", projected_attempt["status"])
        self.assertEqual("NOT_REPORTED", projected_scanner["status"])

    def test_scanner_skip_and_cleanup_block_are_visible_without_capture(self) -> None:
        cases = (
            ("SCANNER_SKIPPED", "OFFICIAL_CALENDAR_NON_SESSION"),
            ("ADMISSION_PROBE_FAILED", "SCANNER_PROOF_UNAVAILABLE"),
            ("CLEANUP_BLOCKED", "SCANNER_GROUP_CLEANUP_UNPROVEN"),
        )
        for status, reason_code in cases:
            with self.subTest(status=status), tempfile.TemporaryDirectory() as temporary:
                state_root = Path(temporary)
                receipt_sha256 = self._record_scanner(
                    state_root,
                    status=status,
                    reason_code=reason_code,
                )
                projection = dashboard._premarket_watchlist_projection(
                    state_root,
                    current_session_date=SESSION_DATE,
                )

            self.assertIsNotNone(projection)
            assert projection is not None
            self.assertEqual(status, projection["status"])
            self.assertEqual(
                "CAPTURE_ATTEMPT_RECEIPT_ONLY",
                projection["denominator_source"],
            )
            self.assertIsNone(projection["artifact_sha256"])
            attempt = projection["capture_attempt"]
            worker = projection["scanner_worker"]
            self.assertIsInstance(attempt, dict)
            self.assertIsInstance(worker, dict)
            assert isinstance(attempt, dict)
            assert isinstance(worker, dict)
            self.assertEqual("NOT_ATTEMPTED", attempt["status"])
            self.assertEqual(status, worker["status"])
            self.assertEqual(reason_code, worker["reason_code"])
            self.assertEqual(receipt_sha256, worker["receipt_sha256"])
            reasons = projection["provider_scan_reason_codes"]
            self.assertIsInstance(reasons, list)
            assert isinstance(reasons, list)
            self.assertIn(reason_code, reasons)

    def test_tampered_scanner_receipt_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            self._record_scanner(
                state_root,
                status="SCANNER_SKIPPED",
                reason_code="SCANNER_PROOF_UNAVAILABLE",
            )
            database = state_root / "render_schedule.sqlite3"
            with closing(sqlite3.connect(database)) as connection:
                row = connection.execute(
                    "SELECT receipt_json FROM render_scanner_receipts_v1"
                ).fetchone()
                self.assertIsNotNone(row)
                value = json.loads(row[0])
                value["reason_code"] = "TAMPERED"
                connection.execute(
                    "UPDATE render_scanner_receipts_v1 SET receipt_json=?",
                    (json.dumps(value),),
                )
                connection.commit()
            projection = dashboard._premarket_watchlist_projection(
                state_root,
                current_session_date=SESSION_DATE,
            )

        self.assertEqual(dashboard._invalid_watchlist_projection(), projection)

    def test_tampered_attempt_fails_closed_without_error_detail(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            attempt_root = (
                state_root
                / "research"
                / "dynamic_cohort_captures"
                / SESSION_DATE.isoformat()
                / "attempt-v1"
            )
            attempt_root.mkdir(parents=True)
            (attempt_root / "started.json").write_text(
                json.dumps(
                    {
                        "schema_version": capture.CAPTURE_ATTEMPT_SCHEMA,
                        "session_date": SESSION_DATE.isoformat(),
                        "status": "CAPTURE_SUCCEEDED",
                        "stage": "persistence",
                        "credential_values_included": False,
                        "source_revision": SOURCE_REVISION,
                        "content_sha256": "0" * 64,
                    }
                ),
                encoding="utf-8",
            )
            projection = dashboard._premarket_watchlist_projection(
                state_root,
                current_session_date=SESSION_DATE,
            )

        self.assertEqual(
            dashboard._invalid_watchlist_projection(),
            projection,
        )
        assert projection is not None
        self.assertNotIn("error", projection)
        self.assertNotIn("error_type", projection)
        self.assertNotIn("details", projection)


if __name__ == "__main__":
    unittest.main()
