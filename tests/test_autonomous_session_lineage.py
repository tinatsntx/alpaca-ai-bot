from __future__ import annotations

from datetime import timedelta
import unittest

from alpaca_bot.autonomous_session import SessionEngineError, SessionRecord
from tests import test_autonomous_session as session_test_support


FIRST_DECISION = session_test_support.FIRST_DECISION
SESSION_DATE = session_test_support.SESSION_DATE
SESSION_OPEN = session_test_support.SESSION_OPEN


class CandidateLineageCoverageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.harness = session_test_support.AutonomousSessionTests()
        self.harness.setUp()

    def tearDown(self) -> None:
        self.harness.tearDown()

    def test_candidate_lock_lineage_rejects_impossible_records(self) -> None:
        base = {
            "session_date": SESSION_DATE.isoformat(),
            "run_id": "lineage-validation",
            "open_utc": SESSION_OPEN,
            "close_utc": SESSION_OPEN + timedelta(hours=6, minutes=30),
            "calendar_sha256": "c" * 64,
            "state": "SCANNING",
            "next_run_at_utc": FIRST_DECISION,
        }
        normalized = SessionRecord(
            **base,
            selected_symbol="SPY",
            locked_symbols=(" spy ",),
        )
        self.assertEqual(("SPY",), normalized.locked_symbols)

        invalid_variants = (
            {"locked_symbols": ("SPY", "SPY")},
            {"locked_symbols": ("NVDA",)},
            {"locked_symbols": ("SPY", "QQQ", "IWM")},
            {"candidate_relock_used": 1},
            {"selected_symbol": "SPY"},
            {"locked_symbols": ("SPY", "QQQ")},
            {"candidate_relock_used": True},
            {"locked_symbols": ("SPY",), "candidate_relock_used": True},
            {"locked_symbols": ("SPY",), "last_candidate_release_sha256": "d" * 64},
            {"locked_symbols": ("SPY",), "last_candidate_lock_sha256": "bad"},
        )
        for overrides in invalid_variants:
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                SessionRecord(**base, **overrides)

    def test_candidate_release_and_single_relock_are_durable(self) -> None:
        engine = self.harness.engine()
        calendar = self.harness.data.calendar(
            SESSION_DATE,
            SESSION_DATE,
            deadline_at_utc=FIRST_DECISION + timedelta(seconds=5),
        )
        session = calendar.require_session(SESSION_DATE)
        record = engine.sessions.ensure(session, calendar.checksum)

        with self.assertRaisesRegex(
            SessionEngineError, "outside the frozen universe"
        ):
            engine.sessions.lock_candidate(
                record,
                symbol="NVDA",
                signal_event_id="signal-invalid",
                signal_created_at_utc=FIRST_DECISION,
                now_utc=FIRST_DECISION,
            )
        with self.assertRaisesRegex(ValueError, "lock evidence hash"):
            engine.sessions.lock_candidate(
                record,
                symbol="SPY",
                signal_event_id="signal-spy",
                signal_created_at_utc=FIRST_DECISION,
                now_utc=FIRST_DECISION,
                candidate_lock_sha256="bad",
            )

        locked = engine.sessions.lock_candidate(
            record,
            symbol="SPY",
            signal_event_id="signal-spy",
            signal_created_at_utc=FIRST_DECISION,
            now_utc=FIRST_DECISION,
            candidate_lock_sha256="d" * 64,
        )
        with self.assertRaisesRegex(ValueError, "release evidence hash"):
            engine.sessions.release_candidate_for_data_expiry(
                locked,
                now_utc=FIRST_DECISION,
                release_evidence_sha256="bad",
            )
        released = engine.sessions.release_candidate_for_data_expiry(
            locked,
            now_utc=FIRST_DECISION + timedelta(minutes=5),
            release_evidence_sha256="e" * 64,
        )
        self.assertIsNotNone(released)
        assert released is not None
        self.assertEqual("SCANNING", released.state)
        self.assertEqual(("SPY",), released.locked_symbols)
        self.assertTrue(released.candidate_relock_used)
        self.assertEqual("e" * 64, released.last_candidate_release_sha256)
        self.assertIsNone(
            engine.sessions.release_candidate_for_data_expiry(
                released,
                now_utc=FIRST_DECISION + timedelta(minutes=5),
                release_evidence_sha256="f" * 64,
            )
        )
        with self.assertRaisesRegex(
            SessionEngineError, "previously locked symbol"
        ):
            engine.sessions.lock_candidate(
                released,
                symbol="SPY",
                signal_event_id="signal-spy-again",
                signal_created_at_utc=FIRST_DECISION + timedelta(minutes=6),
                now_utc=FIRST_DECISION + timedelta(minutes=6),
                candidate_lock_sha256="1" * 64,
            )

        relocked = engine.sessions.lock_candidate(
            released,
            symbol="QQQ",
            signal_event_id="signal-qqq",
            signal_created_at_utc=FIRST_DECISION + timedelta(minutes=6),
            now_utc=FIRST_DECISION + timedelta(minutes=6),
            candidate_lock_sha256="2" * 64,
        )
        self.assertEqual(("SPY", "QQQ"), relocked.locked_symbols)
        self.assertEqual("QQQ", relocked.selected_symbol)
        self.assertTrue(relocked.candidate_relock_used)


if __name__ == "__main__":
    unittest.main()
