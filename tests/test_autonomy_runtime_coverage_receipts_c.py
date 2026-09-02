from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from alpaca_bot import autonomy_runtime
from alpaca_bot.autonomy import AutonomyState


UTC = autonomy_runtime.UTC


class PhaseWorkStoreCoverageTests(unittest.TestCase):
    """Exercise durable due-work and receipt state without any external client."""

    def setUp(self) -> None:
        self.directory = TemporaryDirectory(prefix="phase-work-receipts-c-")
        self.store = autonomy_runtime.PhaseWorkStore(
            Path(self.directory.name) / "nested" / "work.sqlite3"
        )
        self.now = datetime(2026, 9, 2, 15, 0, tzinfo=UTC)

    def tearDown(self) -> None:
        self.directory.cleanup()

    def test_due_claim_release_complete_and_expired_reclaim(self) -> None:
        job_id = self.store.persist_due(
            phase="nightly",
            work_kind="RECEIPT_COVERAGE",
            scheduled_for_utc=self.now - timedelta(minutes=1),
            reason_code="TEST_DUE",
            now_utc=self.now,
        )
        self.assertEqual(job_id, autonomy_runtime._stable_due_job_id("RECEIPT_COVERAGE"))
        self.assertIsNone(self.store.claim_due(phases=("weekly",), now_utc=self.now))
        claim = self.store.claim_due(phases=("nightly",), now_utc=self.now)
        self.assertIsNotNone(claim)
        assert claim is not None
        self.assertEqual("RECEIPT_COVERAGE", claim.work_kind)
        self.assertEqual("CLAIMED", self.store.next_due(phases=("nightly",))["state"])
        self.store.release_due(claim, now_utc=self.now + timedelta(seconds=1))
        second = self.store.claim_due(phases=("nightly",), now_utc=self.now)
        self.assertIsNotNone(second)
        assert second is not None
        self.store.complete_due(
            second.job_id, now_utc=self.now + timedelta(seconds=2), claim_token=second.claim_token
        )
        self.assertIsNone(self.store.next_due(phases=("nightly",)))

        self.store.persist_due(
            phase="nightly",
            work_kind="EXPIRED_CLAIM",
            scheduled_for_utc=self.now,
            reason_code="TEST_DUE",
            now_utc=self.now,
        )
        expired = self.store.claim_due(phases=("nightly",), now_utc=self.now)
        self.assertIsNotNone(expired)
        self.assertIsNotNone(
            self.store.claim_due(
                phases=("nightly",),
                now_utc=self.now + autonomy_runtime._DUE_CLAIM_TTL + timedelta(seconds=1),
            )
        )

    def test_due_validation_and_receipt_integrity_are_fail_closed(self) -> None:
        with self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, "eligible phase"):
            self.store.claim_due(phases=(), now_utc=self.now)
        with self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, "timezone-aware"):
            self.store.persist_due(
                phase="nightly",
                work_kind="INVALID_TIME",
                scheduled_for_utc=datetime(2026, 9, 2, 15, 0),
                reason_code="TEST_DUE",
                now_utc=self.now,
            )

        receipt = {
            "phase": "nightly",
            "observed_at_utc": self.now,
            "status": "DUE_WORK_PERSISTED",
        }
        receipt["receipt_sha256"] = autonomy_runtime._sha256(receipt)
        self.store.append_receipt(receipt)
        self.store.append_receipt(receipt)
        status = self.store.status()
        self.assertTrue(status["integrity_ok"])
        self.assertEqual("nightly", status["latest_receipt"]["phase"])
        self.assertIn("nightly", status["latest_receipts_by_phase"])

        with self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, "hash is invalid"):
            self.store.append_receipt({**receipt, "receipt_sha256": "0" * 64})

        with self.store._connection() as connection:
            connection.execute(
                "UPDATE autonomy_phase_receipts_v1 SET receipt_json=?",
                ('{"phase":"nightly","receipt_sha256":"0"}',),
            )
        with self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, "was altered"):
            self.store.status()


class SafeDisabledRecoveryCoverageTests(unittest.TestCase):
    """Exercise GET-only recovery projections with fakes, never a broker transport."""

    def setUp(self) -> None:
        self.directory = TemporaryDirectory(prefix="safe-disabled-recovery-c-")
        self.now = datetime(2026, 9, 2, 15, 0, tzinfo=UTC)
        self.runner = object.__new__(autonomy_runtime.ProductionPhaseRunner)
        self.runner.repository_root = Path(self.directory.name)
        self.runner.state_root = Path(self.directory.name) / "state"
        self.runner._now = lambda: self.now
        self.runner.controller = SimpleNamespace(
            status=lambda: SimpleNamespace(last_transition_at_utc=self.now - timedelta(days=2))
        )
        self.runner.work = autonomy_runtime.PhaseWorkStore(
            self.runner.state_root / "phase_work.sqlite3"
        )

    def tearDown(self) -> None:
        self.directory.cleanup()

    def _observe(self, before: dict[str, object], after: dict[str, object] | None = None, *, sessions: tuple[object, ...] = ()) -> dict[str, object]:
        source = MagicMock()
        source.governance_status.return_value = before
        source.record_completed_clean_session.return_value = after or before
        store = MagicMock()
        calendar = MagicMock()
        calendar.session_on.side_effect = lambda _day: next(iter(sessions), None)
        with (
            patch.object(autonomy_runtime, "load_production_runtime_v9_binding"),
            patch.object(
                autonomy_runtime,
                "_require_private_paper_credentials",
                return_value=("offline-key", "offline-secret", None),
            ),
            patch(
                "alpaca_bot.broker.AlpacaPaperPreflightClient", return_value=MagicMock()
            ),
            patch(
                "alpaca_bot.production_risk.ProductionPaperRiskSnapshotSource",
                return_value=source,
            ),
            patch("alpaca_bot.storage.CoreStore", return_value=store),
            patch(
                "alpaca_bot.market_data_adapter.AlpacaOfficialCalendarRest",
                return_value=MagicMock(calendar=lambda *_args, **_kwargs: calendar),
            ),
        ):
            result = self.runner._observe_safe_disabled_risk_recovery()
        store.close.assert_called_once_with()
        return result

    def test_observer_projects_safe_disabled_and_verified_flat(self) -> None:
        disabled = self._observe({"safe_disabled_research_only": True})
        self.assertEqual("SAFE_DISABLED_RESEARCH_ONLY", disabled["status"])
        with patch.object(
            self.runner, "_zero_mutation_fail_closed_recovery_verified", return_value=True
        ):
            recovered = self._observe({"drawdown_lock_active": False})
        self.assertEqual("RECOVERY_COMPLETE", recovered["status"])
        self.assertEqual("NONE", recovered["broker_write_authority"])

    def test_observer_projects_pending_and_completed_calendar_paths(self) -> None:
        pending = self._observe({"drawdown_lock_active": True})
        self.assertEqual("RECOVERY_PENDING", pending["status"])

        session = SimpleNamespace(
            open_utc=self.now - timedelta(days=1), close_utc=self.now - timedelta(hours=1)
        )
        locked = self._observe(
            {"drawdown_lock_active": True},
            {"drawdown_lock_active": True, "clean_recovery_sessions_remaining": 4},
            sessions=(session,),
        )
        self.assertEqual("FIVE_CLEAN_SESSIONS_NOT_YET_COMPLETE", locked["reason_code"])
        complete = self._observe(
            {"drawdown_lock_active": True}, {"drawdown_lock_active": False}, sessions=(session,)
        )
        self.assertEqual("FIXED_RISK_RECOVERY_GATES_COMPLETE", complete["reason_code"])

    def test_runner_projects_observer_outcomes_and_persists_only_due_work(self) -> None:
        phase = "watchdog"
        state = AutonomyState.SAFE_DISABLED_STATE
        scheduled = self.now
        self.runner._risk_recovery_observer = lambda: {
            "status": "SAFE_DISABLED_RESEARCH_ONLY",
            "reason_code": "RESEARCH_ONLY",
            "paper_host": autonomy_runtime.PAPER_HOST,
            "broker_write_authority": "NONE",
        }
        result = self.runner._run_safe_disabled_risk_recovery(
            phase=phase, state=state, scheduled=scheduled, now=self.now
        )
        self.assertEqual("SAFE_DISABLED", result.status)

        self.runner._risk_recovery_observer = lambda: {
            "status": "RECOVERY_PENDING",
            "reason_code": "WAIT",
            "paper_host": autonomy_runtime.PAPER_HOST,
            "broker_write_authority": "NONE",
            "next_run_at_utc": self.now + timedelta(hours=2),
        }
        due = self.runner._run_safe_disabled_risk_recovery(
            phase=phase, state=state, scheduled=scheduled, now=self.now
        )
        self.assertEqual("DUE_WORK_PERSISTED", due.status)

        self.runner._risk_recovery_observer = lambda: {
            "status": "RECOVERY_COMPLETE",
            "reason_code": "VERIFIED",
            "paper_host": autonomy_runtime.PAPER_HOST,
            "broker_write_authority": "NONE",
        }
        complete = self.runner._run_safe_disabled_risk_recovery(
            phase=phase, state=state, scheduled=scheduled, now=self.now
        )
        self.assertEqual(AutonomyState.READ_ONLY_PREFLIGHT, complete.target_state)
        self.assertEqual(0, complete.orders_submitted)

        self.runner._risk_recovery_observer = lambda: (_ for _ in ()).throw(RuntimeError())
        unavailable = self.runner._run_safe_disabled_risk_recovery(
            phase=phase, state=state, scheduled=scheduled, now=self.now
        )
        self.assertEqual("FIXED_RISK_RECOVERY_OBSERVATION_UNAVAILABLE", unavailable.reason_code)

        self.runner._risk_recovery_observer = lambda: {
            "status": "RECOVERY_COMPLETE",
            "reason_code": "BAD_BINDING",
            "paper_host": "not-paper",
            "broker_write_authority": "NONE",
        }
        with self.assertRaisesRegex(autonomy_runtime.TrustedRuntimeError, "GET-only"):
            self.runner._run_safe_disabled_risk_recovery(
                phase=phase, state=state, scheduled=scheduled, now=self.now
            )


if __name__ == "__main__":
    unittest.main()
