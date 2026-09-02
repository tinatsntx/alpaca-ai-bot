from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from alpaca_bot.autonomy_runtime import PhaseWorkStore, TrustedRuntimeError, _sha256


class PhaseWorkStoreLifecycleCoverageTests(unittest.TestCase):
    NOW = datetime(2026, 8, 20, 14, 20, tzinfo=timezone.utc)

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = PhaseWorkStore(Path(self.tmp.name) / "phase.sqlite3")

    def test_due_claim_release_and_reclaim_after_expiry(self) -> None:
        job = self.store.persist_due(
            phase="watchdog", work_kind="RISK_RECOVERY",
            scheduled_for_utc=self.NOW - timedelta(minutes=1),
            reason_code="SAFE_DISABLED", now_utc=self.NOW,
        )
        claim = self.store.claim_due(phases=("watchdog",), now_utc=self.NOW)
        self.assertIsNotNone(claim)
        assert claim is not None
        self.assertEqual(job, claim.job_id)
        self.assertIsNone(self.store.claim_due(phases=("watchdog",), now_utc=self.NOW))
        self.store.release_due(claim, now_utc=self.NOW + timedelta(seconds=1))
        released = self.store.claim_due(phases=("watchdog",), now_utc=self.NOW + timedelta(seconds=2))
        self.assertIsNotNone(released)
        assert released is not None
        expired = self.NOW + timedelta(minutes=6)
        reclaimed = self.store.claim_due(phases=("watchdog",), now_utc=expired)
        self.assertIsNotNone(reclaimed)

    def test_completion_requires_matching_claim_token_and_status(self) -> None:
        self.store.persist_due(
            phase="paper", work_kind="PAPER_VALIDATION",
            scheduled_for_utc=self.NOW, reason_code="TEST", now_utc=self.NOW,
        )
        claim = self.store.claim_due(phases=("paper",), now_utc=self.NOW)
        assert claim is not None
        self.store.complete_due(claim.job_id, now_utc=self.NOW, claim_token="wrong")
        self.assertEqual("CLAIMED", self.store.next_due(phases=("paper",))["state"])
        self.store.complete_due(claim.job_id, now_utc=self.NOW, claim_token=claim.claim_token)
        status = self.store.status()
        self.assertTrue(status["integrity_ok"])
        self.assertEqual(0, status["due_job_count"])

    def test_empty_claim_phases_and_invalid_utc_are_rejected(self) -> None:
        with self.assertRaisesRegex(TrustedRuntimeError, "eligible phase"):
            self.store.claim_due(phases=(), now_utc=self.NOW)
        with self.assertRaisesRegex(TrustedRuntimeError, "timezone-aware"):
            self.store.persist_due(
                phase="paper", work_kind="BAD", scheduled_for_utc=self.NOW.replace(tzinfo=None),
                reason_code="TEST", now_utc=self.NOW,
            )
        self.assertIsNone(self.store.next_due(phases=()))

    def test_receipt_hash_validation_duplicate_and_latest_by_phase(self) -> None:
        material = {"phase": "paper", "observed_at_utc": self.NOW.isoformat(), "result": "ok"}
        receipt = {**material, "receipt_sha256": _sha256(material)}
        self.store.append_receipt(receipt)
        self.store.append_receipt(receipt)
        status = self.store.status()
        self.assertEqual(receipt, status["latest_receipt"])
        self.assertEqual(receipt, status["latest_receipts_by_phase"]["paper"])
        with self.assertRaisesRegex(TrustedRuntimeError, "hash is invalid"):
            self.store.append_receipt({**receipt, "receipt_sha256": "0" * 64})


if __name__ == "__main__":
    unittest.main()
