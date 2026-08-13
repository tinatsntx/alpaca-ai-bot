from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.autonomous_session import FROZEN_UNIVERSE
from alpaca_bot.evidence_advancement import (
    EtfPlannedSessionProof,
    RestartDrillProof,
    etf_stability_gate,
    live_shadow_gate,
    publish_etf_stability_proof,
    sip_graduation_exam,
)
from alpaca_bot.market_calendar import session_from_eastern


class EvidenceAdvancementTests(unittest.TestCase):
    @staticmethod
    def _complete_proof_rows():
        sessions = tuple(
            session_from_eastern(
                date(2026, 8, 3) + timedelta(days=index),
                calendar_version="five-session-proof",
                source="TEST",
            )
            for index in range(5)
        )
        proofs = tuple(
            EtfPlannedSessionProof(
                session.session_date,
                session.checksum,
                0,
                0,
                FROZEN_UNIVERSE,
                FROZEN_UNIVERSE,
                True,
                True,
                True,
                0,
                tuple(f"{index + 1:064x}" for index in range(4)),
            )
            for session in sessions
        )
        return sessions, proofs

    def test_five_session_stability_requires_complete_denominators_and_restart(
        self,
    ) -> None:
        sessions, proofs = self._complete_proof_rows()
        drill = RestartDrillProof(
            sessions[-1].session_date, 4, 4, 0, 0, True, ("a" * 64,)
        )
        self.assertEqual(
            (True, ()),
            etf_stability_gate(
                official_sessions=sessions, proofs=proofs, restart_drills=(drill,)
            ),
        )
        broken = list(proofs)
        broken[-1] = EtfPlannedSessionProof(
            sessions[-1].session_date,
            sessions[-1].checksum,
            1,
            0,
            FROZEN_UNIVERSE[:-1],
            FROZEN_UNIVERSE[:-1],
            True,
            True,
            True,
            0,
            tuple(f"{index + 1:064x}" for index in range(4)),
        )
        passed, reasons = etf_stability_gate(
            official_sessions=sessions, proofs=broken, restart_drills=()
        )
        self.assertFalse(passed)
        self.assertIn("PRE_STACK_EXCEPTION_OBSERVED", reasons)
        self.assertIn("CONTROLLED_RESTART_DRILL_MISSING", reasons)

    def test_only_passing_immutable_proof_updates_activation_pointer(self) -> None:
        sessions, proofs = self._complete_proof_rows()
        with tempfile.TemporaryDirectory() as directory:
            state_root = Path(directory)
            failed = publish_etf_stability_proof(
                state_root=state_root,
                official_sessions=sessions,
                proofs=proofs,
                restart_drills=(),
            )
            self.assertFalse(failed["passed"])
            pointer = state_root / "research" / "etf-stability" / "latest-passed.json"
            self.assertFalse(pointer.exists())
            drill = RestartDrillProof(
                sessions[-1].session_date, 4, 4, 0, 0, True, ("a" * 64,)
            )
            passed = publish_etf_stability_proof(
                state_root=state_root,
                official_sessions=sessions,
                proofs=proofs,
                restart_drills=(drill,),
            )
            self.assertTrue(passed["passed"])
            self.assertTrue(pointer.is_file())
            self.assertTrue(Path(str(passed["artifact_path"])).is_file())

    def test_shadow_and_sip_gates_use_exact_thresholds(self) -> None:
        self.assertEqual(
            (True, ()),
            live_shadow_gate(
                clean_planned_sessions=40,
                terminal_decisions=200,
                replay_fraction=Decimal(1),
                restart_drills_passed=3,
                broker_clients_created=0,
                order_mutations=0,
            ),
        )
        cancel = sip_graduation_exam(
            observed_sessions=20,
            decision_flip_fraction=Decimal("0.05"),
            entry_price_p95_bps=Decimal("20"),
            outcome_disagreement_fraction=Decimal("0.05"),
        )
        self.assertTrue(cancel["cancel_before_renewal"])
        required = sip_graduation_exam(
            observed_sessions=20,
            decision_flip_fraction=Decimal("0.051"),
            entry_price_p95_bps=Decimal("20"),
            outcome_disagreement_fraction=Decimal("0.05"),
        )
        self.assertTrue(required["ongoing_sip_required"])


if __name__ == "__main__":
    unittest.main()
