from __future__ import annotations

import dataclasses
import unittest

from alpaca_bot.autonomy_ladder import (
    AutonomyStage,
    Decision,
    RuntimePosture,
)
import tests.test_autonomy_ladder as ladder_helpers


class AutonomyLadderFailClosedTests(unittest.TestCase):
    def setUp(self) -> None:
        self.fixture = ladder_helpers.AutonomyLadderTests("runTest")

    def test_tampered_or_reordered_prior_receipt_cannot_continue_chain(self) -> None:
        first = self.fixture.evaluate(AutonomyStage.NO_TRADE)
        tampered = dataclasses.replace(first, reasons=("tampered",))

        receipt = self.fixture.evaluate(
            AutonomyStage.LIVE_SHADOW,
            previous_receipt=tampered,
        )

        self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
        self.assertFalse(receipt.chain_continuity_verified)
        self.assertFalse(receipt.broker_writes_authorized)

    def test_insufficient_evidence_holds_and_hard_safety_demotes_to_no_trade(self) -> None:
        held = self.fixture.evaluate(
            AutonomyStage.NO_TRADE,
            ladder_helpers.evidence(
                stage=AutonomyStage.NO_TRADE, historical_oos_sessions=59
            ),
        )
        demoted = self.fixture.evaluate(
            AutonomyStage.PAPER_CANARY,
            ladder_helpers.evidence(
                stage=AutonomyStage.PAPER_CANARY, gate_zero_verified=False
            ),
        )

        self.assertIs(held.decision, Decision.HELD)
        self.assertIs(demoted.decision, Decision.DEMOTED)
        self.assertIs(demoted.to_stage, AutonomyStage.NO_TRADE)
        self.assertIs(demoted.runtime_posture, RuntimePosture.NO_TRADE)

    def test_promotion_is_adjacent_only_and_receipts_never_authorize_broker_writes(self) -> None:
        receipt = self.fixture.evaluate(
            AutonomyStage.NO_TRADE,
            requested_target=AutonomyStage.PAPER_CANARY,
        )

        self.assertIs(receipt.decision, Decision.REJECTED)
        self.assertIs(receipt.to_stage, AutonomyStage.NO_TRADE)
        self.assertFalse(receipt.runtime_activation_authorized)
        self.assertFalse(receipt.broker_writes_authorized)
        self.assertFalse(receipt.order_submission_authorized)
        self.assertFalse(receipt.live_route_authorized)


if __name__ == "__main__":
    unittest.main()
