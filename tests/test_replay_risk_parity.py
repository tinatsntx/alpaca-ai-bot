from __future__ import annotations

from dataclasses import replace
from unittest.mock import patch
import unittest

from alpaca_bot.config import get_risk_profile
from alpaca_bot.domain import OrderType, build_order_intent
from alpaca_bot.replay import BASE, ReplayClock, ReplayEngine, ReplayRiskSnapshot
from alpaca_bot.safety import AccountEnrollmentManager, ArmTokenService, FixedRiskEngine
from alpaca_bot.storage import CoreStore
from alpaca_bot.strategy import OpeningRangeMomentumStrategy
from tests.test_replay_strategy import (
    config,
    context,
    official_calendar,
    replay_events,
    typed_inputs,
)


def run_with_snapshot(snapshot: ReplayRiskSnapshot):
    events = replay_events()
    return ReplayEngine(
        strategy=OpeningRangeMomentumStrategy(config(), official_calendar()),
        expected_feed="iex",
        scenario=BASE,
        clock=ReplayClock(events[0].available_at),
        risk_snapshot=snapshot,
    ).run(events, context=context(), seed=17)


class ReplayRiskParityTests(unittest.TestCase):
    def test_replay_decision_and_intent_exactly_match_production_apis(self) -> None:
        snapshot = ReplayRiskSnapshot()
        result = run_with_snapshot(snapshot)
        self.assertEqual(1, len(result.candidates))
        candidate = result.candidates[0]
        quote = typed_inputs()[1]
        # The offline authority is issued only when the first candidate is
        # causally eligible, not at the first opening-range input.
        issued_at = quote.available_at
        config_snapshot = snapshot.runtime_config("iex")
        session = official_calendar().require_open(quote.available_at)
        deadline = min(issued_at + snapshot.run_ttl, session.close_utc)

        with CoreStore(":memory:") as store:
            binding = store.enroll_account(
                snapshot.account_id,
                dedicated=snapshot.dedicated_account,
                enrollment_process_nonce="independent_replay_enrollment",
                enrolled_at_utc=issued_at,
            )
            arm_token = "independent_offline_replay_arm_token_value"
            store.store_arm_token(
                arm_token,
                run_id=context().run_id,
                account_hash=binding.account_hash,
                profile=snapshot.profile.value,
                issued_at_utc=issued_at,
                expires_at_utc=issued_at + snapshot.arm_ttl,
            )
            enrollment = AccountEnrollmentManager(
                store, process_nonce="independent_replay_runtime"
            )
            arm_tokens = ArmTokenService(
                store, enrollment, clock=lambda: quote.available_at
            )
            engine = FixedRiskEngine(
                config_snapshot, store, arm_tokens, enrollment
            )
            expected_decision = engine.evaluate(
                candidate,
                snapshot.risk_context(
                    config=config_snapshot,
                    run_id=context().run_id,
                    now_utc=quote.available_at,
                    run_deadline_at_utc=deadline,
                    quote=quote,
                    market_open=True,
                    regular_hours=True,
                ),
                arm_token,
            )

        expected_intent = build_order_intent(
            candidate,
            expected_decision,
            created_at_utc=quote.available_at,
            order_type=OrderType.MARKET,
        )
        self.assertEqual((expected_decision,), result.risk_decisions)
        self.assertEqual((expected_intent,), result.intents)
        self.assertEqual(
            get_risk_profile(snapshot.profile).policy_hash,
            result.risk_decisions[0].policy_hash,
        )
        self.assertIn(
            "production_fixed_risk_and_intent_builder", result.invariant_checks
        )

    def test_kill_switch_and_cash_snapshot_denials_never_create_intents(self) -> None:
        cases = (
            (replace(ReplayRiskSnapshot(), kill_switch_active=True), "kill_switch_active"),
            (replace(ReplayRiskSnapshot(), cash_available=0), "cash_limit"),
        )
        for snapshot, expected_reason in cases:
            with self.subTest(expected_reason=expected_reason):
                result = run_with_snapshot(snapshot)
                self.assertEqual(1, len(result.candidates))
                self.assertEqual(1, len(result.risk_decisions))
                self.assertFalse(result.risk_decisions[0].approved)
                self.assertIn(expected_reason, result.risk_decisions[0].reason_codes)
                self.assertEqual((), result.intents)
                self.assertEqual((), result.executions)

    def test_replay_uses_no_network_transport(self) -> None:
        with patch(
            "socket.create_connection",
            side_effect=AssertionError("replay attempted a network connection"),
        ), patch(
            "urllib.request.urlopen",
            side_effect=AssertionError("replay attempted an HTTP request"),
        ):
            result = run_with_snapshot(ReplayRiskSnapshot())
        self.assertTrue(result.risk_decisions[0].approved)


if __name__ == "__main__":
    unittest.main()
