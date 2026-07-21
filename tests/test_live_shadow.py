from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import patch

from alpaca_bot.data import EventEnvelope, canonical_sha256
from alpaca_bot.live_shadow import LiveShadowSession, ShadowTerminalStatus, derive_causal_features
from alpaca_bot.replay import ReplayRiskSnapshot
from alpaca_bot.safety import AccountEnrollmentManager, ArmTokenService, FixedRiskEngine
from alpaca_bot.storage import CoreStore
from alpaca_bot.strategy import OpeningRangeMomentumStrategy, StrategyContext
from tests.test_replay_strategy import config, official_calendar


UTC = timezone.utc
OPEN = datetime(2026, 7, 20, 13, 30, tzinfo=UTC)
HASH_A = "a" * 64
HASH_B = "b" * 64
RUN_ID = "run_shadow_1"


def _event(event_id: str, event_type: str, exchange: datetime, available: datetime, payload, sequence: int):
    return EventEnvelope(
        event_id=event_id,
        event_type=event_type,
        schema_version="1",
        provider="alpaca_market_data",
        feed="iex",
        exchange_timestamp=exchange,
        provider_received_at=available,
        ingested_at=available,
        available_at=available,
        run_id=RUN_ID,
        session_id="session_shadow_1",
        code_version="v4-test",
        config_hash=HASH_A,
        risk_policy_hash=HASH_B,
        payload=payload,
        symbol="SPY",
        sequence=sequence,
        deduplication_key=event_id,
        strategy_id="ORB_30M_EXPIRY_5M_V1",
        model_id="CONTEXT_GATED_ORB_FROZEN_V1",
    )


def _bar_events():
    events = []
    for index in range(31):
        start = OPEN + timedelta(minutes=index)
        end = start + timedelta(minutes=1)
        signal = index == 30
        close = Decimal("101") if signal else Decimal("99.8")
        high = Decimal("101.2") if signal else Decimal("100")
        low = Decimal("99.7") if signal else Decimal("99")
        volume = Decimal("3000") if signal else Decimal("1000")
        payload = {
            "symbol": "SPY",
            "start_at": start,
            "end_at": end,
            "open": Decimal("99.8"),
            "high": high,
            "low": low,
            "close": close,
            "volume": volume,
            "feed": "iex",
        }
        events.append(_event(f"bar_{index}", "bar", start, end, payload, index))
    return events


def _quote(event_id: str, at: datetime, bid: str, ask: str, sequence: int):
    exchange = at - timedelta(milliseconds=100)
    return _event(
        event_id,
        "quote",
        exchange,
        at,
        {
            "symbol": "SPY",
            "event_at": exchange,
            "bid": Decimal(bid),
            "ask": Decimal(ask),
            "bid_size": Decimal("100"),
            "ask_size": Decimal("100"),
            "feed": "iex",
        },
        sequence,
    )


class LiveShadowTests(unittest.TestCase):
    def test_causal_features_are_computed_and_never_defaulted(self) -> None:
        events = _bar_events()
        from alpaca_bot.live_shadow import _decode_bar

        bars = tuple(_decode_bar(event) for event in events)
        enough = derive_causal_features(bars, as_of_utc=OPEN + timedelta(minutes=31))
        self.assertGreater(enough.relative_volume.value, Decimal("1.25"))
        self.assertEqual("risk_on", enough.regime.value.value)
        missing = derive_causal_features(bars[:2], as_of_utc=OPEN + timedelta(minutes=2))
        self.assertIsNone(missing.relative_volume)
        self.assertIsNone(missing.regime)
        self.assertIn("feature_unavailable", missing.reason_codes)

    def test_production_strategy_risk_and_order_plan_run_with_zero_order_transport(self) -> None:
        snapshot = ReplayRiskSnapshot()
        runtime_config = snapshot.runtime_config("iex")
        issued = OPEN - timedelta(minutes=1)
        deadline = OPEN + timedelta(minutes=45)
        token = "shadow_counterfactual_arm_token_value"
        events = [
            *_bar_events(),
            _quote("quote_entry", OPEN + timedelta(minutes=31, seconds=1), "100.95", "101.05", 0),
            _quote("quote_stop", OPEN + timedelta(minutes=31, seconds=2), "100.60", "100.61", 1),
        ]
        with CoreStore(":memory:") as store:
            binding = store.enroll_account(
                snapshot.account_id,
                dedicated=True,
                enrollment_process_nonce="shadow_enrollment",
                enrolled_at_utc=issued,
            )
            store.store_arm_token(
                token,
                run_id=RUN_ID,
                account_hash=binding.account_hash,
                profile=snapshot.profile.value,
                issued_at_utc=issued,
                expires_at_utc=deadline + timedelta(minutes=1),
            )
            enrollment = AccountEnrollmentManager(store, process_nonce="shadow_runtime")
            arm_tokens = ArmTokenService(store, enrollment, clock=lambda: events[-1].available_at)
            engine = FixedRiskEngine(runtime_config, store, arm_tokens, enrollment)

            def risk_context_factory(candidate, quote, now, run_deadline, state):
                base = snapshot.risk_context(
                    config=runtime_config,
                    run_id=RUN_ID,
                    now_utc=now,
                    run_deadline_at_utc=run_deadline,
                    quote=quote,
                    market_open=True,
                    regular_hours=True,
                    current_gross_notional=state.current_gross_notional,
                    current_positions=state.current_positions,
                    submissions_today=state.counterfactual_order_plans_today,
                )
                return replace(base, owned_quantity=state.owned_quantity)

            session = LiveShadowSession(
                strategy=OpeningRangeMomentumStrategy(config(), official_calendar()),
                strategy_context=StrategyContext(
                    RUN_ID, "corr_shadow_1", "CONTEXT_GATED_ORB_FROZEN_V1"
                ),
                risk_engine=engine,
                risk_context_factory=risk_context_factory,
                arm_token=token,
                symbol="SPY",
                expected_feed="iex",
                deadline_at_utc=deadline,
                clock=lambda: OPEN + timedelta(minutes=32),
            )
            with patch(
                "socket.create_connection",
                side_effect=AssertionError("shadow attempted network"),
            ), patch(
                "urllib.request.urlopen",
                side_effect=AssertionError("shadow attempted HTTP"),
            ):
                result = session.run(events)

        self.assertEqual(ShadowTerminalStatus.COMPLETED, result.status)
        self.assertEqual("NO_TRADE", result.active_order_authority)
        self.assertEqual(
            "CONTEXT_GATED_ORB_FROZEN_V1", result.selected_research_model_id
        )
        self.assertEqual(2, result.candidate_count)
        self.assertEqual(2, result.approved_risk_count)
        self.assertEqual(2, result.counterfactual_order_plan_count)
        self.assertEqual(("shadow_entry", "shadow_exit"), tuple(item.event_type for item in result.lifecycle))
        self.assertEqual("stop_loss", result.lifecycle[-1].reason)
        self.assertLess(result.realized_pnl, Decimal("0"))
        self.assertIsNone(result.open_position)
        self.assertEqual(2, result.fresh_quotes)
        self.assertEqual(0, result.stale_quotes)
        self.assertIn("no_order_transport_dependency", result.invariant_checks)
        self.assertIn(
            "broker_neutral_counterfactual_order_builder", result.invariant_checks
        )
        self.assertEqual(canonical_sha256(result.candidates[0]), canonical_sha256(result.candidates[0]))

    def test_event_bound_returns_immutable_terminal_result(self) -> None:
        snapshot = ReplayRiskSnapshot()
        runtime_config = snapshot.runtime_config("iex")
        with CoreStore(":memory:") as store:
            enrollment = AccountEnrollmentManager(store, process_nonce="unused")
            engine = FixedRiskEngine(
                runtime_config,
                store,
                ArmTokenService(store, enrollment, clock=lambda: OPEN),
                enrollment,
            )
            session = LiveShadowSession(
                strategy=OpeningRangeMomentumStrategy(config(), official_calendar()),
                strategy_context=StrategyContext(
                    RUN_ID, "corr_shadow_1", "CONTEXT_GATED_ORB_FROZEN_V1"
                ),
                risk_engine=engine,
                risk_context_factory=lambda *args: (_ for _ in ()).throw(AssertionError("risk should not run")),
                arm_token=None,
                symbol="SPY",
                expected_feed="iex",
                deadline_at_utc=OPEN + timedelta(hours=1),
                max_events=1,
                clock=lambda: OPEN - timedelta(minutes=1),
            )
            result = session.run(_bar_events()[:2])
        self.assertEqual(ShadowTerminalStatus.EVENT_LIMIT_REACHED, result.status)
        self.assertEqual(1, result.events_seen)
        with self.assertRaises(TypeError):
            result.strategy_reason_counts["x"] = 1


if __name__ == "__main__":
    unittest.main()
