from __future__ import annotations

from datetime import datetime
import unittest

from alpaca_bot.autonomous_session import (
    BoundedPaperTradeUpdatePoller,
    TradeUpdateObservation,
)
from alpaca_bot.production_session_engine import SanitizedTimestampFailure
from tests.test_production_session_engine import (
    CapturingEvidence,
    MutableClock,
    ReceiptStampedSource,
    SESSION,
    make_engine,
    make_strategy,
)


class EvidenceFirstCoverageTests(unittest.TestCase):
    def test_trade_update_observation_rejects_each_invalid_identity_field(self) -> None:
        with self.assertRaisesRegex(ValueError, "event IDs"):
            TradeUpdateObservation(True, SESSION.open_utc, event_ids=("",))
        with self.assertRaisesRegex(ValueError, "client order IDs"):
            TradeUpdateObservation(True, SESSION.open_utc, client_order_ids=("",))
        with self.assertRaisesRegex(ValueError, "reconnect count"):
            TradeUpdateObservation(True, SESSION.open_utc, reconnects=True)

    def test_naive_scan_clock_is_sanitized_before_any_provider_read(self) -> None:
        clock = MutableClock(SESSION.open_utc)
        source = ReceiptStampedSource(clock)
        engine = make_engine(clock, source, CapturingEvidence())

        with self.assertRaises(SanitizedTimestampFailure) as captured:
            engine._scan_universe(
                session=SESSION,
                strategy=make_strategy(),
                run_id="invalid-clock-run",
                now=datetime(2026, 8, 13, 9, 35),
            )

        self.assertEqual("REQUEST_CLOCK", captured.exception.stage_code.value)
        self.assertEqual(
            "REQUEST_CLOCK_INVALID", captured.exception.relation_code.value
        )
        self.assertEqual([], source.calls)
        self.assertFalse(captured.exception.to_evidence()["exception_message_recorded"])

    def test_trade_update_poller_rejects_invalid_ttl_and_observer(self) -> None:
        with self.assertRaisesRegex(ValueError, "TTL"):
            BoundedPaperTradeUpdatePoller(object(), ttl_seconds=True)
        with self.assertRaisesRegex(TypeError, "observer"):
            BoundedPaperTradeUpdatePoller(object())


if __name__ == "__main__":
    unittest.main()
