from __future__ import annotations

from datetime import UTC, datetime
import unittest

from alpaca_bot.autonomous_session import (
    BoundedPaperTradeUpdatePoller,
    TradeUpdateObservation,
)
from alpaca_bot.dashboard import _risk_value


class _Observer:
    def observe(self, **_: object) -> None:
        return None


class CoverageRatchetTests(unittest.TestCase):
    def test_trade_update_validation_boundaries(self) -> None:
        with self.assertRaises(ValueError):
            BoundedPaperTradeUpdatePoller(object(), ttl_seconds=True)
        with self.assertRaises(TypeError):
            BoundedPaperTradeUpdatePoller(object())

        BoundedPaperTradeUpdatePoller(_Observer())

        with self.assertRaises(ValueError):
            TradeUpdateObservation(
                healthy=False,
                observed_at_utc=datetime(2026, 8, 11, tzinfo=UTC),
                event_ids=("",),
            )

    def test_boolean_risk_values_fail_closed(self) -> None:
        self.assertEqual("UNKNOWN", _risk_value(True, kind="percent"))
        self.assertEqual("UNKNOWN", _risk_value(True, kind="money"))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
