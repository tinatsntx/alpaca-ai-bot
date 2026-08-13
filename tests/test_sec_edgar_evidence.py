from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from alpaca_bot.sec_edgar_evidence import SecEvidenceError, SecFilingEvidence


UTC = timezone.utc


class SecEdgarEvidenceTests(unittest.TestCase):
    def test_filing_availability_is_causal_and_symbol_bound(self) -> None:
        accepted = datetime(2026, 8, 13, 18, tzinfo=UTC)
        filing = SecFilingEvidence(
            "AAPL",
            "320193",
            "0000320193-26-000001",
            "8-K",
            accepted,
            accepted + timedelta(seconds=5),
            "a" * 64,
            "b" * 64,
            "ORIGINAL",
        )
        self.assertTrue(
            filing.available_for(
                symbol="AAPL", decision_at_utc=accepted + timedelta(seconds=5)
            )
        )
        self.assertFalse(
            filing.available_for(
                symbol="MSFT", decision_at_utc=accepted + timedelta(seconds=5)
            )
        )

    def test_future_retrieval_and_unresolved_amendment_fail_closed(self) -> None:
        accepted = datetime(2026, 8, 13, 18, tzinfo=UTC)
        with self.assertRaisesRegex(SecEvidenceError, "precedes"):
            SecFilingEvidence(
                "AAPL",
                "320193",
                "0000320193-26-000001",
                "8-K",
                accepted,
                accepted - timedelta(seconds=1),
                "a" * 64,
                "b" * 64,
                "ORIGINAL",
            )
        unresolved = SecFilingEvidence(
            "AAPL",
            "320193",
            "0000320193-26-000001",
            "8-K",
            accepted,
            accepted,
            "a" * 64,
            "b" * 64,
            "UNRESOLVED",
        )
        self.assertFalse(
            unresolved.available_for(symbol="AAPL", decision_at_utc=accepted)
        )


if __name__ == "__main__":
    unittest.main()
