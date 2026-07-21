from __future__ import annotations

import unittest
import hashlib
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from alpaca_bot.data import (
    ChecksumMismatchError,
    DataGapError,
    DataIntegrityError,
    DataQualityGate,
    DuplicateEventError,
    EventEnvelope,
    FeedIntegrityError,
    MarketBar,
    MarketQuote,
    OutOfOrderEventError,
    StaleDataError,
    TimestampIntegrityError,
    canonical_lineage_hash,
    canonical_sha256,
    require_feed,
)


UTC = timezone.utc
T0 = datetime(2026, 7, 20, 13, 30, tzinfo=UTC)
HASH = "0" * 64


def envelope(**overrides: object) -> EventEnvelope:
    values: dict[str, object] = {
        "event_id": "event_1",
        "event_type": "quote",
        "schema_version": "1",
        "provider": "alpaca",
        "feed": "iex",
        "exchange_timestamp": T0,
        "provider_received_at": T0 + timedelta(milliseconds=1),
        "ingested_at": T0 + timedelta(milliseconds=2),
        "available_at": T0 + timedelta(milliseconds=3),
        "run_id": "run_1",
        "session_id": "session_1",
        "code_version": "v4",
        "config_hash": HASH,
        "risk_policy_hash": HASH,
        "payload": {"bid": Decimal("100.1"), "ask": Decimal("100.2")},
        "symbol": "AAPL",
        "sequence": 1,
    }
    values.update(overrides)
    return EventEnvelope(**values)


class CanonicalEnvelopeTests(unittest.TestCase):
    def test_hash_is_stable_across_mapping_permutations(self) -> None:
        for index in range(50):
            first = {"a": index, "b": Decimal("1.20"), "nested": {"x": 1, "y": 2}}
            second = {"nested": {"y": 2, "x": 1}, "b": Decimal("1.20"), "a": index}
            self.assertEqual(canonical_sha256(first), canonical_sha256(second))

    def test_envelope_hash_and_payload_checksum_are_stable(self) -> None:
        left = envelope(payload={"bid": Decimal("100.1"), "ask": Decimal("100.2")})
        right = envelope(payload={"ask": Decimal("100.2"), "bid": Decimal("100.1")})
        self.assertEqual(left.payload_checksum, right.payload_checksum)
        self.assertEqual(left.checksum, right.checksum)
        left.verify_checksum()

    def test_core_lineage_ids_have_one_full_sha256_storage_form(self) -> None:
        short_config = "config_" + "a" * 24
        short_risk = "risk_" + "b" * 24
        event = envelope(config_hash=short_config, risk_policy_hash=short_risk)
        self.assertEqual(event.config_hash, canonical_lineage_hash(short_config))
        self.assertEqual(event.risk_policy_hash, canonical_lineage_hash(short_risk))
        self.assertEqual(len(event.config_hash), 64)
        self.assertEqual(
            event.config_hash, hashlib.sha256(short_config.encode("utf-8")).hexdigest()
        )
        self.assertEqual(canonical_lineage_hash(HASH), HASH)

    def test_bad_checksum_fails_closed(self) -> None:
        with self.assertRaises(ChecksumMismatchError):
            envelope(payload_checksum="f" * 64)

    def test_payload_keys_are_not_silently_coerced(self) -> None:
        with self.assertRaises(DataIntegrityError):
            envelope(payload={1: "ambiguous"})

    def test_naive_or_causally_reversed_timestamp_fails(self) -> None:
        with self.assertRaises(TimestampIntegrityError):
            envelope(exchange_timestamp=datetime(2026, 7, 20, 13, 30))
        with self.assertRaises(TimestampIntegrityError):
            envelope(available_at=T0 - timedelta(seconds=1))

    def test_delayed_and_unknown_feeds_never_fallback(self) -> None:
        for feed in ("delayed_sip", "", "unknown", None):
            with self.subTest(feed=feed), self.assertRaises(FeedIntegrityError):
                require_feed(feed)  # type: ignore[arg-type]


class TypedMarketDataTests(unittest.TestCase):
    def test_bar_must_be_closed_before_availability(self) -> None:
        with self.assertRaises(TimestampIntegrityError):
            MarketBar(
                "bar_1", "AAPL", T0, T0 + timedelta(minutes=1), T0,
                Decimal("100"), Decimal("101"), Decimal("99"), Decimal("100.5"),
                Decimal("1000"), "iex",
            )

    def test_quote_freshness_and_spread(self) -> None:
        quote = MarketQuote(
            "quote_1", "AAPL", T0, T0 + timedelta(milliseconds=1),
            Decimal("100"), Decimal("100.1"), Decimal("5"), Decimal("6"), "iex",
        )
        quote.require_fresh(T0 + timedelta(seconds=2), timedelta(seconds=3))
        self.assertGreater(quote.spread_bps, Decimal("0"))
        with self.assertRaises(StaleDataError):
            quote.require_fresh(T0 + timedelta(seconds=5), timedelta(seconds=3))

    def test_quality_gate_detects_duplicate_order_gap_and_staleness(self) -> None:
        gate = DataQualityGate("iex", timedelta(seconds=10))
        gate.observe(
            event_id="e1", stream_key="AAPL:bar", feed="iex",
            available_at=T0, as_of=T0, sequence=10,
        )
        with self.assertRaises(DuplicateEventError):
            gate.observe(
                event_id="e1", stream_key="AAPL:bar", feed="iex",
                available_at=T0, as_of=T0, sequence=11,
            )
        with self.assertRaises(DataGapError):
            gate.observe(
                event_id="e2", stream_key="AAPL:bar", feed="iex",
                available_at=T0 + timedelta(seconds=1),
                as_of=T0 + timedelta(seconds=1), sequence=12,
            )
        self.assertIn("AAPL:bar", gate.unresolved_gaps)

        clean = DataQualityGate("iex", timedelta(seconds=10))
        clean.observe(
            event_id="e1", stream_key="AAPL:bar", feed="iex",
            available_at=T0, as_of=T0, sequence=1,
        )
        with self.assertRaises(OutOfOrderEventError):
            clean.observe(
                event_id="e2", stream_key="AAPL:bar", feed="iex",
                available_at=T0 - timedelta(seconds=1), as_of=T0, sequence=2,
            )
        with self.assertRaises(StaleDataError):
            clean.observe(
                event_id="e3", stream_key="MSFT:bar", feed="iex",
                available_at=T0, as_of=T0 + timedelta(seconds=11), sequence=1,
            )


if __name__ == "__main__":
    unittest.main()
