from __future__ import annotations

from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from alpaca_bot.autonomous_session import FROZEN_UNIVERSE, ImmutableSessionEvidence
from alpaca_bot.session_evidence_integrity import (
    MAX_REFERENCES_PER_RECEIPT, verify_promotion_session_evidence,
)
from alpaca_bot.session_market_stream import PersistentIexEventBuffer, SessionBarRevision, SessionMarketConflict
from tests.test_production_session_engine import (
    SESSION, CapturingEvidence, MutableClock, ReceiptStampedSource, make_engine, make_strategy,
)
from tests.test_session_evidence_integrity import (
    CALENDAR_SHA256, CLOSE, EvidenceFixture, RUN_ID, SESSION_DATE,
)
from tests.test_startup_revision_evidence import fixture_lineage
from tests.test_startup_revision_recovery import durable_revision


class StartupRevisionPollingTests(unittest.TestCase):
    def test_partial_quarantine_reuses_one_decision_across_long_universe_polling(self):
        clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
        source = ReceiptStampedSource(clock)
        source.breakout_indices = {symbol: None for symbol in FROZEN_UNIVERSE}
        source.failures["SPY"] = durable_revision("SPY", clock())
        evidence = CapturingEvidence()
        engine = make_engine(clock, source, evidence)
        strategy = make_strategy()
        emitted = []
        polls = MAX_REFERENCES_PER_RECEIPT + 3
        # Stable bar lineage is independently exercised by the full-session v3
        # SQL/VM test. This test isolates the new quarantine receipt budget.
        stable_bar_hashes = {symbol: f"{100 + index:064x}" for index, symbol in enumerate(FROZEN_UNIVERSE)}
        with patch.object(engine, "_append_bar_batch_evidence", side_effect=lambda **kwargs: stable_bar_hashes[kwargs["symbol"]]):
            for _ in range(polls):
                selections, hashes = engine._scan_universe(
                    session=SESSION, strategy=strategy, run_id="causal-production-run", now=clock(),
                )
                emitted.extend(hashes)
                self.assertTrue(all(selection.signal is None for selection in selections.values()))
                self.assertEqual("bar_revision_no_trade", selections["SPY"].reason_code)
                clock.advance(timedelta(seconds=1))
        self.assertEqual(1, len(evidence.rows))
        self.assertEqual(4, len(set(emitted)))
        self.assertLess(len(set(emitted)), MAX_REFERENCES_PER_RECEIPT)
        self.assertEqual([], engine.sessions.lock_calls)
        for symbol in FROZEN_UNIVERSE:
            self.assertEqual(polls, sum(actual == symbol for actual, _ in source.calls))
        # Repeated receipt reuse never replaces the fresh source/fence read.
        source.failures["SPY"] = SessionMarketConflict("quarantine inventory changed")
        with self.assertRaisesRegex(SessionMarketConflict, "inventory changed"):
            engine._scan_universe(session=SESSION, strategy=strategy, run_id="causal-production-run", now=clock())

    def test_long_quarantine_receipt_is_cold_verifiable_with_durable_original(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = EvidenceFixture(root)
            bar_hash = fixture.compact_bar_batch()
            clock = MutableClock(CLOSE - timedelta(hours=1))
            assert fixture.buffer_path is not None
            with PersistentIexEventBuffer(fixture.buffer_path, symbols=FROZEN_UNIVERSE, lineage=fixture_lineage(), clock=clock) as buffer:
                original = fixture.observed_bars()[0]
                with self.assertRaises(SessionBarRevision) as caught:
                    buffer.ingest_bar(replace(original, volume=original.volume + 1), origin="rest_backfill")
            evidence = ImmutableSessionEvidence(fixture.evidence_root)
            engine = make_engine(clock, ReceiptStampedSource(clock), evidence)
            session = SimpleNamespace(session_date=date.fromisoformat(SESSION_DATE), checksum=CALENDAR_SHA256)
            hashes = []
            for _ in range(MAX_REFERENCES_PER_RECEIPT + 3):
                _, digest = engine._record_bar_revision_no_trade(
                    session=session, run_id=RUN_ID, symbol="SPY",
                    requested_at=clock(), decision_at=clock(), error=caught.exception,
                )
                hashes.append(digest)
                clock.advance(timedelta(seconds=1))
            self.assertEqual(1, len(set(hashes)))
            self.assertEqual(1, len(engine._causal_evidence_ledger.rows))
            references = evidence.references(hashes)
            self.assertEqual(1, len(references))
            writer = fixture.write_evidence

            def write_with_quarantine(kind, payload):
                if kind == "session_receipt":
                    payload = {
                        **payload,
                        "evidence_sha256s": (*payload["evidence_sha256s"], hashes[0]),
                        "evidence_references": (*payload["evidence_references"], *references),
                    }
                return writer(kind, payload)

            with patch.object(fixture, "write_evidence", side_effect=write_with_quarantine):
                expected = fixture.write_terminal_receipt(bar_batch_sha256=bar_hash)
            verified = verify_promotion_session_evidence(root)
            self.assertTrue(verified.complete, verified.violation_reasons)
            self.assertEqual((expected,), tuple(item.sha256 for item in verified.receipts))

    def test_first_quarantine_identity_cannot_change_under_cached_decision(self):
        clock = MutableClock(SESSION.open_utc + timedelta(minutes=32, seconds=2))
        engine = make_engine(clock, ReceiptStampedSource(clock), CapturingEvidence())
        arguments = dict(session=SESSION, run_id="causal-production-run", symbol="SPY", requested_at=clock(), decision_at=clock())
        first = durable_revision("SPY", clock())
        engine._record_bar_revision_no_trade(**arguments, error=first)
        changed = durable_revision("SPY", clock() + timedelta(seconds=1))
        with self.assertRaisesRegex(SessionMarketConflict, "quarantine changed"):
            engine._record_bar_revision_no_trade(**arguments, error=changed)
        self.assertEqual(1, len(engine.evidence.rows))


if __name__ == "__main__":
    unittest.main()
