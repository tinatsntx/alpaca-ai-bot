from __future__ import annotations

from contextlib import closing
from dataclasses import replace
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from alpaca_bot.data import canonical_json, canonical_sha256
from alpaca_bot.session_evidence_integrity import verify_promotion_session_evidence
from alpaca_bot.session_market_stream import (
    PersistentIexEventBuffer, SessionBarRevision, SessionMarketConflict, SessionMarketLineage,
)
from tests.test_session_evidence_integrity import (
    CALENDAR_SHA256, CLOSE, EvidenceFixture, MANIFEST_SHA256, RISK_POLICY_SHA256,
    SESSION_DATE, SPECIFICATION_SHA256,
)


def fixture_lineage() -> SessionMarketLineage:
    return SessionMarketLineage(
        session_date=date.fromisoformat(SESSION_DATE), session_checksum=CALENDAR_SHA256,
        specification_sha256=SPECIFICATION_SHA256, manifest_byte_sha256=MANIFEST_SHA256,
        risk_policy_sha256=RISK_POLICY_SHA256, strategy_id="ORB_30M_EXPIRY_5M_V1",
        model_id="CONTEXT_GATED_ORB_FROZEN_V1",
    )


def quarantine(fixture: EvidenceFixture) -> None:
    assert fixture.buffer_path is not None
    with PersistentIexEventBuffer(
        fixture.buffer_path, symbols=("SPY", "QQQ", "IWM", "DIA"),
        lineage=fixture_lineage(), clock=lambda: CLOSE,
    ) as buffer:
        original = fixture.observed_bars()[0]
        try:
            buffer.ingest_bar(replace(original, volume=Decimal("1001")), origin="rest_backfill")
        except SessionBarRevision:
            return
        raise AssertionError("fixture revision did not quarantine")


class StartupRevisionEvidenceTests(unittest.TestCase):
    def test_current_and_historical_buffer_receipts_remain_verifiable(self):
        for schema in ("iex-session-event-buffer-v3", "iex-session-event-buffer-v2"):
            with self.subTest(schema=schema), TemporaryDirectory() as temporary:
                root = Path(temporary)
                fixture = EvidenceFixture(root)
                expected = fixture.write_terminal_receipt()
                assert fixture.buffer_path is not None
                if schema.endswith("v2"):
                    with closing(sqlite3.connect(fixture.buffer_path)) as connection, connection:
                        connection.execute("UPDATE buffer_scope SET schema_version=?", (schema,))
                        connection.execute("DROP TABLE bar_revision_quarantines_v1")
                else:
                    quarantine(fixture)
                result = verify_promotion_session_evidence(root)
                self.assertTrue(result.complete, result.violation_reasons)
                self.assertEqual((expected,), tuple(item.sha256 for item in result.receipts))
                if schema.endswith("v2"):
                    original_bytes = fixture.buffer_path.read_bytes()
                    with self.assertRaises(SessionMarketConflict):
                        PersistentIexEventBuffer(fixture.buffer_path, symbols=("SPY", "QQQ", "IWM", "DIA"), lineage=fixture_lineage())
                    self.assertEqual(original_bytes, fixture.buffer_path.read_bytes())

    def test_quarantine_database_corruption_invalidates_receipt(self):
        for mutation in (
            "UPDATE buffer_scope SET schema_version='iex-session-event-buffer-v999'",
            "DROP TABLE bar_revision_quarantines_v1",
            "DELETE FROM bar_revision_quarantines_v1",
            "UPDATE bar_revision_quarantines_v1 SET evidence_sha256='bad'",
            "UPDATE bar_revision_quarantines_v1 SET evidence_json='{}'",
            "UPDATE bar_revision_quarantines_v1 SET evidence_json=' ' || evidence_json",
            "UPDATE bar_revision_quarantines_v1 SET evidence_json=json_set(evidence_json,'$.schema_version','iex-bar-revision-quarantine-v1') || char(10)",
            "UPDATE counters SET value=1.5 WHERE name='quarantined_symbol_count'",
            "UPDATE bars SET origin='rest_bootstrap' WHERE event_id='observed_0'",
            "UPDATE bars SET record_sha256='bad' WHERE event_id='observed_0'",
        ):
            with self.subTest(mutation=mutation), TemporaryDirectory() as temporary:
                root = Path(temporary)
                fixture = EvidenceFixture(root)
                fixture.write_terminal_receipt()
                quarantine(fixture)
                assert fixture.buffer_path is not None
                with closing(sqlite3.connect(fixture.buffer_path)) as connection, connection:
                    connection.execute(mutation)
                result = verify_promotion_session_evidence(root)
                self.assertFalse(result.complete)
                self.assertEqual((), result.receipts)
                self.assertGreater(result.integrity_violations, 0)

    def test_self_consistent_but_unbound_quarantine_is_rejected(self):
        for key, value in (
            ("symbol", "ZZZ"), ("lineage_sha256", "a" * 64),
            ("original_record_sha256", "b" * 64), ("original_origin", "rest_bootstrap"),
            ("start_at_utc", "2026-08-23T13:30:00+00:00"),
            ("changed_fields", ["volume", "close"]),
            ("raw_response", "provider-private-data"),
        ):
            with self.subTest(key=key), TemporaryDirectory() as temporary:
                root = Path(temporary)
                fixture = EvidenceFixture(root)
                fixture.write_terminal_receipt()
                quarantine(fixture)
                assert fixture.buffer_path is not None
                with closing(sqlite3.connect(fixture.buffer_path)) as connection, connection:
                    raw = connection.execute("SELECT evidence_json FROM bar_revision_quarantines_v1").fetchone()[0]
                    material = {**json.loads(raw), key: value}
                    connection.execute(
                        "UPDATE bar_revision_quarantines_v1 SET symbol=?,evidence_json=?,evidence_sha256=?",
                        (material["symbol"], canonical_json(material), canonical_sha256(material)),
                    )
                result = verify_promotion_session_evidence(root)
                self.assertFalse(result.complete)
                self.assertEqual((), result.receipts)
                self.assertNotIn("provider-private-data", str(result))


if __name__ == "__main__":
    unittest.main()
