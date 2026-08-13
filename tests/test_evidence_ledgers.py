from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.evidence_ledgers import (
    EvidenceLedgerError,
    EvidenceLedgerKind,
    ImmutableEvidenceLedger,
)


UTC = timezone.utc
NOW = datetime(2026, 8, 13, 20, 30, tzinfo=UTC)
HASH = "a" * 64


class EvidenceLedgerTests(unittest.TestCase):
    def test_causal_and_delayed_ledgers_cannot_mix_time_authority(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            causal = ImmutableEvidenceLedger(root, EvidenceLedgerKind.CAUSAL_IEX)
            published = causal.append(
                record_type="shadow_decision",
                recorded_at_utc=NOW,
                material={
                    "feed": "iex",
                    "decision_at_utc": "2026-08-13T20:29:00Z",
                    "latest_available_at_utc": "2026-08-13T20:28:59Z",
                    "causal_at_decision": True,
                },
                lineage_sha256s=(HASH,),
            )
            self.assertEqual(published.record_sha256, published.path.stem)
            delayed = ImmutableEvidenceLedger(root, EvidenceLedgerKind.DELAYED_SIP)
            delayed_record = delayed.append(
                record_type="after_close_exam",
                recorded_at_utc=NOW,
                material={
                    "feed": "sip",
                    "retrieved_at_utc": "2026-08-13T20:30:00Z",
                    "official_close_utc": "2026-08-13T20:00:00Z",
                    "retroactive_decision_authority": False,
                    "purpose": "RETROSPECTIVE_EVALUATION",
                    "evaluates_causal_record_sha256": published.record_sha256,
                },
                lineage_sha256s=(published.record_sha256,),
            )
            self.assertNotEqual(published.path.parent, delayed_record.path.parent)

    def test_delayed_sip_inside_fifteen_minutes_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            ledger = ImmutableEvidenceLedger(
                Path(directory), EvidenceLedgerKind.DELAYED_SIP
            )
            with self.assertRaisesRegex(EvidenceLedgerError, "inside the delayed-data"):
                ledger.append(
                    record_type="after_close_exam",
                    recorded_at_utc=NOW,
                    material={
                        "feed": "sip",
                        "retrieved_at_utc": "2026-08-13T20:14:59Z",
                        "official_close_utc": "2026-08-13T20:00:00Z",
                        "retroactive_decision_authority": False,
                        "purpose": "RETROSPECTIVE_EVALUATION",
                        "evaluates_causal_record_sha256": HASH,
                    },
                    lineage_sha256s=(HASH,),
                )

    def test_paper_operations_are_never_alpha_labels(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            ledger = ImmutableEvidenceLedger(
                Path(directory), EvidenceLedgerKind.PAPER_OPERATIONS
            )
            with self.assertRaisesRegex(EvidenceLedgerError, "alpha label"):
                ledger.append(
                    record_type="paper_fill",
                    recorded_at_utc=NOW,
                    material={"paper_only": True, "alpha_label": True},
                    lineage_sha256s=(),
                )

    def test_content_address_is_idempotent_and_conflict_protected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            ledger = ImmutableEvidenceLedger(
                Path(directory), EvidenceLedgerKind.CAUSAL_IEX
            )
            kwargs = {
                "record_type": "shadow_decision",
                "recorded_at_utc": NOW,
                "material": {
                    "feed": "iex",
                    "decision_at_utc": "2026-08-13T20:29:00Z",
                    "latest_available_at_utc": "2026-08-13T20:28:59Z",
                    "causal_at_decision": True,
                },
                "lineage_sha256s": (HASH,),
            }
            first = ledger.append(**kwargs)
            second = ledger.append(**kwargs)
            self.assertEqual(first.record_sha256, second.record_sha256)
            first.path.write_text("{}\n", encoding="utf-8")
            with self.assertRaises(EvidenceLedgerError):
                ledger.append(**kwargs)


if __name__ == "__main__":
    unittest.main()
