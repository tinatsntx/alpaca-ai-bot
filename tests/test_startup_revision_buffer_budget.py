from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from alpaca_bot.data import MarketBar, canonical_sha256
from alpaca_bot.session_market_stream import (
    BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION,
    BarEvidenceHeadV3,
    PersistentIexEventBuffer,
    SessionBarRevision,
    SessionMarketConflict,
)
from tests.test_session_market_stream import LINEAGE, make_bar


RUN_ID = "revision-budget-run"


def _seed_head(
    buffer: PersistentIexEventBuffer,
) -> tuple[MarketBar, BarEvidenceHeadV3]:
    bar = make_bar(0)
    buffer.ingest_bar(bar)
    plan = buffer.plan_bar_evidence_delta_v3(
        run_id=RUN_ID,
        symbol="SPY",
        prior_head=None,
        bars=(bar,),
    )
    source = {
        "source_kind": "OBSERVED",
        "event_id": bar.event_id,
        "record_sha256": bar.checksum,
    }
    empty_lineage = canonical_sha256(
        {
            "schema_version": BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION,
            "revision": 0,
            "source_count": 0,
        }
    )
    lineage_material: dict[str, object] = {
        "schema_version": BAR_EVIDENCE_REVISION_LINEAGE_SCHEMA_VERSION,
        "previous_lineage_sha256": empty_lineage,
        "previous_bar_batch_sha256": None,
        "run_id": RUN_ID,
        "session_date": LINEAGE.session_date.isoformat(),
        "session_checksum": LINEAGE.session_checksum,
        "calendar_sha256": "d" * 64,
        "specification_sha256": LINEAGE.specification_sha256,
        "manifest_byte_sha256": LINEAGE.manifest_byte_sha256,
        "risk_policy_sha256": LINEAGE.risk_policy_sha256,
        "strategy_id": LINEAGE.strategy_id,
        "strategy_version": "1.0.0",
        "model_id": LINEAGE.model_id,
        "symbol": "SPY",
        "feed": "iex",
        "buffer_relative_path": "buffers/session.sqlite3",
        "revision": 1,
        "base_bar_count": 0,
        "replacements": (),
        "appended_sources": (source,),
        "result_bar_count": 1,
    }
    head = buffer.compare_and_swap_bar_evidence_head_v3(
        run_id=RUN_ID,
        symbol="SPY",
        expected_revision=0,
        expected_head_sha256=None,
        head_sha256="a" * 64,
        state_lineage_sha256=canonical_sha256(lineage_material),
        observed_rowid_cursor=plan.observed_rowid_cursor,
        replacements=(),
        appended_sources=(source,),
        observed_bar_count=1,
        imputed_bar_count=0,
        maximum_consecutive_imputed_bars=0,
        lineage_material=lineage_material,
    )
    return bar, head


class RevisionFenceBudgetTests(unittest.TestCase):
    def test_unchanged_plan_keeps_two_statement_and_vm_step_budget(self) -> None:
        with (
            TemporaryDirectory() as temporary,
            PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
            ) as buffer,
        ):
            bar, head = _seed_head(buffer)
            statements = 0
            vm_steps = 0

            def trace(statement: str) -> None:
                nonlocal statements
                if statement.lstrip().upper().startswith("SELECT"):
                    statements += 1

            def progress() -> int:
                nonlocal vm_steps
                vm_steps += 1
                return 0

            buffer._connection.set_trace_callback(trace)
            buffer._connection.set_progress_handler(progress, 1)
            try:
                plan = buffer.plan_bar_evidence_delta_v3(
                    run_id=RUN_ID,
                    symbol="SPY",
                    prior_head=head,
                    bars=(bar,),
                )
            finally:
                buffer._connection.set_progress_handler(None, 0)
                buffer._connection.set_trace_callback(None)

            self.assertTrue(plan.unchanged)
            self.assertLessEqual(statements, 2)
            self.assertLessEqual(vm_steps, 256)

    def test_other_connection_quarantine_blocks_unchanged_plan(self) -> None:
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "session.sqlite3"
            with (
                PersistentIexEventBuffer(
                    path,
                    symbols=("SPY",),
                    lineage=LINEAGE,
                ) as first,
                PersistentIexEventBuffer(
                    path,
                    symbols=("SPY",),
                    lineage=LINEAGE,
                ) as second,
            ):
                bar, head = _seed_head(first)
                with self.assertRaises(SessionBarRevision):
                    second.ingest_bar(
                        replace(
                            bar,
                            event_id="rest-revision",
                            volume=bar.volume + Decimal("1"),
                        ),
                        origin="rest_backfill",
                    )

                with self.assertRaises(SessionBarRevision):
                    first.plan_bar_evidence_delta_v3(
                        run_id=RUN_ID,
                        symbol="SPY",
                        prior_head=head,
                        bars=(bar,),
                    )
                self.assertEqual(
                    head,
                    first.load_bar_evidence_head_v3(
                        run_id=RUN_ID,
                        symbol="SPY",
                    ),
                )
                self.assertEqual(
                    (bar,),
                    first.bars("SPY", as_of_utc=bar.available_at),
                )

    def test_inventory_corruption_blocks_unchanged_plan(self) -> None:
        with (
            TemporaryDirectory() as temporary,
            PersistentIexEventBuffer(
                Path(temporary) / "session.sqlite3",
                symbols=("SPY",),
                lineage=LINEAGE,
            ) as buffer,
        ):
            bar, head = _seed_head(buffer)
            with buffer._connection:
                buffer._connection.execute(
                    "INSERT INTO counters(name,value) VALUES(?,?)",
                    ("quarantined_symbol_count", 1),
                )

            with self.assertRaisesRegex(
                SessionMarketConflict,
                "quarantine inventory differs",
            ):
                buffer.plan_bar_evidence_delta_v3(
                    run_id=RUN_ID,
                    symbol="SPY",
                    prior_head=head,
                    bars=(bar,),
                )
            self.assertEqual(
                head,
                buffer.load_bar_evidence_head_v3(
                    run_id=RUN_ID,
                    symbol="SPY",
                ),
            )


if __name__ == "__main__":
    unittest.main()
