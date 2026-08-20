from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.brain import BrainStore, load_brain_snapshot
from alpaca_bot.dashboard import render_brain_page


UTC = timezone.utc


class BrainTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.state_root = Path(self.temporary.name)
        self.store = BrainStore(
            self.state_root / "brain",
            now=lambda: datetime(2026, 8, 4, 20, 0, tzinfo=UTC),
        )

    def test_program_history_seeds_content_addressed_machine_truth_and_wiki(self) -> None:
        counts = self.store.seed_program_history()
        repeated = self.store.seed_program_history()

        self.assertEqual(
            {"failure_ledger": 19, "lessons": 8, "strategy_performance": 2},
            counts,
        )
        self.assertEqual(counts, repeated)
        self.assertEqual(
            19, len(tuple((self.state_root / "brain" / "failure_ledger").glob("*.json")))
        )
        self.assertEqual(
            8, len(tuple((self.state_root / "brain" / "lessons").glob("*.json")))
        )
        self.assertEqual(
            2,
            len(
                tuple(
                    (self.state_root / "brain" / "strategy_performance").glob(
                        "*.json"
                    )
                )
            ),
        )
        snapshot = load_brain_snapshot(self.state_root)
        self.assertEqual("VERIFIED", snapshot.status)
        self.assertIn("IGNORED_AMENDMENT_ARTIFACT_TRAP", snapshot.wiki_markdown)
        self.assertIn("DECISION_DATA_MISSING_AT_EXPIRY", snapshot.wiki_markdown)
        self.assertIn("IWM_SIGNED_BUY_CANDIDATE_LOST_20260806", snapshot.wiki_markdown)
        self.assertIn("SYMBOL_EXPIRY_TERMINALIZED_SESSION_20260806", snapshot.wiki_markdown)
        self.assertIn("SILENT_EXECUTOR_STACK_EXCEPTION_20260806", snapshot.wiki_markdown)
        self.assertIn(
            "DIA_IEX_SPARSITY_STRANDED_LEARNING_LOOP_20260818",
            snapshot.wiki_markdown,
        )
        failure_records = [
            json.loads(path.read_text(encoding="utf-8"))
            for path in (self.state_root / "brain" / "failure_ledger").glob(
                "*.json"
            )
        ]
        for record in failure_records:
            self.assertTrue(
                {
                    "reason_code",
                    "first_seen",
                    "last_seen",
                    "occurrence_count",
                    "root_cause",
                    "fix",
                    "fix_reference",
                    "current_status",
                    "source_document_sha256s",
                }
                <= set(record["payload"])
            )
        phase9_ids = {
            "IWM_SIGNED_BUY_CANDIDATE_LOST_20260806",
            "SYMBOL_EXPIRY_TERMINALIZED_SESSION_20260806",
            "SILENT_EXECUTOR_STACK_EXCEPTION_20260806",
        }
        phase9_records = {
            record["stable_id"]: record
            for record in failure_records
            if record["stable_id"] in phase9_ids
        }
        self.assertEqual(phase9_ids, set(phase9_records))
        for record in phase9_records.values():
            self.assertEqual(
                ["docs/codex/PHASE_9_SESSION_RESILIENCE.md"],
                record["source_evidence_links"],
            )
            self.assertIn(
                "docs/codex/PHASE_9_SESSION_RESILIENCE.md",
                record["payload"]["source_document_sha256s"],
            )
        phase11_path = (
            self.state_root
            / "brain"
            / "failure_ledger"
            / "e12e5251e4f241fb23112a0773f3a357fb447b349a7d8ad5b15641ad3402994c.json"
        )
        self.assertEqual(1464, phase11_path.stat().st_size)
        phase11_record = json.loads(phase11_path.read_text(encoding="utf-8"))
        self.assertEqual(
            "CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED",
            phase11_record["payload"]["reason_code"],
        )
        self.assertEqual(
            "UNKNOWN_REPEATED_NIGHTLY",
            phase11_record["payload"]["occurrence_count"],
        )
        self.assertEqual("MITIGATED", phase11_record["payload"]["current_status"])
        self.assertEqual(
            [
                "docs/codex/PHASE_11_R22_LEARNING_COHORT_MINIMUM.md",
                "docs/codex/reports/PHASE_11_REPORT.md",
            ],
            phase11_record["source_evidence_links"],
        )
        self.assertEqual(
            {
                "docs/codex/PHASE_11_R22_LEARNING_COHORT_MINIMUM.md": "216fdf6c9a987ea4ff276d68c143c93269d613189da8722c55867b644f759d9d",
                "docs/codex/reports/PHASE_11_REPORT.md": "100a604b79c5ef9d357e5aeca1b647c49decd9aaaefffb6c6b99a7471c06380c",
            },
            phase11_record["payload"]["source_document_sha256s"],
        )
        performance_records = [
            json.loads(path.read_text(encoding="utf-8"))
            for path in (self.state_root / "brain" / "strategy_performance").glob(
                "*.json"
            )
        ]
        for record in performance_records:
            self.assertTrue(
                {
                    "strategy_id",
                    "strategy_artifact_sha256",
                    "symbol",
                    "rolling_wins",
                    "rolling_losses",
                    "expectancy_bps",
                    "maximum_drawdown_bps",
                    "regime_notes",
                    "promotion_demotion_history",
                }
                <= set(record["payload"])
            )
        all_bytes = b"".join(
            path.read_bytes()
            for path in (self.state_root / "brain").rglob("*.json")
        ).lower()
        for forbidden in (b"api_key", b"account_id", b"provider_payload"):
            self.assertNotIn(forbidden, all_bytes)

    def test_session_and_campaign_hooks_append_numeric_hash_only_memory(self) -> None:
        self.store.seed_program_history()
        session_sha = self.store.record_session_end(
            {
                "session_id": "session_20260804",
                "session_date": "2026-08-04",
                "status": "COMPLETED",
                "reason_code": "NO_QUALIFYING_CANDIDATE",
                "orders_submitted": 0,
                "owned_entry_count": 0,
                "owned_exit_count": 0,
                "receipt_sha256": "a" * 64,
                "completed_at_utc": "2026-08-04T20:01:00Z",
                "raw_social_text": "must never be copied",
            }
        )
        campaign_sha = self.store.record_campaign_end(
            {
                "phase": "weekly",
                "scheduled_for_utc": "2026-08-04T23:00:00Z",
                "status": "CAMPAIGN_COMPLETED",
                "reason_code": "WEEKLY_EVOLUTION_COMPLETED",
                "campaign_sha256": "b" * 64,
                "holdout_access_state": "COMPLETED",
                "champion_genome_id": "champion_1",
                "winner_strategy_artifact_sha256": "c" * 64,
                "winner_shadow_registration": "LIVE_SHADOW",
                "receipt_sha256": "d" * 64,
                "provider_payload": {"hostile": True},
            }
        )
        governance_sha = self.store.record_governance_transition(
            {
                "proposal_sha256": "e" * 64,
                "policy_content_sha256": "f" * 64,
                "artifact_id": "challenger_1",
                "artifact_sha256": "1" * 64,
                "prior_stage": "LIVE_SHADOW",
                "resulting_stage": "TINY_PAPER_CANARY",
                "outcome": "ADVANCED",
                "reason_codes": ["ALL_GATES_PASSED"],
                "governance_receipt_sha256": "2" * 64,
                "source_report_sha256s": ["3" * 64],
                "gate_report_sha256s": {"data_quality": "4" * 64},
                "raw_social_text": "must never be copied",
            }
        )

        self.assertEqual(64, len(session_sha))
        self.assertEqual(64, len(campaign_sha))
        self.assertEqual(64, len(governance_sha))
        snapshot = load_brain_snapshot(self.state_root)
        self.assertEqual(5, snapshot.performance_count)
        record = json.loads(
            (
                self.state_root
                / "brain"
                / "strategy_performance"
                / f"{session_sha}.json"
            ).read_text(encoding="utf-8")
        )
        self.assertNotIn("raw_social_text", record["payload"])

    def test_tampered_machine_truth_fails_closed(self) -> None:
        self.store.seed_program_history()
        target = next((self.state_root / "brain" / "lessons").glob("*.json"))
        target.write_bytes(target.read_bytes() + b" ")

        snapshot = load_brain_snapshot(self.state_root)

        self.assertEqual("INVALID_FAIL_CLOSED", snapshot.status)
        self.assertEqual(0, snapshot.lesson_count)

    def test_brain_page_escapes_wiki_content(self) -> None:
        page = render_brain_page(
            {
                "brain": {
                    "status": "VERIFIED",
                    "failure_count": 19,
                    "performance_count": 2,
                    "lesson_count": 8,
                    "wiki_markdown": "# Brain\n<script>alert(1)</script>",
                }
            }
        ).decode("utf-8")

        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", page)
        self.assertNotIn("<script>alert(1)</script>", page)
        self.assertIn("href='/'", page)


if __name__ == "__main__":
    unittest.main()
