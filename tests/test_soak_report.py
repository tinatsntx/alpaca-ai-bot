from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from alpaca_bot.data import canonical_json
from alpaca_bot.production_session_market_data import (
    HYBRID_MODE,
    HybridMarketDataHealthEvidence,
    StreamSymbolFreshnessEvidence,
)
from tools.soak_report import build_soak_report, write_soak_report


UTC = timezone.utc


class SoakReportTests(unittest.TestCase):
    def _scheduler(self, root: Path) -> None:
        connection = sqlite3.connect(root / "scheduler.sqlite3")
        try:
            connection.executescript(
                """
                CREATE TABLE scheduler_leases (
                    lane TEXT PRIMARY KEY,
                    owner TEXT NOT NULL,
                    invocation_token TEXT NOT NULL,
                    expires_at_utc TEXT NOT NULL,
                    heartbeat_at_utc TEXT NOT NULL
                );
                CREATE TABLE scheduler_jobs (
                    job_id TEXT PRIMARY KEY,
                    job_name TEXT NOT NULL,
                    lane TEXT NOT NULL,
                    scheduled_for_utc TEXT NOT NULL,
                    status TEXT NOT NULL,
                    started_at_utc TEXT NOT NULL,
                    finished_at_utc TEXT,
                    result_json TEXT NOT NULL
                );
                """
            )
            connection.execute(
                "INSERT INTO scheduler_leases VALUES (?,?,?,?,?)",
                (
                    "executor",
                    "fixture-owner",
                    "fixture-token",
                    "2026-07-27T14:20:00+00:00",
                    "2026-07-27T14:10:00+00:00",
                ),
            )
            connection.execute(
                "INSERT INTO scheduler_jobs VALUES (?,?,?,?,?,?,?,?)",
                (
                    "job-watchdog",
                    "autonomy_watchdog_r3_ready",
                    "executor",
                    "2026-07-27T14:00:00+00:00",
                    "completed",
                    "2026-07-27T14:00:00+00:00",
                    "2026-07-27T14:01:00+00:00",
                    json.dumps(
                        {
                            "result": {
                                "reason_code": "FENCED_SESSION_WORKER_ALREADY_ACTIVE"
                            }
                        }
                    ),
                ),
            )
            connection.commit()
        finally:
            connection.close()

    def _receipt(self, root: Path) -> None:
        document = {
            "schema_version": "autonomous_paper_session_evidence_v1",
            "kind": "session_receipt",
            "payload": {
                "run_id": "fixture-run",
                "session_date": "2026-07-27",
                "recorded_at_utc": "2026-07-27T20:01:00Z",
                "status": "NO_TRADE",
                "reason_codes": ["NO_CANDIDATE"],
                "broker_mutations": 0,
            },
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        }
        raw = canonical_json(document).encode("utf-8") + b"\n"
        digest = hashlib.sha256(raw).hexdigest()
        target = (
            root
            / "autonomy"
            / "session_evidence"
            / "session_receipt"
            / digest[:2]
            / f"{digest}.json"
        )
        target.parent.mkdir(parents=True)
        target.write_bytes(raw)

    def _health(self, root: Path) -> None:
        health = HybridMarketDataHealthEvidence(
            observed_at_utc=datetime(2026, 7, 27, 14, 5, tzinfo=UTC),
            mode=HYBRID_MODE,
            decision_authority="FIXED_ORIGIN_IEX_REST",
            quote_authority="FIXED_ORIGIN_IEX_REST",
            startup_bound=False,
            session_date=None,
            binding_sha256=None,
            specification_sha256="a" * 64,
            manifest_byte_sha256="b" * 64,
            risk_policy_sha256=None,
            strategy_id="ORB_30M_EXPIRY_5M_V1",
            model_id="STRATEGY_V1_FIXED",
            stream_status="STARTING",
            stream_ready=False,
            connection_evidence_level="SDK_ATTEMPT_ONLY",
            per_symbol_freshness=(
                StreamSymbolFreshnessEvidence(
                    symbol="SPY",
                    bar_last_received_at_utc=None,
                    quote_last_received_at_utc=None,
                    bar_fresh=False,
                    quote_fresh=False,
                ),
            ),
            open_bar_gap_ids=(),
            degraded=True,
            degraded_reason="STREAM_NOT_READY_REST_FALLBACK",
            last_error_code=None,
            supervisor_health_sha256=None,
        )
        target = root / "session_market_data" / "latest_health.json"
        target.parent.mkdir(parents=True)
        target.write_text(
            canonical_json(
                {"health": asdict(health), "health_sha256": health.checksum}
            )
            + "\n",
            encoding="utf-8",
        )

    def test_assembles_evidence_without_closing_backlog(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self._scheduler(root)
            self._receipt(root)
            self._health(root)

            report = build_soak_report(root)
            output = write_soak_report(report, root / "report.json")

            self.assertEqual(
                "EVIDENCE_PENDING_OPERATOR_RUN", report["provenance"]
            )
            self.assertFalse(report["backlog_items"]["3"]["satisfied"])
            self.assertFalse(report["backlog_items"]["4"]["satisfied"])
            self.assertTrue(report["worker_leases"][0]["renewal_observed"])
            self.assertEqual(
                "STAND_DOWN", report["watchdog_decisions"][0]["decision"]
            )
            self.assertEqual(
                "NO_TRADE", report["session_receipts"][0]["terminal_status"]
            )
            self.assertEqual(
                1,
                len(
                    report["hybrid_stream_health"][
                        "rest_fallback_intervals"
                    ]
                ),
            )
            self.assertTrue(output.exists())

    def test_absent_runtime_evidence_stays_explicit(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            report = build_soak_report(Path(temporary))

        self.assertEqual([], report["worker_leases"])
        self.assertIn("SCHEDULER_DATABASE_ABSENT", report["evidence_issues"])
        self.assertIn("SESSION_RECEIPTS_ABSENT", report["evidence_issues"])
        self.assertIn("HYBRID_HEALTH_EVIDENCE_ABSENT", report["evidence_issues"])


if __name__ == "__main__":
    unittest.main()
