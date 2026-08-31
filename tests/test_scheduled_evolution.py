from __future__ import annotations

import ast
from contextlib import closing
from contextlib import redirect_stdout
from datetime import UTC, date, datetime
import json
from pathlib import Path
import sqlite3
from io import StringIO
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot import research_worker, status_monitor
from alpaca_bot.dashboard import DashboardState
from alpaca_bot.evolution import scheduled
from alpaca_bot.evolution.scheduled import (
    HoldoutAccessLedger,
    run_scheduled_evolution,
)
from tests.test_evolution_real_data import _capture_session


NIGHTLY_AT = datetime(2026, 7, 20, 23, 0, tzinfo=UTC)
WEEKLY_AT = datetime(2026, 7, 19, 23, 30, tzinfo=UTC)
REGULAR_HOURS = datetime(2026, 7, 20, 15, 0, tzinfo=UTC)
SMALL_LIMITS = {
    "nightly": {
        "generations": 1,
        "population_size": 3,
        "survivor_count": 1,
        "world_count": 2,
        "workers": 1,
    },
    "weekly": {
        "generations": 1,
        "population_size": 3,
        "survivor_count": 1,
        "world_count": 2,
        "workers": 1,
    },
}


class ScheduledEvolutionTests(unittest.TestCase):
    def test_nightly_campaign_remains_bounded_after_two_gib_upgrade(self) -> None:
        nightly = scheduled._CAMPAIGN_LIMITS["nightly"]
        self.assertEqual(1, nightly["world_count"])
        self.assertEqual(1, nightly["workers"])
        self.assertEqual(2, nightly["generations"])

    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        cls.state_root = Path(cls.temporary.name)
        cls.fixture_root = cls.state_root / "research" / "fixtures"
        cls.fixture_root.mkdir(parents=True)
        for day in range(1, 11):
            for symbol in ("DIA", "IWM", "QQQ", "SPY"):
                _capture_session(
                    cls.fixture_root,
                    date(2026, 7, day),
                    symbol,
                )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def test_nightly_uses_verified_real_train_validation_and_never_holdout(
        self,
    ) -> None:
        with (
            patch.object(scheduled, "_CAMPAIGN_LIMITS", SMALL_LIMITS),
            patch.object(
                scheduled,
                "finalize_champion_holdout",
                side_effect=AssertionError("nightly cannot touch holdout"),
            ),
        ):
            result = run_scheduled_evolution(
                state_root=self.state_root,
                phase="nightly",
                scheduled_for_utc=NIGHTLY_AT,
            )

        self.assertEqual("CAMPAIGN_COMPLETED", result["status"])
        self.assertEqual(
            "VERIFIED_HISTORICAL_IEX_RECONSTRUCTION",
            result["source_mode"],
        )
        self.assertEqual("FORBIDDEN_NIGHTLY", result["holdout_access_state"])
        self.assertFalse(result["holdout_access"])
        self.assertFalse(result["selection_uses_holdout"])
        self.assertEqual(
            "SEALED_MACHINE_GATE_POLICY", result["winner_promotion_authority"]
        )
        self.assertEqual(
            "SEALED_MACHINE_EVIDENCE_CONFIGURED",
            result["adaptive_authority"],
        )
        self.assertFalse(result["automatic_promotion"])
        self.assertEqual(0, result["broker_clients_constructed"])
        self.assertEqual(0, result["orders_submitted"])
        self.assertEqual(0, result["network_calls"])
        latest = json.loads(
            (self.state_root / "evolution" / "latest.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(result["receipt_sha256"], latest["receipt_sha256"])

    def test_incomplete_night_uses_only_prior_complete_library_blocks(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixtures = root / "research" / "fixtures"
            fixtures.mkdir(parents=True)
            for day in range(1, 11):
                for symbol in ("DIA", "IWM", "QQQ"):
                    _capture_session(fixtures, date(2026, 7, day), symbol)
            for symbol in ("QQQ", "IWM"):
                _capture_session(fixtures, date(2026, 7, 11), symbol)

            with patch.object(scheduled, "_CAMPAIGN_LIMITS", SMALL_LIMITS):
                standard = run_scheduled_evolution(
                    state_root=root,
                    phase="nightly",
                    scheduled_for_utc=WEEKLY_AT,
                )
                result = run_scheduled_evolution(
                    state_root=root,
                    phase="nightly",
                    scheduled_for_utc=NIGHTLY_AT,
                    source_basis=scheduled.LIBRARY_ONLY_SOURCE_BASIS,
                    missing_symbols=("SPY", "DIA"),
                    capture_evidence_sha256="a" * 64,
                )

        self.assertEqual("CAMPAIGN_COMPLETED", standard["status"])
        self.assertEqual(
            "NIGHTLY_EVOLUTION_COMPLETED",
            standard["reason_code"],
        )
        self.assertEqual(30, standard["library_fixture_count"])
        self.assertEqual("CAMPAIGN_COMPLETED", result["status"])
        self.assertEqual(
            "NIGHTLY_LIBRARY_ONLY_EVOLUTION_COMPLETED",
            result["reason_code"],
        )
        self.assertEqual(
            scheduled.LIBRARY_ONLY_SOURCE_BASIS,
            result["source_basis"],
        )
        self.assertTrue(result["capture_incomplete"])
        self.assertEqual(["SPY", "DIA"], result["missing_symbols"])
        self.assertEqual("a" * 64, result["capture_evidence_sha256"])
        self.assertEqual(10, result["library_complete_session_count"])
        self.assertEqual(30, result["library_fixture_count"])
        self.assertEqual("FORBIDDEN_NIGHTLY", result["holdout_access_state"])
        self.assertFalse(result["holdout_access"])

    def test_empty_library_only_basis_skips_with_missing_symbols(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = run_scheduled_evolution(
                state_root=Path(temporary),
                phase="nightly",
                scheduled_for_utc=NIGHTLY_AT,
                source_basis=scheduled.LIBRARY_ONLY_SOURCE_BASIS,
                missing_symbols=("SPY", "DIA"),
                capture_evidence_sha256="b" * 64,
            )

        self.assertEqual("SKIPPED_SAFE", result["status"])
        self.assertEqual(
            "VERIFIED_REAL_FIXTURES_UNAVAILABLE",
            result["reason_code"],
        )
        self.assertEqual(
            scheduled.LIBRARY_ONLY_SOURCE_BASIS,
            result["source_basis"],
        )
        self.assertEqual(["SPY", "DIA"], result["missing_symbols"])

    def test_weekly_holdout_is_accessed_once_and_append_only(self) -> None:
        with patch.object(scheduled, "_CAMPAIGN_LIMITS", SMALL_LIMITS):
            first = run_scheduled_evolution(
                state_root=self.state_root,
                phase="weekly",
                scheduled_for_utc=WEEKLY_AT,
            )
            second = run_scheduled_evolution(
                state_root=self.state_root,
                phase="weekly",
                scheduled_for_utc=WEEKLY_AT,
            )

        self.assertEqual("COMPLETED", first["holdout_access_state"])
        self.assertTrue(first["holdout_access"])
        self.assertEqual(
            "BLOCKED_MISSING_DSR_PBO_ABLATION",
            first["winner_shadow_registration"],
        )
        self.assertIsNone(first["winner_strategy_artifact_sha256"])
        self.assertEqual("NONE_STAGE_1", first["winner_interpreter_authority"])
        self.assertEqual(
            "ALREADY_ACCESSED_THIS_WEEK",
            second["holdout_access_state"],
        )
        self.assertFalse(second["holdout_access"])
        ledger_path = (
            self.state_root / "evolution" / "holdout_access.sqlite3"
        )
        with HoldoutAccessLedger(ledger_path) as ledger:
            self.assertEqual(2, ledger.event_count(week_id="2026-W29"))
        with closing(sqlite3.connect(ledger_path)) as connection:
            with self.assertRaisesRegex(
                sqlite3.IntegrityError,
                "append-only",
            ):
                connection.execute(
                    """
                    UPDATE holdout_access_events
                    SET event_type = 'FORGED'
                    WHERE sequence = 1
                    """
                )
        holdout_outputs = tuple(
            (self.state_root / "evolution" / "holdout").rglob(
                "final_holdout.json"
            )
        )
        self.assertEqual(1, len(holdout_outputs))

    def test_missing_or_regular_hours_inputs_skip_without_campaign(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with patch.object(
                scheduled,
                "run_market_evolution_campaign",
                side_effect=AssertionError("campaign must not run"),
            ):
                missing = run_scheduled_evolution(
                    state_root=root,
                    phase="nightly",
                    scheduled_for_utc=NIGHTLY_AT,
                )
                regular = run_scheduled_evolution(
                    state_root=root,
                    phase="nightly",
                    scheduled_for_utc=REGULAR_HOURS,
                )
        self.assertEqual("SKIPPED_SAFE", missing["status"])
        self.assertEqual(
            "VERIFIED_REAL_FIXTURES_UNAVAILABLE",
            missing["reason_code"],
        )
        self.assertEqual("SKIPPED_SAFE", regular["status"])
        self.assertEqual(
            "REGULAR_HOURS_EVOLUTION_FORBIDDEN",
            regular["reason_code"],
        )

    def test_unexpected_campaign_failure_becomes_durable_skip(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixtures = root / "research" / "fixtures"
            fixtures.mkdir(parents=True)
            with patch.object(
                scheduled,
                "load_verified_historical_episodes",
                side_effect=RuntimeError("private provider detail"),
            ):
                result = scheduled._safe_main(
                    state_root=root,
                    phase="nightly",
                    scheduled_for_utc=NIGHTLY_AT,
                )
            self.assertEqual("SKIPPED_SAFE", result["status"])
            self.assertEqual(
                "EVOLUTION_FAILURE_SKIPPED_SAFE",
                result["reason_code"],
            )
            serialized = json.dumps(result)
            self.assertNotIn("private provider detail", serialized)
            self.assertTrue(
                (root / "evolution" / "latest.json").is_file()
            )

    def test_research_sidecar_failure_is_a_durable_nonblocking_skip(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            completed = research_worker.subprocess.CompletedProcess(
                args=("python",),
                returncode=2,
                stdout=b"",
                stderr=b"provider private detail",
            )
            with patch.object(
                research_worker.subprocess,
                "run",
                return_value=completed,
            ) as run:
                result = research_worker._run_scheduled_evolution_sidecar(
                    state_root=root,
                    workflow="nightly",
                    as_of=NIGHTLY_AT,
                )
            self.assertEqual("SKIPPED_SAFE", result["status"])
            self.assertEqual(
                "EVOLUTION_FAILURE_SKIPPED_SAFE",
                result["reason_code"],
            )
            self.assertEqual(
                "SKIPPED_SAFE",
                scheduled.load_scheduled_evolution_status(root)["status"],
            )
            self.assertNotIn("provider private detail", json.dumps(result))
            self.assertEqual(
                research_worker.EVOLUTION_TIMEOUT_SECONDS["nightly"],
                run.call_args.kwargs["timeout"],
            )

    def test_research_sidecar_accepts_only_verified_bounded_receipt(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            expected = scheduled.persist_scheduled_skip(
                state_root=root,
                phase="nightly",
                scheduled_for_utc=NIGHTLY_AT,
                reason_code="VERIFIED_REAL_FIXTURES_UNAVAILABLE",
            )
            completed = research_worker.subprocess.CompletedProcess(
                args=("python",),
                returncode=0,
                stdout=(
                    json.dumps(
                        expected,
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ),
                stderr=b"",
            )
            with patch.object(
                research_worker.subprocess,
                "run",
                return_value=completed,
            ):
                observed = (
                    research_worker._run_scheduled_evolution_sidecar(
                        state_root=root,
                        workflow="nightly",
                        as_of=NIGHTLY_AT,
                    )
                )
        self.assertEqual(expected, observed)

    def test_research_sidecar_seals_library_only_capture_basis(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            expected = scheduled.persist_scheduled_skip(
                state_root=root,
                phase="nightly",
                scheduled_for_utc=NIGHTLY_AT,
                reason_code="VERIFIED_LIBRARY_ONLY_FIXTURES_INSUFFICIENT_OR_INVALID",
                source_basis=scheduled.LIBRARY_ONLY_SOURCE_BASIS,
                missing_symbols=("SPY", "DIA"),
                capture_evidence_sha256="c" * 64,
            )
            completed = research_worker.subprocess.CompletedProcess(
                args=("python",),
                returncode=0,
                stdout=json.dumps(
                    expected,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8"),
                stderr=b"",
            )
            with patch.object(
                research_worker.subprocess,
                "run",
                return_value=completed,
            ) as run:
                observed = (
                    research_worker.run_nightly_library_evolution_fallback(
                        state_root=root,
                        as_of=NIGHTLY_AT,
                        missing_symbols=("SPY", "DIA"),
                        capture_evidence_sha256="c" * 64,
                    )
                )

        self.assertEqual(expected, observed)
        command = run.call_args.args[0]
        self.assertIn(scheduled.LIBRARY_ONLY_SOURCE_BASIS, command)
        self.assertEqual(2, command.count("--missing-symbol"))
        self.assertIn("c" * 64, command)

    def test_research_sidecar_timeout_and_disk_failure_still_return_skip(
        self,
    ) -> None:
        with (
            tempfile.TemporaryDirectory() as temporary,
            patch.object(
                research_worker.subprocess,
                "run",
                side_effect=research_worker.subprocess.TimeoutExpired(
                    cmd=("python",),
                    timeout=1,
                ),
            ),
            patch.object(
                scheduled,
                "persist_scheduled_skip",
                side_effect=OSError("private disk detail"),
            ),
        ):
            result = research_worker._run_scheduled_evolution_sidecar(
                state_root=Path(temporary),
                workflow="weekly",
                as_of=WEEKLY_AT,
            )
        self.assertEqual("SKIPPED_SAFE", result["status"])
        self.assertEqual(
            "EVOLUTION_FAILURE_RECEIPT_UNAVAILABLE",
            result["reason_code"],
        )
        self.assertNotIn("private disk detail", json.dumps(result))

    def test_research_worker_main_runs_sidecar_after_nightly_body(self) -> None:
        envelope = {
            "schema_version": 1,
            "job_id": "research-worker-test",
            "status": "completed",
            "reused": False,
            "result": {},
            "model_or_policy_mutated": False,
            "active_model_or_policy_mutated": False,
            "worker_authority": research_worker.WORKER_AUTHORITY,
            "provider_calls": 0,
            "provider_writes": 0,
            "broker_clients_created": 0,
            "orders_submitted": 0,
        }
        evolution = {
            "schema_version": "SCHEDULED_OFF_HOURS_EVOLUTION_V1",
            "phase": "nightly",
            "status": "SKIPPED_SAFE",
            "reason_code": "TEST",
            "adaptive_authority": "SEALED_MACHINE_EVIDENCE_CONFIGURED",
            "automatic_promotion": True,
            "paper_order_authority": "NONE_CONTROL_PLANE_ONLY",
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            "broker_clients_constructed": 0,
            "orders_submitted": 0,
            "network_calls": 0,
            "secret_values_included": False,
        }
        output = StringIO()
        with (
            patch.object(
                research_worker,
                "execute_nightly",
                return_value=envelope,
            ),
            patch.object(
                research_worker,
                "_run_scheduled_evolution_sidecar",
                return_value=evolution,
            ) as sidecar,
            redirect_stdout(output),
        ):
            code = research_worker.main(
                (
                    "--state-root",
                    str(self.state_root),
                    "nightly",
                    "--as-of",
                    NIGHTLY_AT.isoformat(),
                    "--fixture",
                    str(next(self.fixture_root.glob("*.replay.json"))),
                    "--dataset-id",
                    "scheduled_evolution_test_dataset",
                )
            )
        self.assertEqual(0, code)
        payload = json.loads(output.getvalue())
        self.assertEqual(evolution, payload["scheduled_evolution"])
        sidecar.assert_called_once()

    def test_status_monitor_surfaces_verified_evolution_read_only(self) -> None:
        expected = scheduled.load_scheduled_evolution_status(
            self.state_root
        )
        base = DashboardState(
            snapshot={"schema_version": 1},
            snapshot_loader=lambda: {"schema_version": 1},
        )
        with (
            patch.object(
                status_monitor,
                "build_live_state",
                return_value=base,
            ),
            patch.object(
                status_monitor,
                "analyze_clock_skew",
            ) as clock_skew,
        ):
            clock_skew.return_value.to_dict.return_value = {
                "status": "UNKNOWN"
            }
            state = status_monitor.build_status_state(self.state_root)
            observed = state.snapshot["scheduled_evolution"]
        self.assertEqual(expected, observed)
        self.assertEqual(
            "SEALED_MACHINE_EVIDENCE_CONFIGURED",
            observed["adaptive_authority"],
        )
        self.assertFalse(observed["automatic_promotion"])

    def test_scheduled_cli_persists_missing_fixture_skip(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            output = StringIO()
            with redirect_stdout(output):
                code = scheduled.main(
                    (
                        "--state-root",
                        temporary,
                        "--phase",
                        "nightly",
                        "--scheduled-for-utc",
                        NIGHTLY_AT.isoformat(),
                    )
                )
            result = json.loads(output.getvalue())
            self.assertEqual(0, code)
            self.assertEqual("SKIPPED_SAFE", result["status"])
            self.assertEqual(
                "VERIFIED_REAL_FIXTURES_UNAVAILABLE",
                result["reason_code"],
            )
            self.assertEqual(
                result["receipt_sha256"],
                scheduled.load_scheduled_evolution_status(
                    Path(temporary)
                )["receipt_sha256"],
            )

    def test_tampered_latest_evolution_status_is_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            latest = root / "evolution" / "latest.json"
            latest.parent.mkdir(parents=True)
            latest.write_text(
                json.dumps(
                    {
                        "schema_version": (
                            "SCHEDULED_OFF_HOURS_EVOLUTION_V1"
                        ),
                        "receipt_sha256": "0" * 64,
                    }
                ),
                encoding="ascii",
            )
            status = scheduled.load_scheduled_evolution_status(root)
        self.assertEqual("INVALID", status["status"])
        self.assertEqual(
            "SEALED_MACHINE_EVIDENCE_CONFIGURED",
            status["adaptive_authority"],
        )
        self.assertFalse(status["automatic_promotion"])

    def test_scheduled_module_has_no_trading_network_or_promotion_authority(
        self,
    ) -> None:
        source_path = (
            Path(__file__).resolve().parents[1]
            / "alpaca_bot"
            / "evolution"
            / "scheduled.py"
        )
        tree = ast.parse(source_path.read_text(encoding="utf-8"))
        imported: set[str] = set()
        called: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(
                    item.name.split(".", 1)[0] for item in node.names
                )
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".", 1)[0])
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    called.add(node.func.id)
                elif isinstance(node.func, ast.Attribute):
                    called.add(node.func.attr)
        self.assertFalse(
            {
                "alpaca",
                "http",
                "httpx",
                "requests",
                "socket",
                "subprocess",
                "urllib",
            }
            & imported
        )
        self.assertFalse(
            {
                "submit_order",
                "cancel_order",
                "replace_order",
                "close_position",
                "promote",
            }
            & called
        )
        source = source_path.read_text(encoding="utf-8")
        self.assertNotIn("build_demo_episodes", source)
        self.assertNotIn("paper-api", source)
        self.assertNotIn("api.alpaca.markets", source)


if __name__ == "__main__":
    unittest.main()
