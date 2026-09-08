from __future__ import annotations

from contextlib import closing
from datetime import UTC, date, datetime, timedelta
import hashlib
import gc
import json
from pathlib import Path
import signal
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch
from types import SimpleNamespace

from alpaca_bot import render_scanner_admission as admission
from alpaca_bot import render_scanner_state as scanner_state
from alpaca_bot import render_worker as worker
from alpaca_bot import dynamic_cohort_capture as capture
from alpaca_bot.autonomy import POLICY_HASH, STRATEGY_ID
from alpaca_bot.domain import canonical_json


NOW = datetime(2026, 9, 8, 13, 0, tzinfo=UTC)


def _receipt(root: Path, *, observed: datetime = NOW, **changes: object) -> None:
    material: dict[str, object] = {
        "schema_version": "render-scanner-flat-proof-v1",
        "producer_id": admission._PRODUCER,
        "policy_hash": POLICY_HASH,
        "strategy_id": STRATEGY_ID,
        "session_date": NOW.date().isoformat(),
        "status": "RECONCILED_FLAT",
        "account_sha256": hashlib.sha256(b"fixture-account").hexdigest(),
        "broker_open_orders": 0,
        "broker_positions": 0,
        "provider_access": "GET_ONLY",
        "broker_write_authority": "NONE",
        "orders_submitted": 0,
        "execution_lease_active": False,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        "observed_at_utc": observed.isoformat(),
        **changes,
    }
    digest = hashlib.sha256(canonical_json(material).encode()).hexdigest()
    document = {**material, "receipt_sha256": digest}
    path = admission._proof_path(root, NOW.date())
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(canonical_json(document) + "\n")


def _state(root: Path) -> None:
    (root / "autonomy").mkdir()
    with closing(sqlite3.connect(root / "autonomy" / "phase_work.sqlite3")) as db:
        db.executescript("""
        CREATE TABLE autonomy_phase_receipts_v1(sequence INTEGER,receipt_sha256 TEXT,
          receipt_json TEXT,observed_at_utc TEXT);
        CREATE TABLE autonomy_due_work_v1(state TEXT,phase TEXT);
        """)
    with closing(sqlite3.connect(root / "core.sqlite3")) as db:
        db.executescript("""
        CREATE TABLE system_state(singleton INTEGER,frozen INTEGER);
        INSERT INTO system_state VALUES(1,0);
        CREATE TABLE order_intents(state TEXT);
        CREATE TABLE outbox(status TEXT);
        CREATE TABLE leases(expires_at_utc TEXT);
        CREATE TABLE owned_fills(run_id TEXT,symbol TEXT,side TEXT,quantity TEXT,busted INTEGER);
        CREATE TABLE account_binding(singleton INTEGER,account_id TEXT,dedicated INTEGER);
        INSERT INTO account_binding VALUES(1,'fixture-account',1);
        """)
    with closing(sqlite3.connect(root / "autonomy" / "autonomy.sqlite3")) as db:
        db.execute(
            "CREATE TABLE autonomy_state_v1(singleton INTEGER,state TEXT,policy_hash TEXT)"
        )
        db.execute(
            "INSERT INTO autonomy_state_v1 VALUES(1,'READ_ONLY_PREFLIGHT',?)",
            (POLICY_HASH,),
        )
        db.commit()
    with closing(sqlite3.connect(root / "autonomy" / "session_engine.sqlite3")) as db:
        db.execute("CREATE TABLE autonomous_sessions_v1(state TEXT)")
    _receipt(root)


class ScannerAdmissionTests(unittest.TestCase):
    def setUp(self) -> None:
        # This file isolates worker/account mechanics. The independent strict
        # stability suite verifies actual immutable evidence and rejection.
        self.stability_patch = patch.object(
            admission,
            "verify_scanner_stability",
            return_value={"artifact_sha256": "e" * 64},
        )
        self.stability_patch.start()
        self.addCleanup(self.stability_patch.stop)

    def test_fixed_probe_retains_credential_stage_failure_without_client(self) -> None:
        class FrozenDatetime(datetime):
            @classmethod
            def now(cls, tz: object = None) -> datetime:
                return NOW

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _state(root)
            ledger = worker.ScheduleLedger(root / "render_schedule.sqlite3")
            with (
                patch("alpaca_bot.render_host_contract.RENDER_STATE_ROOT", root),
                patch(
                    "alpaca_bot.render_host_contract.require_render_runtime_contract",
                    return_value={},
                ),
                patch(
                    "alpaca_bot.autonomy_runtime.load_production_runtime_v9_binding",
                    return_value=object(),
                ),
                patch(
                    "alpaca_bot.render_cohort_capture._render_market_data_credentials",
                    side_effect=ValueError("never expose provider detail"),
                ),
                patch("alpaca_bot.broker.AlpacaPaperPreflightClient") as client,
                patch.object(admission, "datetime", FrozenDatetime),
                patch("sys.argv", ["probe", "--session-date", NOW.date().isoformat()]),
            ):
                self.assertEqual(2, admission.main())
            client.assert_not_called()
            self.assertEqual(
                "ADMISSION_CREDENTIAL_PROOF_UNAVAILABLE",
                scanner_state.admission_failure_reason(ledger.database, NOW),
            )
            self.assertEqual(
                "ADMISSION_PROBE_FAILED",
                scanner_state.load_scanner_worker_status(root, NOW.date())["status"],
            )
            del ledger
            gc.collect()

    def test_get_only_probe_publishes_fresh_immutable_account_bound_proof(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _state(root)
            path = admission._proof_path(root, NOW.date())
            path.unlink()
            calls: list[str] = []

            class Observer:
                def get_account(self) -> object:
                    calls.append("account")
                    return SimpleNamespace(
                        account_id="fixture-account",
                        status="ACTIVE",
                        trading_blocked=False,
                        account_blocked=False,
                    )

                def list_open_orders(self) -> tuple[object, ...]:
                    calls.append("orders")
                    return ()

                def list_positions(self) -> tuple[object, ...]:
                    calls.append("positions")
                    return ()

            proof = admission._observe_and_publish(
                root, session_date=NOW.date(), observer=Observer(), clock=lambda: NOW
            )
            self.assertEqual(["account", "orders", "positions"], calls)
            self.assertEqual("GET_ONLY", proof["provider_access"])
            self.assertNotIn("fixture-account", path.read_text())
            self.assertEqual(
                "SCANNER_ADMITTED", admission.scanner_admission(root, now=NOW)["status"]
            )
            original = path.read_bytes()
            with self.assertRaises(FileExistsError):
                admission._observe_and_publish(
                    root,
                    session_date=NOW.date(),
                    observer=Observer(),
                    clock=lambda: NOW,
                )
            self.assertEqual(original, path.read_bytes())

    def test_probe_rejects_wrong_account_nonflat_broker_and_slow_observation(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _state(root)
            for mode in ("account", "order", "position", "slow"):
                with self.subTest(mode=mode):
                    observer = Mock()
                    observer.get_account.return_value = SimpleNamespace(
                        account_id="wrong-account"
                        if mode == "account"
                        else "fixture-account",
                        status="ACTIVE",
                        trading_blocked=False,
                        account_blocked=False,
                    )
                    observer.list_open_orders.return_value = (
                        (object(),) if mode == "order" else ()
                    )
                    observer.list_positions.return_value = (
                        (object(),) if mode == "position" else ()
                    )
                    times = iter(
                        (NOW, NOW + timedelta(seconds=46) if mode == "slow" else NOW)
                    )
                    with self.assertRaises(admission.ScannerAdmissionError):
                        admission._observe_and_publish(
                            root,
                            session_date=NOW.date(),
                            observer=observer,
                            clock=lambda: next(times),
                        )
                    observer.submit_order.assert_not_called()
                    observer.cancel_order.assert_not_called()

    def test_verified_flat_control_with_independent_stability_contract(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _state(root)
            result = admission.scanner_admission(root, now=NOW)
            self.assertEqual("SCANNER_ADMITTED", result["status"])
            self.assertEqual(64, len(str(result["flat_receipt_sha256"])))

    def test_empty_local_state_does_not_substitute_for_observed_flat_proof(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _state(root)
            for observed in (
                NOW - timedelta(minutes=5, microseconds=1),
                NOW + timedelta(microseconds=1),
            ):
                _receipt(root, observed=observed)
                self.assertEqual(
                    "SCANNER_FLAT_PROOF_STALE",
                    admission.scanner_admission(root, now=NOW)["reason_code"],
                )
            _receipt(root, status="NO_EXECUTION_RECONCILIATION_PROVEN")
            self.assertEqual(
                "SCANNER_FLAT_PROOF_NOT_RECONCILED",
                admission.scanner_admission(root, now=NOW)["reason_code"],
            )

    def test_rehashed_boolean_stability_pointer_is_not_a_verified_proof(self) -> None:
        self.stability_patch.stop()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _state(root)
            pointer = root / "research" / "etf-stability" / "latest-passed.json"
            pointer.parent.mkdir(parents=True)
            pointer.write_text(canonical_json({"passed": True}) + "\n")
            self.assertEqual(
                "SCANNER_SKIPPED", admission.scanner_admission(root, now=NOW)["status"]
            )

    def test_tampered_flat_receipt_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _state(root)
            path = admission._proof_path(root, NOW.date())
            value = json.loads(path.read_text())
            value["receipt_sha256"] = "f" * 64
            path.write_text(canonical_json(value))
            self.assertEqual(
                "SCANNER_FLAT_PROOF_INVALID",
                admission.scanner_admission(root, now=NOW)["reason_code"],
            )

    def test_pending_order_exposure_freeze_or_lease_blocks_before_capture(self) -> None:
        cases = (
            (
                "INSERT INTO order_intents VALUES ('submit_unknown')",
                "SCANNER_OWNED_ORDER_PENDING",
            ),
            (
                "INSERT INTO owned_fills VALUES ('r','SPY','buy','1',0)",
                "SCANNER_OWNED_EXPOSURE_PENDING",
            ),
            ("UPDATE system_state SET frozen=1", "SCANNER_FREEZE_OR_RECOVERY_PENDING"),
            (
                "INSERT INTO leases VALUES ('2026-09-08T13:10:00+00:00')",
                "SCANNER_EXECUTION_LEASE_PENDING",
            ),
        )
        for sql, reason in cases:
            with (
                self.subTest(reason=reason),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory)
                _state(root)
                with closing(sqlite3.connect(root / "core.sqlite3")) as db:
                    db.execute(sql)
                    db.commit()
                self.assertEqual(
                    reason, admission.scanner_admission(root, now=NOW)["reason_code"]
                )

    def test_pending_recovery_and_shutdown_fence_block(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _state(root)
            with closing(
                sqlite3.connect(root / "autonomy" / "phase_work.sqlite3")
            ) as db:
                db.execute(
                    "INSERT INTO autonomy_due_work_v1 VALUES ('CLAIMED','watchdog')"
                )
                db.commit()
            self.assertEqual(
                "SCANNER_RECOVERY_PENDING",
                admission.scanner_admission(root, now=NOW)["reason_code"],
            )
            with patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_fence",
                return_value={"pending": True},
            ):
                self.assertEqual(
                    "SCANNER_CLEANUP_PENDING",
                    admission.scanner_admission(root, now=NOW)["reason_code"],
                )


class ScannerWorkerTests(unittest.TestCase):
    def test_actual_due_loop_records_missed_start_once_without_scanner_launch(
        self,
    ) -> None:
        observed = NOW + timedelta(minutes=10)

        class FrozenDatetime(datetime):
            @classmethod
            def now(cls, tz: object = None) -> datetime:
                return observed

        self.assertNotIn(
            "scanner", [item.phase for item in worker.scheduled_phases_due(observed)]
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ledger = worker.ScheduleLedger(root / "render_schedule.sqlite3")
            scheduled, watchdog = Mock(), Mock()
            launches: list[str] = []

            def run(item: worker.ScheduledPhase, _stop: object) -> int:
                launches.append(item.phase)
                return 0

            scheduled.run.side_effect = run
            watchdog.run.side_effect = run
            with (
                patch.object(worker, "datetime", FrozenDatetime),
                patch.object(
                    admission,
                    "scanner_local_admission",
                    side_effect=AssertionError("late admission forbidden"),
                ),
            ):
                for _ in range(2):
                    worker._run_due_phases(
                        now=observed,
                        scheduled_process=scheduled,
                        watchdog_process=watchdog,
                        ledger=ledger,
                        stop=threading.Event(),
                        arbiter=worker.PhaseArbiter(),
                    )
            self.assertEqual(["premarket", "watchdog"], launches)
            view = scanner_state.load_scanner_worker_status(root, NOW.date())
            self.assertEqual("SCANNER_SKIPPED", view["status"])
            self.assertEqual("START_GRACE_EXPIRED", view["reason_code"])
            with closing(sqlite3.connect(ledger.database)) as db:
                rows = db.execute(
                    "SELECT scheduled_for_utc,status,attempts FROM render_schedule_v1 WHERE phase='scanner'"
                ).fetchall()
                receipts = db.execute(
                    "SELECT COUNT(*) FROM render_scanner_receipts_v1"
                ).fetchone()[0]
            self.assertEqual([(NOW.isoformat(), "skipped", 1)], rows)
            self.assertEqual(1, receipts)
            del ledger
            gc.collect()

    def test_actual_due_loop_never_invents_prior_day_missed_scanner(self) -> None:
        for observed in (
            NOW - timedelta(minutes=10),
            datetime(2026, 9, 13, 13, 10, tzinfo=UTC),
        ):

            class FrozenDatetime(datetime):
                @classmethod
                def now(cls, tz: object = None) -> datetime:
                    return observed

            with (
                self.subTest(observed=observed),
                tempfile.TemporaryDirectory() as directory,
            ):
                ledger = worker.ScheduleLedger(
                    Path(directory) / "render_schedule.sqlite3"
                )
                scheduled, watchdog = Mock(), Mock()
                scheduled.run.return_value = watchdog.run.return_value = 0
                with patch.object(worker, "datetime", FrozenDatetime):
                    worker._run_due_phases(
                        now=observed,
                        scheduled_process=scheduled,
                        watchdog_process=watchdog,
                        ledger=ledger,
                        stop=threading.Event(),
                        arbiter=worker.PhaseArbiter(),
                    )
                with closing(sqlite3.connect(ledger.database)) as db:
                    self.assertEqual(
                        0,
                        db.execute(
                            "SELECT COUNT(*) FROM render_schedule_v1 WHERE phase='scanner'"
                        ).fetchone()[0],
                    )
                del ledger
                gc.collect()

    def test_local_skip_has_verified_durable_receipt_and_tamper_is_not_missing(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ledger = worker.ScheduleLedger(root / "render_schedule.sqlite3")
            with (
                patch.object(worker, "datetime") as clock,
                patch.object(
                    admission,
                    "scanner_local_admission",
                    return_value={
                        "status": "SCANNER_SKIPPED",
                        "reason_code": "SCANNER_CLEANUP_PENDING",
                    },
                ),
            ):
                clock.now.return_value = NOW
                worker._run_serialized_phase(
                    worker.ScheduledPhase("scanner", NOW),
                    Mock(),
                    ledger=ledger,
                    stop=threading.Event(),
                    arbiter=worker.PhaseArbiter(),
                )
            view = scanner_state.load_scanner_worker_status(root, NOW.date())
            self.assertEqual("SCANNER_SKIPPED", view["status"])
            self.assertEqual("SCANNER_CLEANUP_PENDING", view["reason_code"])
            with closing(sqlite3.connect(ledger.database)) as db:
                self.assertEqual(
                    2,
                    db.execute(
                        "SELECT COUNT(*) FROM render_scanner_receipts_v1"
                    ).fetchone()[0],
                )
                db.execute(
                    "UPDATE render_scanner_receipts_v1 SET receipt_json='{}' WHERE sequence=2"
                )
                db.commit()
            with self.assertRaises(ValueError):
                scanner_state.load_scanner_worker_status(root, NOW.date())
            self.assertEqual(
                "NOT_REPORTED",
                scanner_state.load_scanner_worker_status(root, date(2026, 9, 9))[
                    "status"
                ],
            )
            del ledger
            gc.collect()

    def test_restart_requires_group_absence_and_does_not_forget_unknown_launch(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            ledger = worker.ScheduleLedger(Path(directory) / "render_schedule.sqlite3")
            item = worker.ScheduledPhase("scanner", NOW)
            ledger.claim(item, now=NOW)
            ledger.record_scanner(
                item,
                status="GROUP_START_INTENT",
                reason="CHILD_LAUNCH_RESERVED",
                now=NOW,
            )
            with self.assertRaises(worker.RenderProcessCleanupError):
                ledger.recover_interrupted_claims(
                    exclusive_runtime_claimed=True, now=NOW
                )
            group = {
                "boot_id": "11111111-1111-1111-1111-111111111111",
                "pid_namespace": 7,
                "pgid": 432,
                "start_ticks": "9",
            }
            ledger.record_scanner(
                item,
                status="GROUP_STARTED",
                reason="CHILD_GROUP_IDENTITY_PERSISTED",
                now=NOW,
                group=group,
            )
            with (
                patch.object(
                    scanner_state,
                    "_kernel_identity",
                    return_value=(group["boot_id"], 7),
                ),
                patch.object(scanner_state.os, "killpg", create=True) as killpg,
            ):
                self.assertFalse(
                    scanner_state.recovery_proven(ledger.database, NOW.isoformat())
                )
                killpg.side_effect = ProcessLookupError
                self.assertTrue(
                    scanner_state.recovery_proven(ledger.database, NOW.isoformat())
                )
            with patch.object(
                scanner_state, "_kernel_identity", return_value=(group["boot_id"], 8)
            ):
                self.assertFalse(
                    scanner_state.recovery_proven(ledger.database, NOW.isoformat())
                )
            with patch.object(
                scanner_state,
                "_kernel_identity",
                return_value=("22222222-2222-2222-2222-222222222222", 8),
            ):
                self.assertTrue(
                    scanner_state.recovery_proven(ledger.database, NOW.isoformat())
                )
            with (
                patch.object(
                    scanner_state,
                    "_kernel_identity",
                    return_value=(group["boot_id"], 7),
                ),
                patch.object(
                    scanner_state.os,
                    "killpg",
                    side_effect=ProcessLookupError,
                    create=True,
                ),
            ):
                ledger.recover_interrupted_claims(
                    exclusive_runtime_claimed=True, now=NOW
                )
            self.assertEqual(
                "INTERRUPTED_CLEANED",
                scanner_state.load_scanner_worker_status(Path(directory), NOW.date())[
                    "status"
                ],
            )
            self.assertFalse(ledger.claim(item, now=NOW))
            del ledger
            gc.collect()

    def test_finalizer_runs_only_after_proven_capture_cleanup(self) -> None:
        for result in (124, 143, worker.RenderProcessCleanupError("descendant alive")):
            process = worker.PhaseProcess()
            events: list[str] = []

            def child(_item: object, _stop: object, **kwargs: object) -> int:
                if "arguments" in kwargs:
                    return 0
                if isinstance(result, Exception):
                    raise result
                events.append("capture group gone")
                return result

            def finalize(*_args: object, **kwargs: object) -> dict[str, object]:
                self.assertEqual(["capture group gone"], events)
                events.append("finalized")
                self.assertEqual(
                    "CAPTURE_DEADLINE_EXCEEDED"
                    if result == 124
                    else "CAPTURE_PROCESS_INTERRUPTED",
                    kwargs["reason_code"],
                )
                return {"status": "CAPTURE_FAILED"}

            with (
                patch.object(process, "_run_child", side_effect=child),
                patch.object(
                    admission,
                    "scanner_admission",
                    return_value={"status": "SCANNER_ADMITTED"},
                ),
                patch.object(
                    capture,
                    "load_capture_attempt_status",
                    return_value={"status": "RUNNING"},
                ),
                patch(
                    "alpaca_bot.dynamic_cohort_capture.finalize_interrupted_capture_attempt",
                    side_effect=finalize,
                ) as finalizer,
            ):
                if isinstance(result, Exception):
                    with self.assertRaises(worker.RenderProcessCleanupError):
                        process.run(
                            worker.ScheduledPhase("scanner", NOW), threading.Event()
                        )
                    finalizer.assert_not_called()
                else:
                    self.assertEqual(
                        result,
                        process.run(
                            worker.ScheduledPhase("scanner", NOW), threading.Event()
                        ),
                    )
                    self.assertEqual(["capture group gone", "finalized"], events)

    def test_capture_exit_before_claim_remains_unattempted_with_terminal_scheduler_failure(
        self,
    ) -> None:
        class FrozenDatetime(datetime):
            @classmethod
            def now(cls, tz: object = None) -> datetime:
                return NOW

        for exit_code in (0, 3, 124):
            with (
                self.subTest(exit_code=exit_code),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory)
                ledger = worker.ScheduleLedger(root / "render_schedule.sqlite3")
                process = worker.PhaseProcess()
                item = worker.ScheduledPhase("scanner", NOW)
                stop = threading.Event()
                with (
                    patch.object(worker, "RENDER_STATE_ROOT", root),
                    patch.object(worker, "datetime", FrozenDatetime),
                    patch.object(
                        process, "_run_child", side_effect=(0, exit_code)
                    ) as children,
                    patch.object(
                        admission,
                        "scanner_local_admission",
                        return_value={"status": "SCANNER_LOCAL_ADMITTED"},
                    ),
                    patch.object(
                        admission,
                        "scanner_admission",
                        return_value={"status": "SCANNER_ADMITTED"},
                    ),
                    patch.object(
                        capture,
                        "finalize_interrupted_capture_attempt",
                        wraps=capture.finalize_interrupted_capture_attempt,
                    ) as finalizer,
                ):
                    self.assertTrue(
                        worker._run_serialized_phase(
                            item,
                            process,
                            ledger=ledger,
                            stop=stop,
                            arbiter=worker.PhaseArbiter(),
                        )
                    )
                    self.assertFalse(
                        worker._run_serialized_phase(
                            item,
                            process,
                            ledger=ledger,
                            stop=stop,
                            arbiter=worker.PhaseArbiter(),
                        )
                    )
                self.assertEqual(2, children.call_count)
                finalizer.assert_not_called()
                self.assertFalse(stop.is_set())
                self.assertEqual(
                    "NOT_ATTEMPTED",
                    capture.load_capture_attempt_status(root, NOW.date())["status"],
                )
                self.assertFalse(capture._attempt_root(root, NOW.date()).exists())
                with closing(sqlite3.connect(ledger.database)) as db:
                    self.assertEqual(
                        ("failed", 1),
                        db.execute(
                            "SELECT status,attempts FROM render_schedule_v1 WHERE phase='scanner'"
                        ).fetchone(),
                    )
                self.assertEqual(
                    "CAPTURE_NOT_ATTEMPTED",
                    scanner_state.load_scanner_worker_status(root, NOW.date())[
                        "reason_code"
                    ],
                )
                del process, ledger
                gc.collect()

    def test_nonzero_exit_retains_existing_terminal_capture_without_finalization(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            outcome = capture._attempt_root(root, NOW.date()) / "outcome.json"
            capture._write_attempt(
                outcome,
                capture._attempt_document(
                    NOW.date(),
                    "CAPTURE_FAILED",
                    "credentials",
                    NOW,
                    source_revision="a" * 40,
                ),
            )
            original = outcome.read_bytes()
            process = worker.PhaseProcess()
            with (
                patch.object(worker, "RENDER_STATE_ROOT", root),
                patch.object(process, "_run_child", side_effect=(0, 2)),
                patch.object(
                    admission,
                    "scanner_admission",
                    return_value={"status": "SCANNER_ADMITTED"},
                ),
                patch.object(
                    capture,
                    "finalize_interrupted_capture_attempt",
                    wraps=capture.finalize_interrupted_capture_attempt,
                ) as finalizer,
            ):
                self.assertEqual(
                    2,
                    process.run(
                        worker.ScheduledPhase("scanner", NOW), threading.Event()
                    ),
                )
            finalizer.assert_not_called()
            self.assertEqual(original, outcome.read_bytes())

    def test_restart_finalizes_only_actual_capture_claim_after_proven_cleanup(
        self,
    ) -> None:
        for claimed_capture in (False, True):
            with (
                self.subTest(claimed_capture=claimed_capture),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory)
                ledger = worker.ScheduleLedger(root / "render_schedule.sqlite3")
                item = worker.ScheduledPhase("scanner", NOW)
                ledger.claim(item, now=NOW)
                ledger.record_scanner(
                    item,
                    status="GROUP_CLEANED",
                    reason="ENTIRE_GROUP_ABSENCE_VERIFIED",
                    now=NOW,
                )
                if claimed_capture:
                    started = capture._attempt_root(root, NOW.date()) / "started.json"
                    capture._write_attempt(
                        started,
                        capture._attempt_document(
                            NOW.date(),
                            "RUNNING",
                            "credentials",
                            NOW,
                            source_revision="a" * 40,
                        ),
                    )
                    original = started.read_bytes()
                with patch.object(
                    capture,
                    "finalize_interrupted_capture_attempt",
                    wraps=capture.finalize_interrupted_capture_attempt,
                ) as finalize:
                    ledger.recover_interrupted_claims(
                        exclusive_runtime_claimed=True, now=NOW + timedelta(minutes=1)
                    )
                terminal = capture.load_capture_attempt_status(root, NOW.date())
                if claimed_capture:
                    finalize.assert_called_once()
                    self.assertEqual("CAPTURE_FAILED", terminal["status"])
                    self.assertEqual(
                        "CAPTURE_PROCESS_INTERRUPTED", terminal["failure_code"]
                    )
                    self.assertEqual("a" * 40, terminal["source_revision"])
                    self.assertEqual(original, started.read_bytes())
                    outcome = (started.parent / "outcome.json").read_bytes()
                    ledger.recover_interrupted_claims(
                        exclusive_runtime_claimed=True, now=NOW + timedelta(minutes=2)
                    )
                    self.assertEqual(
                        outcome, (started.parent / "outcome.json").read_bytes()
                    )
                else:
                    finalize.assert_not_called()
                    self.assertEqual("NOT_ATTEMPTED", terminal["status"])
                with closing(sqlite3.connect(ledger.database)) as db:
                    row = db.execute(
                        "SELECT status,attempts FROM render_schedule_v1 WHERE phase='scanner'"
                    ).fetchone()
                self.assertEqual(("failed", 1), row)
                self.assertFalse(ledger.claim(item, now=NOW + timedelta(minutes=2)))
                del ledger
                gc.collect()

    def test_probe_diagnostic_failure_never_substitutes_for_group_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ledger = worker.ScheduleLedger(root / "render_schedule.sqlite3")
            item = worker.ScheduledPhase("scanner", NOW)
            ledger.claim(item, now=NOW)
            group = {
                "boot_id": "11111111-1111-1111-1111-111111111111",
                "pid_namespace": 7,
                "pgid": 432,
                "start_ticks": "9",
            }
            ledger.record_scanner(
                item,
                status="GROUP_START_INTENT",
                reason="CHILD_LAUNCH_RESERVED",
                now=NOW,
            )
            ledger.record_scanner(
                item,
                status="GROUP_STARTED",
                reason="CHILD_GROUP_IDENTITY_PERSISTED",
                now=NOW,
                group=group,
            )
            ledger.record_scanner(
                item,
                status="ADMISSION_PROBE_FAILED",
                reason="SCANNER_BROKER_NOT_FLAT",
                now=NOW,
            )
            self.assertEqual(
                "SCANNER_BROKER_NOT_FLAT",
                scanner_state.load_scanner_worker_status(root, NOW.date())[
                    "reason_code"
                ],
            )
            with (
                patch.object(
                    scanner_state,
                    "_kernel_identity",
                    return_value=(group["boot_id"], 7),
                ),
                patch.object(scanner_state.os, "killpg", create=True) as killpg,
            ):
                self.assertFalse(
                    scanner_state.recovery_proven(ledger.database, NOW.isoformat())
                )
                killpg.assert_called_once_with(432, 0)
                with self.assertRaises(worker.RenderProcessCleanupError):
                    ledger.recover_interrupted_claims(
                        exclusive_runtime_claimed=True, now=NOW
                    )
            ledger.record_scanner(
                item,
                status="GROUP_CLEANED",
                reason="ENTIRE_GROUP_ABSENCE_VERIFIED",
                now=NOW,
                group=group,
            )
            ledger.record_scanner(
                item,
                status="ADMISSION_PROBE_FAILED",
                reason="SCANNER_BROKER_NOT_FLAT",
                now=NOW + timedelta(seconds=1),
            )
            self.assertTrue(
                scanner_state.recovery_proven(ledger.database, NOW.isoformat())
            )
            # The collector's next reservation supersedes the probe cleanup;
            # even a later generic failure must not expose the lane.
            ledger.record_scanner(
                item,
                status="GROUP_START_INTENT",
                reason="CHILD_LAUNCH_RESERVED",
                now=NOW + timedelta(seconds=2),
            )
            ledger.record_scanner(
                item,
                status="CAPTURE_FAILED",
                reason="CAPTURE_PROCESS_FAILED",
                now=NOW + timedelta(seconds=3),
            )
            self.assertFalse(
                scanner_state.recovery_proven(ledger.database, NOW.isoformat())
            )
            del ledger
            gc.collect()

    def test_child_zero_exit_without_verified_terminal_capture_is_failure(self) -> None:
        process = worker.PhaseProcess()
        with (
            patch.object(process, "_run_child", return_value=0),
            patch.object(
                admission,
                "scanner_admission",
                return_value={"status": "SCANNER_ADMITTED"},
            ),
            patch(
                "alpaca_bot.dynamic_cohort_capture.load_capture_attempt_status",
                return_value={"status": "RUNNING"},
            ),
            patch(
                "alpaca_bot.dynamic_cohort_capture.finalize_interrupted_capture_attempt",
                return_value={"status": "CAPTURE_FAILED"},
            ) as finalizer,
        ):
            self.assertEqual(
                2, process.run(worker.ScheduledPhase("scanner", NOW), threading.Event())
            )
        finalizer.assert_called_once()

    def test_probe_group_finishes_and_fresh_proof_verifies_before_collector_launch(
        self,
    ) -> None:
        process = worker.PhaseProcess()
        steps: list[str] = []

        def child(_item: object, _stop: object, **arguments: object) -> int:
            if "arguments" in arguments:
                self.assertEqual(
                    str(worker._SCANNER_ADMISSION_TOOL), arguments["arguments"][3]
                )
                self.assertEqual(60, arguments["maximum_seconds"])
                steps.append("probe cleaned")
            else:
                steps.append("collector")
            return 0

        def verified(_root: object, **_arguments: object) -> dict[str, object]:
            self.assertEqual(["probe cleaned"], steps)
            steps.append("flat proof verified")
            return {"status": "SCANNER_ADMITTED"}

        with (
            patch.object(process, "_run_child", side_effect=child),
            patch.object(admission, "scanner_admission", side_effect=verified),
            patch(
                "alpaca_bot.dynamic_cohort_capture.load_capture_attempt_status",
                return_value={"status": "CAPTURE_EMPTY"},
            ),
        ):
            self.assertEqual(
                0, process.run(worker.ScheduledPhase("scanner", NOW), threading.Event())
            )
        self.assertEqual(["probe cleaned", "flat proof verified", "collector"], steps)

    def test_probe_failure_or_stale_proof_never_starts_collector(self) -> None:
        for result in (2, 0):
            process = worker.PhaseProcess()
            with (
                patch.object(process, "_run_child", return_value=result) as child,
                patch.object(
                    admission,
                    "scanner_admission",
                    return_value={
                        "status": "SCANNER_SKIPPED",
                        "reason_code": "SCANNER_FLAT_PROOF_STALE",
                    },
                ),
            ):
                self.assertEqual(
                    2,
                    process.run(
                        worker.ScheduledPhase("scanner", NOW), threading.Event()
                    ),
                )
            child.assert_called_once()

    def test_group_lookup_uncertainty_is_fatal_cleanup(self) -> None:
        process = worker.PhaseProcess()
        process._process = Mock(pid=435)
        with patch.object(
            worker.os, "killpg", side_effect=PermissionError, create=True
        ):
            with self.assertRaises(worker.RenderProcessCleanupError):
                process.terminate()

    def test_chicago_dst_slots_and_five_minute_start_grace(self) -> None:
        for instant in (NOW, datetime(2026, 1, 6, 14, 0, tzinfo=UTC)):
            self.assertIn(
                "scanner", [item.phase for item in worker.scheduled_phases_due(instant)]
            )
            self.assertIn(
                "scanner",
                [
                    item.phase
                    for item in worker.scheduled_phases_due(
                        instant + timedelta(minutes=5)
                    )
                ],
            )
            self.assertNotIn(
                "scanner",
                [
                    item.phase
                    for item in worker.scheduled_phases_due(
                        instant + timedelta(minutes=5, microseconds=1)
                    )
                ],
            )
            self.assertNotIn(
                "scanner",
                [
                    item.phase
                    for item in worker.scheduled_phases_due(
                        instant - timedelta(microseconds=1)
                    )
                ],
            )
        self.assertNotIn(
            "scanner",
            [
                item.phase
                for item in worker.scheduled_phases_due(
                    datetime(2026, 9, 12, 13, tzinfo=UTC)
                )
            ],
        )

    def test_trading_and_watchdog_have_priority_fixed_wrapper_has_no_authority_arguments(
        self,
    ) -> None:
        phases = [item.phase for item in worker.scheduled_phases_due(NOW)]
        self.assertLess(phases.index("premarket"), phases.index("scanner"))
        self.assertLess(phases.index("watchdog"), phases.index("scanner"))
        args = worker._phase_arguments(worker.ScheduledPhase("scanner", NOW))
        self.assertEqual(["--session-date", "2026-09-08"], args[4:])
        self.assertEqual(str(worker._SCANNER_TOOL), args[3])
        with self.assertRaises(worker.RenderWorkerError):
            worker._phase_arguments(
                worker.ScheduledPhase("scanner", NOW + timedelta(minutes=1))
            )

    def test_scanner_claim_never_retries_failed_or_interrupted_dates(self) -> None:
        for status in ("failed", "interrupted", "skipped", "cleanup_blocked"):
            with (
                self.subTest(status=status),
                tempfile.TemporaryDirectory() as directory,
            ):
                ledger = worker.ScheduleLedger(Path(directory) / "schedule.sqlite3")
                item = worker.ScheduledPhase("scanner", NOW)
                self.assertTrue(ledger.claim(item, now=NOW))
                if status == "interrupted":
                    ledger.record_scanner(
                        item,
                        status="GROUP_CLEANED",
                        reason="ENTIRE_GROUP_ABSENCE_VERIFIED",
                        now=NOW,
                    )
                    ledger.record_scanner(
                        item,
                        status="INTERRUPTED_CLEANED",
                        reason="ENTIRE_GROUP_ABSENCE_VERIFIED",
                        now=NOW,
                    )
                ledger.finish(item, status=status, now=NOW)
                if status == "cleanup_blocked":
                    with self.assertRaises(worker.RenderProcessCleanupError):
                        ledger.recover_interrupted_claims(
                            exclusive_runtime_claimed=True, now=NOW
                        )
                else:
                    ledger.recover_interrupted_claims(
                        exclusive_runtime_claimed=True, now=NOW
                    )
                self.assertFalse(ledger.claim(item, now=NOW))
                del ledger
                gc.collect()

    def test_busy_lane_or_missed_window_cannot_claim_or_start_scanner(self) -> None:
        ledger, process = Mock(), Mock()
        arbiter = worker.PhaseArbiter()
        self.assertTrue(arbiter.try_acquire())
        self.assertFalse(
            worker._run_serialized_phase(
                worker.ScheduledPhase("scanner", NOW),
                process,
                ledger=ledger,
                stop=threading.Event(),
                arbiter=arbiter,
            )
        )
        ledger.claim.assert_not_called()
        arbiter.release()
        with patch.object(worker, "datetime") as clock:
            clock.now.return_value = NOW + timedelta(minutes=6)
            self.assertFalse(
                worker._run_serialized_phase(
                    worker.ScheduledPhase("scanner", NOW),
                    process,
                    ledger=ledger,
                    stop=threading.Event(),
                    arbiter=arbiter,
                )
            )
        ledger.claim.assert_called_once()
        self.assertEqual(
            "START_GRACE_EXPIRED", ledger.record_scanner.call_args.kwargs["reason"]
        )
        process.run.assert_not_called()

    def test_normal_failure_nonfatal_and_unproven_cleanup_keeps_lane_locked(
        self,
    ) -> None:
        for failure in (7, worker.RenderProcessCleanupError("unproven")):
            arbiter = worker.PhaseArbiter()
            ledger = Mock()
            ledger.claim.return_value = True
            process = Mock()
            stop = threading.Event()
            if isinstance(failure, Exception):
                process.run.side_effect = failure
            else:
                process.run.return_value = failure
            with (
                patch.object(worker, "datetime") as clock,
                patch.object(
                    admission,
                    "scanner_local_admission",
                    return_value={"status": "SCANNER_LOCAL_ADMITTED"},
                ),
            ):
                clock.now.return_value = NOW
                if isinstance(failure, Exception):
                    with self.assertRaises(worker.RenderProcessCleanupError):
                        worker._run_serialized_phase(
                            worker.ScheduledPhase("scanner", NOW),
                            process,
                            ledger=ledger,
                            stop=stop,
                            arbiter=arbiter,
                        )
                    self.assertTrue(stop.is_set())
                    self.assertFalse(arbiter.try_acquire())
                    self.assertEqual(
                        "cleanup_blocked", ledger.finish.call_args.kwargs["status"]
                    )
                else:
                    self.assertTrue(
                        worker._run_serialized_phase(
                            worker.ScheduledPhase("scanner", NOW),
                            process,
                            ledger=ledger,
                            stop=stop,
                            arbiter=arbiter,
                        )
                    )
                    self.assertFalse(stop.is_set())
                    self.assertTrue(arbiter.try_acquire())
                    arbiter.release()

    def test_admission_skip_is_terminal_and_does_not_construct_child(self) -> None:
        ledger, process = Mock(), Mock()
        ledger.claim.return_value = True
        with (
            patch.object(worker, "datetime") as clock,
            patch.object(
                admission,
                "scanner_local_admission",
                return_value={
                    "status": "SCANNER_SKIPPED",
                    "reason_code": "SCANNER_FLAT_PROOF_STALE",
                },
            ),
        ):
            clock.now.return_value = NOW
            worker._run_serialized_phase(
                worker.ScheduledPhase("scanner", NOW),
                process,
                ledger=ledger,
                stop=threading.Event(),
                arbiter=worker.PhaseArbiter(),
            )
        process.run.assert_not_called()
        self.assertEqual("skipped", ledger.finish.call_args.kwargs["status"])

    def test_exited_leader_cannot_release_live_descendant_streams(self) -> None:
        child = Mock(pid=432, returncode=0)
        child.poll.return_value = 0
        alive = {"rest": True, "websocket": True, "descendant": True}
        signals: list[int] = []

        def kill_group(pid: int, requested: int) -> None:
            self.assertEqual(432, pid)
            signals.append(requested)
            if not any(alive.values()):
                raise ProcessLookupError
            if requested == 9:
                alive.update({name: False for name in alive})

        process = worker.PhaseProcess()
        with (
            patch.object(worker.subprocess, "Popen", return_value=child),
            patch.object(worker.os, "killpg", side_effect=kill_group, create=True),
            patch.object(worker.signal, "SIGKILL", 9, create=True),
            patch.object(worker.time, "monotonic", side_effect=(0, 0, 0, 21, 21)),
            patch.object(worker, "datetime") as clock,
        ):
            clock.now.return_value = NOW
            self.assertEqual(
                0,
                process._run_child(
                    worker.ScheduledPhase("scanner", NOW), threading.Event()
                ),
            )
        self.assertFalse(any(alive.values()))
        self.assertIn(signal.SIGTERM, signals)
        self.assertIn(9, signals)
        self.assertIsNone(process.active_phase)

    def test_hung_child_cleanup_starts_at_absolute_0927_even_with_wall_clock_jump(
        self,
    ) -> None:
        child = Mock(pid=433, returncode=None)
        child.poll.return_value = None
        process = worker.PhaseProcess()
        with (
            patch.object(worker.subprocess, "Popen", return_value=child),
            patch.object(process, "terminate") as terminate,
            patch.object(worker.time, "monotonic", return_value=0),
            patch.object(worker, "datetime") as clock,
        ):
            clock.now.side_effect = (
                NOW + timedelta(minutes=5),
                NOW + timedelta(minutes=27),
            )
            self.assertEqual(
                124,
                process._run_child(
                    worker.ScheduledPhase("scanner", NOW), threading.Event()
                ),
            )
        terminate.assert_called_once()

    def test_cleanup_failure_retains_process_identity(self) -> None:
        child = Mock(pid=434, returncode=0)
        child.poll.return_value = 0
        process = worker.PhaseProcess()
        with (
            patch.object(worker.subprocess, "Popen", return_value=child),
            patch.object(
                process,
                "terminate",
                side_effect=worker.RenderProcessCleanupError("still alive"),
            ),
            patch.object(worker, "datetime") as clock,
        ):
            clock.now.return_value = NOW
            with self.assertRaises(worker.RenderProcessCleanupError):
                process._run_child(
                    worker.ScheduledPhase("scanner", NOW), threading.Event()
                )
        self.assertIs(child, process._process)
        self.assertEqual("scanner", process.active_phase)
        with self.assertRaises(worker.RenderProcessCleanupError):
            process.run(worker.ScheduledPhase("session", NOW), threading.Event())


if __name__ == "__main__":
    unittest.main()
