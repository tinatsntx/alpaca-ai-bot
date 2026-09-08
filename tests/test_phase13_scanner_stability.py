"""Offline contract fixtures prove scanner gate mechanics, never live stability."""

from __future__ import annotations

import copy
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from alpaca_bot import scanner_stability as stability
from alpaca_bot.autonomy import AutonomyState, STRATEGY_ID
from alpaca_bot.autonomous_session import FROZEN_UNIVERSE, SESSION_ENGINE_VERSION
from alpaca_bot.autonomy_runtime import TrustedPhaseResult, _sha256
from alpaca_bot.data import canonical_json
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.storage import CoreStore
from alpaca_bot.domain import OrderPurpose, OrderSide
from alpaca_bot.autonomous_canary import CanaryResult, CanaryStatus
from tests import test_core_execution_reconciliation as core_contract
from tests.test_session_evidence_integrity import EvidenceFixture


NOW = datetime(2026, 8, 29, 22, tzinfo=UTC)


def _bytes(document):
    return (canonical_json(document) + "\n").encode()


class StabilityFixture:
    def __init__(self, root):
        self.root = root
        self.native = EvidenceFixture(root)
        self.days = [date(2026, 8, 24) + timedelta(days=index) for index in range(5)]
        self.sessions = [
            session_from_eastern(
                day,
                calendar_version="alpaca_v2_" + "a" * 20,
                source="alpaca_paper_v2_calendar",
            )
            for day in self.days
        ]
        self.calendar = OfficialSessionCalendar(
            self.sessions,
            covered_dates=self.days,
            calendar_name="XNYS",
            calendar_version=self.sessions[0].calendar_version,
            source="alpaca_paper_v2_calendar",
        )
        calendar = {
            "calendar_name": self.calendar.calendar_name,
            "calendar_version": self.calendar.calendar_version,
            "source": self.calendar.source,
            "covered_dates": [day.isoformat() for day in self.days],
            "sessions": self.sessions,
        }
        self.request = {
            "calendar_sha256": self.input("calendar", calendar),
            "session_receipt_sha256s": [],
            "replay_fixture_sha256s": [],
            "restart_recovery_sha256": "",
        }
        for session in self.sessions:
            receipt, _, _ = self.native.delta_bar_session(
                symbols=FROZEN_UNIVERSE,
                minutes=3,
                session_date=session.session_date.isoformat(),
                run_id="run_" + session.session_date.isoformat(),
                open_utc=session.open_utc,
                close_utc=session.close_utc,
                session_checksum=session.checksum,
                calendar_sha256=self.calendar.checksum,
                schema_version="compact_iex_bar_delta_v3",
            )
            payload = stability._envelope(root, "session_receipt", receipt)
            payload.update(
                engine_version=SESSION_ENGINE_VERSION,
                universe=list(FROZEN_UNIVERSE),
                remaining_symbols=[],
                locked_symbols=[],
                exhausted_symbols=list(FROZEN_UNIVERSE),
                candidate_lock_count=0,
                broker_mutations=0,
            )
            receipt, _ = self.native.write_evidence("session_receipt", payload)
            self.native.write_session_anchor(
                receipt,
                session_date=session.session_date.isoformat(),
                run_id=payload["run_id"],
                open_utc=session.open_utc,
                close_utc=session.close_utc,
                calendar_sha256=self.calendar.checksum,
            )
            self.request["session_receipt_sha256s"].append(receipt)
            replays = {}
            for symbol_index, symbol in enumerate(FROZEN_UNIVERSE):
                replay = json.loads(
                    (
                        Path(__file__).parent / "fixtures/replay_session.json"
                    ).read_bytes()
                )
                replay["run_id"] = payload["run_id"]
                replay["scenario"] = "severe"
                replay["strategy"]["universe"] = list(FROZEN_UNIVERSE)
                replay["session"].update(
                    date=session.session_date.isoformat(),
                    calendar_version=session.calendar_version,
                    source=session.source,
                )
                replay["events"] = []
                for index in range(3):
                    start = session.open_utc + timedelta(minutes=index)
                    price = 400 + symbol_index
                    replay["events"].append(
                        {
                            "event_id": f"{symbol}_{index:03d}",
                            "event_type": "bar",
                            "symbol": symbol,
                            "available_at": (
                                start + timedelta(minutes=1, seconds=1)
                            ).isoformat(),
                            "sequence": index,
                            "payload": {
                                "start_at": start.isoformat(),
                                "end_at": (start + timedelta(minutes=1)).isoformat(),
                                "open": str(price),
                                "high": str(price + 1),
                                "low": str(price - 1),
                                "close": str(price),
                                "volume": "1000",
                            },
                        }
                    )
                replays[symbol] = self.input("replay", replay)
            self.request["replay_fixture_sha256s"].append(replays)
        with CoreStore(root / "core.sqlite3") as core:
            for session in self.sessions:
                core.append_audit(
                    "startup_reconciliation",
                    "run_" + session.session_date.isoformat(),
                    {
                        "ok": True,
                        "account_matches": True,
                        "open_order_count": 0,
                        "position_count": 0,
                        "reason_codes": [],
                    },
                    occurred_at_utc=session.close_utc,
                )
        self.request["restart_recovery_sha256"] = self.restart()

    def input(self, kind, value):
        raw = _bytes(value)
        digest = hashlib.sha256(raw).hexdigest()
        path = self.root / stability._INPUTS / kind / f"{digest}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        return digest

    def signed(self, prefix, value):
        digest = hashlib.sha256(
            json.dumps(
                value, sort_keys=True, separators=(",", ":"), ensure_ascii=True
            ).encode()
        ).hexdigest()
        path = self.root / "render-shutdown" / f"{prefix}{digest}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(_bytes({**value, "receipt_sha256": digest}))
        return digest

    def restart(self):
        interrupted_at = NOW - timedelta(minutes=3)
        interruption = self.signed(
            "",
            {
                "schema_version": 1,
                "receipt_type": "AAB4_RENDER_INTERRUPTED_SESSION_V1",
                "status": "RECONCILIATION_REQUIRED",
                "observed_at_utc": interrupted_at.isoformat(),
                "phase": "session",
                "source": "production_phase_runner",
                "owner_scoped_reconciliation_required": True,
                "flatness_inferred": False,
                "orders_submitted": 0,
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            },
        )
        blocked, _ = self.native.write_evidence(
            "session_receipt",
            {
                "run_id": "restart_run",
                "session_date": "2026-08-29",
                "engine_version": SESSION_ENGINE_VERSION,
                "strategy_id": STRATEGY_ID,
                "status": "BLOCKED_SAFE",
                "candidate_lock_count": 0,
                "locked_symbols": [],
                "broker_mutations": 0,
            },
        )
        proof = {
            key: 0
            for key in (
                "exact_run_intents",
                "exact_run_owned_positions",
                "broker_positions",
                "open_orders",
                "unresolved_intents",
                "order_intents_created",
                "client_order_ids_created",
                "orders_submitted",
                "orders_canceled",
                "orders_replaced",
                "position_mutations",
            )
        }
        proof.update(
            interrupted_receipt_sha256=interruption,
            interrupted_at_utc=interrupted_at,
            run_id="restart_run",
            session_date="2026-08-29",
            session_receipt_sha256=blocked,
            all_candidate_and_risk_fields_absent=True,
            broker_write_authority="NONE",
            paper_host="https://paper-api.alpaca.markets",
            controller_state="NO_NEW_ENTRIES",
            controller_reason_code="RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
            session_state="BLOCKED_SAFE",
            session_terminal_reason="SESSION_CONTROLLER_AUTHORITY_REVOKED",
            core_freeze_reason=None,
            writer_lease_present=False,
            flat_observed_at_utc=NOW - timedelta(minutes=2),
        )
        proof_hash, _ = self.native.write_evidence("render_shutdown_no_exposure", proof)
        phase = TrustedPhaseResult(
            phase="watchdog",
            status="NO_EXECUTION_RECONCILIATION_PROVEN",
            reason_code="RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN",
            observed_at_utc=NOW - timedelta(minutes=1),
            source_state=AutonomyState.NO_NEW_ENTRIES,
            workflow="get-only-render-shutdown-no-exposure-recovery",
            broker_clients_created=1,
            shutdown_no_exposure_proven=True,
            shutdown_no_exposure_proof_sha256=proof_hash,
            interrupted_shutdown_receipt_sha256=interruption,
        ).receipt
        with closing(sqlite3.connect(self.root / "autonomy/phase_work.sqlite3")) as db:
            db.execute(
                "CREATE TABLE autonomy_phase_receipts_v1(receipt_sha256 TEXT PRIMARY KEY, receipt_json TEXT)"
            )
            db.execute(
                "INSERT INTO autonomy_phase_receipts_v1 VALUES(?,?)",
                (phase["receipt_sha256"], canonical_json(phase)),
            )
            db.commit()
        return self.signed(
            "no-exposure-recovery-",
            {
                "schema_version": 1,
                "receipt_type": "AAB4_RENDER_SHUTDOWN_NO_EXPOSURE_RECOVERY_V1",
                "status": "NO_EXECUTION_RECONCILIATION_PROVEN",
                "observed_at_utc": NOW.isoformat(),
                "interrupted_receipt_sha256": interruption,
                "trusted_phase_receipt_sha256": phase["receipt_sha256"],
                "no_exposure_proof_sha256": proof_hash,
                "no_exposure_reconciliation_proven": True,
                "owner_scoped_reconciliation_required": False,
                "flatness_observed": True,
                "flatness_inferred": False,
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            },
        )


class ScannerStabilityTests(unittest.TestCase):
    def setUp(self):
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.fixture = StabilityFixture(self.root)

    def build(self, request=None):
        return stability.build_scanner_stability(
            self.root, request or self.fixture.request, now=NOW
        )

    def test_positive_native_lineage_replay_restart_and_immutable_publication(self):
        before = {
            path: path.read_bytes()
            for path in (self.root / "autonomy").rglob("*")
            if path.is_file()
        }
        target = stability.publish_scanner_stability(
            self.root, self.fixture.request, now=NOW
        )
        self.assertEqual(
            target,
            stability.publish_scanner_stability(
                self.root, self.fixture.request, now=NOW
            ),
        )
        result = stability.verify_scanner_stability(self.root, now=NOW)
        self.assertEqual(
            result["planned_session_dates"],
            [day.isoformat() for day in self.fixture.days],
        )
        self.assertEqual(before, {path: path.read_bytes() for path in before})

    def test_legacy_summary_or_missing_native_pointer_cannot_pass(self):
        self.fixture.input(
            "request",
            {
                "passed": True,
                "verified_sessions": 5,
                "session_receipt_sha256s": ["0" * 64] * 5,
            },
        )
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "INPUT_UNAVAILABLE"
        ):
            stability.verify_scanner_stability(self.root, now=NOW)

    def test_duplicate_receipt_rejected_before_opening_evidence(self):
        request = copy.deepcopy(self.fixture.request)
        request["session_receipt_sha256s"][1] = request["session_receipt_sha256s"][0]
        with self.assertRaisesRegex(stability.ScannerStabilityError, "FIVE_UNIQUE"):
            self.build(request)

    def test_calendar_must_bind_actual_terminal_anchor(self):
        request = copy.deepcopy(self.fixture.request)
        path, raw = stability._input(self.root, "calendar", request["calendar_sha256"])
        calendar = json.loads(raw)
        calendar["covered_dates"].append("2026-08-29")
        request["calendar_sha256"] = self.fixture.input("calendar", calendar)
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "CALENDAR_TERMINAL_ANCHOR"
        ):
            self.build(request)

    def test_native_session_database_anchor_is_required(self):
        with closing(
            sqlite3.connect(self.root / "autonomy/session_engine.sqlite3")
        ) as db:
            db.execute(
                "DELETE FROM autonomous_sessions_v1 WHERE session_date=?",
                (self.fixture.days[0].isoformat(),),
            )
            db.commit()
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "SOURCE_EVIDENCE_INVALID"
        ):
            self.build()

    def test_rehashed_fixture_market_edit_is_not_observed_lineage(self):
        request = copy.deepcopy(self.fixture.request)
        symbol = FROZEN_UNIVERSE[0]
        _, raw = stability._input(
            self.root, "replay", request["replay_fixture_sha256s"][0][symbol]
        )
        replay = json.loads(raw)
        replay["events"][0]["payload"]["volume"] = "999"
        request["replay_fixture_sha256s"][0][symbol] = self.fixture.input(
            "replay", replay
        )
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "REPLAY_MARKET_LINEAGE"
        ):
            self.build(request)

    def test_rehashed_phase_producer_substitution_rejected(self):
        with closing(sqlite3.connect(self.root / "autonomy/phase_work.sqlite3")) as db:
            key, raw = db.execute(
                "SELECT receipt_sha256, receipt_json FROM autonomy_phase_receipts_v1"
            ).fetchone()
            phase = json.loads(raw)
            phase["producer_id"] = "OWNER_BOOLEAN"
            phase["receipt_sha256"] = _sha256(
                {k: v for k, v in phase.items() if k != "receipt_sha256"}
            )
            db.execute(
                "UPDATE autonomy_phase_receipts_v1 SET receipt_json=? WHERE receipt_sha256=?",
                (canonical_json(phase), key),
            )
            db.commit()
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "RESTART_PHASE_LINKAGE"
        ):
            self.build()

    def test_nonconsecutive_or_duplicate_official_dates_rejected(self):
        original = stability._session

        def wrong_day(*args, **kwargs):
            row = original(*args, **kwargs)
            if row["session_date"] == "2026-08-25":
                row["session_date"] = "2026-08-24"
            return row

        with patch.object(stability, "_session", side_effect=wrong_day):
            with self.assertRaisesRegex(
                stability.ScannerStabilityError, "SESSION_SEQUENCE"
            ):
                self.build()

    def test_missing_restart_evidence_has_precise_failure(self):
        self.fixture.request["restart_recovery_sha256"] = "0" * 64
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "INPUT_UNAVAILABLE"
        ):
            self.build()

    def test_cli_fail_closed_prints_no_payload(self):
        request_hash = self.fixture.input("request", {"passed": True})
        with patch("builtins.print") as output:
            self.assertEqual(
                stability.main(
                    ["--state-root", str(self.root), "--request-sha256", request_hash]
                ),
                2,
            )
        self.assertEqual(
            json.loads(output.call_args.args[0]),
            {"status": "BLOCKED", "reason_code": "SCANNER_STABILITY_REQUEST_SCHEMA"},
        )

    def test_terminal_no_trade_does_not_imply_historical_flatness(self):
        with closing(sqlite3.connect(self.root / "core.sqlite3")) as db:
            db.execute("DELETE FROM audit_events")
            db.commit()
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "HISTORICAL_FLAT_RECONCILIATION_MISSING"
        ):
            self.build()

    def test_native_protection_failure_cannot_be_hidden_by_flat_terminal(self):
        with CoreStore(self.root / "core.sqlite3") as core:
            core.append_audit(
                "autonomous_canary_failed_closed",
                "run_2026-08-24",
                {"reason_code": "PROTECTION_UNCERTAIN"},
                occurred_at_utc=self.fixture.sessions[0].close_utc,
            )
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "HISTORICAL_OPERATION_INCIDENT"
        ):
            self.build()

    def test_reconciliation_audit_content_identity_is_verified(self):
        with closing(sqlite3.connect(self.root / "core.sqlite3")) as db:
            db.execute(
                "UPDATE audit_events SET details_json=? WHERE run_id=?",
                (canonical_json({"ok": True}), "run_2026-08-24"),
            )
            db.commit()
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "HISTORICAL_AUDIT_INTEGRITY"
        ):
            self.build()

    def test_native_completed_entry_exit_history_is_supported(self):
        # Real executor/state-machine producers with FakeBroker only.
        fixture = core_contract.ExecutionFixture()
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        with patch("alpaca_bot.storage.utc_now", lambda: fixture.now):
            entry = fixture.persist()
            fixture.executor.submit_intent(
                entry.intent_id,
                dispatch_context=fixture.context(),
                arm_token=fixture.token,
            )
            fixture.broker.fill_order(
                entry.client_order_id,
                filled_quantity=Decimal("0.1"),
                fill_price=Decimal("100"),
            )
            fixture.reconciler.reconcile_intent(entry.intent_id)
            exit_candidate = fixture.candidate(
                stable_id="exit-candidate",
                side=OrderSide.SELL,
                purpose=OrderPurpose.EXIT,
                base_notional=None,
                base_quantity=Decimal("0.1"),
            )
            exit_result = fixture.executor.close_owned_quantity(
                exit_candidate,
                fixture.context(
                    startup_flat=False,
                    current_gross_notional=Decimal("10"),
                    current_positions=1,
                    owned_quantity=Decimal("0.1"),
                ),
                fixture.token,
            )
            fixture.broker.fill_order(
                exit_result.stored.intent.client_order_id,
                filled_quantity=Decimal("0.1"),
                fill_price=Decimal("100"),
            )
            fixture.reconciler.reconcile_intent(exit_result.stored.intent.intent_id)
            fixture.reconciler.startup_reconcile(
                run_id="run-1",
                expected_account_id=core_contract.ACCOUNT_ID,
                dedicated_account=True,
            )
        target = self.root / "native-completed"
        target.mkdir()
        with closing(sqlite3.connect(target / "core.sqlite3")) as db:
            fixture.store._connection.backup(db)
        payload = {
            "run_id": "run-1",
            "official_open_utc": fixture.now - timedelta(minutes=1),
            "recorded_at_utc": fixture.now + timedelta(seconds=1),
            "locked_symbols": ["SPY"],
        }
        completed = json.loads(
            canonical_json(CanaryResult(CanaryStatus.COMPLETE, (), "run-1", "SPY"))
        )
        result = stability._historical_operations(target, payload, [completed])
        self.assertEqual(result["unresolved_intents"], 0)
        completed["owned_quantity"] = {"$decimal": "0.0000"}
        self.assertEqual(
            stability._historical_operations(target, payload, [completed])[
                "unresolved_intents"
            ],
            0,
        )
        for quantity in (
            {"$decimal": "0.1"},
            {"$decimal": "NaN"},
            {"$decimal": "bad"},
            0,
        ):
            completed["owned_quantity"] = quantity
            with self.assertRaisesRegex(
                stability.ScannerStabilityError,
                "HISTORICAL_PROTECTED_LIFECYCLE_INCOMPLETE",
            ):
                stability._historical_operations(target, payload, [completed])
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "HISTORICAL_PROTECTED_LIFECYCLE_INCOMPLETE"
        ):
            stability._historical_operations(target, payload, [])

    def test_rehashed_proof_claim_is_rederived_not_trusted(self):
        target = stability.publish_scanner_stability(
            self.root, self.fixture.request, now=NOW
        )
        document = json.loads(target.read_bytes())
        document["orders_submitted"] = 1
        raw = _bytes(document)
        digest = hashlib.sha256(raw).hexdigest()
        (target.parent / f"{digest}.json").write_bytes(raw)
        (target.parent / "latest-passed.json").write_bytes(
            _bytes(
                {"schema_version": stability.POINTER_SCHEMA, "artifact_sha256": digest}
            )
        )
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "PROOF_REDERIVATION_MISMATCH"
        ):
            stability.verify_scanner_stability(self.root, now=NOW)

    def test_proof_byte_drift_rejected(self):
        target = stability.publish_scanner_stability(
            self.root, self.fixture.request, now=NOW
        )
        target.write_bytes(target.read_bytes() + b" ")
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "PROOF_HASH_MISMATCH"
        ):
            stability.verify_scanner_stability(self.root, now=NOW)

    def test_native_ancestry_removed_after_publication_rejects(self):
        stability.publish_scanner_stability(self.root, self.fixture.request, now=NOW)
        path = next((self.root / "autonomy/session_evidence/bar_batch").rglob("*.json"))
        path.unlink()
        with self.assertRaises(stability.ScannerStabilityError):
            stability.verify_scanner_stability(self.root, now=NOW)

    def test_replay_cost_weakened_or_missing_symbol_rejected(self):
        request = copy.deepcopy(self.fixture.request)
        symbol = FROZEN_UNIVERSE[0]
        _, raw = stability._input(
            self.root, "replay", request["replay_fixture_sha256s"][0][symbol]
        )
        replay = json.loads(raw)
        replay["scenario"] = "optimistic"
        request["replay_fixture_sha256s"][0][symbol] = self.fixture.input(
            "replay", replay
        )
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "REPLAY_FROZEN_STRATEGY_OR_COSTS"
        ):
            self.build(request)
        del request["replay_fixture_sha256s"][0][symbol]
        with self.assertRaisesRegex(
            stability.ScannerStabilityError, "REPLAY_UNIVERSE_INCOMPLETE"
        ):
            self.build(request)

    def test_cli_builds_from_retained_request_and_reports_hash_only(self):
        request_hash = self.fixture.input("request", self.fixture.request)
        with patch("builtins.print") as output:
            self.assertEqual(
                stability.main(
                    ["--state-root", str(self.root), "--request-sha256", request_hash]
                ),
                0,
            )
        report = json.loads(output.call_args.args[0])
        self.assertEqual(set(report), {"status", "artifact_sha256"})
        self.assertEqual(report["status"], "PROOF_PUBLISHED")

    def test_prior_invocation_incident_cannot_disappear_from_final_receipt(self):
        for kind in stability._INCIDENT_KINDS:
            with self.subTest(kind=kind):
                _, path = self.fixture.native.write_evidence(
                    kind,
                    {
                        "run_id": "run_2026-08-24",
                        "session_date": "2026-08-24",
                        "failure_boundary": "PRIOR_INVOCATION",
                        "exception_class": "SessionEngineError",
                    },
                )
                with self.assertRaisesRegex(
                    stability.ScannerStabilityError, "HISTORICAL_SESSION_INCIDENT"
                ):
                    self.build()
                path.unlink()

    def test_current_registered_strategy_replays_exact_native_configuration(self):
        # Upgrade synthetic native v3 chains with their exact version-bound hashes.
        for index, session in enumerate(self.fixture.sessions):
            old = self.fixture.request["session_receipt_sha256s"][index]
            payload = stability._envelope(self.root, "session_receipt", old)
            heads = payload["bar_batch_lineage_heads"]
            for head in heads:
                chain = []
                digest = head["sha256"]
                while digest:
                    source = stability._envelope(self.root, "bar_batch", digest)
                    chain.append(source)
                    digest = source["previous_bar_batch_sha256"]
                previous_hash = None
                previous_lineage = stability.integrity._empty_revision_lineage()
                for source in reversed(chain):
                    source.update(
                        strategy_version="REGISTERED_V1R2",
                        previous_bar_batch_sha256=previous_hash,
                        previous_lineage_sha256=previous_lineage,
                    )
                    previous_lineage = stability.integrity._revision_lineage(
                        source, previous_lineage
                    )
                    source["result_lineage_sha256"] = previous_lineage
                    previous_hash, _ = self.fixture.native.write_evidence(
                        "bar_batch", source
                    )
                head.update(
                    sha256=previous_hash, result_lineage_sha256=previous_lineage
                )
                with closing(
                    sqlite3.connect(self.root / source["buffer_relative_path"])
                ) as db:
                    db.execute(
                        "UPDATE bar_evidence_heads_v3 SET head_sha256=?,state_lineage_sha256=? WHERE run_id=? AND symbol=?",
                        (
                            previous_hash,
                            previous_lineage,
                            payload["run_id"],
                            head["symbol"],
                        ),
                    )
                    db.commit()
            payload.update(
                strategy_version="REGISTERED_V1R2",
                evidence_sha256s=[head["sha256"] for head in heads],
                evidence_references=[
                    {"kind": "bar_batch", "sha256": head["sha256"]} for head in heads
                ],
            )
            digest, _ = self.fixture.native.write_evidence("session_receipt", payload)
            self.fixture.native.write_session_anchor(
                digest,
                session_date=session.session_date.isoformat(),
                run_id=payload["run_id"],
                open_utc=session.open_utc,
                close_utc=session.close_utc,
                calendar_sha256=self.fixture.calendar.checksum,
            )
            self.fixture.request["session_receipt_sha256s"][index] = digest
            for symbol, replay_digest in self.fixture.request["replay_fixture_sha256s"][
                index
            ].items():
                _, raw = stability._input(self.root, "replay", replay_digest)
                replay = json.loads(raw)
                replay["strategy"].update(
                    strategy_version="REGISTERED_V1R2",
                    min_relative_volume="1.10",
                    allowed_regimes=["risk_on", "range_bound"],
                )
                self.fixture.request["replay_fixture_sha256s"][index][symbol] = (
                    self.fixture.input("replay", replay)
                )
        result = self.build()
        self.assertEqual(
            result["sessions"][0]["replay_results"]["SPY"]["strategy_version"],
            "REGISTERED_V1R2",
        )


if __name__ == "__main__":
    unittest.main()
