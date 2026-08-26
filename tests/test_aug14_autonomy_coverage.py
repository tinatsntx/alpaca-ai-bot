from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import cast
from unittest import mock

from alpaca_bot import autonomy
from alpaca_bot.autonomy import (
    BOOTSTRAP_ACKNOWLEDGEMENT,
    AutonomyController,
    AutonomyError,
    AutonomyState,
    active_production_paper_risk_profile,
)


UTC = timezone.utc


class Aug14ExecutionAuthorityCoverageTests(unittest.TestCase):
    """Regression proof for the controller-fenced ENTRY authority boundary."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.database = Path(self.temporary.name) / "autonomy.sqlite3"
        self.now = datetime(2026, 8, 14, 15, 0, tzinfo=UTC)
        self.controller = AutonomyController(self.database, now=lambda: self.now)

    def _acknowledge(self, controller: AutonomyController | None = None) -> None:
        (controller or self.controller).acknowledge_bootstrap(
            exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
            credential_rotation_confirmed=True,
            private_credentials_present=True,
            platform_automation_enabled=True,
        )

    def _activate(self, controller: AutonomyController | None = None) -> int:
        selected = controller or self.controller
        self._acknowledge(selected)
        transitions = (
            (
                AutonomyState.READ_ONLY_PREFLIGHT,
                {
                    "bootstrap_receipt_valid": True,
                    "credential_rotation_confirmed": True,
                    "private_credentials_present": True,
                    "platform_automation_enabled": True,
                    "paper_host_exact": True,
                    "live_endpoint_absent": True,
                },
                "BOOTSTRAP_GATES_PASSED",
            ),
            (
                AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                {
                    "read_only_preflight_passed": True,
                    "account_binding_verified": True,
                    "official_session_calendar_loaded": True,
                    "data_streams_healthy": True,
                    "reconciliation_clean": True,
                    "broker_positions_flat": True,
                    "open_orders_zero": True,
                    "unresolved_intents_zero": True,
                },
                "READ_ONLY_PREFLIGHT_PASSED",
            ),
            (
                AutonomyState.DETERMINISTIC_CANARY_READY,
                {
                    "paper_lifecycle_validated": True,
                    "durable_intent_proved": True,
                    "paper_host_verified": True,
                    "broker_acknowledgement_proved": True,
                    "owner_scoped_cancel_proved": True,
                    "fill_and_partial_fill_handling_proved": True,
                    "owned_entry_exit_proved": True,
                    "flat_confirmed": True,
                    "restart_reconciliation_passed": True,
                    "zero_unowned_mutations": True,
                },
                "PAPER_LIFECYCLE_VALIDATED",
            ),
            (
                AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                {
                    "official_regular_session_open": True,
                    "data_fresh": True,
                    "state_integrity_verified": True,
                    "reconciliation_clean": True,
                    "executor_lease_held": True,
                    "risk_policy_exact": True,
                    "daily_loss_within_limit": True,
                    "round_trip_limit_available": True,
                    "gross_exposure_within_limit": True,
                },
                "DETERMINISTIC_CANARY_SESSION_ELIGIBLE",
            ),
        )
        status = None
        for target, facts, reason in transitions:
            status = selected.transition(target, facts=facts, reason_code=reason)
        assert status is not None
        return status.revision

    @staticmethod
    def _reseal_event(
        database: Path, sequence: int, **replacements: object
    ) -> None:
        with closing(sqlite3.connect(database)) as connection:
            encoded = connection.execute(
                "SELECT event_json FROM autonomy_events_v1 WHERE sequence=?",
                (sequence,),
            ).fetchone()[0]
            document = json.loads(encoded)
            document.update(replacements)
            encoded = json.dumps(
                document, sort_keys=True, separators=(",", ":"), ensure_ascii=True
            )
            event_hash = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
            connection.execute(
                "UPDATE autonomy_events_v1 SET event_hash=?,event_json=? WHERE sequence=?",
                (event_hash, encoded, sequence),
            )
            connection.commit()

    def test_unregistered_risk_stage_is_rejected_without_echoing_input(self) -> None:
        unregistered_stage = "UNREGISTERED_PRIVATE_STAGE"
        valid_shaped_hash = "a" * 64

        with self.assertRaises(AutonomyError) as raised:
            active_production_paper_risk_profile(
                active_risk_stage=unregistered_stage,
                risk_policy_sha256=valid_shaped_hash,
            )

        message = str(raised.exception)
        self.assertEqual(
            "active production risk stage and policy hash are not registered",
            message,
        )
        self.assertNotIn(unregistered_stage, message)
        self.assertNotIn(valid_shaped_hash, message)

    def test_machine_evidence_rejects_non_jsonable_values_without_persistence(self) -> None:
        invalid_values = (
            (datetime(2026, 8, 14, 15, 0), "timezone-aware"),
            (object(), "unsupported value"),
        )

        for invalid_value, expected_message in invalid_values:
            with self.subTest(expected_message=expected_message):
                with self.assertRaisesRegex(AutonomyError, expected_message):
                    self.controller.transition(
                        AutonomyState.READ_ONLY_PREFLIGHT,
                        facts={"observed_value": invalid_value},
                        reason_code="MACHINE_EVIDENCE_TEST",
                    )

        status = self.controller.status()
        self.assertEqual(AutonomyState.BOOTSTRAP_REQUIRED, status.state)
        self.assertEqual(0, status.revision)
        self.assertEqual(1, self.controller.verify_event_chain())

    def test_fence_admits_only_the_exact_active_controller_revision(self) -> None:
        active_revision = self._activate()

        with self.controller.execution_authority_fence(
            expected_revision=active_revision
        ) as fenced_revision:
            self.assertEqual(active_revision, fenced_revision)

        with self.assertRaisesRegex(AutonomyError, "revision changed"):
            with self.controller.execution_authority_fence(
                expected_revision=active_revision - 1
            ):
                self.fail("a stale controller revision acquired ENTRY authority")

        revoked = self.controller.trip_safety(
            reason_code="DATA_FRESHNESS_FAILED",
            facts={"safety_failure_detected": True, "data_fresh": False},
        )
        with self.assertRaisesRegex(AutonomyError, "authority is revoked"):
            with self.controller.execution_authority_fence(
                expected_revision=revoked.revision
            ):
                self.fail("a safety trip retained ENTRY authority")

    def test_fence_rejects_non_integer_or_negative_revision_tokens(self) -> None:
        for invalid in (True, -1, "0"):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(AutonomyError, "revision is invalid"):
                    with self.controller.execution_authority_fence(
                        expected_revision=cast(int, invalid)
                    ):
                        self.fail("an invalid revision token reached the database fence")

    def test_fence_rejects_a_coordinated_reseal_of_transition_evidence(self) -> None:
        active_revision = self._activate()
        with closing(sqlite3.connect(self.database)) as connection:
            row = connection.execute(
                "SELECT sequence,event_json FROM autonomy_events_v1 "
                "ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            document = json.loads(row[1])
            document["source"] = AutonomyState.BOOTSTRAP_REQUIRED.value
            encoded = json.dumps(
                document, sort_keys=True, separators=(",", ":"), ensure_ascii=True
            )
            event_hash = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
            connection.execute(
                "UPDATE autonomy_events_v1 SET event_hash=?,event_json=? WHERE sequence=?",
                (event_hash, encoded, row[0]),
            )
            connection.commit()

        with self.assertRaisesRegex(AutonomyError, "transition event is invalid"):
            with self.controller.execution_authority_fence(
                expected_revision=active_revision
            ):
                self.fail("coordinately resealed transition evidence was trusted")

    def test_fence_rejects_state_without_matching_ledger_evidence(self) -> None:
        active_revision = self._activate()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute(
                "UPDATE autonomy_state_v1 SET last_reason_code=? WHERE singleton=1",
                ("UNLEDGERED_REASON",),
            )
            connection.commit()

        with self.assertRaisesRegex(AutonomyError, "differs from event ledger"):
            with self.controller.execution_authority_fence(
                expected_revision=active_revision
            ):
                self.fail("unledgered durable state was trusted")

    def test_fence_detects_state_changed_between_snapshot_and_write_lock(self) -> None:
        active_revision = self._activate()
        original_snapshot = self.controller._bounded_execution_event_snapshot

        def mutate_after_snapshot(
            connection: sqlite3.Connection, *, require_bootstrap: bool = True
        ) -> tuple[
            int,
            tuple[int, str],
            tuple[str, str],
            tuple[str, int, str, str, str],
        ]:
            snapshot = original_snapshot(
                connection, require_bootstrap=require_bootstrap
            )
            with closing(sqlite3.connect(self.database)) as mutator:
                mutator.execute(
                    "UPDATE autonomy_state_v1 SET last_reason_code=? WHERE singleton=1",
                    ("POST_SNAPSHOT_MUTATION",),
                )
                mutator.commit()
            return snapshot

        with mock.patch.object(
            self.controller,
            "_bounded_execution_event_snapshot",
            side_effect=mutate_after_snapshot,
        ):
            with self.assertRaisesRegex(AutonomyError, "snapshot changed"):
                with self.controller.execution_authority_fence(
                    expected_revision=active_revision
                ):
                    self.fail("post-snapshot state mutation acquired ENTRY authority")

    def test_fence_requires_the_durable_bootstrap_to_match_its_event(self) -> None:
        active_revision = self._activate()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("DELETE FROM autonomy_bootstrap_v1 WHERE singleton=1")
            connection.commit()

        with self.assertRaisesRegex(AutonomyError, "bootstrap authority is invalid"):
            with self.controller.execution_authority_fence(
                expected_revision=active_revision
            ):
                self.fail("ENTRY authority survived bootstrap receipt deletion")

    def test_fence_bounds_single_event_material_before_decoding_it(self) -> None:
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute(
                "UPDATE autonomy_events_v1 SET event_json=? WHERE sequence=1",
                ("x" * (autonomy._EXECUTION_FENCE_MAX_EVENT_BYTES + 1),),
            )
            connection.commit()

        with self.assertRaisesRegex(AutonomyError, "bounds exceeded"):
            self.controller.status()

    def test_fence_bounds_total_event_count_before_projecting_the_ledger(self) -> None:
        with closing(sqlite3.connect(self.database)) as connection:
            rows = (
                (
                    "0" * 64,
                    hashlib.sha256(str(index).encode("ascii")).hexdigest(),
                    "{}",
                )
                for index in range(autonomy._EXECUTION_FENCE_MAX_EVENTS)
            )
            connection.executemany(
                "INSERT INTO autonomy_events_v1(prior_hash,event_hash,event_json) "
                "VALUES(?,?,?)",
                rows,
            )
            connection.commit()

        with self.assertRaisesRegex(AutonomyError, "bounds exceeded"):
            self.controller.status()

    def test_fence_bounds_total_ledger_bytes_before_json_projection(self) -> None:
        event_json = "x" * (autonomy._EXECUTION_FENCE_MAX_EVENT_BYTES - 1)
        event_count = (
            autonomy._EXECUTION_FENCE_MAX_EVENT_BYTES_TOTAL
            // (len(event_json) + 128)
        ) + 1
        with closing(sqlite3.connect(self.database)) as connection:
            rows = (
                (
                    "0" * 64,
                    hashlib.sha256(f"event-{index}".encode("ascii")).hexdigest(),
                    event_json,
                )
                for index in range(event_count)
            )
            connection.executemany(
                "INSERT INTO autonomy_events_v1(prior_hash,event_hash,event_json) "
                "VALUES(?,?,?)",
                rows,
            )
            connection.commit()

        with self.assertRaisesRegex(AutonomyError, "bounds exceeded"):
            self.controller.status()

    def test_event_projection_rejects_malformed_hash_json_and_initial_semantics(self) -> None:
        cases = (
            ("prior-hash", "hash is invalid"),
            ("json", "JSON is invalid"),
            ("initial", "initial event is invalid"),
        )
        for name, expected in cases:
            with self.subTest(name=name):
                database = Path(self.temporary.name) / f"{name}.sqlite3"
                controller = AutonomyController(database, now=lambda: self.now)
                if name == "prior-hash":
                    with closing(sqlite3.connect(database)) as connection:
                        connection.execute(
                            "UPDATE autonomy_events_v1 SET prior_hash=? WHERE sequence=1",
                            ("1" * 64,),
                        )
                        connection.commit()
                elif name == "json":
                    with closing(sqlite3.connect(database)) as connection:
                        connection.execute(
                            "UPDATE autonomy_events_v1 SET event_json=? WHERE sequence=1",
                            ("{",),
                        )
                        connection.commit()
                else:
                    self._reseal_event(database, 1, event_type="not_an_initial_event")

                with self.assertRaisesRegex(AutonomyError, expected):
                    controller.status()

    def test_event_projection_rejects_invalid_bootstrap_transition_and_event_type(self) -> None:
        cases = (
            ("bootstrap", "bootstrap event is invalid"),
            ("target", "transition target is invalid"),
            ("event-type", "event type is invalid"),
        )
        for name, expected in cases:
            with self.subTest(name=name):
                database = Path(self.temporary.name) / f"{name}.sqlite3"
                controller = AutonomyController(database, now=lambda: self.now)
                if name == "target":
                    self._activate(controller)
                    with closing(sqlite3.connect(database)) as connection:
                        sequence = connection.execute(
                            "SELECT MAX(sequence) FROM autonomy_events_v1"
                        ).fetchone()[0]
                    self._reseal_event(database, sequence, target="NOT_A_STATE")
                else:
                    self._acknowledge(controller)
                    if name == "bootstrap":
                        self._reseal_event(database, 2, receipt_id="not-a-bootstrap-id")
                    else:
                        self._reseal_event(database, 2, event_type="unknown_authority_event")

                with self.assertRaisesRegex(AutonomyError, expected):
                    controller.status()

    def test_bootstrap_receipt_validation_rejects_shape_json_and_semantic_reseal(self) -> None:
        cases = (
            ("metadata", "bootstrap authority is invalid"),
            ("shape", "bootstrap authority is invalid"),
            ("json", "bootstrap authority is invalid"),
            ("semantics", "bootstrap authority is invalid"),
            ("reseal", "differs from durable receipt"),
        )
        for name, expected in cases:
            with self.subTest(name=name):
                database = Path(self.temporary.name) / f"receipt-{name}.sqlite3"
                controller = AutonomyController(database, now=lambda: self.now)
                self._acknowledge(controller)
                with closing(sqlite3.connect(database)) as connection:
                    if name == "metadata":
                        connection.execute(
                            "UPDATE autonomy_bootstrap_v1 SET receipt_json=? WHERE singleton=1",
                            ("x" * (autonomy._EXECUTION_FENCE_MAX_EVENT_BYTES + 1),),
                        )
                    elif name == "shape":
                        connection.execute(
                            "UPDATE autonomy_bootstrap_v1 SET receipt_id=? WHERE singleton=1",
                            ("z" * 34,),
                        )
                    elif name == "json":
                        connection.execute(
                            "UPDATE autonomy_bootstrap_v1 SET receipt_json=? WHERE singleton=1",
                            ("{",),
                        )
                    else:
                        row = connection.execute(
                            "SELECT receipt_json FROM autonomy_bootstrap_v1 WHERE singleton=1"
                        ).fetchone()
                        document = json.loads(row[0])
                        if name == "semantics":
                            document["paper_host"] = "https://api.alpaca.markets"
                        else:
                            document["acknowledged_at_utc"] = (
                                "2026-08-14T15:00:01+00:00"
                            )
                        encoded = json.dumps(
                            document,
                            sort_keys=True,
                            separators=(",", ":"),
                            ensure_ascii=True,
                        )
                        receipt_hash = hashlib.sha256(
                            encoded.encode("utf-8")
                        ).hexdigest()
                        connection.execute(
                            "UPDATE autonomy_bootstrap_v1 "
                            "SET receipt_id=?,receipt_json=?,receipt_sha256=? WHERE singleton=1",
                            ("bootstrap_" + receipt_hash[:24], encoded, receipt_hash),
                        )
                    connection.commit()

                with self.assertRaisesRegex(AutonomyError, expected):
                    controller.status()

    def test_snapshot_requires_an_initial_event_projection(self) -> None:
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("DELETE FROM autonomy_events_v1")
            connection.commit()

        with self.assertRaisesRegex(AutonomyError, "event projection is invalid"):
            self.controller.status()

    def test_state_validation_rejects_invalid_enum_and_bounded_fields(self) -> None:
        cases = (
            ("metadata", "unavailable or mismatched"),
            ("enum", "policy state is invalid"),
            ("bounds", "policy state bounds exceeded"),
        )
        for name, expected in cases:
            with self.subTest(name=name):
                database = Path(self.temporary.name) / f"state-{name}.sqlite3"
                controller = AutonomyController(database, now=lambda: self.now)
                with closing(sqlite3.connect(database)) as connection:
                    if name == "metadata":
                        connection.execute(
                            "UPDATE autonomy_state_v1 SET revision=? WHERE singleton=1",
                            ("not-an-integer",),
                        )
                    elif name == "enum":
                        connection.execute(
                            "UPDATE autonomy_state_v1 SET state=? WHERE singleton=1",
                            ("NOT_A_STATE",),
                        )
                    else:
                        connection.execute(
                            "UPDATE autonomy_state_v1 SET last_reason_code=? WHERE singleton=1",
                            ("R" * 129,),
                        )
                    connection.commit()

                with self.assertRaisesRegex(AutonomyError, expected):
                    controller.status()

    def test_safety_trip_validation_cannot_create_or_repeat_authority_revocation(self) -> None:
        with self.assertRaisesRegex(AutonomyError, "bounded uppercase"):
            self.controller.trip_safety(
                reason_code="not bounded",
                facts={"safety_failure_detected": True},
            )
        with self.assertRaisesRegex(AutonomyError, "evidence is required"):
            self.controller.trip_safety(
                reason_code="SAFETY_TEST",
                facts={"safety_failure_detected": False},
            )
        with self.assertRaisesRegex(AutonomyError, "no order authority"):
            self.controller.trip_safety(
                reason_code="SAFETY_TEST",
                facts={"safety_failure_detected": True},
            )

        self._activate()
        self.controller.trip_safety(
            reason_code="DATA_FRESHNESS_FAILED",
            facts={"safety_failure_detected": True},
        )
        with self.assertRaisesRegex(AutonomyError, "already in progress"):
            self.controller.trip_safety(
                reason_code="SECOND_FAILURE",
                facts={"safety_failure_detected": True},
            )

    def test_bootstrap_and_transition_inputs_fail_closed_without_state_change(self) -> None:
        naive_database = Path(self.temporary.name) / "naive-clock.sqlite3"
        with self.assertRaisesRegex(AutonomyError, "timezone-aware"):
            AutonomyController(
                naive_database,
                now=lambda: datetime(2026, 8, 14, 15, 0),
            )

        with self.assertRaisesRegex(AutonomyError, "prerequisite"):
            self.controller.acknowledge_bootstrap(
                exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
                credential_rotation_confirmed=True,
                private_credentials_present=False,
                platform_automation_enabled=True,
            )
        with self.assertRaisesRegex(AutonomyError, "facts are required"):
            self.controller.transition(
                AutonomyState.READ_ONLY_PREFLIGHT,
                facts={},
                reason_code="BOOTSTRAP_GATES_PASSED",
            )
        with self.assertRaisesRegex(AutonomyError, "bounded uppercase"):
            self.controller.transition(
                AutonomyState.READ_ONLY_PREFLIGHT,
                facts={"bootstrap_receipt_valid": True},
                reason_code="not bounded",
            )
        with self.assertRaisesRegex(AutonomyError, "valid one-time bootstrap"):
            self.controller.transition(
                AutonomyState.READ_ONLY_PREFLIGHT,
                facts={
                    "bootstrap_receipt_valid": True,
                    "credential_rotation_confirmed": True,
                    "private_credentials_present": True,
                    "platform_automation_enabled": True,
                    "paper_host_exact": True,
                    "live_endpoint_absent": True,
                },
                reason_code="BOOTSTRAP_GATES_PASSED",
            )
        self.assertEqual(0, self.controller.status().revision)


if __name__ == "__main__":
    unittest.main()
