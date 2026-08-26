"""Focused Phase 12 host-boundary and truthful-status regression coverage."""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import alpaca_bot.autonomy_service as autonomy_service_module
from alpaca_bot.autonomy import (
    PAPER_CANARY_RISK_POLICY_HASH,
    AutonomyController,
    AutonomyError,
    active_production_paper_risk_profile,
)
from alpaca_bot.autonomy_service import AutonomyService, AutonomyServiceError
from alpaca_bot.dashboard import _later_watchdog_projection, _safe_utc_timestamp
from alpaca_bot.percent_equity_risk import paper_standard_policy


UTC = timezone.utc


class Phase12ServiceAndUiCoverageTests(unittest.TestCase):
    def test_registered_risk_profiles_and_runtime_fence_reject_invalid_evidence(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / "autonomy.sqlite3"
            now = datetime(2026, 8, 25, 14, 0, tzinfo=UTC)
            controller = AutonomyController(database, now=lambda: now)

            canary = active_production_paper_risk_profile(
                active_risk_stage="PAPER_CANARY",
                risk_policy_sha256=PAPER_CANARY_RISK_POLICY_HASH,
            )
            standard = active_production_paper_risk_profile(
                active_risk_stage="PAPER_STANDARD",
                risk_policy_sha256=paper_standard_policy().policy_sha256,
            )
            self.assertEqual("PAPER_CANARY", canary["effective_stage"])
            self.assertEqual("PAPER_STANDARD", standard["effective_stage"])
            with self.assertRaisesRegex(AutonomyError, "not registered"):
                active_production_paper_risk_profile(
                    active_risk_stage="PAPER_STANDARD",
                    risk_policy_sha256=PAPER_CANARY_RISK_POLICY_HASH,
                )
            with self.assertRaisesRegex(AutonomyError, "evidence is invalid"):
                controller.set_runtime_entry_authority(
                    verified=1,  # type: ignore[arg-type]
                    reason_code="WINDOWS_RUNTIME_CONTRACT_VERIFIED",
                )

            with closing(sqlite3.connect(database)) as connection:
                connection.execute(
                    "UPDATE autonomy_runtime_entry_authority_v1 "
                    "SET updated_at_utc=? WHERE singleton=1",
                    ("not-a-timestamp",),
                )
                connection.commit()
            with self.assertRaisesRegex(AutonomyError, "timestamp is invalid"):
                controller.status()

    def test_host_boundary_initialization_is_broker_free_and_linux_contract_is_fail_closed(
        self,
    ) -> None:
        with (
            tempfile.TemporaryDirectory() as temporary,
            patch.object(autonomy_service_module.sys, "platform", "win32"),
        ):
            root = Path(temporary)
            service = AutonomyService(
                root,
                phase_runner=object(),
                task_verifier=lambda _start, _contract: True,
                task_absence_verifier=lambda: True,
                private_acl_verifier=lambda: True,
                dynamic_capture_integrity_verifier=lambda _root: {},
            )
            initialized = service.initialize_windows_runtime_boundary()
            self.assertEqual(
                "WINDOWS_RUNTIME_BOUNDARY_INITIALIZED", initialized["status"]
            )
            self.assertFalse(initialized["credentials_read"])
            self.assertEqual(0, initialized["broker_clients_created"])
            self.assertEqual(0, initialized["orders_submitted"])
            self.assertTrue((root / "core.sqlite3").is_file())
            self.assertTrue((root / "autonomy" / "session_engine.sqlite3").is_file())

            valid_linux = {
                "status": "INSTALLED",
                "receipt_valid": True,
                "task_contract_valid": True,
                "private_acl_contract_valid": True,
            }
            with (
                patch.object(autonomy_service_module.sys, "platform", "linux"),
                patch.object(
                    service, "_runtime_installation_status", return_value=valid_linux
                ),
            ):
                self.assertEqual(
                    valid_linux, service._require_current_runtime_contract()
                )

            invalid_linux = {**valid_linux, "receipt_valid": False}
            with (
                patch.object(autonomy_service_module.sys, "platform", "linux"),
                patch.object(
                    service, "_runtime_installation_status", return_value=invalid_linux
                ),
                self.assertRaisesRegex(AutonomyServiceError, "did not verify"),
            ):
                service._require_current_runtime_contract()

            with (
                patch.object(autonomy_service_module.sys, "platform", "darwin"),
                self.assertRaisesRegex(AutonomyServiceError, "unsupported"),
            ):
                service._require_current_runtime_contract()

    def test_receipt_projection_rejects_untrusted_time_and_never_infers_recovery_authority(
        self,
    ) -> None:
        self.assertIsNone(_safe_utc_timestamp("not-a-timestamp"))
        self.assertIsNone(_safe_utc_timestamp("2026-08-25T14:00:00"))
        self.assertEqual(
            "2026-08-25T14:00:00+00:00",
            _safe_utc_timestamp("2026-08-25T14:00:00Z"),
        )
        valid_watchdog = {
            "phase": "watchdog",
            "status": "BLOCKED_SAFELY",
            "reason_code": "WINDOWS_RUNTIME_FAULT_CLEARED",
            "observed_at_utc": "2026-08-25T14:00:01Z",
        }
        self.assertEqual(
            {},
            _later_watchdog_projection(
                valid_watchdog, after_utc="2026-08-25T14:00:01Z"
            ),
        )
        projected = _later_watchdog_projection(
            valid_watchdog, after_utc="2026-08-25T14:00:00Z"
        )
        self.assertEqual("WINDOWS_RUNTIME_FAULT_CLEARED", projected["reason_code"])


if __name__ == "__main__":
    unittest.main()
