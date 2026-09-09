from __future__ import annotations

from types import SimpleNamespace
import unittest

from alpaca_bot.autonomy import (
    PAPER_CANARY_RISK_POLICY_HASH,
    AutonomyState,
)
from alpaca_bot.autonomy_service import AutonomyService
from alpaca_bot.status_monitor import project_compact_status
from tests.test_status_monitor import NOW, official_clock, payload


class RenderShutdownStatusProjectionTests(unittest.TestCase):
    def _service(self) -> tuple[AutonomyService, SimpleNamespace]:
        controller_status = SimpleNamespace(
            state=AutonomyState.NO_NEW_ENTRIES,
            paper_order_authority="DISABLED",
            as_dict=lambda: {
                "state": "NO_NEW_ENTRIES",
                "last_reason_code": "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                "paper_order_authority": "DISABLED",
            },
        )
        service = object.__new__(AutonomyService)
        service.controller = SimpleNamespace(status=lambda: controller_status)
        service._heartbeat_status = lambda: {"fresh": True}
        service._scheduler_executor_worker_status = lambda: {"active": False}
        service._phase_work_status = lambda: {"latest_receipt": {}}
        service._full_autonomy_status = lambda **_kwargs: {
            "proven": False,
            "current_session_active": False,
            "current_risk_budget_and_percentage_decision_proven": False,
            "effective_risk_stage": "PAPER_CANARY",
            "risk_policy_sha256": PAPER_CANARY_RISK_POLICY_HASH,
        }
        service._persist_latest_status = lambda _value: None
        return service, controller_status

    @staticmethod
    def _valid_render_installation() -> dict[str, object]:
        return {
            "status": "INSTALLED",
            "receipt_valid": True,
            "task_contract_valid": True,
            "private_acl_contract_valid": True,
            "private_acl_reason_code": "RENDER_HOST_CONTRACT_VALID",
            "platform": "RENDER_BACKGROUND_WORKER",
            "render_service_id_sha256": "1" * 64,
            "render_git_commit": "2" * 40,
            "render_cutover_epoch_sha256": "3" * 64,
        }

    def _same_day_shutdown_document(
        self, task_installation: dict[str, object]
    ) -> dict[str, object]:
        document = payload(
            canary="NOT_ACTIVE",
            full_autonomy="NOT_PROVEN",
            state="NO_NEW_ENTRIES",
            worker_active=False,
            latest_phase="watchdog",
            latest_phase_status="BLOCKED_SAFE",
            latest_reason="RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN",
            market_clock=official_clock("OPEN"),
            session_phase_status="BLOCKED_SAFE",
            session_phase_reason="RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN",
        )
        document["autonomy"]["task_installation"] = task_installation
        document["operator_view"]["autonomy"]["controller_reason"] = (
            "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED"
        )
        return document

    def test_shutdown_marker_does_not_corrupt_render_host_proof_projection(
        self,
    ) -> None:
        service, controller_status = self._service()
        task_status = {
            **self._valid_render_installation(),
            "shutdown_reconciliation_required": True,
        }

        published = service._status(verified_task_status=task_status)

        self.assertEqual(self._valid_render_installation(), published["task_installation"])
        self.assertNotIn(
            "shutdown_reconciliation_required", published["task_installation"]
        )
        self.assertTrue(task_status["shutdown_reconciliation_required"])
        self.assertEqual(AutonomyState.NO_NEW_ENTRIES, controller_status.state)
        self.assertEqual("DISABLED", published["paper_order_authority"])
        compact = project_compact_status(
            self._same_day_shutdown_document(published["task_installation"]),
            now_utc=NOW,
        )
        self.assertEqual(
            "RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN", compact.reason_code
        )

    def test_unknown_render_installation_field_remains_fail_closed(self) -> None:
        service, _ = self._service()
        task_status = {
            **self._valid_render_installation(),
            "unexpected_status_field": True,
        }

        published = service._status(verified_task_status=task_status)

        self.assertTrue(published["task_installation"]["unexpected_status_field"])
        compact = project_compact_status(
            self._same_day_shutdown_document(published["task_installation"]),
            now_utc=NOW,
        )
        self.assertEqual("RENDER_HOST_CONTRACT_NOT_PROVEN", compact.reason_code)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
