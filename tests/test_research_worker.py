from __future__ import annotations

import json
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from alpaca_bot import cli, research_worker
from alpaca_bot.scheduler import LocalScheduler


UTC = timezone.utc
AS_OF = datetime(2026, 7, 22, 4, 30, tzinfo=UTC)


class ResearchWorkerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.fixtures = (
            self.root / "fixtures" / "one.replay.json",
            self.root / "fixtures" / "two.replay.json",
        )

    def assert_worker_envelope(self, payload: dict[str, object]) -> None:
        self.assertEqual("completed", payload["status"])
        self.assertFalse(payload["reused"])
        self.assertFalse(payload["model_or_policy_mutated"])
        self.assertFalse(payload["active_model_or_policy_mutated"])
        self.assertEqual(
            research_worker.WORKER_AUTHORITY,
            payload["worker_authority"],
        )
        self.assertEqual(0, payload["provider_calls"])
        self.assertEqual(0, payload["provider_writes"])
        self.assertEqual(0, payload["broker_clients_created"])
        self.assertEqual(0, payload["orders_submitted"])

    def test_nightly_nested_result_matches_sealed_manual_cli_shape(self) -> None:
        dataset_id = "dataset_parity_v1"
        output_path = self.root / "shared" / "dataset.jsonl"
        latest_path = self.root / "shared" / "latest_dataset.json"
        dataset = SimpleNamespace(
            observations=(object(), object()),
            no_candidate_fixture_sha256s=("a" * 64,),
            dataset_sha256="b" * 64,
            output_path=output_path,
            feature_schema=("feature_a", "feature_b"),
        )

        with (
            patch(
                "alpaca_bot.cli._execute_meta_dataset",
                return_value=(dataset, latest_path),
            ) as manual_execute,
            patch(
                "alpaca_bot.research_worker._execute_meta_dataset",
                return_value=(dataset, latest_path),
            ) as worker_execute,
        ):
            manual = cli._run_scheduler_job(
                "nightly",
                scheduled_for=AS_OF,
                state_root=self.root,
                label_request={
                    "fixture_paths": self.fixtures,
                    "dataset_id": dataset_id,
                    "as_of": AS_OF,
                },
            )
            worker = research_worker.execute_nightly(
                state_root=self.root,
                fixture_paths=self.fixtures,
                dataset_id=dataset_id,
                as_of=AS_OF,
            )

        self.assertEqual(manual["result"], worker["result"])
        self.assertEqual(
            {
                "status",
                "labels_finalized",
                "no_candidate_session_count",
                "dataset_sha256",
                "dataset_path",
                "latest_dataset",
                "feature_schema",
                "paper_fills_used_as_labels",
                "provider_calls",
                "promotion_decisions",
            },
            set(worker["result"]),  # type: ignore[arg-type]
        )
        self.assert_worker_envelope(worker)
        self.assertEqual(
            manual_execute.call_args.kwargs,
            worker_execute.call_args.kwargs,
        )

    def test_weekly_nested_result_matches_sealed_manual_cli_shape(self) -> None:
        cycle_id = "cycle_parity_v1"
        trial_id = "trial_parity_v1"
        meta_cycle_id = "meta_parity_v1"
        test_start = AS_OF - timedelta(days=20)
        test_end = AS_OF - timedelta(days=1)
        observations_path = self.root / "shared" / "observations.jsonl"
        report_path = self.root / "shared" / "report.json"
        latest_report = self.root / "shared" / "latest_report.json"
        latest_meta = self.root / "shared" / "latest_meta.json"
        report = SimpleNamespace(
            status="completed",
            evidence=SimpleNamespace(edge_claim="NO_EDGE_CLAIM"),
            report_sha256="c" * 64,
        )
        trained = SimpleNamespace(
            report={
                "trials": (
                    {"status": "completed"},
                    {"status": "failed"},
                ),
                "gate_result": "FAIL_TO_ADVANCE",
            },
            model=SimpleNamespace(artifact_id="model_parity_v1"),
            artifact_sha256="d" * 64,
            report_sha256="e" * 64,
        )
        research_request = {
            "fixture_paths": self.fixtures,
            "cycle_id": cycle_id,
            "trial_id": trial_id,
            "test_start": test_start,
            "test_end": test_end,
            "seed": 17,
            "sentiment_decisions_path": None,
        }
        meta_request = {
            "observations_path": observations_path,
            "cycle_id": meta_cycle_id,
            "feature_schema": ("feature_a", "feature_b"),
            "as_of": AS_OF,
        }

        with (
            patch(
                "alpaca_bot.cli._execute_offline_research",
                return_value=(report, report_path, latest_report),
            ) as manual_research,
            patch(
                "alpaca_bot.research_worker._execute_offline_research",
                return_value=(report, report_path, latest_report),
            ) as worker_research,
            patch(
                "alpaca_bot.cli._execute_meta_training",
                return_value=(trained, latest_meta, {}),
            ) as manual_training,
            patch(
                "alpaca_bot.research_worker._execute_meta_training",
                return_value=(trained, latest_meta, {}),
            ) as worker_training,
        ):
            manual = cli._run_scheduler_job(
                "weekly",
                scheduled_for=AS_OF,
                state_root=self.root,
                research_request=research_request,
                meta_request=meta_request,
            )
            worker = research_worker.execute_weekly(
                state_root=self.root,
                fixture_paths=self.fixtures,
                cycle_id=cycle_id,
                trial_id=trial_id,
                test_start=test_start,
                test_end=test_end,
                seed=17,
                observations_path=observations_path,
                meta_cycle_id=meta_cycle_id,
                feature_schema=("feature_a", "feature_b"),
                as_of=AS_OF,
            )

        self.assertEqual(manual["result"], worker["result"])
        self.assertEqual(
            {
                "status",
                "trial_count",
                "failed_trial_count",
                "provider_calls",
                "promotion_decisions",
                "edge_claim",
                "report_sha256",
                "immutable_report",
                "latest_report",
                "meta_artifact_id",
                "meta_artifact_sha256",
                "meta_report_sha256",
                "meta_gate_result",
                "latest_meta_report",
                "candidate_artifact_created",
            },
            set(worker["result"]),  # type: ignore[arg-type]
        )
        self.assert_worker_envelope(worker)
        self.assertEqual(
            manual_research.call_args.kwargs,
            worker_research.call_args.kwargs,
        )
        self.assertEqual(
            manual_training.call_args.kwargs,
            worker_training.call_args.kwargs,
        )

    def test_outer_scheduler_retry_executes_worker_body_once(self) -> None:
        scheduler = LocalScheduler(
            self.root / "scheduler.sqlite3",
            now=lambda: AS_OF,
        )
        expected = {
            "status": "completed",
            "result": {"status": "NO_ELIGIBLE_CANDIDATES_NO_MODEL_MUTATION"},
            "worker_authority": research_worker.WORKER_AUTHORITY,
            "provider_calls": 0,
            "provider_writes": 0,
            "broker_clients_created": 0,
            "orders_submitted": 0,
        }

        with patch.object(
            research_worker,
            "execute_nightly",
            return_value=expected,
        ) as execute:

            def handler(_job_id: str) -> dict[str, object]:
                return research_worker.execute_nightly(
                    state_root=self.root,
                    fixture_paths=self.fixtures,
                    dataset_id="dataset_outer_retry_v1",
                    as_of=AS_OF,
                )

            first = scheduler.run_once(
                job_name="autonomy_nightly_retry_contract",
                lane="research",
                scheduled_for=AS_OF,
                owner="autonomy-service-first",
                handler=handler,
            )
            retry = scheduler.run_once(
                job_name="autonomy_nightly_retry_contract",
                lane="research",
                scheduled_for=AS_OF,
                owner="autonomy-service-retry",
                handler=handler,
            )

        self.assertFalse(first.reused)
        self.assertTrue(retry.reused)
        self.assertEqual(first.result, retry.result)
        self.assertEqual(expected, first.result)
        execute.assert_called_once()
        self.assertEqual(1, len(scheduler.jobs()))

    def test_main_failure_output_is_sanitized_and_zero_authority(self) -> None:
        secret_marker = "PRIVATE_PROVIDER_PAYLOAD_MUST_NOT_APPEAR"
        output = StringIO()
        arguments = (
            "--state-root",
            str(self.root),
            "nightly",
            "--as-of",
            AS_OF.isoformat(),
            "--fixture",
            str(self.fixtures[0]),
            "--dataset-id",
            "dataset_failure_v1",
        )

        with (
            patch.object(
                research_worker,
                "execute_nightly",
                side_effect=RuntimeError(secret_marker),
            ),
            redirect_stdout(output),
        ):
            return_code = research_worker.main(arguments)

        raw = output.getvalue()
        payload = json.loads(raw)
        self.assertEqual(1, return_code)
        self.assertNotIn(secret_marker, raw)
        self.assertEqual(
            {
                "schema_version",
                "status",
                "error_type",
                "message",
                "model_or_policy_mutated",
                "active_model_or_policy_mutated",
                "provider_calls",
                "provider_writes",
                "broker_clients_created",
                "orders_submitted",
            },
            set(payload),
        )
        self.assertEqual("FAILED_SAFE", payload["status"])
        self.assertEqual("RuntimeError", payload["error_type"])
        self.assertEqual("offline research worker failed closed", payload["message"])
        self.assertFalse(payload["model_or_policy_mutated"])
        self.assertFalse(payload["active_model_or_policy_mutated"])
        for field in (
            "provider_calls",
            "provider_writes",
            "broker_clients_created",
            "orders_submitted",
        ):
            self.assertEqual(0, payload[field])


if __name__ == "__main__":
    unittest.main()
