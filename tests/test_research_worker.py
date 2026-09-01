from __future__ import annotations

import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from alpaca_bot import cli, research_worker
from alpaca_bot.fixture_manifest import write_fixture_manifest
from alpaca_bot.scheduler import LocalScheduler


UTC = timezone.utc
AS_OF = datetime(2026, 7, 22, 4, 30, tzinfo=UTC)


class ResearchWorkerTests(unittest.TestCase):
    def test_render_512_mib_defers_optional_evolution_without_spawning(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            memory_limit = root / "memory.max"
            memory_limit.write_text(str(512 * 1024 * 1024), encoding="ascii")
            with (
                patch.dict(os.environ, {"RENDER": "true"}, clear=False),
                patch.object(
                    research_worker,
                    "_CGROUP_MEMORY_LIMIT_PATHS",
                    (memory_limit,),
                ),
                patch.object(research_worker.subprocess, "run") as run,
            ):
                receipt = research_worker._run_scheduled_evolution_sidecar(
                    state_root=root,
                    workflow="nightly",
                    as_of=AS_OF,
                )

        self.assertEqual("SKIPPED_SAFE", receipt["status"])
        self.assertEqual(
            "RENDER_MEMORY_BOUND_EVOLUTION_DEFERRED",
            receipt["reason_code"],
        )
        run.assert_not_called()

    def test_render_two_gib_admits_nightly_but_not_weekly_evolution(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            memory_limit = Path(temporary) / "memory.max"
            memory_limit.write_text(str(2 * 1024**3), encoding="ascii")
            with (
                patch.dict(os.environ, {"RENDER": "true"}, clear=False),
                patch.object(
                    research_worker,
                    "_CGROUP_MEMORY_LIMIT_PATHS",
                    (memory_limit,),
                ),
            ):
                self.assertTrue(
                    research_worker._render_evolution_memory_sufficient("nightly")
                )
                self.assertFalse(
                    research_worker._render_evolution_memory_sufficient("weekly")
                )

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.fixtures = (
            self.root / "fixtures" / "one.replay.json",
            self.root / "fixtures" / "two.replay.json",
        )

    def nightly_arguments(self) -> tuple[str, ...]:
        return (
            "--state-root",
            str(self.root),
            "nightly",
            "--as-of",
            AS_OF.isoformat(),
            "--dataset-id",
            "dataset_transport_v1",
        )

    def weekly_arguments(self) -> tuple[str, ...]:
        return (
            "--state-root",
            str(self.root),
            "weekly",
            "--as-of",
            AS_OF.isoformat(),
            "--cycle-id",
            "cycle_transport_v1",
            "--trial-id",
            "trial_transport_v1",
            "--test-start",
            (AS_OF - timedelta(days=20)).isoformat(),
            "--test-end",
            (AS_OF - timedelta(days=1)).isoformat(),
            "--seed",
            "17",
            "--observations",
            str(self.root / "observations.jsonl"),
            "--meta-cycle-id",
            "meta_transport_v1",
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

    def assert_failed_safe(self, payload: dict[str, object]) -> None:
        self.assertEqual("FAILED_SAFE", payload["status"])
        self.assertFalse(payload["model_or_policy_mutated"])
        self.assertFalse(payload["active_model_or_policy_mutated"])
        for field in (
            "provider_calls",
            "provider_writes",
            "broker_clients_created",
            "orders_submitted",
        ):
            self.assertEqual(0, payload[field])

    def test_nightly_nested_result_matches_sealed_manual_cli_shape(self) -> None:
        dataset_id = "dataset_parity_v1"
        output_path = self.root / "shared" / "dataset.jsonl"
        latest_path = self.root / "shared" / "latest_dataset.json"
        fixture_sha256s = tuple(character * 64 for character in "abcd")
        dataset = SimpleNamespace(
            observations=(object(), object()),
            fixture_sha256s=fixture_sha256s,
            no_candidate_fixture_sha256s=(fixture_sha256s[2],),
            rejected_fixtures=(
                SimpleNamespace(
                    fixture_sha256=fixture_sha256s[3],
                    reason_codes=("IMPUTED_OUTCOME_MARK_FORBIDDEN",),
                ),
            ),
            dataset_sha256="e" * 64,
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
                "fixture_count",
                "fixture_sha256s",
                "labeled_fixture_sha256s",
                "no_candidate_session_count",
                "no_candidate_fixture_sha256s",
                "rejected_fixture_count",
                "rejected_fixtures",
                "fixture_partition_complete",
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
        self.assertEqual(4, worker["result"]["fixture_count"])  # type: ignore[index]
        self.assertEqual(
            fixture_sha256s[:2],
            worker["result"]["labeled_fixture_sha256s"],  # type: ignore[index]
        )
        self.assertEqual(
            (fixture_sha256s[2],),
            worker["result"]["no_candidate_fixture_sha256s"],  # type: ignore[index]
        )
        self.assertEqual(1, worker["result"]["rejected_fixture_count"])  # type: ignore[index]
        self.assertEqual(
            (
                {
                    "fixture_sha256": fixture_sha256s[3],
                    "reason_codes": ("IMPUTED_OUTCOME_MARK_FORBIDDEN",),
                },
            ),
            worker["result"]["rejected_fixtures"],  # type: ignore[index]
        )
        self.assertTrue(worker["result"]["fixture_partition_complete"])  # type: ignore[index]
        self.assert_worker_envelope(worker)
        self.assertEqual(
            manual_execute.call_args.kwargs,
            worker_execute.call_args.kwargs,
        )

    def test_nightly_all_rejected_no_trade_batch_returns_no_candidate_status(self) -> None:
        fixture_sha256s = ("a" * 64, "b" * 64)
        dataset = SimpleNamespace(
            observations=(),
            fixture_sha256s=fixture_sha256s,
            no_candidate_fixture_sha256s=(),
            rejected_fixtures=tuple(
                SimpleNamespace(
                    fixture_sha256=fixture_sha256,
                    reason_codes=("IMPUTED_CANDIDATE_DEPENDENCY_NO_TRADE",),
                )
                for fixture_sha256 in fixture_sha256s
            ),
            dataset_sha256="c" * 64,
            output_path=self.root / "all-imputed.jsonl",
            feature_schema=("feature_a", "feature_b"),
        )

        with patch.object(
            research_worker,
            "_execute_meta_dataset",
            return_value=(dataset, self.root / "latest.json"),
        ):
            worker = research_worker.execute_nightly(
                state_root=self.root,
                fixture_paths=self.fixtures,
                dataset_id="dataset_all_imputed_v1",
                as_of=AS_OF,
            )

        self.assert_worker_envelope(worker)
        self.assertEqual(
            "NO_ELIGIBLE_CANDIDATES_NO_MODEL_MUTATION",
            worker["result"]["status"],  # type: ignore[index]
        )
        self.assertEqual(0, worker["result"]["labels_finalized"])  # type: ignore[index]
        self.assertEqual(2, worker["result"]["rejected_fixture_count"])  # type: ignore[index]
        self.assertEqual(
            fixture_sha256s,
            tuple(item["fixture_sha256"] for item in worker["result"]["rejected_fixtures"]),  # type: ignore[index]
        )

    def test_nightly_rejects_incomplete_fixture_partition(self) -> None:
        dataset = SimpleNamespace(
            observations=(object(),),
            fixture_sha256s=("a" * 64, "b" * 64),
            no_candidate_fixture_sha256s=(),
            rejected_fixtures=(),
            dataset_sha256="c" * 64,
            output_path=self.root / "dataset.jsonl",
            feature_schema=("feature_a",),
        )

        with patch.object(
            research_worker,
            "_execute_meta_dataset",
            return_value=(dataset, self.root / "latest.json"),
        ):
            with self.assertRaisesRegex(
                RuntimeError,
                "meta dataset label accounting is incomplete",
            ):
                research_worker.execute_nightly(
                    state_root=self.root,
                    fixture_paths=self.fixtures,
                    dataset_id="dataset_incomplete_partition_v1",
                    as_of=AS_OF,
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

    def test_both_workflows_require_one_fixture_transport(self) -> None:
        for base_arguments in (
            self.nightly_arguments(),
            self.weekly_arguments(),
        ):
            with self.subTest(workflow=base_arguments[2], case="missing"):
                output = StringIO()
                with (
                    patch.object(research_worker, "execute_nightly") as nightly,
                    patch.object(research_worker, "execute_weekly") as weekly,
                    patch.object(
                        research_worker,
                        "_run_scheduled_evolution_sidecar",
                    ) as evolution,
                    redirect_stderr(StringIO()),
                    redirect_stdout(output),
                ):
                    return_code = research_worker.main(base_arguments)
                self.assertEqual(1, return_code)
                self.assert_failed_safe(json.loads(output.getvalue()))
                nightly.assert_not_called()
                weekly.assert_not_called()
                evolution.assert_not_called()

            mixed = (
                *base_arguments,
                "--fixture",
                str(self.fixtures[0]),
                "--fixture-manifest",
                str(self.root / "fixtures.json"),
            )
            with self.subTest(workflow=base_arguments[2], case="mixed"):
                output = StringIO()
                with (
                    patch.object(research_worker, "execute_nightly") as nightly,
                    patch.object(research_worker, "execute_weekly") as weekly,
                    patch.object(
                        research_worker,
                        "_run_scheduled_evolution_sidecar",
                    ) as evolution,
                    redirect_stderr(StringIO()),
                    redirect_stdout(output),
                ):
                    return_code = research_worker.main(mixed)
                self.assertEqual(1, return_code)
                self.assert_failed_safe(json.loads(output.getvalue()))
                nightly.assert_not_called()
                weekly.assert_not_called()
                evolution.assert_not_called()

    def test_nightly_preserves_63_direct_fixture_arguments_in_order(self) -> None:
        fixture_root = self.root / "fixtures"
        fixture_root.mkdir(parents=True)
        fixtures = tuple(
            fixture_root / f"{index:03d}.replay.json"
            for index in reversed(range(63))
        )
        for index, fixture in enumerate(fixtures):
            fixture.write_text(
                f'{{"fixture_index":{index}}}\n',
                encoding="utf-8",
            )
        fixture_arguments = tuple(
            item
            for fixture in fixtures
            for item in ("--fixture", str(fixture))
        )
        expected = {
            "schema_version": research_worker.SCHEMA_VERSION,
            "status": "completed",
        }

        with (
            patch.object(
                research_worker,
                "execute_nightly",
                return_value=dict(expected),
            ) as execute,
            patch.object(
                research_worker,
                "_run_scheduled_evolution_sidecar",
                return_value={"status": "SKIPPED_SAFE"},
            ),
            redirect_stdout(StringIO()),
        ):
            return_code = research_worker.main(
                (*self.nightly_arguments(), *fixture_arguments)
            )

        self.assertEqual(0, return_code)
        execute.assert_called_once()
        self.assertEqual(
            tuple(path.resolve() for path in fixtures),
            execute.call_args.kwargs["fixture_paths"],
        )

    def test_weekly_manifest_scales_and_preserves_verified_order(self) -> None:
        fixtures = []
        fixture_root = self.root / "fixtures"
        fixture_root.mkdir(parents=True)
        for index in reversed(range(241)):
            fixture = fixture_root / f"{index:03d}.replay.json"
            fixture.write_text(f'{{"fixture_index":{index}}}\n', encoding="utf-8")
            fixtures.append(fixture)
        manifest = write_fixture_manifest(
            fixtures,
            self.root / "fixture-input-manifest.json",
        )
        expected_paths = tuple(path.resolve() for path in fixtures)
        expected = {
            "schema_version": research_worker.SCHEMA_VERSION,
            "status": "completed",
        }

        with (
            patch.object(
                research_worker,
                "execute_weekly",
                return_value=dict(expected),
            ) as execute,
            patch.object(
                research_worker,
                "_run_scheduled_evolution_sidecar",
                return_value={"status": "SKIPPED_SAFE"},
            ),
            redirect_stdout(StringIO()),
        ):
            return_code = research_worker.main(
                (
                    *self.weekly_arguments(),
                    "--fixture-manifest",
                    str(manifest),
                )
            )

        self.assertEqual(0, return_code)
        execute.assert_called_once()
        self.assertEqual(
            expected_paths,
            execute.call_args.kwargs["fixture_paths"],
        )

    def test_invalid_manifest_fails_before_any_workflow_execution(self) -> None:
        fixture_root = self.root / "fixtures"
        fixture_root.mkdir(parents=True)
        first = fixture_root / "first.replay.json"
        second = fixture_root / "second.replay.json"
        first.write_text('{"fixture":1}\n', encoding="utf-8")
        second.write_text('{"fixture":2}\n', encoding="utf-8")
        manifest = write_fixture_manifest(
            (first, second),
            self.root / "fixture-input-manifest.json",
        )

        for case in ("tampered", "missing"):
            with self.subTest(case=case):
                second.write_text('{"fixture":2}\n', encoding="utf-8")
                if case == "tampered":
                    second.write_text('{"fixture":"tampered"}\n', encoding="utf-8")
                else:
                    second.unlink()
                output = StringIO()
                with (
                    patch.object(research_worker, "execute_nightly") as nightly,
                    patch.object(research_worker, "execute_weekly") as weekly,
                    patch.object(
                        research_worker,
                        "_run_scheduled_evolution_sidecar",
                    ) as evolution,
                    redirect_stdout(output),
                ):
                    return_code = research_worker.main(
                        (
                            *self.nightly_arguments(),
                            "--fixture-manifest",
                            str(manifest),
                        )
                    )

                payload = json.loads(output.getvalue())
                self.assertEqual(1, return_code)
                self.assert_failed_safe(payload)
                nightly.assert_not_called()
                weekly.assert_not_called()
                evolution.assert_not_called()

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
