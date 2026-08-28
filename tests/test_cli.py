from __future__ import annotations

from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import shutil
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from alpaca_bot import cli
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.model_registry import (
    EvidenceStage,
    ImmutableModelRegistry,
    LifecycleState,
    PromotionEvidenceReceipt,
)
from tests.test_model_registry_v4 import qualitative_gates, run_reports, sealed_artifact


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests" / "fixtures" / "replay_session.json"


class CliTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state_root = Path(self.temp.name) / "runtime"

    def run_cli(self, *arguments: str) -> tuple[int, dict[str, object]]:
        output = io.StringIO()
        with redirect_stdout(output):
            code = cli.main(
                ["--state-root", str(self.state_root), *arguments]
            )
        value = json.loads(output.getvalue())
        self.assertIsInstance(value, dict)
        return code, value

    def env_file(self, body: str) -> Path:
        path = Path(self.temp.name) / ".env"
        path.write_text(body, encoding="utf-8")
        return path

    def test_status_is_sanitized_and_paper_only(self) -> None:
        code, payload = self.run_cli("status")
        self.assertEqual(0, code)
        self.assertEqual("PAPER_EXECUTION_PATH_VALIDATED", payload["completion_label"])
        self.assertTrue(payload["paper_only"])
        self.assertFalse(payload["live_order_routing"])
        self.assertIn(
            payload["champion_source"],
            {"static_no_trade_baseline", "runtime_registry"},
        )

    def test_missing_private_champion_artifact_defaults_to_no_trade(self) -> None:
        missing = Path(self.temp.name) / "clean-checkout" / "champion.json"
        champion = cli._static_no_trade_champion(missing)
        self.assertEqual("NO_TRADE", champion["artifact_id"])
        self.assertEqual("NO_TRADE", champion["lifecycle_state"])
        self.assertEqual("NO_VALIDATED_CHALLENGER", champion["reason_code"])
        self.assertIsNone(champion["artifact_sha256"])
        self.assertFalse(missing.exists())

    def test_present_invalid_champion_artifact_still_fails_closed(self) -> None:
        path = Path(self.temp.name) / "invalid-champion.json"
        path.write_text('{"artifact_id":"PAPER_CHAMPION"', encoding="utf-8")
        with self.assertRaises(json.JSONDecodeError):
            cli._static_no_trade_champion(path)

    def test_replay_is_deterministic_and_network_free(self) -> None:
        code, payload = self.run_cli(
            "replay",
            "--fixture",
            str(FIXTURE),
            "--verify-determinism",
        )
        self.assertEqual(0, code)
        self.assertEqual("PASSED", payload["status"])
        self.assertTrue(payload["determinism_verified"])
        self.assertEqual(0, payload["network_calls"])
        self.assertGreaterEqual(payload["risk_decision_count"], 1)
        persisted = self.state_root / "replay" / "latest.json"
        self.assertTrue(persisted.is_file())
        self.assertEqual("PASSED", json.loads(persisted.read_text())["status"])

    def test_fixture_shadow_never_claims_live_data_or_orders(self) -> None:
        with patch(
            "alpaca_bot.replay.ReplayEngine.run",
            side_effect=AssertionError("fixture shadow invoked ReplayEngine.run"),
        ), patch(
            "alpaca_bot.domain.build_order_intent",
            side_effect=AssertionError("fixture shadow built an order intent"),
        ), patch(
            "alpaca_bot.domain.deterministic_client_order_id",
            side_effect=AssertionError("fixture shadow built a client order ID"),
        ):
            code, payload = self.run_cli("shadow", "--fixture", str(FIXTURE))
        self.assertEqual(0, code)
        self.assertEqual("historical_fixture_shadow", payload["run_label"])
        self.assertTrue(payload["shadow_only"])
        self.assertEqual(0, payload["orders_submitted"])
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", payload["deterministic_execution_policy"])
        self.assertEqual("SHADOW_ONLY", payload["adaptive_model_authority"])
        self.assertEqual("NONE", payload["strategy_edge_claim"])
        self.assertEqual("FORBIDDEN", payload["live_money_execution"])
        for field in (
            "broker_clients_constructed",
            "order_intents_created",
            "client_order_ids_created",
            "order_submissions",
            "order_cancellations",
            "order_replacements",
            "broker_position_mutations",
            "provider_writes",
            "network_calls",
        ):
            self.assertEqual(0, payload[field], field)
        self.assertIn("no ReplayEngine execution", payload["note"])
        persisted = self.state_root / "live-shadow" / "latest_status.json"
        self.assertTrue(persisted.is_file())
        self.assertTrue(json.loads(persisted.read_text())["shadow_only"])

    def test_live_shadow_composes_bounded_get_only_counterfactual_run(self) -> None:
        now = datetime(2026, 7, 20, 14, 0, tzinfo=timezone.utc)
        session = session_from_eastern(
            now.date(),
            calendar_version="cli-live-shadow-test",
            source="alpaca_paper_v2_calendar",
        )
        calendar = OfficialSessionCalendar(
            (session,),
            covered_dates=(now.date(),),
            calendar_name="XNYS",
            calendar_version="cli-live-shadow-test",
            source="alpaca_paper_v2_calendar",
        )
        calendar_adapter = Mock()
        calendar_adapter.calendar.return_value = calendar
        calendar_constructor = Mock(return_value=calendar_adapter)
        data_adapter = object()
        data_constructor = Mock(return_value=data_adapter)
        source = Mock()
        source.collect.return_value = SimpleNamespace(
            events=(),
            terminal_reason="poll_limit_reached",
            polls=3,
            duplicate_quotes_suppressed=0,
        )
        source_constructor = Mock(return_value=source)
        env_path = self.env_file(
            "ALPACA_API_KEY=rotated-read-key\n"
            "ALPACA_SECRET_KEY=rotated-read-secret\n"
            "AAB4_CREDENTIALS_ROTATED=true\n"
        )

        with patch.object(cli, "_shadow_clock", return_value=now), patch(
            "alpaca_bot.market_data_adapter.AlpacaOfficialCalendarRest",
            calendar_constructor,
        ), patch(
            "alpaca_bot.market_data_adapter.AlpacaMarketDataRest",
            data_constructor,
        ), patch(
            "alpaca_bot.live_shadow.BoundedRestShadowSource",
            source_constructor,
        ), patch(
            "urllib.request.urlopen",
            side_effect=AssertionError("live shadow attempted real HTTP"),
        ), patch(
            "socket.create_connection",
            side_effect=AssertionError("live shadow attempted real network"),
        ):
            code, payload = self.run_cli(
                "shadow",
                "--symbol",
                "QQQ",
                "--feed",
                "sip",
                "--duration-seconds",
                "120",
                "--max-polls",
                "3",
                "--poll-seconds",
                "0.25",
                "--max-events",
                "17",
                "--env-file",
                str(env_path),
            )

        self.assertEqual(0, code)
        self.assertEqual("COMPLETED", payload["status"])
        self.assertEqual("live_data_shadow", payload["run_label"])
        self.assertEqual("NO_TRADE", payload["active_order_authority"])
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", payload["deterministic_execution_policy"])
        self.assertEqual("SHADOW_ONLY", payload["adaptive_model_authority"])
        self.assertEqual("NONE", payload["strategy_edge_claim"])
        self.assertEqual("FORBIDDEN", payload["live_money_execution"])
        self.assertEqual(0, payload["orders_submitted"])
        self.assertTrue(payload["counterfactual_production_risk_evaluation"])
        self.assertTrue(payload["fixed_alpaca_get_adapters_only"])
        self.assertEqual(0, payload["provider_writes"])
        self.assertFalse(payload["secret_values_included"])
        self.assertFalse(payload["provider_response_payloads_included"])
        self.assertEqual("QQQ", payload["symbol"])
        self.assertEqual("sip", payload["feed"])
        self.assertEqual(
            "CONTEXT_GATED_ORB_FROZEN_V1",
            payload["selected_research_model_id"],
        )
        self.assertEqual(3, payload["capture"]["polls"])
        self.assertEqual(17, payload["bounds"]["max_events"])
        self.assertNotIn("rotated-read", json.dumps(payload))

        calendar_constructor.assert_called_once()
        data_constructor.assert_called_once()
        self.assertNotIn("origin", calendar_constructor.call_args.kwargs)
        self.assertNotIn("origin", data_constructor.call_args.kwargs)
        self.assertEqual(data_adapter, source_constructor.call_args.args[0])
        self.assertEqual(3, source_constructor.call_args.kwargs["max_polls"])
        self.assertEqual(
            timedelta(milliseconds=250),
            source_constructor.call_args.kwargs["poll_interval"],
        )
        self.assertEqual(17, source.collect.call_args.kwargs["max_events"])
        self.assertEqual("QQQ", source.collect.call_args.kwargs["symbol"])
        self.assertEqual("sip", source.collect.call_args.kwargs["feed"])

        persisted = self.state_root / "live-shadow" / "latest_status.json"
        stored = json.loads(persisted.read_text(encoding="utf-8"))
        self.assertEqual("NO_TRADE", stored["active_order_authority"])
        self.assertEqual(0, stored["orders_submitted"])
        self.assertNotIn("runtime_report", stored)
        status_code, status = self.run_cli("status")
        self.assertEqual(0, status_code)
        self.assertEqual("live_shadow_counterfactual", status["pipeline"]["scenario"])
        self.assertEqual(0, status["pipeline"]["candidate_count"])
        self.assertEqual(0, status["pipeline"]["risk_decision_count"])
        self.assertEqual(0, status["pipeline"]["intent_count"])
        self.assertEqual(0, status["pipeline"]["execution_count"])
        self.assertEqual("NO_TRADE", status["pipeline"]["active_order_authority"])
        self.assertEqual(
            "ORB_30M_EXPIRY_5M_V1",
            status["pipeline"]["deterministic_execution_policy"],
        )
        self.assertEqual("SHADOW_ONLY", status["pipeline"]["adaptive_model_authority"])
        self.assertEqual("NONE", status["pipeline"]["strategy_edge_claim"])

    def test_live_shadow_official_closure_skips_market_data(self) -> None:
        now = datetime(2026, 7, 18, 14, 0, tzinfo=timezone.utc)
        calendar = OfficialSessionCalendar(
            (),
            covered_dates=(now.date(),),
            calendar_name="XNYS",
            calendar_version="cli-closure-test",
            source="alpaca_paper_v2_calendar",
        )
        calendar_adapter = Mock()
        calendar_adapter.calendar.return_value = calendar
        data_constructor = Mock(
            side_effect=AssertionError("market data must not exist on an official closure")
        )
        env_path = self.env_file(
            "ALPACA_API_KEY=rotated-read-key\n"
            "ALPACA_SECRET_KEY=rotated-read-secret\n"
            "AAB4_CREDENTIALS_ROTATED=true\n"
        )

        with patch.object(cli, "_shadow_clock", return_value=now), patch(
            "alpaca_bot.market_data_adapter.AlpacaOfficialCalendarRest",
            return_value=calendar_adapter,
        ), patch(
            "alpaca_bot.market_data_adapter.AlpacaMarketDataRest",
            data_constructor,
        ), patch(
            "urllib.request.urlopen",
            side_effect=AssertionError("closure check attempted real HTTP"),
        ):
            code, payload = self.run_cli(
                "shadow", "--duration-seconds", "30", "--env-file", str(env_path)
            )

        self.assertEqual(0, code)
        self.assertEqual("NO_SESSION_ACTIVITY", payload["status"])
        self.assertEqual("official_calendar_closed", payload["terminal_reason"])
        self.assertEqual("OFFICIAL_CLOSURE", payload["market_clock"]["status"])
        self.assertEqual("NO_TRADE", payload["active_order_authority"])
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", payload["deterministic_execution_policy"])
        self.assertEqual("SHADOW_ONLY", payload["adaptive_model_authority"])
        self.assertEqual(0, payload["orders_submitted"])
        data_constructor.assert_not_called()

    def test_live_shadow_rotation_gate_precedes_composition(self) -> None:
        env_path = self.env_file(
            "ALPACA_API_KEY=unrotated-key\n"
            "ALPACA_SECRET_KEY=unrotated-secret\n"
            "AAB4_CREDENTIALS_ROTATED=false\n"
        )
        with patch.object(cli, "_run_live_shadow_after_rotation") as composition:
            code, payload = self.run_cli("shadow", "--env-file", str(env_path))
        self.assertEqual(cli.EXIT_BLOCKED, code)
        self.assertEqual("CREDENTIAL_ROTATION_REQUIRED", payload["reason_code"])
        composition.assert_not_called()

    def test_capture_history_composes_get_only_and_persists_redacted_result(self) -> None:
        now = datetime(2026, 7, 20, 15, 0, tzinfo=timezone.utc)
        session = session_from_eastern(
            datetime(2026, 7, 17, tzinfo=timezone.utc).date(),
            calendar_version="cli-historical-capture-test",
            source="alpaca_paper_v2_calendar",
        )
        fixture_path = (
            self.state_root
            / "research"
            / "fixtures"
            / f"SPY-{session.session_date.isoformat()}-{'a' * 64}.json"
        )
        manifest_path = fixture_path.with_suffix(".manifest.json")
        capture_result = SimpleNamespace(
            fixture_path=fixture_path,
            fixture_sha256="a" * 64,
            manifest_path=manifest_path,
            manifest_sha256="b" * 64,
            calendar_checksum="c" * 64,
            session=session,
            source_bar_count=390,
            source_quote_count=12_345,
            selected_quote_count=4_321,
            fixture_event_count=4_713,
        )
        calendar_adapter = object()
        market_data_adapter = object()
        calendar_constructor = Mock(return_value=calendar_adapter)
        market_data_constructor = Mock(return_value=market_data_adapter)
        capture_engine = Mock()
        capture_engine.capture.return_value = capture_result
        capture_constructor = Mock(return_value=capture_engine)
        env_path = self.env_file(
            "ALPACA_API_KEY=rotated-capture-key\n"
            "ALPACA_SECRET_KEY=rotated-capture-secret\n"
            "AAB4_CREDENTIALS_ROTATED=true\n"
        )

        with patch.object(
            cli, "_historical_capture_clock", return_value=now
        ) as capture_clock, patch(
            "alpaca_bot.market_data_adapter.AlpacaOfficialCalendarRest",
            calendar_constructor,
        ), patch(
            "alpaca_bot.market_data_adapter.AlpacaMarketDataRest",
            market_data_constructor,
        ), patch(
            "alpaca_bot.historical_capture.HistoricalFixtureCapture",
            capture_constructor,
        ), patch(
            "urllib.request.urlopen",
            side_effect=AssertionError("capture-history attempted real HTTP"),
        ), patch(
            "socket.create_connection",
            side_effect=AssertionError("capture-history attempted real network"),
        ):
            code, payload = self.run_cli(
                "capture-history",
                "--date",
                "2026-07-17",
                "--symbol",
                "SPY",
                "--feed",
                "iex",
                "--scenario",
                "stressed",
                "--seed",
                "23",
                "--deadline-seconds",
                "90",
                "--env-file",
                str(env_path),
            )

        self.assertEqual(0, code)
        self.assertEqual("CAPTURED", payload["status"])
        self.assertEqual("HISTORICAL_RECONSTRUCTION_ONLY", payload["classification"])
        self.assertTrue(payload["fixed_alpaca_get_adapters_only"])
        self.assertEqual(0, payload["provider_writes"])
        self.assertEqual(0, payload["orders_submitted"])
        self.assertEqual("NO_TRADE", payload["active_order_authority"])
        self.assertFalse(payload["secret_values_included"])
        self.assertFalse(payload["provider_response_payloads_included"])
        self.assertEqual(str(fixture_path), payload["fixture"]["path"])
        self.assertEqual("a" * 64, payload["fixture"]["sha256"])
        self.assertEqual(str(manifest_path), payload["manifest"]["path"])
        self.assertEqual("b" * 64, payload["manifest"]["sha256"])
        self.assertEqual(4_713, payload["fixture"]["event_count"])
        self.assertEqual(90, payload["bounds"]["deadline_seconds"])

        calendar_constructor.assert_called_once_with(
            api_key="rotated-capture-key",
            secret_key="rotated-capture-secret",
            clock=capture_clock,
        )
        market_data_constructor.assert_called_once_with(
            api_key="rotated-capture-key",
            secret_key="rotated-capture-secret",
            clock=capture_clock,
        )
        capture_constructor.assert_called_once_with(
            calendar_rest=calendar_adapter,
            market_data_rest=market_data_adapter,
        )
        request = capture_engine.capture.call_args.args[0]
        self.assertEqual(session.session_date, request.session_date)
        self.assertEqual("SPY", request.symbol)
        self.assertEqual("iex", request.feed.value)
        self.assertEqual("stressed", request.scenario)
        self.assertEqual(23, request.seed)
        self.assertEqual(
            (self.state_root / "research" / "fixtures").resolve(),
            request.output_directory,
        )
        self.assertEqual(now + timedelta(seconds=90), request.deadline_at_utc)

        persisted = self.state_root / "research" / "latest_capture.json"
        self.assertTrue(persisted.is_file())
        stored = json.loads(persisted.read_text(encoding="utf-8"))
        self.assertEqual("CAPTURED", stored["status"])
        self.assertEqual("a" * 64, stored["fixture"]["sha256"])
        self.assertEqual("b" * 64, stored["manifest"]["sha256"])
        self.assertNotIn("runtime_report", stored)
        public_text = json.dumps(payload, sort_keys=True) + persisted.read_text(
            encoding="utf-8"
        )
        self.assertNotIn("rotated-capture-key", public_text)
        self.assertNotIn("rotated-capture-secret", public_text)

    def test_capture_history_rotation_gate_precedes_composition(self) -> None:
        env_path = self.env_file(
            "ALPACA_API_KEY=unrotated-capture-key\n"
            "ALPACA_SECRET_KEY=unrotated-capture-secret\n"
            "AAB4_CREDENTIALS_ROTATED=false\n"
        )
        with patch.object(cli, "_run_historical_capture_after_rotation") as composition:
            code, payload = self.run_cli(
                "capture-history",
                "--date",
                "2026-07-17",
                "--env-file",
                str(env_path),
            )

        self.assertEqual(cli.EXIT_BLOCKED, code)
        self.assertEqual("CREDENTIAL_ROTATION_REQUIRED", payload["reason_code"])
        self.assertEqual(0, payload["orders_submitted"])
        composition.assert_not_called()
        self.assertFalse(
            (self.state_root / "research" / "latest_capture.json").exists()
        )
        self.assertNotIn("unrotated-capture", json.dumps(payload, sort_keys=True))

    def test_research_command_registers_and_persists_honest_trial(self) -> None:
        code, payload = self.run_cli(
            "research",
            "--fixture",
            str(FIXTURE),
            "--cycle-id",
            "cycle_cli_research",
            "--trial-id",
            "trial_cli_research",
            "--test-start",
            "2026-07-01T00:00:00Z",
            "--test-end",
            "2026-08-01T00:00:00Z",
        )
        self.assertEqual(0, code)
        self.assertEqual("COMPLETED", payload["status"])
        self.assertEqual("NO_EDGE_CLAIM", payload["evidence"]["edge_claim"])
        self.assertFalse(payload["paper_fills_used_as_alpha_labels"])
        self.assertTrue((self.state_root / "research" / "latest_report.json").is_file())
        events = (self.state_root / "research" / "trials.jsonl").read_text().splitlines()
        self.assertEqual(2, len(events))

    def test_train_meta_builds_bounded_immutable_research_overlay(self) -> None:
        from alpaca_bot.domain import canonical_json
        from tests.test_meta_trainer import observations

        dataset = Path(self.temp.name) / "meta-observations.jsonl"
        dataset.write_text(
            "\n".join(canonical_json(item.to_dict()) for item in observations()) + "\n",
            encoding="utf-8",
        )
        code, payload = self.run_cli(
            "train-meta",
            "--observations",
            str(dataset),
            "--cycle-id",
            "cycle_cli_meta",
            "--feature",
            "signal",
            "--feature",
            "volatility",
            "--as-of",
            "2026-01-01T00:00:00Z",
        )

        self.assertEqual(0, code)
        self.assertEqual("EVIDENCE_ELIGIBLE", payload["status"])
        self.assertEqual("RESEARCH_OVERLAY_ONLY", payload["authority"])
        self.assertFalse(payload["automatic_promotion"])
        self.assertEqual(0, payload["orders_submitted"])
        self.assertTrue(Path(payload["artifact_path"]).is_file())
        self.assertTrue(Path(payload["report_path"]).is_file())
        self.assertTrue(
            (self.state_root / "meta-training" / "latest_report.json").is_file()
        )
        self.assertEqual(
            8,
            len(
                (self.state_root / "meta-training" / "attempts.jsonl")
                .read_text()
                .splitlines()
            ),
        )

    def test_meta_dataset_command_and_nightly_job_finalize_market_labels(self) -> None:
        from tests.test_meta_dataset import mature_fixture

        fixture = mature_fixture(
            Path(self.temp.name), "cli_mature", outcome="winner"
        )
        code, payload = self.run_cli(
            "build-meta-dataset",
            "--fixture",
            str(fixture),
            "--dataset-id",
            "dataset_cli_manual",
            "--as-of",
            "2026-09-01T12:00:00Z",
        )
        self.assertEqual(0, code)
        self.assertEqual("MATURE_MARKET_LABELS_FINALIZED", payload["status"])
        self.assertEqual(1, payload["observation_count"])
        self.assertEqual(0, payload["provider_calls"])
        self.assertEqual(0, payload["orders_submitted"])
        self.assertFalse(payload["paper_fills_used_as_labels"])
        self.assertTrue(Path(payload["dataset_path"]).is_file())

        arguments = (
            "nightly",
            "--as-of",
            "2026-09-01T23:00:00Z",
            "--fixture",
            str(fixture),
        )
        first_code, first = self.run_cli(*arguments)
        second_code, second = self.run_cli(*arguments)
        self.assertEqual(0, first_code)
        self.assertEqual(0, second_code)
        self.assertFalse(first["reused"])
        self.assertTrue(second["reused"])
        self.assertEqual(first["job_id"], second["job_id"])
        self.assertEqual(
            "MATURE_MARKET_LABELS_FINALIZED_NO_MODEL_MUTATION",
            first["result"]["status"],
        )
        self.assertEqual(1, first["result"]["labels_finalized"])
        self.assertFalse(first["result"]["paper_fills_used_as_labels"])
        self.assertFalse(first["model_or_policy_mutated"])

    def test_meta_dataset_results_bind_mixed_batch_rejection_partition(self) -> None:
        from tests.test_meta_dataset import (
            mark_meta_outcome_imputed,
            mature_fixture,
        )

        fixture_root = Path(self.temp.name)
        valid = mature_fixture(
            fixture_root, "cli_partition_valid", outcome="winner"
        )
        imputed = mark_meta_outcome_imputed(
            mature_fixture(
                fixture_root,
                "cli_partition_imputed",
                outcome="winner",
                day_offset=1,
            ),
            "cli_partition_imputed",
        )
        fixture_arguments = (
            "--fixture",
            str(valid),
            "--fixture",
            str(imputed),
        )

        code, payload = self.run_cli(
            "build-meta-dataset",
            *fixture_arguments,
            "--dataset-id",
            "dataset_cli_partition",
            "--as-of",
            "2026-09-01T12:00:00Z",
        )

        self.assertEqual(0, code)
        self.assertEqual(2, payload["schema_version"])
        self.assertEqual(2, payload["fixture_count"])
        self.assertEqual(1, payload["observation_count"])
        self.assertEqual(1, len(payload["labeled_fixture_sha256s"]))
        self.assertEqual(0, payload["no_candidate_session_count"])
        self.assertEqual([], payload["no_candidate_fixture_sha256s"])
        self.assertEqual(1, payload["rejected_fixture_count"])
        self.assertEqual(
            ["IMPUTED_OUTCOME_MARK_FORBIDDEN"],
            payload["rejected_fixtures"][0]["reason_codes"],
        )
        self.assertTrue(payload["fixture_partition_complete"])
        labeled = set(payload["labeled_fixture_sha256s"])
        rejected = {
            item["fixture_sha256"] for item in payload["rejected_fixtures"]
        }
        self.assertFalse(labeled & rejected)
        self.assertEqual(set(payload["fixture_sha256s"]), labeled | rejected)
        self.assertEqual(
            1,
            len(
                tuple(
                    line
                    for line in Path(payload["dataset_path"])
                    .read_text(encoding="utf-8")
                    .splitlines()
                    if line
                )
            ),
        )
        latest = json.loads(
            Path(payload["latest_dataset"]).read_text(encoding="utf-8")
        )
        self.assertEqual(
            {
                "schema_version",
                "status",
                "dataset_id",
                "dataset_sha256",
                "dataset_path",
                "observation_count",
                "fixture_count",
                "fixture_sha256s",
                "labeled_fixture_sha256s",
                "no_candidate_session_count",
                "no_candidate_fixture_sha256s",
                "rejected_fixture_count",
                "rejected_fixtures",
                "fixture_partition_complete",
                "feature_schema",
                "as_of_utc",
                "label_source",
                "paper_fills_used_as_labels",
                "provider_calls",
                "orders_submitted",
            },
            set(latest),
        )
        for key in (
            "fixture_count",
            "fixture_sha256s",
            "labeled_fixture_sha256s",
            "no_candidate_session_count",
            "no_candidate_fixture_sha256s",
            "rejected_fixture_count",
            "rejected_fixtures",
            "fixture_partition_complete",
        ):
            self.assertEqual(payload[key], latest[key])

        nightly_code, nightly = self.run_cli(
            "nightly",
            "--as-of",
            "2026-09-01T23:00:00Z",
            *fixture_arguments,
        )
        self.assertEqual(0, nightly_code)
        result = nightly["result"]
        self.assertEqual(1, result["labels_finalized"])
        self.assertEqual(1, result["rejected_fixture_count"])
        self.assertEqual(
            payload["rejected_fixtures"], result["rejected_fixtures"]
        )
        self.assertTrue(result["fixture_partition_complete"])
        self.assertFalse(
            set(result["labeled_fixture_sha256s"])
            & {
                item["fixture_sha256"] for item in result["rejected_fixtures"]
            }
        )

    def test_meta_dataset_partition_rejects_unknown_or_unordered_reasons(self) -> None:
        from alpaca_bot.meta_dataset import (
            MetaDatasetFixtureRejection,
            MetaDatasetResult,
        )

        fixture_sha256 = "a" * 64

        def result_with_reasons(reason_codes: tuple[str, ...]) -> MetaDatasetResult:
            return MetaDatasetResult(
                observations=(),
                output_path=Path(self.temp.name) / "unused.jsonl",
                dataset_sha256="b" * 64,
                fixture_sha256s=(fixture_sha256,),
                rejected_fixtures=(
                    MetaDatasetFixtureRejection(
                        fixture_sha256=fixture_sha256,
                        reason_codes=reason_codes,
                    ),
                ),
            )

        with self.assertRaisesRegex(
            RuntimeError, "meta dataset rejection accounting is invalid"
        ):
            cli._meta_dataset_partition(
                result_with_reasons(("UNKNOWN_FUTURE_REASON",))
            )
        with self.assertRaisesRegex(
            RuntimeError, "meta dataset rejection accounting is invalid"
        ):
            cli._meta_dataset_partition(
                result_with_reasons(
                    (
                        "IMPUTED_OUTCOME_MARK_FORBIDDEN",
                        "IMPUTED_ENTRY_MARK_FORBIDDEN",
                    )
                )
            )

    def test_dashboard_snapshot_is_read_only(self) -> None:
        code, payload = self.run_cli("dashboard", "--snapshot-only")
        self.assertEqual(0, code)
        self.assertEqual("PAPER_EXECUTION_PATH_VALIDATED", payload["completion_label"])
        self.assertIn("risk", payload)
        self.assertIn("autonomy", payload)
        autonomy = payload["autonomy"]
        self.assertEqual("NOT_INSTALLED", autonomy["autonomous_scheduler"])
        self.assertEqual("DISABLED", autonomy["paper_order_authority"])
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN", autonomy["live_money_authority"]
        )

    def test_dashboard_autonomy_status_fails_closed_on_content_tampering(self) -> None:
        status_dir = self.state_root / "autonomy"
        status_dir.mkdir(parents=True)
        document = {
            "status": "READY",
            "state": "DETERMINISTIC_CANARY_READY",
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            "sanitized": True,
        }
        encoded = json.dumps(
            document, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode("utf-8")
        document["status_sha256"] = hashlib.sha256(encoded).hexdigest()
        path = status_dir / "latest_status.json"
        path.write_text(json.dumps(document), encoding="utf-8")

        trusted = cli._autonomy_status_snapshot(self.state_root)
        self.assertEqual("DETERMINISTIC_CANARY_READY", trusted["state"])

        document["state"] = "DETERMINISTIC_CANARY_ACTIVE"
        path.write_text(json.dumps(document), encoding="utf-8")
        failed_closed = cli._autonomy_status_snapshot(self.state_root)
        self.assertEqual("TAMPERED_FAIL_CLOSED", failed_closed["status"])
        self.assertEqual("SAFE_DISABLED_STATE", failed_closed["state"])
        self.assertEqual("DISABLED", failed_closed["paper_order_authority"])

    def test_nightly_and_weekly_jobs_are_idempotent_no_mutation(self) -> None:
        for command in ("nightly", "weekly"):
            arguments = (command, "--as-of", "2026-07-20T23:00:00Z")
            first_code, first = self.run_cli(*arguments)
            second_code, second = self.run_cli(*arguments)
            self.assertEqual(0, first_code)
            self.assertEqual(0, second_code)
            self.assertFalse(first["model_or_policy_mutated"])
            self.assertTrue(second["reused"])
            self.assertEqual(first["job_id"], second["job_id"])

    def test_weekly_job_runs_one_idempotent_offline_research_trial(self) -> None:
        arguments = (
            "weekly",
            "--as-of",
            "2026-07-20T23:00:00Z",
            "--fixture",
            str(FIXTURE),
            "--test-start",
            "2026-07-01T00:00:00Z",
            "--test-end",
            "2026-08-01T00:00:00Z",
        )
        first_code, first = self.run_cli(*arguments)
        second_code, second = self.run_cli(*arguments)

        self.assertEqual(0, first_code)
        self.assertEqual(0, second_code)
        self.assertFalse(first["reused"])
        self.assertTrue(second["reused"])
        self.assertEqual(first["job_id"], second["job_id"])
        self.assertEqual(
            "RESEARCH_COMPLETED_NO_AUTOMATIC_PROMOTION",
            first["result"]["status"],
        )
        self.assertEqual("NO_EDGE_CLAIM", first["result"]["edge_claim"])
        self.assertEqual(0, first["result"]["provider_calls"])
        self.assertEqual(0, first["result"]["promotion_decisions"])
        self.assertFalse(first["model_or_policy_mutated"])
        self.assertEqual(
            2,
            len((self.state_root / "research" / "trials.jsonl").read_text().splitlines()),
        )

    def test_weekly_job_trains_one_idempotent_bounded_meta_candidate(self) -> None:
        from alpaca_bot.domain import canonical_json
        from tests.test_meta_trainer import observations

        dataset = Path(self.temp.name) / "weekly-meta-observations.jsonl"
        dataset.write_text(
            "\n".join(canonical_json(item.to_dict()) for item in observations()) + "\n",
            encoding="utf-8",
        )
        arguments = (
            "weekly",
            "--as-of",
            "2026-01-01T00:00:00Z",
            "--observations",
            str(dataset),
            "--meta-cycle-id",
            "cycle_weekly_meta",
            "--feature",
            "signal",
            "--feature",
            "volatility",
        )
        first_code, first = self.run_cli(*arguments)
        second_code, second = self.run_cli(*arguments)

        self.assertEqual(0, first_code)
        self.assertEqual(0, second_code)
        self.assertFalse(first["reused"])
        self.assertTrue(second["reused"])
        self.assertEqual(first["job_id"], second["job_id"])
        self.assertEqual(
            "META_TRAINING_COMPLETED_NO_AUTOMATIC_PROMOTION",
            first["result"]["status"],
        )
        self.assertEqual(4, first["result"]["trial_count"])
        self.assertEqual(0, first["result"]["failed_trial_count"])
        self.assertEqual(0, first["result"]["promotion_decisions"])
        self.assertTrue(first["result"]["candidate_artifact_created"])
        self.assertFalse(first["model_or_policy_mutated"])
        self.assertEqual(
            8,
            len(
                (self.state_root / "meta-training" / "attempts.jsonl")
                .read_text()
                .splitlines()
            ),
        )

    def test_weekly_job_can_run_research_and_meta_training_together(self) -> None:
        from alpaca_bot.domain import canonical_json
        from tests.test_meta_trainer import observations

        dataset = Path(self.temp.name) / "combined-meta-observations.jsonl"
        dataset.write_text(
            "\n".join(canonical_json(item.to_dict()) for item in observations()) + "\n",
            encoding="utf-8",
        )
        code, payload = self.run_cli(
            "weekly",
            "--as-of",
            "2026-07-20T23:00:00Z",
            "--fixture",
            str(FIXTURE),
            "--test-start",
            "2026-07-01T00:00:00Z",
            "--test-end",
            "2026-08-01T00:00:00Z",
            "--observations",
            str(dataset),
            "--meta-cycle-id",
            "cycle_combined_meta",
            "--feature",
            "signal",
            "--feature",
            "volatility",
        )

        self.assertEqual(0, code)
        self.assertEqual(
            "WEEKLY_RESEARCH_AND_META_COMPLETED_NO_AUTOMATIC_PROMOTION",
            payload["result"]["status"],
        )
        self.assertEqual(5, payload["result"]["trial_count"])
        self.assertEqual("NO_EDGE_CLAIM", payload["result"]["edge_claim"])
        self.assertTrue(payload["result"]["candidate_artifact_created"])
        self.assertEqual(0, payload["result"]["promotion_decisions"])

    def test_rollback_selects_no_trade(self) -> None:
        code, payload = self.run_cli("rollback", "--reason", "operator_request")
        self.assertEqual(0, code)
        self.assertEqual("ROLLED_BACK_TO_NO_TRADE", payload["status"])
        self.assertEqual("NO_TRADE", payload["artifact_id"])

    def test_registry_reads_the_runtime_no_trade_pointer(self) -> None:
        code, payload = self.run_cli("registry")
        self.assertEqual(0, code)
        self.assertEqual("NO_TRADE", payload["artifact_id"])
        self.assertEqual("NO_TRADE", payload["lifecycle_state"])
        self.assertEqual("runtime_registry", payload["source"])

    def test_credentialed_commands_block_before_client_construction(self) -> None:
        path = self.env_file(
            "ALPACA_API_KEY=do-not-use\n"
            "ALPACA_SECRET_KEY=do-not-use-either\n"
            "AAB4_CREDENTIALS_ROTATED=false\n"
        )
        for arguments in (
            ("enroll-paper-account", "--read-only", "--env-file", str(path)),
            ("paper-preflight", "--profile", "smoke", "--env-file", str(path)),
            (
                "paper-validate-execution",
                "--symbol",
                "SPY",
                "--confirm",
                "PAPER_EXECUTION_PATH_VALIDATION_ONLY",
                "--env-file",
                str(path),
            ),
            (
                "paper-validate-restart",
                "--run-id",
                "pval_test_run",
                "--env-file",
                str(path),
            ),
            (
                "paper-smoke",
                "--symbol",
                "SPY",
                "--ttl-seconds",
                "300",
                "--env-file",
                str(path),
            ),
        ):
            code, payload = self.run_cli(*arguments)
            self.assertEqual(cli.EXIT_BLOCKED, code)
            self.assertEqual("BLOCKED_SAFELY", payload["status"])
            self.assertEqual("CREDENTIAL_ROTATION_REQUIRED", payload["reason_code"])
            self.assertNotIn("do-not-use", json.dumps(payload))

    def test_execution_validation_rotation_gate_precedes_composition(self) -> None:
        path = self.env_file(
            "ALPACA_API_KEY=unrotated-key\n"
            "ALPACA_SECRET_KEY=unrotated-secret\n"
            "AAB4_CREDENTIALS_ROTATED=false\n"
        )
        with patch.object(
            cli, "_run_paper_execution_validation_after_rotation"
        ) as composition:
            code, payload = self.run_cli(
                "paper-validate-execution",
                "--symbol",
                "SPY",
                "--confirm",
                "PAPER_EXECUTION_PATH_VALIDATION_ONLY",
                "--env-file",
                str(path),
            )
        self.assertEqual(cli.EXIT_BLOCKED, code)
        self.assertEqual("CREDENTIAL_ROTATION_REQUIRED", payload["reason_code"])
        composition.assert_not_called()

    def test_invalid_risk_capital_ceiling_blocks_before_client_construction(self) -> None:
        path = self.env_file(
            "ALPACA_API_KEY=rotated-key\n"
            "ALPACA_SECRET_KEY=rotated-secret\n"
            "AAB4_CREDENTIALS_ROTATED=true\n"
            "AAB4_PAPER_RISK_CAPITAL_CEILING=not-a-number\n"
        )
        with patch(
            "alpaca_bot.broker.AlpacaPaperPreflightClient",
            side_effect=AssertionError("invalid ceiling constructed a broker client"),
        ):
            code, payload = self.run_cli(
                "paper-preflight",
                "--profile",
                "canary",
                "--env-file",
                str(path),
            )
        self.assertEqual(cli.EXIT_BLOCKED, code)
        self.assertEqual("PAPER_RISK_CAPITAL_CEILING_INVALID", payload["reason_code"])
        self.assertEqual(0, payload["orders_submitted"])

    def test_preserved_validation_artifacts_are_code_pinned_and_tamper_evident(
        self,
    ) -> None:
        bundle = cli._load_pinned_preserved_validation_artifacts()
        self.assertEqual(
            "01b9181ecb5454a4a3d46cd2ba604745bdf25ccb3867446359cd8e702ee2f2ed",
            bundle["artifact_bundle_sha256"],
        )
        copied_root = Path(self.temp.name) / "tampered-repository"
        for relative in cli._PRESERVED_PAPER_VALIDATION_ARTIFACTS:
            source = ROOT / relative
            destination = copied_root / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination)
        target = copied_root / cli.PRESERVED_PAPER_VALIDATED_PATH
        target.write_bytes(target.read_bytes() + b" ")
        with self.assertRaises(cli.CliBlocked) as raised:
            cli._load_pinned_preserved_validation_artifacts(copied_root)
        self.assertEqual(
            "PRESERVED_VALIDATION_EVIDENCE_INVALID",
            raised.exception.reason_code,
        )

    def test_preserved_validation_command_is_local_only_and_zero_order(self) -> None:
        database = self.state_root / "core.sqlite3"
        database.parent.mkdir(parents=True)
        database.touch()
        lifecycle = {
            "intent_states": {
                "nonmarketable_probe": "canceled",
                "fillable_entry": "filled",
                "owned_exit": "filled",
            }
        }

        class FakeStore:
            def __init__(self, path: Path) -> None:
                self.path = path

            def __enter__(self) -> "FakeStore":
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def list_intents(self, *, run_id: str | None = None) -> tuple[object, ...]:
                return (object(),)

        with patch.object(
            cli,
            "_load_pinned_preserved_validation_artifacts",
            return_value={
                "documents": {
                    cli.PRESERVED_PAPER_LIFECYCLE_PATH: lifecycle
                },
                "artifact_bundle_sha256": "a" * 64,
            },
        ), patch.object(
            cli,
            "_verify_preserved_validation_local_truth",
            return_value="b" * 64,
        ), patch(
            "alpaca_bot.storage.CoreStore",
            FakeStore,
        ), patch(
            "alpaca_bot.broker.AlpacaPaperPreflightClient",
            side_effect=AssertionError("local verifier constructed a broker client"),
        ):
            code, payload = self.run_cli("paper-verify-preserved-validation")
        self.assertEqual(0, code)
        self.assertEqual("PRESERVED_PAPER_EXECUTION_PATH_VERIFIED", payload["status"])
        self.assertEqual(0, payload["broker_clients_created"])
        self.assertEqual(0, payload["broker_mutations"])
        self.assertEqual(0, payload["orders_submitted"])
        self.assertEqual("LEGACY_PRIVATE_VALIDATION_LEDGER", payload["verification_scope"])

    def test_render_preserved_validation_accepts_clean_isolated_store(self) -> None:
        from alpaca_bot.storage import CoreStore

        database = self.state_root / "core.sqlite3"
        self.state_root.mkdir(parents=True)
        with CoreStore(database) as store:
            binding = store.enroll_account(
                "render-paper-account",
                dedicated=True,
                enrollment_process_nonce="render-test-enrollment",
            )
            digest = cli._verify_render_preserved_validation_state(
                store,
                {"account_hash": binding.account_hash},
                artifact_bundle_sha256="a" * 64,
            )
        self.assertRegex(digest, r"^[0-9a-f]{64}$")

    def test_render_preserved_validation_command_accepts_real_clean_store(self) -> None:
        from alpaca_bot.storage import CoreStore

        database = self.state_root / "core.sqlite3"
        self.state_root.mkdir(parents=True)
        with CoreStore(database) as store:
            binding = store.enroll_account(
                "render-command-paper-account",
                dedicated=True,
                enrollment_process_nonce="render-command-enrollment",
            )
        lifecycle = {"account_hash": binding.account_hash, "intent_states": {}}
        with patch.object(
            cli,
            "_load_pinned_preserved_validation_artifacts",
            return_value={
                "documents": {cli.PRESERVED_PAPER_LIFECYCLE_PATH: lifecycle},
                "artifact_bundle_sha256": "a" * 64,
            },
        ), patch(
            "alpaca_bot.render_host_contract.is_render_background_worker",
            return_value=True,
        ), patch(
            "alpaca_bot.render_host_contract.require_render_runtime_contract"
        ), patch(
            "alpaca_bot.broker.AlpacaPaperPreflightClient",
            side_effect=AssertionError("Render verifier constructed a broker client"),
        ):
            code, payload = self.run_cli("paper-verify-preserved-validation")
        self.assertEqual(0, code)
        self.assertEqual(
            "RENDER_ISOLATED_STATE_WITH_FRESH_GET_ONLY_PREFLIGHT",
            payload["verification_scope"],
        )
        self.assertRegex(str(payload["local_truth_sha256"]), r"^[0-9a-f]{64}$")
        self.assertEqual(0, payload["broker_clients_created"])
        self.assertEqual(0, payload["broker_mutations"])
        self.assertEqual(0, payload["orders_submitted"])

    def test_render_preserved_validation_fails_closed_on_unsafe_state(self) -> None:
        from alpaca_bot.storage import CoreStore

        for case in ("missing_binding", "not_dedicated", "account_mismatch", "frozen"):
            with self.subTest(case=case):
                database = self.state_root / case / "core.sqlite3"
                database.parent.mkdir(parents=True)
                with CoreStore(database) as store:
                    lifecycle_hash = "0" * 12
                    if case != "missing_binding":
                        binding = store.enroll_account(
                            f"render-paper-{case}",
                            dedicated=case != "not_dedicated",
                            enrollment_process_nonce=f"render-{case}",
                        )
                        lifecycle_hash = binding.account_hash
                    if case == "account_mismatch":
                        lifecycle_hash = "f" * 12
                    if case == "frozen":
                        store.freeze("render_validation_test_freeze")
                    with self.assertRaises(cli.CliBlocked) as raised:
                        cli._verify_render_preserved_validation_state(
                            store,
                            {"account_hash": lifecycle_hash},
                            artifact_bundle_sha256="a" * 64,
                        )
                self.assertEqual(
                    "PRESERVED_VALIDATION_RENDER_STATE_INVALID",
                    raised.exception.reason_code,
                )

    def test_render_preserved_validation_rejects_intent_and_integrity_failures(
        self,
    ) -> None:
        from alpaca_bot.domain import OrderState

        binding = SimpleNamespace(dedicated=True, account_hash="account-hash")

        class FakeStore:
            freeze_reason = None

            def __init__(
                self,
                *,
                all_intents: tuple[object, ...] = (),
                preserved_intents: tuple[object, ...] = (),
                integrity: bool = True,
            ) -> None:
                self.all_intents = all_intents
                self.preserved_intents = preserved_intents
                self.integrity = integrity

            def get_account_binding(self) -> object:
                return binding

            def list_intents(self, *, run_id: str | None = None) -> tuple[object, ...]:
                return self.preserved_intents if run_id is not None else self.all_intents

            def integrity_check(self) -> bool:
                return self.integrity

        unsafe = {
            "unresolved": FakeStore(
                all_intents=(SimpleNamespace(state=OrderState.SUBMITTING),)
            ),
            "preserved": FakeStore(
                all_intents=(SimpleNamespace(state=OrderState.FILLED),),
                preserved_intents=(SimpleNamespace(state=OrderState.FILLED),),
            ),
            "integrity": FakeStore(integrity=False),
        }
        for case, store in unsafe.items():
            with self.subTest(case=case), self.assertRaises(cli.CliBlocked):
                cli._verify_render_preserved_validation_state(
                    store,
                    {"account_hash": binding.account_hash},
                    artifact_bundle_sha256="a" * 64,
                )
        with self.assertRaises(cli.CliBlocked):
            cli._verify_render_preserved_validation_state(
                FakeStore(),
                {"account_hash": binding.account_hash},
                artifact_bundle_sha256="not-a-digest",
            )
        digest = cli._verify_render_preserved_validation_state(
            FakeStore(all_intents=(SimpleNamespace(state=OrderState.FILLED),)),
            {"account_hash": binding.account_hash},
            artifact_bundle_sha256="a" * 64,
        )
        self.assertRegex(digest, r"^[0-9a-f]{64}$")

    def test_render_preserved_validation_command_requires_host_and_uses_no_broker(
        self,
    ) -> None:
        database = self.state_root / "core.sqlite3"
        database.parent.mkdir(parents=True)
        database.touch()
        lifecycle = {"account_hash": "account-hash", "intent_states": {}}

        class FakeStore:
            def __init__(self, path: Path) -> None:
                self.path = path

            def __enter__(self) -> "FakeStore":
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def list_intents(self, *, run_id: str | None = None) -> tuple[object, ...]:
                return ()

        with patch.object(
            cli,
            "_load_pinned_preserved_validation_artifacts",
            return_value={
                "documents": {cli.PRESERVED_PAPER_LIFECYCLE_PATH: lifecycle},
                "artifact_bundle_sha256": "a" * 64,
            },
        ), patch.object(
            cli,
            "_verify_render_preserved_validation_state",
            return_value="b" * 64,
        ) as verifier, patch(
            "alpaca_bot.render_host_contract.is_render_background_worker",
            return_value=True,
        ), patch(
            "alpaca_bot.render_host_contract.require_render_runtime_contract"
        ) as host_contract, patch(
            "alpaca_bot.storage.CoreStore",
            FakeStore,
        ), patch(
            "alpaca_bot.broker.AlpacaPaperPreflightClient",
            side_effect=AssertionError("Render verifier constructed a broker client"),
        ):
            code, payload = self.run_cli("paper-verify-preserved-validation")
        self.assertEqual(0, code)
        host_contract.assert_called_once_with(self.state_root.resolve())
        verifier.assert_called_once()
        self.assertEqual(
            "RENDER_ISOLATED_STATE_WITH_FRESH_GET_ONLY_PREFLIGHT",
            payload["verification_scope"],
        )
        self.assertEqual(0, payload["broker_clients_created"])
        self.assertEqual(0, payload["orders_submitted"])

    def test_render_preserved_validation_rejects_partial_legacy_rows(self) -> None:
        database = self.state_root / "core.sqlite3"
        database.parent.mkdir(parents=True)
        database.touch()

        class FakeStore:
            def __init__(self, path: Path) -> None:
                self.path = path

            def __enter__(self) -> "FakeStore":
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def list_intents(self, *, run_id: str | None = None) -> tuple[object, ...]:
                return (object(),)

        lifecycle = {"account_hash": "account-hash", "intent_states": {}}
        with patch.object(
            cli,
            "_load_pinned_preserved_validation_artifacts",
            return_value={
                "documents": {cli.PRESERVED_PAPER_LIFECYCLE_PATH: lifecycle},
                "artifact_bundle_sha256": "a" * 64,
            },
        ), patch(
            "alpaca_bot.render_host_contract.is_render_background_worker",
            return_value=True,
        ), patch(
            "alpaca_bot.render_host_contract.require_render_runtime_contract"
        ), patch(
            "alpaca_bot.storage.CoreStore",
            FakeStore,
        ), patch.object(
            cli,
            "_verify_preserved_validation_local_truth",
            side_effect=cli.CliBlocked(
                "PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID",
                "partial legacy validation rows",
            ),
        ) as legacy, patch.object(
            cli,
            "_verify_render_preserved_validation_state",
        ) as fresh:
            code, payload = self.run_cli("paper-verify-preserved-validation")
        self.assertEqual(cli.EXIT_BLOCKED, code)
        self.assertEqual("PRESERVED_VALIDATION_LOCAL_TRUTH_INVALID", payload["reason_code"])
        legacy.assert_called_once()
        fresh.assert_not_called()

    def test_render_preserved_validation_rejects_invalid_host_before_store(self) -> None:
        from alpaca_bot.render_host_contract import RenderHostContractError

        database = self.state_root / "core.sqlite3"
        database.parent.mkdir(parents=True)
        database.touch()
        with patch.object(
            cli,
            "_load_pinned_preserved_validation_artifacts",
            return_value={
                "documents": {cli.PRESERVED_PAPER_LIFECYCLE_PATH: {}},
                "artifact_bundle_sha256": "a" * 64,
            },
        ), patch(
            "alpaca_bot.render_host_contract.is_render_background_worker",
            return_value=True,
        ), patch(
            "alpaca_bot.render_host_contract.require_render_runtime_contract",
            side_effect=RenderHostContractError("invalid Render host"),
        ), patch(
            "alpaca_bot.storage.CoreStore",
            side_effect=AssertionError("invalid host opened the store"),
        ), patch(
            "alpaca_bot.broker.AlpacaPaperPreflightClient",
            side_effect=AssertionError("invalid host constructed a broker client"),
        ):
            code, payload = self.run_cli("paper-verify-preserved-validation")
        self.assertEqual(cli.EXIT_BLOCKED, code)
        self.assertEqual("PRESERVED_VALIDATION_RENDER_HOST_INVALID", payload["reason_code"])

    def test_paper_preflight_proves_all_read_only_integration_gates(self) -> None:
        from alpaca_bot.broker import FakeBroker
        from alpaca_bot.domain import RuntimeMode
        from alpaca_bot.percent_equity_risk import paper_canary_policy
        from alpaca_bot.safety import AccountEnrollmentManager
        from alpaca_bot.storage import CoreStore

        now = datetime.now(timezone.utc)
        account_id = "paper-preflight-account"
        database = self.state_root / "core.sqlite3"
        self.state_root.mkdir(parents=True)
        with CoreStore(database) as store:
            AccountEnrollmentManager(
                store,
                process_nonce="preflight-enrollment-process",
            ).enroll_read_only(
                observed_account_id=account_id,
                trading_host="https://paper-api.alpaca.markets",
                mode=RuntimeMode.CONNECTIVITY,
                dedicated=True,
                observed_at_utc=now - timedelta(minutes=1),
            )
            store.freeze("startup_reconciliation_mismatch", now_utc=now)
        broker = FakeBroker(account_id=account_id, clock=lambda: now)
        quote = SimpleNamespace(
            symbol="SPY",
            bid=Decimal("99.99"),
            ask=Decimal("100"),
            event_at=now + timedelta(seconds=4),
        )
        market_data = Mock()
        market_data.latest_quote.return_value = quote
        official_session = Mock()
        official_session.contains.return_value = True
        calendar = Mock()
        calendar.session_for_timestamp.return_value = official_session
        calendar.checksum = "c" * 64
        iex_health = SimpleNamespace(
            healthy=True,
            heartbeats=(object(),),
            reconnects=0,
            endpoint="wss://stream.data.alpaca.markets/v2/iex",
            feed="iex",
            connection_attempts=1,
        )
        trade_health = SimpleNamespace(
            healthy=True,
            events=(),
            reconnects=0,
            endpoint="wss://paper-api.alpaca.markets/stream",
            connection_attempts=1,
        )
        iex_probe = Mock()
        iex_probe.probe.return_value = iex_health
        trade_observer = Mock()
        trade_observer.observe.return_value = trade_health
        canary_policy = paper_canary_policy()
        risk_snapshot = SimpleNamespace(
            policy=canary_policy,
            account_reconciled=True,
            broker_state_consistent=True,
            trading_blocked=False,
            account_blocked=False,
            paper_risk_capital_ceiling=None,
            snapshot_sha256="f" * 64,
        )
        risk_source = Mock()
        risk_source.capture_and_persist_startup.return_value = risk_snapshot
        env_path = self.env_file(
            "ALPACA_API_KEY=rotated-preflight-key\n"
            "ALPACA_SECRET_KEY=rotated-preflight-secret\n"
            "AAB4_CREDENTIALS_ROTATED=true\n"
        )

        with patch(
            "alpaca_bot.broker.AlpacaPaperPreflightClient",
            return_value=broker,
        ), patch(
            "alpaca_bot.market_data_adapter.AlpacaMarketDataRest",
            return_value=market_data,
        ), patch(
            "alpaca_bot.market_data_adapter.AlpacaOfficialCalendarRest"
        ) as calendar_constructor, patch(
            "alpaca_bot.paper_streams.AlpacaIexStreamHealthProbe",
            return_value=iex_probe,
        ), patch(
            "alpaca_bot.paper_streams.AlpacaPaperTradeUpdatesObserver",
            return_value=trade_observer,
        ), patch(
            "alpaca_bot.production_risk.ProductionPaperRiskSnapshotSource",
            return_value=risk_source,
        ):
            calendar_constructor.return_value.calendar.return_value = calendar
            code, payload = self.run_cli(
                "paper-preflight",
                "--profile",
                "canary",
                "--symbol",
                "SPY",
                "--stream-ttl-seconds",
                "1",
                "--env-file",
                str(env_path),
            )

        self.assertEqual(0, code)
        self.assertEqual("PASSED", payload["status"])
        self.assertTrue(all(gate["passed"] for gate in payload["gates"]))
        self.assertEqual(0, payload["orders_submitted"])
        self.assertEqual("FROZEN_V1", payload["strategy_specification"])
        self.assertEqual(canary_policy.policy_sha256, payload["risk_policy_sha256"])
        self.assertEqual("f" * 64, payload["risk_budget_snapshot_sha256"])
        self.assertFalse(payload["live_endpoint_reachable"])
        self.assertTrue(payload["fresh_broker_reconciliation"])
        risk_source.capture_and_persist_startup.assert_called_once_with(
            official_session,
            canary_policy,
        )
        with CoreStore(database) as store:
            receipts = store.audit_events("paper_read_only_preflight_passed")
            unfrozen = store.audit_events("execution_unfrozen")
            self.assertFalse(store.is_frozen)
        self.assertEqual(1, len(receipts))
        self.assertEqual("SPY", receipts[0].details["symbol"])
        self.assertEqual(1, len(unfrozen))
        self.assertEqual(
            "startup_reconciliation_mismatch",
            unfrozen[0].details["cleared_freeze_reason"],
        )

    def test_paper_preflight_fetches_quote_after_bounded_stream_windows(self) -> None:
        from alpaca_bot.broker import FakeBroker
        from alpaca_bot.domain import RuntimeMode
        from alpaca_bot.safety import AccountEnrollmentManager
        from alpaca_bot.storage import CoreStore

        started_at = datetime.now(timezone.utc)
        account_id = "paper-preflight-post-stream-quote-account"
        database = self.state_root / "core.sqlite3"
        self.state_root.mkdir(parents=True)
        with CoreStore(database) as store:
            AccountEnrollmentManager(
                store,
                process_nonce="post-stream-quote-enrollment",
            ).enroll_read_only(
                observed_account_id=account_id,
                trading_host="https://paper-api.alpaca.markets",
                mode=RuntimeMode.CONNECTIVITY,
                dedicated=True,
                observed_at_utc=started_at - timedelta(minutes=1),
            )

        broker = FakeBroker(account_id=account_id, clock=lambda: started_at)
        call_order: list[str] = []
        stale_pre_stream_event_at = datetime.now(timezone.utc) - timedelta(seconds=10)

        market_data = Mock()

        def latest_quote(symbol: str, *, feed: str) -> object:
            post_stream_fetch = call_order == ["iex_stream", "trade_stream"]
            call_order.append("quote")
            return SimpleNamespace(
                symbol=symbol,
                bid=Decimal("99.99"),
                ask=Decimal("100"),
                event_at=(
                    datetime.now(timezone.utc)
                    if post_stream_fetch
                    else stale_pre_stream_event_at
                ),
            )

        market_data.latest_quote.side_effect = latest_quote
        official_session = Mock()
        official_session.contains.return_value = True
        calendar = Mock()
        calendar.session_for_timestamp.return_value = official_session
        calendar.checksum = "d" * 64
        iex_health = SimpleNamespace(
            healthy=True,
            heartbeats=(object(),),
            reconnects=0,
            endpoint="wss://stream.data.alpaca.markets/v2/iex",
            feed="iex",
            connection_attempts=1,
        )
        trade_health = SimpleNamespace(
            healthy=True,
            events=(),
            reconnects=0,
            endpoint="wss://paper-api.alpaca.markets/stream",
            connection_attempts=1,
        )
        iex_probe = Mock()
        trade_observer = Mock()

        def probe_iex(*, ttl_seconds: int, max_reconnects: int) -> object:
            call_order.append("iex_stream")
            return iex_health

        def observe_trades(*, ttl_seconds: int, max_reconnects: int) -> object:
            call_order.append("trade_stream")
            return trade_health

        iex_probe.probe.side_effect = probe_iex
        trade_observer.observe.side_effect = observe_trades
        env_path = self.env_file(
            "ALPACA_API_KEY=rotated-preflight-key\n"
            "ALPACA_SECRET_KEY=rotated-preflight-secret\n"
            "AAB4_CREDENTIALS_ROTATED=true\n"
        )

        with patch(
            "alpaca_bot.broker.AlpacaPaperPreflightClient",
            return_value=broker,
        ), patch(
            "alpaca_bot.market_data_adapter.AlpacaMarketDataRest",
            return_value=market_data,
        ), patch(
            "alpaca_bot.market_data_adapter.AlpacaOfficialCalendarRest"
        ) as calendar_constructor, patch(
            "alpaca_bot.paper_streams.AlpacaIexStreamHealthProbe",
            return_value=iex_probe,
        ), patch(
            "alpaca_bot.paper_streams.AlpacaPaperTradeUpdatesObserver",
            return_value=trade_observer,
        ):
            calendar_constructor.return_value.calendar.return_value = calendar
            code, payload = self.run_cli(
                "paper-preflight",
                "--profile",
                "smoke",
                "--symbol",
                "SPY",
                "--stream-ttl-seconds",
                "5",
                "--env-file",
                str(env_path),
            )

        self.assertEqual(0, code)
        self.assertEqual("PASSED", payload["status"])
        self.assertEqual(["iex_stream", "trade_stream", "quote"], call_order)
        market_data.latest_quote.assert_called_once_with("SPY", feed="iex")
        quote_gate = next(
            gate for gate in payload["gates"] if gate["gate"] == "iex_rest_quote_fresh"
        )
        self.assertTrue(quote_gate["passed"])
        self.assertFalse(
            cli._preflight_quote_timestamp_is_fresh(
                stale_pre_stream_event_at + timedelta(seconds=10),
                stale_pre_stream_event_at,
                max_age=timedelta(seconds=5),
                max_future_skew=timedelta(seconds=5),
            ),
            "a quote collected before two five-second probes would be stale",
        )

    def test_preflight_quote_freshness_rejects_skew_beyond_bound(self) -> None:
        observed_at = datetime(2026, 7, 20, 13, 46, 1, tzinfo=timezone.utc)
        bound = timedelta(seconds=5)

        self.assertTrue(
            cli._preflight_quote_timestamp_is_fresh(
                observed_at,
                observed_at + bound,
                max_age=bound,
                max_future_skew=bound,
            )
        )
        self.assertFalse(
            cli._preflight_quote_timestamp_is_fresh(
                observed_at,
                observed_at + bound + timedelta(microseconds=1),
                max_age=bound,
                max_future_skew=bound,
            )
        )
        self.assertTrue(
            cli._preflight_quote_timestamp_is_fresh(
                observed_at,
                observed_at - bound,
                max_age=bound,
                max_future_skew=bound,
            )
        )
        self.assertFalse(
            cli._preflight_quote_timestamp_is_fresh(
                observed_at,
                observed_at - bound - timedelta(microseconds=1),
                max_age=bound,
                max_future_skew=bound,
            )
        )

    def test_execution_validation_is_a_separate_signed_composition(self) -> None:
        path = self.env_file(
            "ALPACA_API_KEY=rotated-paper-key\n"
            "ALPACA_SECRET_KEY=rotated-paper-secret\n"
            "AAB4_CREDENTIALS_ROTATED=true\n"
        )
        result = {
            "status": "LIFECYCLE_FLAT_AWAITING_PROCESS_RESTART",
            "post_rebuild_paper_execution": "NOT_YET_REVALIDATED",
            "adaptive_champion": "NO_TRADE",
            "live_money_execution": "FORBIDDEN",
            "orders_submitted": 3,
            "secret_values_included": False,
        }
        with patch.object(
            cli,
            "_run_paper_execution_validation_after_rotation",
            return_value=result,
        ) as composition:
            code, payload = self.run_cli(
                "paper-validate-execution",
                "--symbol",
                "SPY",
                "--max-notional",
                "10",
                "--ttl-seconds",
                "600",
                "--state-timeout-seconds",
                "10",
                "--confirm",
                "PAPER_EXECUTION_PATH_VALIDATION_ONLY",
                "--env-file",
                str(path),
            )
        self.assertEqual(0, code)
        self.assertEqual("NO_TRADE", payload["adaptive_champion"])
        self.assertEqual("NOT_YET_REVALIDATED", payload["post_rebuild_paper_execution"])
        self.assertNotIn("rotated-paper", json.dumps(payload))
        called_args = composition.call_args.args[0]
        self.assertEqual(Decimal("10.00"), called_args.max_notional)
        self.assertEqual("PAPER_EXECUTION_PATH_VALIDATION_ONLY", called_args.confirm)

    def test_fixed_env_rejects_duplicate_keys(self) -> None:
        path = self.env_file(
            "AAB4_CREDENTIALS_ROTATED=true\nAAB4_CREDENTIALS_ROTATED=true\n"
        )
        with self.assertRaises(cli.CliBlocked) as caught:
            cli._read_fixed_env(path)
        self.assertEqual("LOCAL_SECRET_FILE_INVALID", caught.exception.reason_code)

    def test_private_runtime_file_is_acl_hardened(self) -> None:
        path = Path(self.temp.name) / "private.sqlite3"
        path.write_bytes(b"private-state")
        cli._harden_private_file(path)
        self.assertTrue(path.is_file())

    def test_promotion_requires_a_real_immutable_receipt(self) -> None:
        code, payload = self.run_cli(
            "promote",
            "--artifact-id",
            "candidate_1",
            "--to",
            "shadow",
            "--evidence-receipt",
            str(Path(self.temp.name) / "missing.json"),
        )
        self.assertEqual(cli.EXIT_BLOCKED, code)
        self.assertEqual("PROMOTION_EVIDENCE_RECEIPT_REQUIRED", payload["reason_code"])

    def test_promotion_fails_closed_without_a_trusted_evidence_authority(self) -> None:
        registry = ImmutableModelRegistry(self.state_root / "model-registry")
        artifact = sealed_artifact()
        registry.register(artifact)
        now = datetime.now(timezone.utc)
        receipt = PromotionEvidenceReceipt.create(
            artifact_id=artifact.manifest.artifact_id,
            artifact_sha256=artifact.manifest.artifact_sha256,
            current_state=LifecycleState.DRAFT,
            target_state=LifecycleState.OFFLINE_BACKTEST_PASSED,
            qualitative_gates=qualitative_gates(),
            supporting_reports=run_reports(artifact, EvidenceStage.OFFLINE_OOS, 60),
            created_at_utc=now - timedelta(minutes=1),
            expires_at_utc=now + timedelta(minutes=5),
        )
        receipt_path = Path(self.temp.name) / "promotion-receipt.json"
        receipt_path.write_text(
            json.dumps(cli._jsonable(receipt.to_dict()), sort_keys=True),
            encoding="utf-8",
        )
        code, payload = self.run_cli(
            "promote",
            "--artifact-id",
            artifact.manifest.artifact_id,
            "--to",
            "offline_backtest_passed",
            "--evidence-receipt",
            str(receipt_path),
        )
        self.assertEqual(1, code)
        self.assertEqual("FAILED_SAFE", payload["status"])
        self.assertEqual("PromotionRejected", payload["error_type"])
        self.assertEqual(0, payload["orders_submitted"])
        self.assertEqual(
            LifecycleState.DRAFT,
            registry.current_state(artifact.manifest.artifact_id),
        )


if __name__ == "__main__":
    unittest.main()
