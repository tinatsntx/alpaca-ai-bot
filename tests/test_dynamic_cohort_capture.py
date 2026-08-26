from __future__ import annotations

import ast
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from alpaca_bot.dynamic_cohort_capture import (
    ACKNOWLEDGED_STREAM_CHANNELS,
    CAPTURE_AUTHORITY,
    CAPTURE_POLICY_ID,
    CAPTURE_TRIAL_ID,
    CohortBackfillEvidence,
    CohortBackfillRow,
    CohortCaptureInput,
    CohortStreamEvidence,
    CohortStreamRow,
    DynamicCohortCaptureError,
    FROZEN_COHORT,
    build_blocked_capture,
    cutoff_utc,
    freeze_cohort_capture,
    load_latest_cohort_capture,
    main,
    premarket_start_utc,
    publish_cohort_capture,
    read_private_env,
    require_rotated_market_data_credentials,
    run_provider_capture,
    _StreamCollector,
    _strict_ws_json,
)
from alpaca_bot.dynamic_market_data_adapter import DynamicMarketDataAdapterError


UTC = timezone.utc
SESSION_DATE = date(2026, 7, 24)
CUTOFF = cutoff_utc(SESSION_DATE)
HANDOFF = CUTOFF - timedelta(minutes=5)
OPEN = datetime(2026, 7, 24, 13, 30, tzinfo=UTC)
CLOSE = datetime(2026, 7, 24, 20, 0, tzinfo=UTC)


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def backfill() -> CohortBackfillEvidence:
    return CohortBackfillEvidence(
        coverage_start_utc=premarket_start_utc(SESSION_DATE),
        coverage_end_utc=HANDOFF,
        received_at_utc=HANDOFF + timedelta(seconds=20),
        complete=True,
        request_sha256s=(digest("bar-request"), digest("snapshot-request")),
        payload_sha256s=(digest("bar-payload"), digest("snapshot-payload")),
        rows=tuple(
            CohortBackfillRow(
                symbol=symbol,
                prior_iex_daily_close=Decimal("100"),
                share_volume=Decimal("100000"),
                dollar_volume=Decimal("10000000"),
                bar_count=300,
                source_record_sha256s=(digest(f"bar:{symbol}"),),
            )
            for symbol in FROZEN_COHORT
        ),
    )


def stream_rows(
    *, stale_symbol: str | None = None
) -> tuple[CohortStreamRow, ...]:
    return tuple(
        CohortStreamRow(
            symbol=symbol,
            latest_quote_event_at_utc=(
                CUTOFF - timedelta(seconds=6)
                if symbol == stale_symbol
                else CUTOFF - timedelta(seconds=2)
            ),
            latest_quote_available_at_utc=CUTOFF - timedelta(seconds=1),
            bid_price=Decimal("104"),
            ask_price=Decimal("104.02"),
            share_volume=Decimal("5000"),
            dollar_volume=Decimal("520000"),
            trade_count=25,
            first_event_at_utc=HANDOFF - timedelta(minutes=1),
            last_event_at_utc=CUTOFF - timedelta(seconds=2),
            first_available_at_utc=HANDOFF - timedelta(minutes=1),
            last_available_at_utc=CUTOFF - timedelta(seconds=1),
            event_lineage_sha256=digest(f"stream:{symbol}"),
        )
        for symbol in FROZEN_COHORT
    )


def stream(
    *,
    stale_symbol: str | None = None,
    disconnect_count: int = 0,
) -> CohortStreamEvidence:
    return CohortStreamEvidence(
        websocket_origin="wss://stream.data.alpaca.markets/v2/iex",
        subscribed_at_utc=HANDOFF - timedelta(minutes=2),
        handoff_utc=HANDOFF,
        stopped_at_utc=CUTOFF,
        subscribed_channels=ACKNOWLEDGED_STREAM_CHANNELS,
        subscribed_symbols=FROZEN_COHORT,
        disconnect_count=disconnect_count,
        clock_regression_seen=False,
        event_limit_exceeded=False,
        provider_control_anomaly_seen=False,
        rows=stream_rows(stale_symbol=stale_symbol),
    )


def evidence(
    *,
    backfill_evidence: CohortBackfillEvidence | None = None,
    stream_evidence: CohortStreamEvidence | None = None,
    classification: str = "CONTRACT_ONLY_INJECTED",
) -> CohortCaptureInput:
    return CohortCaptureInput(
        session_date=SESSION_DATE,
        official_open_utc=OPEN,
        official_close_utc=CLOSE,
        calendar_sha256=digest("calendar"),
        calendar_source="alpaca_paper_v2_calendar",
        calendar_version="alpaca_v2_test",
        backfill=backfill_evidence or backfill(),
        stream=stream_evidence or stream(),
        evidence_classification=classification,
    )


class DynamicCohortCaptureTests(unittest.TestCase):
    def test_frozen_cohort_is_exact_non_etf_thirty_symbol_trial(self) -> None:
        self.assertEqual(30, len(FROZEN_COHORT))
        self.assertEqual(30, len(set(FROZEN_COHORT)))
        self.assertEqual(
            (
                "AAPL",
                "ABBV",
                "AMD",
                "AMZN",
                "AVGO",
                "BAC",
                "CAT",
                "COST",
                "CRM",
                "CSCO",
                "CVX",
                "DIS",
                "GOOGL",
                "HD",
                "IBM",
                "JNJ",
                "JPM",
                "KO",
                "LLY",
                "MA",
                "META",
                "MSFT",
                "NFLX",
                "NVDA",
                "ORCL",
                "PEP",
                "PG",
                "TSLA",
                "UNH",
                "WMT",
            ),
            FROZEN_COHORT,
        )
        self.assertTrue({"SPY", "QQQ", "IWM", "DIA"}.isdisjoint(FROZEN_COHORT))

    def test_exact_new_york_cutoff_is_dst_aware(self) -> None:
        self.assertEqual(
            datetime(2026, 7, 24, 13, 25, tzinfo=UTC),
            cutoff_utc(SESSION_DATE),
        )
        self.assertEqual(
            datetime(2026, 1, 5, 14, 25, tzinfo=UTC),
            cutoff_utc(date(2026, 1, 5)),
        )

    def test_complete_capture_is_shadow_shortlist_not_v10_watchlist(self) -> None:
        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        self.assertEqual("CAPTURE_FROZEN_SHADOW_ONLY", document["status"])
        self.assertTrue(document["cutoff_capture_complete"])
        self.assertEqual(30, document["base_universe_count"])
        self.assertLessEqual(document["capture_shortlist_count"], 5)
        self.assertEqual(
            ["AAPL", "ABBV", "AMD", "AMZN", "AVGO"],
            document["capture_shortlist_top_five_symbols"],
        )
        self.assertFalse(document["capture_shortlist_is_full_v10_watchlist"])
        self.assertEqual("NO_WATCHLIST", document["v10_watchlist_status"])
        self.assertEqual("BLOCKED_SEPARATE_TRIAL", document["full_market_v10_trial_status"])
        self.assertEqual(
            "BASIC_COMPATIBLE_IEX_UNVERIFIED_PLAN",
            document["market_data_plan"],
        )
        self.assertEqual(CAPTURE_AUTHORITY, document["authority"])
        self.assertEqual("NO_EDGE_CLAIM", document["edge_claim"])
        authority = document["execution_authority"]
        self.assertEqual(0, authority["broker_clients_created"])
        self.assertEqual(0, authority["order_intents_created"])
        self.assertEqual(0, authority["client_order_ids_created"])
        self.assertEqual(0, authority["orders_submitted"])
        self.assertEqual(0, authority["position_mutations"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", authority["live_money"])

    def test_one_stale_quote_fails_whole_cohort_to_no_watchlist(self) -> None:
        document = freeze_cohort_capture(
            evidence(stream_evidence=stream(stale_symbol="AAPL")),
            persisted_at_utc=CUTOFF + timedelta(seconds=1),
        )
        self.assertEqual("NO_WATCHLIST", document["status"])
        self.assertFalse(document["cutoff_capture_complete"])
        self.assertEqual([], document["capture_shortlist_top_five_symbols"])
        self.assertIn(
            "COHORT_QUOTE_COVERAGE_INCOMPLETE_AT_CUTOFF",
            document["reason_codes"],
        )

    def test_one_crossed_quote_fails_whole_cohort_to_no_watchlist(self) -> None:
        original = stream()
        crossed_rows = tuple(
            replace(
                row,
                bid_price=Decimal("104.02"),
                ask_price=Decimal("104"),
            )
            if row.symbol == "AAPL"
            else row
            for row in original.rows
        )
        document = freeze_cohort_capture(
            evidence(
                stream_evidence=replace(original, rows=crossed_rows)
            ),
            persisted_at_utc=CUTOFF + timedelta(seconds=1),
        )

        self.assertEqual("NO_WATCHLIST", document["status"])
        self.assertFalse(document["cutoff_capture_complete"])
        self.assertEqual([], document["capture_shortlist_top_five_symbols"])
        self.assertEqual(0, document["capture_shortlist_count"])
        self.assertIn("CROSSED_CUTOFF_QUOTE", document["reason_codes"])
        self.assertIn(
            "COHORT_QUOTE_COVERAGE_INCOMPLETE_AT_CUTOFF",
            document["reason_codes"],
        )
        self.assertTrue(
            all(
                candidate["preliminary_capture_eligible"] is False
                for candidate in document["candidates"]
            )
        )
        aapl = next(
            candidate
            for candidate in document["candidates"]
            if candidate["symbol"] == "AAPL"
        )
        self.assertIn(
            "CROSSED_CUTOFF_QUOTE",
            aapl["capture_rejection_reasons"],
        )

    def test_locked_quote_is_not_crossed_and_keeps_capture_complete(self) -> None:
        original = stream()
        locked_rows = tuple(
            replace(
                row,
                bid_price=Decimal("104"),
                ask_price=Decimal("104"),
            )
            if row.symbol == "AAPL"
            else row
            for row in original.rows
        )
        document = freeze_cohort_capture(
            evidence(
                stream_evidence=replace(original, rows=locked_rows)
            ),
            persisted_at_utc=CUTOFF + timedelta(seconds=1),
        )

        self.assertEqual("CAPTURE_FROZEN_SHADOW_ONLY", document["status"])
        self.assertTrue(document["cutoff_capture_complete"])
        self.assertNotIn("CROSSED_CUTOFF_QUOTE", document["reason_codes"])
        aapl = next(
            candidate
            for candidate in document["candidates"]
            if candidate["symbol"] == "AAPL"
        )
        self.assertNotIn(
            "CROSSED_CUTOFF_QUOTE",
            aapl["capture_rejection_reasons"],
        )
        self.assertTrue(aapl["preliminary_capture_eligible"])

    def test_disconnect_fails_whole_cohort_to_no_watchlist(self) -> None:
        document = freeze_cohort_capture(
            evidence(stream_evidence=stream(disconnect_count=1)),
            persisted_at_utc=CUTOFF + timedelta(seconds=1),
        )
        self.assertEqual("NO_WATCHLIST", document["status"])
        self.assertIn(
            "STREAM_DISCONNECT_OR_RECONNECT_SEEN", document["reason_codes"]
        )
        self.assertEqual([], document["capture_shortlist_top_five_symbols"])

    def test_rest_stream_handoff_gap_fails_closed(self) -> None:
        original = backfill()
        gapped = replace(
            original,
            coverage_end_utc=HANDOFF - timedelta(minutes=1),
        )
        document = freeze_cohort_capture(
            evidence(backfill_evidence=gapped),
            persisted_at_utc=CUTOFF + timedelta(seconds=1),
        )
        self.assertEqual("NO_WATCHLIST", document["status"])
        self.assertIn("REST_STREAM_HANDOFF_GAP", document["reason_codes"])

    def test_freeze_before_cutoff_fails_closed(self) -> None:
        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF - timedelta(microseconds=1)
        )
        self.assertEqual("NO_WATCHLIST", document["status"])
        self.assertIn(
            "FREEZE_ATTEMPTED_BEFORE_EXACT_CUTOFF", document["reason_codes"]
        )

    def test_blocked_receipt_retains_zero_authority_and_exact_cohort(self) -> None:
        document = build_blocked_capture(
            session_date=SESSION_DATE,
            observed_at_utc=CUTOFF + timedelta(minutes=10),
            reason_code="CAPTURE_STARTED_AFTER_SAFE_CUTOFF_BOUNDARY",
        )
        self.assertEqual(CAPTURE_TRIAL_ID, document["trial_id"])
        self.assertEqual(CAPTURE_POLICY_ID, document["selection_policy_id"])
        self.assertEqual("NO_WATCHLIST", document["status"])
        self.assertEqual(list(FROZEN_COHORT), document["cohort_symbols"])
        self.assertEqual(0, document["execution_authority"]["orders_submitted"])

    def test_publish_is_content_addressed_idempotent_and_hash_verified(self) -> None:
        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = publish_cohort_capture(document, root)
            second = publish_cohort_capture(document, root)
            self.assertEqual(first.artifact_sha256, second.artifact_sha256)
            self.assertEqual(first.artifact_path, second.artifact_path)
            loaded = load_latest_cohort_capture(root)
            self.assertEqual(first.artifact_sha256, loaded.artifact_sha256)
            self.assertEqual(document, loaded.document)

    def test_publish_rejects_malformed_session_or_expanded_authority_prewrite(
        self,
    ) -> None:
        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for mutation in ("session", "authority"):
                with self.subTest(mutation=mutation):
                    malformed = dict(document)
                    if mutation == "session":
                        malformed["session_date"] = "../../escape"
                    else:
                        execution = dict(malformed["execution_authority"])
                        execution["orders_submitted"] = 1
                        malformed["execution_authority"] = execution
                    material = dict(malformed)
                    material.pop("content_sha256")
                    malformed["content_sha256"] = hashlib.sha256(
                        json.dumps(
                            material,
                            sort_keys=True,
                            separators=(",", ":"),
                            ensure_ascii=True,
                        ).encode("utf-8")
                    ).hexdigest()
                    with self.assertRaises(DynamicCohortCaptureError):
                        publish_cohort_capture(malformed, root)
            self.assertFalse((root / "research").exists())

    def test_live_dashboard_projects_latest_capture_as_preliminary_not_v10(
        self,
    ) -> None:
        from alpaca_bot.dashboard import build_operator_view
        from alpaca_bot.live_dashboard import _premarket_watchlist_projection

        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            published = publish_cohort_capture(document, root)
            projection = _premarket_watchlist_projection(root)
        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual(published.artifact_sha256, projection["artifact_sha256"])
        self.assertEqual(30, projection["base_universe_count"])
        self.assertEqual(0, projection["final_watchlist_count"])
        self.assertEqual([], projection["final_top_five_symbols"])
        self.assertEqual(
            ["AAPL", "ABBV", "AMD", "AMZN", "AVGO"],
            projection["capture_shortlist_top_five_symbols"],
        )
        self.assertEqual(
            "PRELIMINARY_CAPTURE_ONLY",
            projection["capture_shortlist_classification"],
        )
        self.assertEqual(0, projection["execution_authority"]["broker_clients"])
        self.assertEqual(0, projection["execution_authority"]["submissions"])
        view = build_operator_view(
            {"premarket_watchlist": projection},
            killed=False,
        )
        watchlist = view["premarket_watchlist"]
        self.assertEqual([], watchlist["final_top_five_symbols"])
        self.assertEqual(
            ["AAPL", "ABBV", "AMD", "AMZN", "AVGO"],
            watchlist["capture_shortlist_top_five_symbols"],
        )
        self.assertEqual(
            "UNKNOWN", watchlist["candidates"][0]["prior_official_close"]
        )
        self.assertEqual(
            "100", watchlist["candidates"][0]["prior_iex_daily_close"]
        )

    def test_distinct_second_capture_for_same_session_is_rejected(self) -> None:
        first_document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        conflicting = build_blocked_capture(
            session_date=SESSION_DATE,
            observed_at_utc=CUTOFF + timedelta(seconds=2),
            reason_code="CONFLICTING_SECOND_CAPTURE",
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = publish_cohort_capture(first_document, root)
            pointer_before = first.latest_pointer_path.read_bytes()
            with self.assertRaisesRegex(
                DynamicCohortCaptureError, "distinct cohort capture"
            ):
                publish_cohort_capture(conflicting, root)
            self.assertEqual(pointer_before, first.latest_pointer_path.read_bytes())
            capture_files = tuple(
                (
                    root
                    / "research"
                    / "dynamic_cohort_captures"
                    / SESSION_DATE.isoformat()
                ).rglob("capture-*.json")
            )
            self.assertEqual(1, len(capture_files))

    def test_dead_owner_lock_without_artifact_is_recovered_after_restart(
        self,
    ) -> None:
        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            session_root = (
                root
                / "research"
                / "dynamic_cohort_captures"
                / SESSION_DATE.isoformat()
            )
            session_root.mkdir(parents=True)
            lock = session_root / ".freeze.lock"
            lock.write_text(
                json.dumps(
                    {
                        "schema_version": "dynamic-cohort-freeze-lock-v1",
                        "session_date": SESSION_DATE.isoformat(),
                        "owner_pid": 999_999,
                        "created_at_utc": "2026-07-24T13:25:01Z",
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                + "\n",
                encoding="utf-8",
            )
            with patch(
                "alpaca_bot.dynamic_cohort_capture._pid_is_alive",
                return_value=False,
            ):
                published = publish_cohort_capture(document, root)
            self.assertFalse(lock.exists())
            self.assertEqual(
                published.artifact_sha256,
                load_latest_cohort_capture(root).artifact_sha256,
            )

    def test_dead_owner_lock_with_orphan_artifact_fails_closed(self) -> None:
        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            session_root = (
                root
                / "research"
                / "dynamic_cohort_captures"
                / SESSION_DATE.isoformat()
            )
            session_root.mkdir(parents=True)
            lock = session_root / ".freeze.lock"
            lock.write_text(
                json.dumps(
                    {
                        "schema_version": "dynamic-cohort-freeze-lock-v1",
                        "session_date": SESSION_DATE.isoformat(),
                        "owner_pid": 999_999,
                        "created_at_utc": "2026-07-24T13:25:01Z",
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                + "\n",
                encoding="utf-8",
            )
            orphan = session_root / "aa" / f"capture-{'a' * 64}.json"
            orphan.parent.mkdir()
            orphan.write_text("{}\n", encoding="utf-8")
            with patch(
                "alpaca_bot.dynamic_cohort_capture._pid_is_alive",
                return_value=False,
            ), self.assertRaisesRegex(
                DynamicCohortCaptureError, "freeze is already in progress"
            ):
                publish_cohort_capture(document, root)
            self.assertTrue(lock.exists())
            self.assertTrue(orphan.exists())

    def test_active_owner_lock_fails_closed_without_mutation(self) -> None:
        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            session_root = (
                root
                / "research"
                / "dynamic_cohort_captures"
                / SESSION_DATE.isoformat()
            )
            session_root.mkdir(parents=True)
            lock = session_root / ".freeze.lock"
            lock.write_text(
                json.dumps(
                    {
                        "schema_version": "dynamic-cohort-freeze-lock-v1",
                        "session_date": SESSION_DATE.isoformat(),
                        "owner_pid": os.getpid(),
                        "created_at_utc": "2026-07-24T13:25:01Z",
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                + "\n",
                encoding="utf-8",
            )
            original_lock = lock.read_bytes()
            with patch(
                "alpaca_bot.dynamic_cohort_capture._pid_is_alive",
                return_value=True,
            ), self.assertRaisesRegex(
                DynamicCohortCaptureError, "freeze is already in progress"
            ):
                publish_cohort_capture(document, root)
            self.assertEqual(original_lock, lock.read_bytes())
            self.assertFalse((session_root / "frozen.json").exists())

    def test_duplicate_task_invocation_returns_frozen_session_without_env_read(
        self,
    ) -> None:
        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = publish_cohort_capture(document, root)
            result = run_provider_capture(
                env_file=root / "missing.env",
                session_date=SESSION_DATE,
                state_root=root,
                clock=lambda: CUTOFF + timedelta(minutes=10),
            )
            self.assertEqual(first.artifact_sha256, result.artifact_sha256)
            self.assertEqual(document, result.document)

    def test_joint_pointer_and_artifact_tamper_fails_embedded_integrity(self) -> None:
        document = freeze_cohort_capture(
            evidence(), persisted_at_utc=CUTOFF + timedelta(seconds=1)
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            published = publish_cohort_capture(document, root)
            tampered = dict(document)
            tampered["reason_codes"] = ["TAMPERED"]
            raw = (
                json.dumps(
                    tampered,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=True,
                )
                + "\n"
            ).encode("utf-8")
            published.artifact_path.write_bytes(raw)
            new_digest = hashlib.sha256(raw).hexdigest()
            for pointer in (
                published.latest_pointer_path,
                root
                / "research"
                / "dynamic_cohort_captures"
                / SESSION_DATE.isoformat()
                / "frozen.json",
            ):
                payload = json.loads(pointer.read_text(encoding="utf-8"))
                payload["artifact_sha256"] = new_digest
                pointer.write_text(
                    json.dumps(
                        payload,
                        sort_keys=True,
                        separators=(",", ":"),
                        ensure_ascii=True,
                    )
                    + "\n",
                    encoding="utf-8",
                )
            with self.assertRaisesRegex(
                DynamicCohortCaptureError, "artifact path is invalid"
            ):
                load_latest_cohort_capture(root)

    def test_explicit_private_env_parser_never_merges_ambient_values(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            env_path = Path(directory) / "capture.env"
            env_path.write_text(
                "AAB4_CREDENTIALS_ROTATED=true\n"
                "ALPACA_API_KEY=dummy-file-key\n"
                "ALPACA_SECRET_KEY='dummy-file-secret'\n",
                encoding="utf-8",
            )
            with patch.dict(
                os.environ,
                {
                    "ALPACA_API_KEY": "ambient-key",
                    "ALPACA_SECRET_KEY": "ambient-secret",
                },
                clear=False,
            ):
                self.assertEqual(
                    ("dummy-file-key", "dummy-file-secret"),
                    require_rotated_market_data_credentials(env_path),
                )

    def test_private_env_parser_rejects_duplicate_or_export_syntax(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            env_path = Path(directory) / "capture.env"
            env_path.write_text(
                "ALPACA_API_KEY=one\nALPACA_API_KEY=two\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(DynamicCohortCaptureError, "duplicate"):
                read_private_env(env_path)
            env_path.write_text(
                "export ALPACA_API_KEY=one\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(DynamicCohortCaptureError, "syntax"):
                read_private_env(env_path)

    def test_private_env_parser_rejects_linked_explicit_path(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / "target.env"
            target.write_text(
                "AAB4_CREDENTIALS_ROTATED=true\n"
                "ALPACA_API_KEY=file-key\n"
                "ALPACA_SECRET_KEY=file-secret\n",
                encoding="utf-8",
            )
            linked = root / "linked.env"
            try:
                linked.symlink_to(target)
            except OSError:
                self.skipTest("this Windows process cannot create symlinks")
            with self.assertRaisesRegex(
                DynamicCohortCaptureError, "linked components"
            ):
                read_private_env(linked)

    def test_capture_module_has_no_broker_or_executor_import(self) -> None:
        source = (
            Path(__file__).resolve().parents[1]
            / "alpaca_bot"
            / "dynamic_cohort_capture.py"
        ).read_text(encoding="utf-8")
        self.assertNotIn("from .broker import", source)
        self.assertNotIn("from .execution import", source)
        self.assertNotIn("AlpacaPaperExecutionAdapter", source)
        self.assertNotIn("TradingClient", source)

    def test_authenticated_websocket_disables_ambient_proxy_routing(self) -> None:
        source = (
            Path(__file__).resolve().parents[1]
            / "alpaca_bot"
            / "dynamic_cohort_capture.py"
        ).read_text(encoding="utf-8")
        tree = ast.parse(source)
        calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "websockets"
            and node.func.attr == "connect"
        ]
        self.assertEqual(1, len(calls))
        keywords = {item.arg: item.value for item in calls[0].keywords}
        self.assertIn("proxy", keywords)
        self.assertIsInstance(keywords["proxy"], ast.Constant)
        self.assertIsNone(keywords["proxy"].value)
        self.assertIn(
            'origin = "wss://stream.data.alpaca.markets/v2/iex"',
            source,
        )

    def test_premarket_wrapper_runs_capture_separately_with_explicit_env_file(
        self,
    ) -> None:
        root = Path(__file__).resolve().parents[1]
        premarket = (
            root / "ops" / "autonomy" / "run_premarket.ps1"
        ).read_text(encoding="utf-8")
        helper = (
            root / "ops" / "autonomy" / "run_dynamic_cohort_capture.ps1"
        ).read_text(encoding="utf-8")
        self.assertIn("run_dynamic_cohort_capture.ps1", premarket)
        self.assertIn("if ($phaseExit -eq 0)", premarket)
        self.assertIn("if ($captureExit -ne 0)", premarket)
        self.assertIn("exit $phaseExit", premarket)
        # The capture lane must enter through the same sealed Stage-0
        # boundary as the scheduled autonomy lanes.  The selector, rather
        # than a module string, is resolved only after Stage-0 validates the
        # protected interpreter/source/dependency closure.
        self.assertIn('"-I", "-S", "-B", $env:AAB4_TRUSTED_ENTRYPOINT', helper)
        self.assertIn('"DYNAMIC_COHORT_CAPTURE"', helper)
        self.assertIn('$env:AAB4_TRUSTED_SOURCE_MAP', helper)
        self.assertIn('$env:AAB4_TRUSTED_DEPENDENCY_ENTRIES', helper)
        self.assertIn('$env:AAB4_TRUSTED_IMAGE_INVENTORY', helper)
        self.assertNotIn("alpaca_bot.dynamic_cohort_capture", helper)
        self.assertIn('"--env-file", $envFile', helper)
        self.assertNotIn("ALPACA_API_KEY", helper)
        self.assertNotIn("ALPACA_SECRET_KEY", helper)
        self.assertNotIn("api.alpaca.markets", helper)

    def test_provider_calendar_failure_persists_sanitized_no_watchlist(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            env_path = root / "capture.env"
            env_path.write_text(
                "AAB4_CREDENTIALS_ROTATED=true\n"
                "ALPACA_API_KEY=file-key\n"
                "ALPACA_SECRET_KEY=file-secret\n",
                encoding="utf-8",
            )
            with patch(
                "alpaca_bot.dynamic_cohort_capture.AlpacaDynamicMarketDataRest.fetch",
                side_effect=DynamicMarketDataAdapterError(
                    "provider details must not escape"
                ),
            ), patch("websockets.connect") as websocket_connect:
                result = run_provider_capture(
                    env_file=env_path,
                    session_date=SESSION_DATE,
                    state_root=root,
                    clock=lambda: CUTOFF - timedelta(minutes=30),
                )
            self.assertEqual("NO_WATCHLIST", result.document["status"])
            self.assertEqual(
                ["CAUSAL_COHORT_CAPTURE_FAILED", "FULL_MARKET_V10_TRIAL_REMAINS_BLOCKED"],
                result.document["reason_codes"],
            )
            self.assertNotIn(
                "provider details", json.dumps(result.document)
            )
            websocket_connect.assert_not_called()

    def test_cli_returns_zero_for_persisted_no_watchlist(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = main(
                [
                    "--state-root",
                    str(root),
                    "--env-file",
                    str(root / "missing.env"),
                    "--session-date",
                    SESSION_DATE.isoformat(),
                ]
            )
            self.assertEqual(0, result)

    def test_duplicate_stream_trade_is_deduplicated_and_flagged(self) -> None:
        available = CUTOFF - timedelta(minutes=3, seconds=59)
        collector = _StreamCollector(
            handoff_utc=HANDOFF,
            cutoff_at_utc=CUTOFF,
            clock=lambda: available,
        )
        trade = {
            "T": "t",
            "S": "AAPL",
            "i": Decimal("123"),
            "x": "V",
            "z": "C",
            "p": Decimal("104"),
            "s": Decimal("10"),
            "t": (CUTOFF - timedelta(minutes=4)).isoformat().replace(
                "+00:00", "Z"
            ),
        }
        collector.ingest(trade)
        collector.ingest(trade)
        row = collector.frozen_rows()[0]
        self.assertEqual(1, row.trade_count)
        self.assertEqual(Decimal("10"), row.share_volume)
        self.assertTrue(row.duplicate_trade_seen)
        self.assertFalse(row.conflicting_trade_identity_seen)
        self.assertEqual("NOT_PROVIDED_BY_FEED", row.sequence_continuity)

    def test_conflicting_same_venue_trade_identity_is_flagged(self) -> None:
        available = CUTOFF - timedelta(minutes=3, seconds=59)
        collector = _StreamCollector(
            handoff_utc=HANDOFF,
            cutoff_at_utc=CUTOFF,
            clock=lambda: available,
        )
        base = {
            "T": "t",
            "S": "AAPL",
            "i": Decimal("123"),
            "x": "V",
            "z": "C",
            "p": Decimal("104"),
            "s": Decimal("10"),
            "t": (CUTOFF - timedelta(minutes=4)).isoformat().replace(
                "+00:00", "Z"
            ),
        }
        collector.ingest(base)
        collector.ingest({**base, "p": Decimal("105")})
        row = collector.frozen_rows()[0]
        self.assertEqual(1, row.trade_count)
        self.assertFalse(row.duplicate_trade_seen)
        self.assertTrue(row.conflicting_trade_identity_seen)

    def test_provider_error_control_message_marks_capture_anomaly(self) -> None:
        collector = _StreamCollector(
            handoff_utc=HANDOFF,
            cutoff_at_utc=CUTOFF,
            clock=lambda: CUTOFF - timedelta(minutes=4),
        )
        collector.ingest(
            {"T": "error", "code": Decimal("405"), "msg": "subscription error"}
        )
        self.assertTrue(collector.provider_control_anomaly_seen)

    def test_unknown_post_auth_stream_event_fails_capture_closed(self) -> None:
        collector = _StreamCollector(
            handoff_utc=HANDOFF,
            cutoff_at_utc=CUTOFF,
            clock=lambda: CUTOFF - timedelta(minutes=4),
        )
        collector.ingest(
            {
                "T": "futureChannel",
                "S": "AAPL",
                "t": (CUTOFF - timedelta(minutes=4)).isoformat().replace(
                    "+00:00", "Z"
                ),
            }
        )
        self.assertTrue(collector.provider_control_anomaly_seen)

    def test_websocket_json_rejects_duplicate_keys_and_nonfinite_numbers(
        self,
    ) -> None:
        with self.assertRaisesRegex(
            DynamicCohortCaptureError, "invalid JSON"
        ):
            _strict_ws_json('[{"T":"q","T":"t"}]')
        for constant in ("NaN", "Infinity", "-Infinity"):
            with self.subTest(constant=constant), self.assertRaisesRegex(
                DynamicCohortCaptureError, "invalid JSON"
            ):
                _strict_ws_json(f'[{{"T":"q","bp":{constant}}}]')

    def test_normal_luld_band_is_not_halt_but_halt_status_is(self) -> None:
        available = CUTOFF - timedelta(minutes=3, seconds=59)
        collector = _StreamCollector(
            handoff_utc=HANDOFF,
            cutoff_at_utc=CUTOFF,
            clock=lambda: available,
        )
        event_time = (CUTOFF - timedelta(minutes=4)).isoformat().replace(
            "+00:00", "Z"
        )
        collector.ingest(
            {
                "T": "l",
                "S": "AAPL",
                "u": Decimal("110"),
                "d": Decimal("90"),
                "i": "B",
                "t": event_time,
            }
        )
        row = collector.frozen_rows()[0]
        self.assertEqual(1, row.luld_band_update_count)
        self.assertFalse(row.halt_or_pause_status_seen)
        collector.ingest(
            {
                "T": "s",
                "S": "AAPL",
                "sc": "H",
                "sm": "Trading Halt",
                "rc": "T12",
                "rm": "sanitized in hash only",
                "t": event_time,
            }
        )
        self.assertTrue(collector.frozen_rows()[0].halt_or_pause_status_seen)


if __name__ == "__main__":
    unittest.main()
